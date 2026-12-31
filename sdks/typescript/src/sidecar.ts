import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";

import { resolveBinary } from "./binary.ts";
import { SidecarError } from "./errors.ts";
import { LineFrameDecoder } from "./framing.ts";
import { joinStdio, registerProcessGroup, terminateAndWait } from "./process.ts";
import { parseSidecarEvent } from "./protocol.ts";
import type { CompletedEvent, ErrorEvent, ReadyEvent } from "./protocol.ts";
import { ControlRpcClient } from "./rpc.ts";
import { buildSidecarArgs } from "./sidecar-args.ts";
import type {
  ProxySidecarOptions,
  ReplaySidecarOptions,
  SidecarMode,
} from "./sidecar-args.ts";
import {
  parseNonEmptyPath,
  parsePostgresEndpoint,
  validatePositiveTimeout,
} from "./types.ts";
import type { PostgresEndpoint, WorkerId } from "./types.ts";
import {
  formatPostgresEndpoint,
  resolveUpstreamEndpoint,
  rewritePostgresEndpoint,
} from "./url.ts";
import type { HostPort } from "./url.ts";
import { Worker } from "./worker.ts";

export type { CompletedEvent, ErrorDetail, ErrorEvent, ReadyEvent, SidecarEvent } from "./protocol.ts";
export { buildSidecarArgs } from "./sidecar-args.ts";
export type {
  AttributionMode,
  FaultPolicy,
  ProxySidecarOptions,
  ReplayDivergence,
  ReplaySidecarOptions,
  SidecarMode,
  UpstreamTlsMode,
} from "./sidecar-args.ts";

export const DEFAULT_STARTUP_TIMEOUT_MS = 15_000;
export const DEFAULT_SHUTDOWN_TIMEOUT_MS = 5_000;
const MAX_STDERR_TAIL_BYTES = 8 * 1024;
const MAX_STDOUT_LINE_BYTES = 16 * 1024 * 1024;

interface SidecarEventState {
  completed: CompletedEvent | null;
  errorEvent: ErrorEvent | null;
  runtimeError: SidecarError | null;
  stderrTail: Buffer;
}

function stderrText(events: SidecarEventState): string {
  return events.stderrTail.toString("utf8").trim();
}

function appendStderrTail(events: SidecarEventState, chunk: Buffer): void {
  if (chunk.length >= MAX_STDERR_TAIL_BYTES) {
    events.stderrTail = Buffer.from(chunk.subarray(chunk.length - MAX_STDERR_TAIL_BYTES));
    return;
  }

  const combined = Buffer.concat([events.stderrTail, chunk]);
  events.stderrTail =
    combined.length > MAX_STDERR_TAIL_BYTES
      ? combined.subarray(combined.length - MAX_STDERR_TAIL_BYTES)
      : combined;
}

function withStderr(err: SidecarError, stderr: string): SidecarError {
  return new SidecarError(err.message, err.code, {
    stderr,
    ...(err.errorCode !== undefined ? { errorCode: err.errorCode } : {}),
    ...(err.serverVersion !== undefined ? { serverVersion: err.serverVersion } : {}),
    ...(err.expectedVersion !== undefined ? { expectedVersion: err.expectedVersion } : {}),
  });
}

type SidecarState =
  | { readonly kind: "running" }
  | { readonly kind: "closing"; readonly promise: Promise<CompletedEvent | null> }
  | {
      readonly kind: "closed";
      readonly completed: CompletedEvent | null;
      readonly error: SidecarError | null;
    };

interface LaunchOptions {
  readonly binary?: string;
  readonly startupTimeoutMs?: number;
  readonly shutdownTimeoutMs?: number;
}

/**
 * Managed `pgsim proxy` or `pgsim replay` child process with typed NDJSON lifecycle events.
 */
export class ProxySidecar {
  readonly readyEvent: ReadyEvent;
  readonly proxyEndpoint: HostPort;
  readonly rpcEndpoint: HostPort;
  readonly proxyListen: string;
  readonly proxyHost: string;
  readonly proxyPort: number;
  readonly rpcListen: string;
  readonly rpcHost: string;
  readonly rpcPort: number;
  readonly rpc: ControlRpcClient;

  private readonly upstream: PostgresEndpoint;
  private readonly proc: ChildProcess;
  private readonly exitPromise: Promise<number | null>;
  private readonly stdioClosePromise: Promise<void>;
  private readonly shutdownTimeoutMs: number;
  private readonly events: SidecarEventState;
  private state: SidecarState;

  private constructor(
    upstream: PostgresEndpoint,
    proc: ChildProcess,
    exitPromise: Promise<number | null>,
    stdioClosePromise: Promise<void>,
    readyEvent: ReadyEvent,
    rpc: ControlRpcClient,
    shutdownTimeoutMs: number,
    events: SidecarEventState,
  ) {
    this.upstream = upstream;
    this.proc = proc;
    this.exitPromise = exitPromise;
    this.stdioClosePromise = stdioClosePromise;
    this.readyEvent = readyEvent;
    this.proxyEndpoint = readyEvent.proxyEndpoint;
    this.rpcEndpoint = readyEvent.rpcEndpoint;
    this.proxyListen = readyEvent.proxyListen;
    this.proxyHost = readyEvent.proxyEndpoint.host;
    this.proxyPort = readyEvent.proxyEndpoint.port;
    this.rpcListen = readyEvent.rpcListen;
    this.rpcHost = readyEvent.rpcEndpoint.host;
    this.rpcPort = readyEvent.rpcEndpoint.port;
    this.rpc = rpc;
    this.shutdownTimeoutMs = shutdownTimeoutMs;
    this.events = events;
    this.state = { kind: "running" };
  }

  get completedEvent(): CompletedEvent | null {
    if (this.state.kind === "closed") {
      return this.state.completed;
    }

    return this.events.completed;
  }

  get errorEvent(): ErrorEvent | null {
    return this.events.errorEvent;
  }

  static start(
    upstream: PostgresEndpoint | string,
    options: ProxySidecarOptions = {},
  ): Promise<ProxySidecar> {
    let parsedUpstream: PostgresEndpoint;
    try {
      parsedUpstream = resolveUpstreamEndpoint(upstream);
    } catch (err) {
      return Promise.reject(err);
    }

    const mode: SidecarMode = {
      kind: "proxy",
      upstream: parsedUpstream,
      ...(options.listen !== undefined ? { listen: options.listen } : {}),
      ...(options.rpcListen !== undefined ? { rpcListen: options.rpcListen } : {}),
      ...(options.seed !== undefined ? { seed: options.seed } : {}),
      ...(options.maxPreemptions !== undefined ? { maxPreemptions: options.maxPreemptions } : {}),
      ...(options.yieldBudget !== undefined ? { yieldBudget: options.yieldBudget } : {}),
      ...(options.faults !== undefined ? { faults: options.faults } : {}),
      ...(options.faultPolicy !== undefined ? { faultPolicy: options.faultPolicy } : {}),
      ...(options.attribution !== undefined ? { attribution: options.attribution } : {}),
      ...(options.clockInitialUs !== undefined ? { clockInitialUs: options.clockInitialUs } : {}),
      ...(options.clockStepUs !== undefined ? { clockStepUs: options.clockStepUs } : {}),
      ...(options.upstreamTls !== undefined ? { upstreamTls: options.upstreamTls } : {}),
      ...(options.upstreamCaCert !== undefined ? { upstreamCaCert: options.upstreamCaCert } : {}),
      ...(options.clientTlsCert !== undefined ? { clientTlsCert: options.clientTlsCert } : {}),
      ...(options.clientTlsKey !== undefined ? { clientTlsKey: options.clientTlsKey } : {}),
      ...(options.externalFaults !== undefined ? { externalFaults: options.externalFaults } : {}),
      ...(options.setupSql !== undefined ? { setupSql: options.setupSql } : {}),
      ...(options.resetSql !== undefined ? { resetSql: options.resetSql } : {}),
      ...(options.traceOut !== undefined ? { traceOut: options.traceOut } : {}),
      ...(options.extraArgs !== undefined ? { extraArgs: options.extraArgs } : {}),
    };

    return ProxySidecar.launch(mode, {
      ...(options.binary !== undefined ? { binary: options.binary } : {}),
      ...(options.startupTimeoutMs !== undefined
        ? { startupTimeoutMs: options.startupTimeoutMs }
        : {}),
      ...(options.shutdownTimeoutMs !== undefined
        ? { shutdownTimeoutMs: options.shutdownTimeoutMs }
        : {}),
    });
  }

  static replay(tracePath: string, options: ReplaySidecarOptions): Promise<ProxySidecar> {
    let validatedTracePath: string;
    let parsedUpstream: PostgresEndpoint;
    try {
      validatedTracePath = parseNonEmptyPath(tracePath, "tracePath");
      parsedUpstream = resolveUpstreamEndpoint(options.upstream);
    } catch (err) {
      return Promise.reject(err);
    }

    const mode: SidecarMode = {
      kind: "replay",
      tracePath: validatedTracePath,
      upstream: parsedUpstream,
      ...(options.listen !== undefined ? { listen: options.listen } : {}),
      ...(options.rpcListen !== undefined ? { rpcListen: options.rpcListen } : {}),
      ...(options.faultPolicy !== undefined ? { faultPolicy: options.faultPolicy } : {}),
      ...(options.attribution !== undefined ? { attribution: options.attribution } : {}),
      ...(options.clockInitialUs !== undefined ? { clockInitialUs: options.clockInitialUs } : {}),
      ...(options.clockStepUs !== undefined ? { clockStepUs: options.clockStepUs } : {}),
      ...(options.upstreamTls !== undefined ? { upstreamTls: options.upstreamTls } : {}),
      ...(options.upstreamCaCert !== undefined ? { upstreamCaCert: options.upstreamCaCert } : {}),
      ...(options.clientTlsCert !== undefined ? { clientTlsCert: options.clientTlsCert } : {}),
      ...(options.clientTlsKey !== undefined ? { clientTlsKey: options.clientTlsKey } : {}),
      ...(options.externalFaults !== undefined ? { externalFaults: options.externalFaults } : {}),
      ...(options.setupSql !== undefined ? { setupSql: options.setupSql } : {}),
      ...(options.resetSql !== undefined ? { resetSql: options.resetSql } : {}),
      ...(options.divergence !== undefined ? { divergence: options.divergence } : {}),
      ...(options.traceOut !== undefined ? { traceOut: options.traceOut } : {}),
      ...(options.extraArgs !== undefined ? { extraArgs: options.extraArgs } : {}),
    };

    return ProxySidecar.launch(mode, {
      ...(options.binary !== undefined ? { binary: options.binary } : {}),
      ...(options.startupTimeoutMs !== undefined
        ? { startupTimeoutMs: options.startupTimeoutMs }
        : {}),
      ...(options.shutdownTimeoutMs !== undefined
        ? { shutdownTimeoutMs: options.shutdownTimeoutMs }
        : {}),
    });
  }

  private static async launch(
    mode: SidecarMode,
    launchOpts: LaunchOptions,
  ): Promise<ProxySidecar> {
    const binary = resolveBinary(launchOpts.binary);
    const startupTimeoutMs = validatePositiveTimeout(
      launchOpts.startupTimeoutMs ?? DEFAULT_STARTUP_TIMEOUT_MS,
      "startupTimeoutMs",
    );
    const shutdownTimeoutMs = validatePositiveTimeout(
      launchOpts.shutdownTimeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS,
      "shutdownTimeoutMs",
    );
    const args = buildSidecarArgs(mode);

    const startupDeadline = Date.now() + startupTimeoutMs;
    const proc = spawn(binary, args, {
      stdio: ["ignore", "pipe", "pipe"],
      detached: process.platform !== "win32",
    });
    registerProcessGroup(proc.pid);

    const exitPromise = new Promise<number | null>((resolve) => {
      proc.once("exit", (code) => resolve(code));
      proc.once("error", () => resolve(null));
    });
    const stdioClosePromise = new Promise<void>((resolve) => {
      proc.once("close", () => resolve());
      proc.once("error", () => resolve());
    });

    const events: SidecarEventState = {
      completed: null,
      errorEvent: null,
      runtimeError: null,
      stderrTail: Buffer.alloc(0),
    };

    proc.stderr?.on("data", (chunk: Buffer) => {
      appendStderrTail(events, chunk);
    });

    const decoder = new LineFrameDecoder(MAX_STDOUT_LINE_BYTES);
    let discardingOversized = false;
    let activeRpc: ControlRpcClient | null = null;
    let readySettled = false;

    const recordRuntimeError = (err: SidecarError): void => {
      if (events.runtimeError === null) {
        events.runtimeError = err;
      }
      activeRpc?.close();
    };

    const handleLine = (
      line: string,
      onReady: (ev: ReadyEvent) => void,
      onFail: (err: SidecarError) => void,
    ): void => {
      let ev;
      try {
        ev = parseSidecarEvent(line);
      } catch (err) {
        const stderr = stderrText(events);
        const sidecarErr =
          err instanceof SidecarError
            ? withStderr(err, stderr)
            : new SidecarError(
                err instanceof Error ? err.message : String(err),
                "PROTOCOL_ERROR",
                { stderr },
              );
        if (!readySettled) {
          onFail(sidecarErr);
        } else {
          recordRuntimeError(sidecarErr);
        }
        return;
      }

      if (ev === null) {
        return;
      }

      switch (ev.event) {
        case "ready": {
          if (!readySettled) {
            onReady(ev);
          }
          break;
        }
        case "completed": {
          events.completed = ev;
          break;
        }
        case "error": {
          events.errorEvent = ev;
          const stderr = stderrText(events);
          const detail = stderr.length > 0 ? `: ${stderr}` : "";
          const err = new SidecarError(
            `pgsim proxy error [${ev.error.code}]: ${ev.error.message}${detail}`,
            readySettled ? "PROCESS_EXITED" : "STARTUP_FAILED",
            { stderr, errorCode: ev.error.code },
          );
          if (!readySettled) {
            onFail(err);
          } else {
            recordRuntimeError(err);
          }
          break;
        }
      }
    };

    const ready = await new Promise<ReadyEvent>((resolve, reject) => {
      const timer = setTimeout(() => {
        if (!readySettled) {
          readySettled = true;
          const stderr = stderrText(events);
          const detail = stderr.length > 0 ? `: ${stderr}` : "";
          reject(
            new SidecarError(
              `timed out after ${startupTimeoutMs}ms waiting for pgsim proxy ready event${detail}`,
              "STARTUP_FAILED",
              { stderr },
            ),
          );
        }
      }, startupTimeoutMs);

      const fail = (err: SidecarError): void => {
        if (!readySettled) {
          readySettled = true;
          clearTimeout(timer);
          reject(err);
        }
      };

      const succeed = (ev: ReadyEvent): void => {
        if (!readySettled) {
          readySettled = true;
          clearTimeout(timer);
          resolve(ev);
        }
      };

      proc.once("error", (err) => {
        fail(
          new SidecarError(
            `failed to spawn pgsim proxy '${binary}': ${err.message}`,
            "STARTUP_FAILED",
            { stderr: stderrText(events) },
          ),
        );
      });

      proc.stdout?.on("data", (chunk: Buffer) => {
        let slice = chunk;
        while (slice.length > 0) {
          if (discardingOversized) {
            const nlIdx = slice.indexOf(0x0a);
            if (nlIdx === -1) {
              return;
            }
            discardingOversized = false;
            slice = slice.subarray(nlIdx + 1);
            continue;
          }

          const nlIdx = slice.indexOf(0x0a);
          const segment = nlIdx === -1 ? slice : slice.subarray(0, nlIdx + 1);
          slice = nlIdx === -1 ? Buffer.alloc(0) : slice.subarray(nlIdx + 1);

          let lines: string[];
          try {
            lines = decoder.push(segment);
          } catch (err) {
            const msg = err instanceof Error ? err.message : String(err);
            const sidecarErr = new SidecarError(
              `pgsim proxy stdout framing error: ${msg}`,
              "PROTOCOL_ERROR",
              { stderr: stderrText(events) },
            );
            if (nlIdx === -1 && msg.includes("exceeded maximum size")) {
              discardingOversized = true;
            }
            if (!readySettled) {
              fail(sidecarErr);
              return;
            }
            recordRuntimeError(sidecarErr);
            continue;
          }

          for (const line of lines) {
            handleLine(line, succeed, fail);
          }
        }
      });

      proc.stdout?.on("end", () => {
        if (discardingOversized) {
          return;
        }
        try {
          const tail = decoder.flush();
          if (tail !== null) {
            handleLine(tail, succeed, fail);
          }
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          const sidecarErr = new SidecarError(
            `pgsim proxy stdout framing error: ${msg}`,
            "PROTOCOL_ERROR",
            { stderr: stderrText(events) },
          );
          if (!readySettled) {
            fail(sidecarErr);
          } else {
            recordRuntimeError(sidecarErr);
          }
        }
      });

      void exitPromise.then(async (code) => {
        await joinStdio(proc, stdioClosePromise);
        if (!readySettled) {
          const stderr = stderrText(events);
          const detail = stderr.length > 0 ? `: ${stderr}` : "";
          fail(
            new SidecarError(
              `pgsim proxy exited (code ${String(code)}) before ready event${detail}`,
              "PROCESS_EXITED",
              { stderr, exitCode: code },
            ),
          );
        }
      });
    }).catch(async (err) => {
      await terminateAndWait(proc, exitPromise, stdioClosePromise, 0);
      throw err;
    });

    let rpc: ControlRpcClient;
    try {
      const remainingMs = startupDeadline - Date.now();
      if (remainingMs <= 0) {
        throw new SidecarError(
          `timed out after ${startupTimeoutMs}ms connecting to pgsim Control RPC`,
          "STARTUP_FAILED",
          { stderr: stderrText(events) },
        );
      }
      rpc = await ControlRpcClient.fromEndpoint(ready.rpcEndpoint, {
        connectTimeoutMs: remainingMs,
      });
      activeRpc = rpc;
    } catch (err) {
      await terminateAndWait(proc, exitPromise, stdioClosePromise, 0);
      if (err instanceof SidecarError) {
        throw err;
      }
      const msg = err instanceof Error ? err.message : String(err);
      throw new SidecarError(msg, "STARTUP_FAILED", { stderr: stderrText(events) });
    }

    if (events.runtimeError !== null && events.completed === null) {
      rpc.close();
      await terminateAndWait(proc, exitPromise, stdioClosePromise, 0);
      throw events.runtimeError;
    }

    return new ProxySidecar(
      mode.upstream,
      proc,
      exitPromise,
      stdioClosePromise,
      ready,
      rpc,
      shutdownTimeoutMs,
      events,
    );
  }

  connectionUrl(baseUrl: string, appName: string): string {
    if (this.state.kind !== "running") {
      throw new SidecarError("ProxySidecar has been closed", "INVALID_STATE");
    }
    const parsed = parsePostgresEndpoint(baseUrl);

    return formatPostgresEndpoint(rewritePostgresEndpoint(parsed, this.proxyEndpoint, appName));
  }

  async worker(workerId: WorkerId | number): Promise<Worker> {
    if (this.state.kind !== "running") {
      throw new SidecarError("ProxySidecar has been closed", "INVALID_STATE");
    }
    const worker = new Worker(workerId, this.rpc, {
      proxyEndpoint: this.proxyEndpoint,
      proxyUrl: this.upstream,
    });
    await worker.register();

    return worker;
  }

  close(): Promise<CompletedEvent | null> {
    switch (this.state.kind) {
      case "closing":
        return this.state.promise;
      case "closed":
        if (this.state.error !== null && this.state.completed === null) {
          return Promise.reject(this.state.error);
        }
        return Promise.resolve(this.state.completed);
      case "running": {
        const promise = this.performClose();
        this.state = { kind: "closing", promise };
        return promise;
      }
    }
  }

  private async performClose(): Promise<CompletedEvent | null> {
    let graceful = false;
    const shutdownDeadline = Date.now() + this.shutdownTimeoutMs;
    try {
      const rpcTimeoutMs = Math.max(1, shutdownDeadline - Date.now());
      await this.rpc.shutdown(rpcTimeoutMs);
      graceful = true;
    } catch {
      // Proxy may already have exited or emitted an error event.
    } finally {
      this.rpc.close();
    }

    const remainingGraceMs = Math.max(0, shutdownDeadline - Date.now());
    await terminateAndWait(
      this.proc,
      this.exitPromise,
      this.stdioClosePromise,
      graceful ? remainingGraceMs : 0,
    );

    const completed = this.events.completed;
    const finalError =
      this.events.runtimeError === null
        ? null
        : withStderr(this.events.runtimeError, stderrText(this.events));

    this.state = { kind: "closed", completed, error: finalError };

    if (finalError !== null && completed === null) {
      throw finalError;
    }

    return completed;
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}
