import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";

import { resolveBinary } from "./binary.ts";
import { ParseError, SidecarError } from "./errors.ts";
import { LineFrameDecoder } from "./framing.ts";
import { parseSidecarEvent } from "./protocol.ts";
import type { CompletedEvent, ErrorEvent, ReadyEvent } from "./protocol.ts";
import { ControlRpcClient } from "./rpc.ts";
import { MAX_TCP_PORT, MAX_WORKER_ID, parsePostgresEndpoint } from "./types.ts";
import type { PostgresEndpoint, WorkerId } from "./types.ts";
import { formatPostgresEndpoint, rewritePostgresEndpoint } from "./url.ts";
import type { HostPort } from "./url.ts";
import { Worker } from "./worker.ts";

export type { CompletedEvent, ErrorDetail, ErrorEvent, ReadyEvent, SidecarEvent } from "./protocol.ts";

export const DEFAULT_STARTUP_TIMEOUT_MS = 15_000;
export const DEFAULT_SHUTDOWN_TIMEOUT_MS = 5_000;
const DEFAULT_TERMINATE_GRACE_MS = 2_000;
const DEFAULT_STDIO_JOIN_TIMEOUT_MS = 2_000;
const MAX_STDERR_TAIL_BYTES = 8 * 1024;
const MAX_STDOUT_LINE_BYTES = 16 * 1024 * 1024;

export type FaultPolicy = "strict" | "permissive";
export type ReplayDivergence = "strict" | "fallback";

export type SidecarMode =
  | {
      readonly kind: "proxy";
      readonly upstream: PostgresEndpoint;
      readonly listen?: string;
      readonly rpcListen?: string;
      readonly seed?: number;
      readonly maxPreemptions?: number;
      readonly yieldBudget?: number;
      readonly faults?: readonly string[];
      readonly faultPolicy?: FaultPolicy;
      readonly resetSql?: string;
      readonly traceOut?: string;
      readonly extraArgs?: readonly string[];
    }
  | {
      readonly kind: "replay";
      readonly tracePath: string;
      readonly upstream: PostgresEndpoint;
      readonly listen?: string;
      readonly rpcListen?: string;
      readonly faultPolicy?: FaultPolicy;
      readonly resetSql?: string;
      readonly divergence?: ReplayDivergence;
      readonly traceOut?: string;
      readonly extraArgs?: readonly string[];
    };

export interface ProxySidecarOptions {
  readonly binary?: string;
  readonly listen?: string;
  readonly rpcListen?: string;
  readonly seed?: number;
  readonly maxPreemptions?: number;
  readonly yieldBudget?: number;
  readonly faults?: readonly string[];
  readonly faultPolicy?: FaultPolicy;
  readonly resetSql?: string;
  readonly traceOut?: string;
  readonly extraArgs?: readonly string[];
  readonly startupTimeoutMs?: number;
  readonly shutdownTimeoutMs?: number;
}

export interface ReplaySidecarOptions {
  readonly upstream: string;
  readonly binary?: string;
  readonly listen?: string;
  readonly rpcListen?: string;
  readonly faultPolicy?: FaultPolicy;
  readonly resetSql?: string;
  readonly divergence?: ReplayDivergence;
  readonly traceOut?: string;
  readonly extraArgs?: readonly string[];
  readonly startupTimeoutMs?: number;
  readonly shutdownTimeoutMs?: number;
}

type SidecarState =
  | { readonly kind: "running" }
  | { readonly kind: "closing"; readonly promise: Promise<CompletedEvent | null> }
  | {
      readonly kind: "closed";
      readonly completed: CompletedEvent | null;
      readonly error: SidecarError | null;
    };

function validatePositiveTimeout(value: number, field: string): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    throw new ParseError(`${field} must be a finite number > 0, got ${String(value)}`, field);
  }

  return value;
}

function validateListenAddress(addr: string, field: string): void {
  if (typeof addr !== "string" || addr.length === 0) {
    throw new ParseError(`${field} must be a non-empty host:port string`, field);
  }
  let host: string;
  let portStr: string;
  if (addr.startsWith("[")) {
    const closing = addr.indexOf("]");
    if (closing === -1 || addr[closing + 1] !== ":") {
      throw new ParseError(`invalid ${field} address '${addr}'`, field);
    }
    host = addr.slice(1, closing);
    portStr = addr.slice(closing + 2);
  } else {
    const colon = addr.lastIndexOf(":");
    if (colon === -1) {
      throw new ParseError(`invalid ${field} address '${addr}': missing port`, field);
    }
    host = addr.slice(0, colon);
    portStr = addr.slice(colon + 1);
    if (host.includes(":")) {
      throw new ParseError(`invalid ${field} address '${addr}': IPv6 host must be bracketed`, field);
    }
  }
  if (host.length === 0 || host.includes("[") || host.includes("]")) {
    throw new ParseError(`invalid host in ${field} address '${addr}'`, field);
  }
  if (!/^[0-9]+$/.test(portStr)) {
    throw new ParseError(`invalid TCP port '${portStr}' in ${field} address '${addr}'`, field);
  }
  const port = Number.parseInt(portStr, 10);
  if (!Number.isSafeInteger(port) || port < 0 || port > MAX_TCP_PORT) {
    throw new ParseError(`TCP port out of range (${portStr}) in ${field} address '${addr}'`, field);
  }
}

function validateSidecarMode(mode: SidecarMode): void {
  if (mode.listen !== undefined) {
    validateListenAddress(mode.listen, "listen");
  }
  if (mode.rpcListen !== undefined) {
    validateListenAddress(mode.rpcListen, "rpcListen");
  }
  if (mode.faultPolicy !== undefined && mode.faultPolicy !== "strict" && mode.faultPolicy !== "permissive") {
    throw new ParseError(
      `invalid faultPolicy '${String(mode.faultPolicy)}': expected 'strict' or 'permissive'`,
      "faultPolicy",
    );
  }
  if (mode.resetSql !== undefined && typeof mode.resetSql !== "string") {
    throw new ParseError("resetSql must be a string", "resetSql");
  }
  if (mode.traceOut !== undefined && typeof mode.traceOut !== "string") {
    throw new ParseError("traceOut must be a string", "traceOut");
  }
  if (mode.extraArgs !== undefined && (!Array.isArray(mode.extraArgs) || !mode.extraArgs.every((a) => typeof a === "string"))) {
    throw new ParseError("extraArgs must be an array of strings", "extraArgs");
  }

  if (mode.kind === "replay") {
    if (typeof mode.tracePath !== "string" || mode.tracePath.length === 0) {
      throw new ParseError("tracePath must not be empty", "tracePath");
    }
    if (mode.divergence !== undefined && mode.divergence !== "strict" && mode.divergence !== "fallback") {
      throw new ParseError(
        `invalid divergence mode '${String(mode.divergence)}': expected 'strict' or 'fallback'`,
        "divergence",
      );
    }
  } else {
    if (mode.seed !== undefined && (typeof mode.seed !== "number" || !Number.isSafeInteger(mode.seed) || mode.seed < 0)) {
      throw new ParseError(`seed must be a non-negative safe integer, got ${String(mode.seed)}`, "seed");
    }
    if (
      mode.maxPreemptions !== undefined &&
      (typeof mode.maxPreemptions !== "number" ||
        !Number.isSafeInteger(mode.maxPreemptions) ||
        mode.maxPreemptions < 0 ||
        mode.maxPreemptions > MAX_WORKER_ID)
    ) {
      throw new ParseError(
        `maxPreemptions must be an integer in 0..=${MAX_WORKER_ID}, got ${String(mode.maxPreemptions)}`,
        "maxPreemptions",
      );
    }
    if (
      mode.yieldBudget !== undefined &&
      (typeof mode.yieldBudget !== "number" || !Number.isSafeInteger(mode.yieldBudget) || mode.yieldBudget < 1)
    ) {
      throw new ParseError(
        `yieldBudget must be a safe integer >= 1, got ${String(mode.yieldBudget)}`,
        "yieldBudget",
      );
    }
    if (mode.faults !== undefined && (!Array.isArray(mode.faults) || !mode.faults.every((f) => typeof f === "string"))) {
      throw new ParseError("faults must be an array of strings", "faults");
    }
  }
}

/**
 * Construct CLI arguments for launching `pgsim proxy` or `pgsim replay`.
 */
export function buildSidecarArgs(mode: SidecarMode): readonly string[] {
  validateSidecarMode(mode);
  const upstreamUrl = formatPostgresEndpoint(mode.upstream);
  const args: string[] = [];

  if (mode.kind === "replay") {
    args.push(
      "replay",
      mode.tracePath,
      "--json",
      "--listen",
      mode.listen ?? "127.0.0.1:0",
      "--rpc-listen",
      mode.rpcListen ?? "127.0.0.1:0",
      "--upstream",
      upstreamUrl,
    );
    if (mode.divergence !== undefined) {
      args.push("--divergence", mode.divergence);
    }
  } else {
    args.push(
      "proxy",
      "--json",
      "--listen",
      mode.listen ?? "127.0.0.1:0",
      "--rpc-listen",
      mode.rpcListen ?? "127.0.0.1:0",
      "--upstream",
      upstreamUrl,
    );
    if (mode.seed !== undefined) {
      args.push("--seed", String(mode.seed));
    }
    if (mode.maxPreemptions !== undefined) {
      args.push("--max-preemptions", String(mode.maxPreemptions));
    }
    if (mode.yieldBudget !== undefined) {
      args.push("--yield-budget", String(mode.yieldBudget));
    }
    for (const fault of mode.faults ?? []) {
      args.push("--fault", fault);
    }
  }

  if (mode.faultPolicy !== undefined) {
    args.push("--fault-policy", mode.faultPolicy);
  }
  if (mode.resetSql !== undefined) {
    args.push("--reset-sql", mode.resetSql);
  }
  if (mode.traceOut !== undefined) {
    args.push("--trace-out", mode.traceOut);
  }
  for (const extra of mode.extraArgs ?? []) {
    args.push(extra);
  }

  return args;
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
  private readonly readCompleted: () => CompletedEvent | null;
  private readonly readErrorEvent: () => ErrorEvent | null;
  private readonly readRuntimeError: () => SidecarError | null;
  private readonly readStderr: () => string;
  private state: SidecarState;

  private constructor(
    upstream: PostgresEndpoint,
    proc: ChildProcess,
    exitPromise: Promise<number | null>,
    stdioClosePromise: Promise<void>,
    readyEvent: ReadyEvent,
    rpc: ControlRpcClient,
    shutdownTimeoutMs: number,
    readers: {
      readonly completed: () => CompletedEvent | null;
      readonly errorEvent: () => ErrorEvent | null;
      readonly runtimeError: () => SidecarError | null;
      readonly stderr: () => string;
    },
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
    this.readCompleted = readers.completed;
    this.readErrorEvent = readers.errorEvent;
    this.readRuntimeError = readers.runtimeError;
    this.readStderr = readers.stderr;
    this.state = { kind: "running" };
  }

  get completedEvent(): CompletedEvent | null {
    if (this.state.kind === "closed") {
      return this.state.completed;
    }

    return this.readCompleted();
  }

  get errorEvent(): ErrorEvent | null {
    return this.readErrorEvent();
  }

  static start(upstream: string, options: ProxySidecarOptions = {}): Promise<ProxySidecar> {
    let parsedUpstream: PostgresEndpoint;
    try {
      parsedUpstream = parsePostgresEndpoint(upstream);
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
    if (typeof tracePath !== "string" || tracePath.length === 0) {
      return Promise.reject(new ParseError("tracePath must not be empty", "tracePath"));
    }

    let parsedUpstream: PostgresEndpoint;
    try {
      parsedUpstream = parsePostgresEndpoint(options.upstream);
    } catch (err) {
      return Promise.reject(err);
    }

    const mode: SidecarMode = {
      kind: "replay",
      tracePath,
      upstream: parsedUpstream,
      ...(options.listen !== undefined ? { listen: options.listen } : {}),
      ...(options.rpcListen !== undefined ? { rpcListen: options.rpcListen } : {}),
      ...(options.faultPolicy !== undefined ? { faultPolicy: options.faultPolicy } : {}),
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
    launchOpts: {
      readonly binary?: string;
      readonly startupTimeoutMs?: number;
      readonly shutdownTimeoutMs?: number;
    },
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
    });

    const exitPromise = new Promise<number | null>((resolve) => {
      proc.once("exit", (code) => resolve(code));
      proc.once("error", () => resolve(null));
    });
    const stdioClosePromise = new Promise<void>((resolve) => {
      proc.once("close", () => resolve());
      proc.once("error", () => resolve());
    });

    let stderrTail = Buffer.alloc(0);
    const getStderr = (): string => stderrTail.toString("utf8").trim();

    proc.stderr?.on("data", (chunk: Buffer) => {
      if (chunk.length >= MAX_STDERR_TAIL_BYTES) {
        stderrTail = Buffer.from(chunk.subarray(chunk.length - MAX_STDERR_TAIL_BYTES));
        return;
      }
      const combined = Buffer.concat([stderrTail, chunk]);
      stderrTail =
        combined.length > MAX_STDERR_TAIL_BYTES
          ? combined.subarray(combined.length - MAX_STDERR_TAIL_BYTES)
          : combined;
    });

    const decoder = new LineFrameDecoder(MAX_STDOUT_LINE_BYTES);
    let completedEvent: CompletedEvent | null = null;
    let lastErrorEvent: ErrorEvent | null = null;
    let runtimeError: SidecarError | null = null;
    let activeRpc: ControlRpcClient | null = null;
    let readySettled = false;

    const handleLine = (line: string, onReady: (ev: ReadyEvent) => void, onFail: (err: SidecarError) => void): void => {
      let ev;
      try {
        ev = parseSidecarEvent(line);
      } catch (err) {
        const sidecarErr =
          err instanceof SidecarError
            ? new SidecarError(err.message, err.code, {
                stderr: getStderr(),
                ...(err.serverVersion !== undefined ? { serverVersion: err.serverVersion } : {}),
                ...(err.expectedVersion !== undefined ? { expectedVersion: err.expectedVersion } : {}),
              })
            : new SidecarError(
                err instanceof Error ? err.message : String(err),
                "PROTOCOL_ERROR",
                { stderr: getStderr() },
              );
        if (!readySettled) {
          onFail(sidecarErr);
        } else {
          runtimeError = sidecarErr;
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
          completedEvent = ev;
          break;
        }
        case "error": {
          lastErrorEvent = ev;
          const stderr = getStderr();
          const detail = stderr.length > 0 ? `: ${stderr}` : "";
          const err = new SidecarError(
            `pgsim proxy error [${ev.error.code}]: ${ev.error.message}${detail}`,
            readySettled ? "PROCESS_EXITED" : "STARTUP_FAILED",
            { stderr, errorCode: ev.error.code },
          );
          if (!readySettled) {
            onFail(err);
          } else {
            runtimeError = err;
            activeRpc?.close();
          }
          break;
        }
      }
    };

    const ready = await new Promise<ReadyEvent>((resolve, reject) => {
      const timer = setTimeout(() => {
        if (!readySettled) {
          readySettled = true;
          const stderr = getStderr();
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
            { stderr: getStderr() },
          ),
        );
      });

      proc.stdout?.on("data", (chunk: Buffer) => {
        let lines: string[];
        try {
          lines = decoder.push(chunk);
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          const sidecarErr = new SidecarError(
            `pgsim proxy stdout framing error: ${msg}`,
            "PROTOCOL_ERROR",
            { stderr: getStderr() },
          );
          if (!readySettled) {
            fail(sidecarErr);
          } else {
            runtimeError = sidecarErr;
          }
          return;
        }

        for (const line of lines) {
          handleLine(line, succeed, fail);
        }
      });

      proc.stdout?.on("end", () => {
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
            { stderr: getStderr() },
          );
          if (!readySettled) {
            fail(sidecarErr);
          } else {
            runtimeError = sidecarErr;
          }
        }
      });

      void exitPromise.then(async (code) => {
        await joinStdio(proc, stdioClosePromise);
        if (!readySettled) {
          const stderr = getStderr();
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
          { stderr: getStderr() },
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
      throw new SidecarError(msg, "STARTUP_FAILED", { stderr: getStderr() });
    }

    if (runtimeError !== null && completedEvent === null) {
      rpc.close();
      await terminateAndWait(proc, exitPromise, stdioClosePromise, 0);
      throw runtimeError;
    }

    return new ProxySidecar(
      mode.upstream,
      proc,
      exitPromise,
      stdioClosePromise,
      ready,
      rpc,
      shutdownTimeoutMs,
      {
        completed: () => completedEvent,
        errorEvent: () => lastErrorEvent,
        runtimeError: () => runtimeError,
        stderr: getStderr,
      },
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

    const completed = this.readCompleted();
    const rawErr = this.readRuntimeError();
    const finalError =
      rawErr === null
        ? null
        : new SidecarError(rawErr.message, rawErr.code, {
            stderr: this.readStderr(),
            ...(rawErr.errorCode !== undefined ? { errorCode: rawErr.errorCode } : {}),
            ...(rawErr.serverVersion !== undefined ? { serverVersion: rawErr.serverVersion } : {}),
            ...(rawErr.expectedVersion !== undefined
              ? { expectedVersion: rawErr.expectedVersion }
              : {}),
          });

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

async function waitWithTimeout(promise: Promise<unknown>, timeoutMs: number): Promise<boolean> {
  if (timeoutMs <= 0) {
    return false;
  }

  let timer: ReturnType<typeof setTimeout> | undefined;
  const completed = await Promise.race([
    promise.then(() => true),
    new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), timeoutMs);
    }),
  ]);
  if (timer !== undefined) {
    clearTimeout(timer);
  }

  return completed;
}

async function joinStdio(proc: ChildProcess, stdioClosePromise: Promise<void>): Promise<void> {
  const closed = await waitWithTimeout(stdioClosePromise, DEFAULT_STDIO_JOIN_TIMEOUT_MS);
  if (!closed) {
    proc.stdout?.destroy();
    proc.stderr?.destroy();
  }
}

async function terminateAndWait(
  proc: ChildProcess,
  exitPromise: Promise<number | null>,
  stdioClosePromise: Promise<void>,
  gracefulMs: number,
): Promise<void> {
  if (proc.exitCode !== null || proc.signalCode !== null) {
    await exitPromise;
    await joinStdio(proc, stdioClosePromise);
    return;
  }

  if (await waitWithTimeout(exitPromise, gracefulMs)) {
    await joinStdio(proc, stdioClosePromise);
    return;
  }

  try {
    proc.kill("SIGTERM");
  } catch {
    // Already exited.
  }

  if (await waitWithTimeout(exitPromise, DEFAULT_TERMINATE_GRACE_MS)) {
    await joinStdio(proc, stdioClosePromise);
    return;
  }

  try {
    proc.kill("SIGKILL");
  } catch {
    // Already exited.
  }

  await exitPromise;
  await joinStdio(proc, stdioClosePromise);
}
