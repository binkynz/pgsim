import net from "node:net";

import { ControlRpcError, ParseError } from "./errors.ts";
import { LineFrameDecoder } from "./framing.ts";
import {
  PROTOCOL_VERSION,
  SDK_VERSION,
  encodeRpcRequestLine,
  parseRpcResponse,
} from "./protocol.ts";
import type {
  HelloResponse,
  RpcRequest,
  RpcResponse,
  StatusResponse,
} from "./protocol.ts";
import {
  parseCheckpointLabel,
  parseChoiceDomain,
  parseClockDelta,
  parseEffectLabel,
  parseHostPort,
  parseWorkerId,
  validatePositiveTimeout,
} from "./types.ts";
import type {
  CheckpointLabel,
  ChoiceDomain,
  EffectLabel,
  ExternalFault,
  HostPort,
  HostPortInput,
  WorkerId,
} from "./types.ts";
import { normalizeHostPort } from "./url.ts";

export { PROTOCOL_VERSION, SDK_VERSION } from "./protocol.ts";
export {
  MAX_CHECKPOINT_LABEL_BYTES,
  MAX_EFFECT_LABEL_BYTES,
  MAX_SIM_TIMESTAMP_MICROS,
  MIN_SIM_TIMESTAMP_MICROS,
  VIRTUAL_CLOCK_SEARCH_PATH_SQL,
  parseCheckpointLabel,
  parseClockDelta,
  parseEffectLabel,
  parseExternalFault,
  parseSimTimestamp,
} from "./types.ts";
export type {
  ChoiceResponse,
  ClockResponse,
  ErrorResponse,
  ExternalStepResponse,
  HelloResponse,
  OkResponse,
  RpcRequest,
  RpcResponse,
  StatusResponse,
  WorkerState,
} from "./protocol.ts";

export const DEFAULT_RPC_TIMEOUT_MS = 30_000;
export const DEFAULT_MAX_LINE_BYTES = 16 * 1024 * 1024;

export interface HelloOptions {
  readonly sdk?: string | null;
  readonly sdkVersion?: string | null;
  readonly protocolVersion?: number;
}

export interface ControlRpcOptions {
  readonly timeoutMs?: number;
  readonly connectTimeoutMs?: number;
  readonly maxLineBytes?: number;
}

interface PendingRequest {
  readonly resolve: (line: string) => void;
  readonly reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout> | undefined;
}

type RpcState =
  | {
      readonly kind: "open";
      readonly socket: net.Socket;
      readonly decoder: LineFrameDecoder;
      readonly pending: PendingRequest[];
    }
  | { readonly kind: "closed" };

function validateMaxLineBytes(value: number): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1) {
    throw new ParseError(
      `maxLineBytes must be a safe integer >= 1, got ${String(value)}`,
      "maxLineBytes",
    );
  }

  return value;
}

/**
 * Sequential NDJSON Control RPC client backed by a TCP socket.
 */
export class ControlRpcClient {
  private state: RpcState;
  private readonly timeoutMs: number;
  private sendChain: Promise<void>;

  private constructor(socket: net.Socket, timeoutMs: number, maxLineBytes: number) {
    this.timeoutMs = timeoutMs;
    this.sendChain = Promise.resolve();
    this.state = {
      kind: "open",
      socket,
      decoder: new LineFrameDecoder(maxLineBytes),
      pending: [],
    };

    socket.setNoDelay(true);
    socket.on("data", (chunk: Buffer) => this.onData(chunk));
    socket.on("error", (err: Error) => {
      this.poison(new ControlRpcError(`control RPC transport error: ${err.message}`, "RPC_ERROR"));
    });
    socket.on("close", () => {
      this.poison(
        new ControlRpcError("unexpected EOF reading control RPC response", "CLIENT_CLOSED"),
      );
    });
  }

  static connect(
    host: string,
    port: number,
    options: ControlRpcOptions = {},
  ): Promise<ControlRpcClient> {
    let endpoint: HostPort;
    let timeoutMs: number;
    let connectTimeoutMs: number;
    let maxLineBytes: number;

    try {
      endpoint = normalizeHostPort({ host, port });
      timeoutMs = validatePositiveTimeout(
        options.timeoutMs ?? DEFAULT_RPC_TIMEOUT_MS,
        "timeoutMs",
      );
      connectTimeoutMs = validatePositiveTimeout(
        options.connectTimeoutMs ?? timeoutMs,
        "connectTimeoutMs",
      );
      maxLineBytes = validateMaxLineBytes(options.maxLineBytes ?? DEFAULT_MAX_LINE_BYTES);
    } catch (err) {
      return Promise.reject(err);
    }

    return new Promise((resolve, reject) => {
      const socket = net.createConnection({ host: endpoint.host, port: endpoint.port });
      const timer = setTimeout(() => {
        socket.destroy();
        reject(
          new ControlRpcError(
            `timed out connecting to control RPC at ${endpoint.host}:${endpoint.port}`,
            "TIMEOUT",
          ),
        );
      }, connectTimeoutMs);

      const onError = (err: Error): void => {
        clearTimeout(timer);
        socket.destroy();
        reject(new ControlRpcError(`control RPC connect failed: ${err.message}`, "RPC_ERROR"));
      };

      socket.once("error", onError);
      socket.once("connect", () => {
        clearTimeout(timer);
        socket.off("error", onError);
        resolve(new ControlRpcClient(socket, timeoutMs, maxLineBytes));
      });
    });
  }

  static fromEndpoint(
    endpoint: HostPort | HostPortInput,
    options: ControlRpcOptions = {},
  ): Promise<ControlRpcClient> {
    let normalized: HostPort;
    try {
      normalized = normalizeHostPort(endpoint);
    } catch (err) {
      return Promise.reject(err);
    }

    return ControlRpcClient.connect(normalized.host, normalized.port, options);
  }

  static fromAddr(addr: string, options: ControlRpcOptions = {}): Promise<ControlRpcClient> {
    let endpoint: HostPort;
    try {
      endpoint = parseHostPort(addr);
    } catch (err) {
      return Promise.reject(err);
    }

    return ControlRpcClient.fromEndpoint(endpoint, options);
  }

  private onData(chunk: Buffer): void {
    if (this.state.kind !== "open") {
      return;
    }

    let lines: string[];
    try {
      lines = this.state.decoder.push(chunk);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.poison(new ControlRpcError(`control RPC framing error: ${msg}`, "INVALID_RESPONSE"));
      return;
    }

    for (const line of lines) {
      if (this.state.kind !== "open") {
        return;
      }
      const waiter = this.state.pending.shift();
      if (waiter !== undefined) {
        if (waiter.timer !== undefined) {
          clearTimeout(waiter.timer);
        }
        waiter.resolve(line);
      }
    }
  }

  private poison(err: Error): void {
    if (this.state.kind === "closed") {
      return;
    }

    const { socket, pending } = this.state;
    this.state = { kind: "closed" };
    for (const waiter of pending) {
      if (waiter.timer !== undefined) {
        clearTimeout(waiter.timer);
      }
      waiter.reject(err);
    }
    socket.destroy();
  }

  close(): void {
    if (this.state.kind === "closed") {
      return;
    }

    const { socket, pending } = this.state;
    this.state = { kind: "closed" };
    socket.end();
    socket.destroy();
    const closedErr = new ControlRpcError("control RPC client is closed", "CLIENT_CLOSED");
    for (const waiter of pending) {
      if (waiter.timer !== undefined) {
        clearTimeout(waiter.timer);
      }
      waiter.reject(closedErr);
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.close();
  }

  send(request: RpcRequest, timeoutMs?: number): Promise<RpcResponse> {
    let encoded: string;
    let effectiveTimeoutMs: number;
    try {
      encoded = encodeRpcRequestLine(request);
      effectiveTimeoutMs = validatePositiveTimeout(timeoutMs ?? this.timeoutMs, "timeoutMs");
    } catch (err) {
      return Promise.reject(err);
    }

    const run = async (): Promise<RpcResponse> => {
      if (this.state.kind !== "open") {
        throw new ControlRpcError("control RPC client is closed", "CLIENT_CLOSED");
      }

      const { socket, pending } = this.state;

      const line = await new Promise<string>((resolve, reject) => {
        const waiter: PendingRequest = {
          resolve,
          reject,
          timer: undefined,
        };
        waiter.timer = setTimeout(() => {
          this.poison(
            new ControlRpcError("timed out waiting for control RPC response", "TIMEOUT"),
          );
        }, effectiveTimeoutMs);

        pending.push(waiter);
        socket.write(encoded, "utf8", (err) => {
          if (err !== null && err !== undefined) {
            this.poison(new ControlRpcError(`control RPC write error: ${err.message}`, "RPC_ERROR"));
          }
        });
      });

      let resp: RpcResponse;
      try {
        resp = parseRpcResponse(line);
      } catch (err) {
        const rpcErr =
          err instanceof ControlRpcError
            ? err
            : new ControlRpcError(
                err instanceof Error ? err.message : String(err),
                "INVALID_RESPONSE",
              );
        this.poison(rpcErr);
        throw rpcErr;
      }

      if (resp.status === "error") {
        throw new ControlRpcError(resp.message, "RPC_ERROR");
      }

      return resp;
    };

    const result = this.sendChain.then(run, run);
    this.sendChain = result.then(
      () => undefined,
      () => undefined,
    );
    return result;
  }

  private async expectOk(request: RpcRequest, timeoutMs?: number): Promise<void> {
    const resp = await this.send(request, timeoutMs);
    if (resp.status !== "ok") {
      throw new ControlRpcError(
        `expected 'ok' response for '${request.op}', got '${resp.status}'`,
        "UNEXPECTED_STATUS",
      );
    }
  }

  async hello(options: HelloOptions = {}): Promise<HelloResponse> {
    const expectedVersion = options.protocolVersion ?? PROTOCOL_VERSION;
    const resp = await this.send({
      op: "hello",
      protocol_version: expectedVersion,
      sdk: options.sdk === undefined ? "typescript" : options.sdk,
      sdk_version: options.sdkVersion === undefined ? SDK_VERSION : options.sdkVersion,
    });
    if (resp.status !== "hello") {
      throw new ControlRpcError(
        `expected 'hello' response, got '${resp.status}'`,
        "UNEXPECTED_STATUS",
      );
    }
    if (resp.protocolVersion !== expectedVersion) {
      throw new ControlRpcError(
        `control RPC protocol_version mismatch: server=${resp.protocolVersion}, expected=${expectedVersion}`,
        "PROTOCOL_MISMATCH",
        { serverVersion: resp.protocolVersion, expectedVersion },
      );
    }

    return resp;
  }

  register(workerId: WorkerId | number): Promise<void> {
    return this.expectOk({ op: "register", worker: parseWorkerId(workerId) });
  }

  checkpoint(workerId: WorkerId | number, label: CheckpointLabel | string): Promise<void> {
    return this.expectOk({
      op: "checkpoint",
      worker: parseWorkerId(workerId),
      label: parseCheckpointLabel(label),
    });
  }

  /**
   * Schedule a cross-service external side-effect step for `(workerId, label)`.
   *
   * Returns the injected {@link ExternalFault}, or `undefined` when execution may proceed.
   */
  async externalStep(
    workerId: WorkerId | number,
    label: EffectLabel | string,
  ): Promise<ExternalFault | undefined> {
    const resp = await this.send({
      op: "external_step",
      worker: parseWorkerId(workerId),
      label: parseEffectLabel(label),
    });
    if (resp.status !== "external_step") {
      throw new ControlRpcError(
        `expected 'external_step' response, got '${resp.status}'`,
        "UNEXPECTED_STATUS",
      );
    }

    return resp.fault;
  }

  parked(workerId: WorkerId | number): Promise<void> {
    return this.expectOk({ op: "parked", worker: parseWorkerId(workerId) });
  }

  unparked(workerId: WorkerId | number): Promise<void> {
    return this.expectOk({ op: "unparked", worker: parseWorkerId(workerId) });
  }

  done(workerId: WorkerId | number): Promise<void> {
    return this.expectOk({ op: "done", worker: parseWorkerId(workerId) });
  }

  async choose(workerId: WorkerId | number, domainLen: ChoiceDomain | number): Promise<number> {
    const wid = parseWorkerId(workerId);
    const domain = parseChoiceDomain(domainLen);
    const resp = await this.send({ op: "choose", worker: wid, domain_len: domain });
    if (resp.status !== "choice") {
      throw new ControlRpcError(
        `expected 'choice' response, got '${resp.status}'`,
        "UNEXPECTED_STATUS",
      );
    }
    if (resp.value >= domain) {
      throw new ControlRpcError(
        `choice value ${resp.value} out of bounds for domain_len=${domain}`,
        "INVALID_RESPONSE",
      );
    }

    return resp.value;
  }

  async status(): Promise<StatusResponse> {
    const resp = await this.send({ op: "status" });
    if (resp.status !== "status") {
      throw new ControlRpcError(
        `expected 'status' response, got '${resp.status}'`,
        "UNEXPECTED_STATUS",
      );
    }

    return resp;
  }

  /**
   * Query the current virtual clock timestamp in microseconds since the Unix epoch.
   *
   * Returns a `bigint` so timestamps up to `MAX_SIM_TIMESTAMP_MICROS` (year 9999)
   * never lose microsecond precision beyond `Number.MAX_SAFE_INTEGER`.
   */
  async clockNow(): Promise<bigint> {
    const resp = await this.send({ op: "clock_now" });
    if (resp.status !== "clock") {
      throw new ControlRpcError(
        `expected 'clock' response, got '${resp.status}'`,
        "UNEXPECTED_STATUS",
      );
    }

    return resp.nowUs;
  }

  /**
   * Advance the virtual clock by `deltaUs` microseconds and return the updated UTC timestamp.
   *
   * Accepts a non-negative safe integer `number` or a `bigint` in `0n..=u64::MAX`.
   * Returns a `bigint` to preserve exact microsecond precision across the full timestamp range.
   */
  async advanceClock(deltaUs: number | bigint, workerId?: WorkerId | number): Promise<bigint> {
    const delta = parseClockDelta(deltaUs, "deltaUs");
    const req: RpcRequest =
      workerId === undefined
        ? { op: "advance_clock", delta_us: delta }
        : { op: "advance_clock", worker: parseWorkerId(workerId), delta_us: delta };
    const resp = await this.send(req);
    if (resp.status !== "clock") {
      throw new ControlRpcError(
        `expected 'clock' response, got '${resp.status}'`,
        "UNEXPECTED_STATUS",
      );
    }

    return resp.nowUs;
  }

  shutdown(timeoutMs?: number): Promise<void> {
    return this.expectOk({ op: "shutdown" }, timeoutMs);
  }
}
