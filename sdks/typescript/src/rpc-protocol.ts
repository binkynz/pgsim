import { ControlRpcError, ParseError } from "./errors.ts";
import {
  CANONICAL_DECIMAL_KEY,
  extractTopLevelJsonValueToken,
  hasOnlyKeys,
  isNonNegativeSafeInteger,
  isPlainObject,
  isU32Integer,
} from "./json.ts";
import {
  MAX_SIM_TIMESTAMP_MICROS,
  MAX_WORKER_ID,
  MIN_SIM_TIMESTAMP_MICROS,
  parseCheckpointLabel,
  parseChoiceDomain,
  parseClockDelta,
  parseEffectLabel,
  parseExternalFault,
  parseSimTimestamp,
  parseStepIndex,
  parseWorkerId,
} from "./types.ts";
import type {
  CheckpointLabel,
  ChoiceDomain,
  EffectLabel,
  ExternalFault,
  StepIndex,
  WorkerId,
} from "./types.ts";

export const PROTOCOL_VERSION = 1;

const WORKER_STATES = new Set<string>([
  "runnable",
  "in_flight",
  "blocked",
  "parked",
  "terminating",
  "done",
]);

export type WorkerState =
  | "runnable"
  | "in_flight"
  | "blocked"
  | "parked"
  | "terminating"
  | "done";

export type RpcRequest =
  | {
      readonly op: "hello";
      readonly protocol_version: number;
      readonly sdk?: string | null;
      readonly sdk_version?: string | null;
    }
  | { readonly op: "register"; readonly worker: WorkerId }
  | { readonly op: "checkpoint"; readonly worker: WorkerId; readonly label: CheckpointLabel }
  | { readonly op: "external_step"; readonly worker: WorkerId; readonly label: EffectLabel }
  | { readonly op: "parked"; readonly worker: WorkerId }
  | { readonly op: "unparked"; readonly worker: WorkerId }
  | { readonly op: "done"; readonly worker: WorkerId }
  | { readonly op: "choose"; readonly worker: WorkerId; readonly domain_len: ChoiceDomain }
  | { readonly op: "status" }
  | { readonly op: "clock_now" }
  | {
      readonly op: "advance_clock";
      readonly worker?: WorkerId | null;
      readonly delta_us: number | bigint;
    }
  | { readonly op: "shutdown" };

export interface OkResponse {
  readonly status: "ok";
}

export interface HelloResponse {
  readonly status: "hello";
  readonly protocolVersion: number;
  readonly pgsimVersion: string;
  readonly capabilities: readonly string[];
}

export interface ChoiceResponse {
  readonly status: "choice";
  readonly value: number;
}

export interface StatusResponse {
  readonly status: "status";
  readonly workers: ReadonlyMap<WorkerId, WorkerState>;
  readonly step: StepIndex;
}

export interface ClockResponse {
  readonly status: "clock";
  readonly nowUs: bigint;
}

export interface ExternalStepResponse {
  readonly status: "external_step";
  readonly fault?: ExternalFault;
}

export interface ErrorResponse {
  readonly status: "error";
  readonly message: string;
}

export type RpcResponse =
  | OkResponse
  | HelloResponse
  | ChoiceResponse
  | StatusResponse
  | ClockResponse
  | ExternalStepResponse
  | ErrorResponse;

const OK_RESPONSE_KEYS = new Set(["status"]);
const HELLO_RESPONSE_KEYS = new Set(["status", "protocol_version", "pgsim_version", "capabilities"]);
const CHOICE_RESPONSE_KEYS = new Set(["status", "value"]);
const STATUS_RESPONSE_KEYS = new Set(["status", "workers", "step"]);
const CLOCK_RESPONSE_KEYS = new Set(["status", "now_us"]);
const EXTERNAL_STEP_RESPONSE_KEYS = new Set(["status", "fault"]);
const ERROR_RESPONSE_KEYS = new Set(["status", "message"]);

const HELLO_REQUEST_KEYS = new Set(["op", "protocol_version", "sdk", "sdk_version"]);
const WORKER_REQUEST_KEYS = new Set(["op", "worker"]);
const CHECKPOINT_REQUEST_KEYS = new Set(["op", "worker", "label"]);
const EXTERNAL_STEP_REQUEST_KEYS = new Set(["op", "worker", "label"]);
const CHOOSE_REQUEST_KEYS = new Set(["op", "worker", "domain_len"]);
const ADVANCE_CLOCK_REQUEST_KEYS = new Set(["op", "worker", "delta_us"]);
const SIMPLE_REQUEST_KEYS = new Set(["op"]);

function isWorkerState(value: unknown): value is WorkerState {
  return typeof value === "string" && WORKER_STATES.has(value);
}

function assertNoUnknownResponseKey(
  obj: Record<string, unknown>,
  allowed: ReadonlySet<string>,
  variant: string,
): void {
  const extra = hasOnlyKeys(obj, allowed);
  if (extra !== null) {
    throw new ControlRpcError(
      `unexpected field '${extra}' in '${variant}' control RPC response`,
      "INVALID_RESPONSE",
    );
  }
}

function assertNoUnknownRequestKey(
  obj: Record<string, unknown>,
  allowed: ReadonlySet<string>,
  op: string,
): void {
  const extra = hasOnlyKeys(obj, allowed);
  if (extra !== null) {
    throw new ParseError(`unexpected field '${extra}' in '${op}' control RPC request`, extra);
  }
}

/**
 * Parse and validate an unknown JSON value into a typed {@link RpcRequest}.
 */
export function parseRpcRequest(raw: unknown): RpcRequest {
  if (!isPlainObject(raw)) {
    throw new ParseError("control RPC request must be a JSON object", "request");
  }

  const op = raw.op;
  if (typeof op !== "string") {
    throw new ParseError("control RPC request must have a string 'op' field", "op");
  }

  switch (op) {
    case "hello": {
      assertNoUnknownRequestKey(raw, HELLO_REQUEST_KEYS, op);
      if (!isU32Integer(raw.protocol_version)) {
        throw new ParseError(
          `protocol_version must be an integer in 0..=${MAX_WORKER_ID}`,
          "protocol_version",
        );
      }
      const sdk = raw.sdk;
      if (sdk !== undefined && sdk !== null && typeof sdk !== "string") {
        throw new ParseError("hello sdk must be a string or null", "sdk");
      }
      const sdkVersion = raw.sdk_version;
      if (sdkVersion !== undefined && sdkVersion !== null && typeof sdkVersion !== "string") {
        throw new ParseError("hello sdk_version must be a string or null", "sdk_version");
      }
      const req: {
        op: "hello";
        protocol_version: number;
        sdk?: string | null;
        sdk_version?: string | null;
      } = { op: "hello", protocol_version: raw.protocol_version };
      if (sdk !== undefined) {
        req.sdk = sdk;
      }
      if (sdkVersion !== undefined) {
        req.sdk_version = sdkVersion;
      }
      return req;
    }
    case "register":
    case "parked":
    case "unparked":
    case "done": {
      assertNoUnknownRequestKey(raw, WORKER_REQUEST_KEYS, op);
      if (typeof raw.worker !== "number") {
        throw new ParseError(`'${op}' worker must be a u32 integer`, "worker");
      }
      return { op, worker: parseWorkerId(raw.worker) };
    }
    case "checkpoint": {
      assertNoUnknownRequestKey(raw, CHECKPOINT_REQUEST_KEYS, op);
      if (typeof raw.worker !== "number") {
        throw new ParseError("'checkpoint' worker must be a u32 integer", "worker");
      }
      if (typeof raw.label !== "string") {
        throw new ParseError("'checkpoint' label must be a string", "label");
      }
      return {
        op: "checkpoint",
        worker: parseWorkerId(raw.worker),
        label: parseCheckpointLabel(raw.label),
      };
    }
    case "external_step": {
      assertNoUnknownRequestKey(raw, EXTERNAL_STEP_REQUEST_KEYS, op);
      if (typeof raw.worker !== "number") {
        throw new ParseError("'external_step' worker must be a u32 integer", "worker");
      }
      if (typeof raw.label !== "string") {
        throw new ParseError("'external_step' label must be a string", "label");
      }
      return {
        op: "external_step",
        worker: parseWorkerId(raw.worker),
        label: parseEffectLabel(raw.label),
      };
    }
    case "choose": {
      assertNoUnknownRequestKey(raw, CHOOSE_REQUEST_KEYS, op);
      if (typeof raw.worker !== "number") {
        throw new ParseError("'choose' worker must be a u32 integer", "worker");
      }
      if (typeof raw.domain_len !== "number") {
        throw new ParseError("'choose' domain_len must be an integer >= 1", "domain_len");
      }
      return {
        op: "choose",
        worker: parseWorkerId(raw.worker),
        domain_len: parseChoiceDomain(raw.domain_len),
      };
    }
    case "status":
    case "clock_now":
    case "shutdown": {
      assertNoUnknownRequestKey(raw, SIMPLE_REQUEST_KEYS, op);
      return { op };
    }
    case "advance_clock": {
      assertNoUnknownRequestKey(raw, ADVANCE_CLOCK_REQUEST_KEYS, op);
      const worker = raw.worker;
      if (worker !== undefined && worker !== null && typeof worker !== "number") {
        throw new ParseError("'advance_clock' worker must be a u32 integer or null", "worker");
      }
      const deltaUs = parseClockDelta(raw.delta_us, "delta_us");
      const req: {
        op: "advance_clock";
        worker?: WorkerId | null;
        delta_us: bigint;
      } = { op: "advance_clock", delta_us: deltaUs };
      if (worker !== undefined) {
        req.worker = worker === null ? null : parseWorkerId(worker);
      }
      return req;
    }
    default:
      throw new ParseError(`unknown control RPC op '${op}'`, "op");
  }
}

/**
 * Validate and encode an {@link RpcRequest} as a single newline-delimited JSON line.
 *
 * Runtime validation is intentionally preserved at this serialization boundary so
 * untyped JavaScript callers cannot emit malformed wire frames or extra properties.
 */
export function encodeRpcRequestLine(req: RpcRequest): string {
  let payload: Record<string, unknown>;
  switch (req.op) {
    case "hello": {
      if (!isU32Integer(req.protocol_version)) {
        throw new ParseError(
          `protocol_version must be an integer in 0..=${MAX_WORKER_ID}`,
          "protocol_version",
        );
      }
      if (req.sdk !== undefined && req.sdk !== null && typeof req.sdk !== "string") {
        throw new ParseError("hello sdk must be a string or null", "sdk");
      }
      if (
        req.sdk_version !== undefined &&
        req.sdk_version !== null &&
        typeof req.sdk_version !== "string"
      ) {
        throw new ParseError("hello sdk_version must be a string or null", "sdk_version");
      }
      payload = { op: "hello", protocol_version: req.protocol_version };
      if (req.sdk !== undefined) {
        payload.sdk = req.sdk;
      }
      if (req.sdk_version !== undefined) {
        payload.sdk_version = req.sdk_version;
      }
      break;
    }
    case "register":
    case "parked":
    case "unparked":
    case "done": {
      payload = { op: req.op, worker: parseWorkerId(req.worker) };
      break;
    }
    case "checkpoint": {
      payload = {
        op: "checkpoint",
        worker: parseWorkerId(req.worker),
        label: parseCheckpointLabel(req.label),
      };
      break;
    }
    case "external_step": {
      payload = {
        op: "external_step",
        worker: parseWorkerId(req.worker),
        label: parseEffectLabel(req.label),
      };
      break;
    }
    case "choose": {
      payload = {
        op: "choose",
        worker: parseWorkerId(req.worker),
        domain_len: parseChoiceDomain(req.domain_len),
      };
      break;
    }
    case "status":
    case "clock_now":
    case "shutdown": {
      payload = { op: req.op };
      break;
    }
    case "advance_clock": {
      const deltaUs = parseClockDelta(req.delta_us, "delta_us");
      const parts: string[] = ['"op":"advance_clock"'];
      if (req.worker !== undefined && req.worker !== null) {
        parts.push(`"worker":${parseWorkerId(req.worker)}`);
      }
      parts.push(`"delta_us":${deltaUs.toString(10)}`);
      return `{${parts.join(",")}}\n`;
    }
    default: {
      const unknownOp = (req as { readonly op?: unknown }).op;
      throw new ParseError(`unknown control RPC op '${String(unknownOp)}'`, "op");
    }
  }

  return `${JSON.stringify(payload)}\n`;
}

/**
 * Parse and strictly validate a single NDJSON Control RPC response line.
 *
 * Throws {@link ControlRpcError} with code `"INVALID_RESPONSE"` on malformed JSON
 * or schema violations. Valid `{ status: "error", message }` envelopes are returned
 * as {@link ErrorResponse} values.
 */
export function parseRpcResponse(rawJsonLine: string): RpcResponse {
  let decoded: unknown;
  try {
    decoded = JSON.parse(rawJsonLine);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    throw new ControlRpcError(
      `invalid control RPC JSON response: ${message}`,
      "INVALID_RESPONSE",
    );
  }

  if (!isPlainObject(decoded)) {
    throw new ControlRpcError(
      "control RPC response must be a JSON object",
      "INVALID_RESPONSE",
    );
  }

  const status = decoded.status;
  if (typeof status !== "string") {
    throw new ControlRpcError(
      "control RPC response must have a string 'status' field",
      "INVALID_RESPONSE",
    );
  }

  switch (status) {
    case "ok": {
      assertNoUnknownResponseKey(decoded, OK_RESPONSE_KEYS, "ok");
      return { status: "ok" };
    }
    case "hello": {
      assertNoUnknownResponseKey(decoded, HELLO_RESPONSE_KEYS, "hello");
      if (!isU32Integer(decoded.protocol_version)) {
        throw new ControlRpcError(
          "invalid protocol_version in hello response",
          "INVALID_RESPONSE",
        );
      }
      if (typeof decoded.pgsim_version !== "string") {
        throw new ControlRpcError(
          "invalid pgsim_version in hello response",
          "INVALID_RESPONSE",
        );
      }
      if (
        !Array.isArray(decoded.capabilities) ||
        !decoded.capabilities.every((item): item is string => typeof item === "string")
      ) {
        throw new ControlRpcError(
          "invalid capabilities in hello response",
          "INVALID_RESPONSE",
        );
      }
      return {
        status: "hello",
        protocolVersion: decoded.protocol_version,
        pgsimVersion: decoded.pgsim_version,
        capabilities: [...decoded.capabilities],
      };
    }
    case "choice": {
      assertNoUnknownResponseKey(decoded, CHOICE_RESPONSE_KEYS, "choice");
      if (!isNonNegativeSafeInteger(decoded.value)) {
        throw new ControlRpcError(
          "invalid choice value in choice response",
          "INVALID_RESPONSE",
        );
      }
      return { status: "choice", value: decoded.value === 0 ? 0 : decoded.value };
    }
    case "status": {
      assertNoUnknownResponseKey(decoded, STATUS_RESPONSE_KEYS, "status");
      if (!isPlainObject(decoded.workers)) {
        throw new ControlRpcError(
          "invalid workers map in status response",
          "INVALID_RESPONSE",
        );
      }

      let step: StepIndex;
      try {
        step = parseStepIndex(decoded.step);
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new ControlRpcError(
          `invalid step counter in status response: ${msg}`,
          "INVALID_RESPONSE",
        );
      }

      const workers = new Map<WorkerId, WorkerState>();
      for (const key of Object.keys(decoded.workers)) {
        if (!CANONICAL_DECIMAL_KEY.test(key)) {
          throw new ControlRpcError(`invalid worker id key '${key}'`, "INVALID_RESPONSE");
        }
        let wid: WorkerId;
        try {
          wid = parseWorkerId(key);
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          throw new ControlRpcError(
            `worker id key out of range: '${key}' (${msg})`,
            "INVALID_RESPONSE",
          );
        }
        const state = decoded.workers[key];
        if (!isWorkerState(state)) {
          throw new ControlRpcError(
            `invalid worker state '${String(state)}' for worker '${key}'`,
            "INVALID_RESPONSE",
          );
        }
        workers.set(wid, state);
      }

      return { status: "status", workers, step };
    }
    case "clock": {
      assertNoUnknownResponseKey(decoded, CLOCK_RESPONSE_KEYS, "clock");
      if (typeof decoded.now_us !== "number") {
        throw new ControlRpcError(
          "invalid now_us in clock response: expected integer",
          "INVALID_RESPONSE",
        );
      }
      const rawNowUs = extractTopLevelJsonValueToken(rawJsonLine, "now_us");
      if (rawNowUs === null || !CANONICAL_DECIMAL_KEY.test(rawNowUs)) {
        throw new ControlRpcError(
          `invalid now_us in clock response: expected canonical non-negative integer in ${MIN_SIM_TIMESTAMP_MICROS}..=${MAX_SIM_TIMESTAMP_MICROS}`,
          "INVALID_RESPONSE",
        );
      }
      let nowUs: bigint;
      try {
        nowUs = parseSimTimestamp(BigInt(rawNowUs), "now_us");
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new ControlRpcError(
          `invalid now_us in clock response: ${msg}`,
          "INVALID_RESPONSE",
        );
      }
      return { status: "clock", nowUs };
    }
    case "external_step": {
      assertNoUnknownResponseKey(decoded, EXTERNAL_STEP_RESPONSE_KEYS, "external_step");
      if (decoded.fault === undefined || decoded.fault === null) {
        return { status: "external_step" };
      }
      let fault: ExternalFault;
      try {
        fault = parseExternalFault(decoded.fault, "fault");
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new ControlRpcError(
          `invalid fault in external_step response: ${msg}`,
          "INVALID_RESPONSE",
        );
      }
      return { status: "external_step", fault };
    }
    case "error": {
      assertNoUnknownResponseKey(decoded, ERROR_RESPONSE_KEYS, "error");
      if (typeof decoded.message !== "string") {
        throw new ControlRpcError(
          "invalid message in error response",
          "INVALID_RESPONSE",
        );
      }
      return { status: "error", message: decoded.message };
    }
    default:
      throw new ControlRpcError(
        `unknown control RPC response status '${status}'`,
        "INVALID_RESPONSE",
      );
  }
}
