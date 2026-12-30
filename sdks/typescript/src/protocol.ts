import { ControlRpcError, ParseError, SidecarError } from "./errors.ts";
import {
  MAX_WORKER_ID,
  parseCheckpointLabel,
  parseChoiceDomain,
  parseHostPort,
  parseStepIndex,
  parseWorkerId,
} from "./types.ts";
import type { CheckpointLabel, ChoiceDomain, HostPort, StepIndex, WorkerId } from "./types.ts";

export const PROTOCOL_VERSION = 1;
export const CLI_SCHEMA_VERSION = 1;
export const SDK_VERSION = "0.1.0-dev";

const CANONICAL_DECIMAL_KEY = /^(0|[1-9][0-9]*)$/;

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
  | { readonly op: "parked"; readonly worker: WorkerId }
  | { readonly op: "unparked"; readonly worker: WorkerId }
  | { readonly op: "done"; readonly worker: WorkerId }
  | { readonly op: "choose"; readonly worker: WorkerId; readonly domain_len: ChoiceDomain }
  | { readonly op: "status" }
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

export interface ErrorResponse {
  readonly status: "error";
  readonly message: string;
}

export type RpcResponse =
  | OkResponse
  | HelloResponse
  | ChoiceResponse
  | StatusResponse
  | ErrorResponse;

export interface ReadyEvent {
  readonly event: "ready";
  readonly protocolVersion: number;
  readonly pgsimVersion: string;
  readonly proxyListen: string;
  readonly rpcListen: string;
  readonly proxyEndpoint: HostPort;
  readonly rpcEndpoint: HostPort;
}

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonObject | JsonArray;
export interface JsonObject {
  readonly [key: string]: JsonValue;
}
export type JsonArray = readonly JsonValue[];

export interface CompletedEvent {
  readonly event: "completed";
  readonly trace: JsonObject;
  readonly observedSites: readonly JsonObject[];
  readonly faultsFired: readonly JsonObject[];
  readonly deadlocks: readonly (readonly WorkerId[])[];
  readonly choices: readonly JsonObject[];
  readonly coverageFeatures: number;
  readonly durationMs: number;
}

export interface ErrorDetail {
  readonly code: string;
  readonly message: string;
}

export interface ErrorEvent {
  readonly event: "error";
  readonly error: ErrorDetail;
}

export type SidecarEvent = ReadyEvent | CompletedEvent | ErrorEvent;

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isU32Integer(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= MAX_WORKER_ID;
}

function isNonNegativeSafeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function isWorkerState(value: unknown): value is WorkerState {
  return typeof value === "string" && WORKER_STATES.has(value);
}

function hasOnlyKeys(obj: Record<string, unknown>, allowed: ReadonlySet<string>): string | null {
  for (const key of Object.keys(obj)) {
    if (!allowed.has(key)) {
      return key;
    }
  }

  return null;
}

const OK_RESPONSE_KEYS = new Set(["status"]);
const HELLO_RESPONSE_KEYS = new Set(["status", "protocol_version", "pgsim_version", "capabilities"]);
const CHOICE_RESPONSE_KEYS = new Set(["status", "value"]);
const STATUS_RESPONSE_KEYS = new Set(["status", "workers", "step"]);
const ERROR_RESPONSE_KEYS = new Set(["status", "message"]);

const HELLO_REQUEST_KEYS = new Set(["op", "protocol_version", "sdk", "sdk_version"]);
const WORKER_REQUEST_KEYS = new Set(["op", "worker"]);
const CHECKPOINT_REQUEST_KEYS = new Set(["op", "worker", "label"]);
const CHOOSE_REQUEST_KEYS = new Set(["op", "worker", "domain_len"]);
const SIMPLE_REQUEST_KEYS = new Set(["op"]);

const READY_EVENT_KEYS = new Set([
  "schema_version",
  "event",
  "protocol_version",
  "pgsim_version",
  "proxy_listen",
  "rpc_listen",
]);
const COMPLETED_EVENT_KEYS = new Set([
  "schema_version",
  "event",
  "trace",
  "observed_sites",
  "faults_fired",
  "deadlocks",
  "choices",
  "coverage_features",
  "duration_ms",
]);
const ERROR_EVENT_KEYS = new Set(["schema_version", "event", "error"]);
const ERROR_DETAIL_KEYS = new Set(["code", "message"]);

function assertNoUnknownEventKey(
  obj: Record<string, unknown>,
  allowed: ReadonlySet<string>,
  variant: string,
): void {
  const extra = hasOnlyKeys(obj, allowed);
  if (extra !== null) {
    throw new SidecarError(
      `malformed ${variant} event (unexpected field '${extra}')`,
      "PROTOCOL_ERROR",
    );
  }
}

function freezeJsonValue(value: unknown): JsonValue {
  if (
    value === null ||
    typeof value === "string" ||
    typeof value === "number" ||
    typeof value === "boolean"
  ) {
    return value;
  }
  if (Array.isArray(value)) {
    const out: JsonValue[] = value.map((item) => freezeJsonValue(item));
    return Object.freeze(out);
  }
  if (isPlainObject(value)) {
    const out: Record<string, JsonValue> = {};
    for (const [k, v] of Object.entries(value)) {
      out[k] = freezeJsonValue(v);
    }
    return Object.freeze(out);
  }
  throw new SidecarError(
    `malformed completed event (unsupported JSON value type '${typeof value}')`,
    "PROTOCOL_ERROR",
  );
}

function freezeJsonObject(value: unknown, field: string): JsonObject {
  if (!isPlainObject(value)) {
    throw new SidecarError(
      `malformed completed event (${field} must be an object)`,
      "PROTOCOL_ERROR",
    );
  }
  const out: Record<string, JsonValue> = {};
  for (const [k, v] of Object.entries(value)) {
    out[k] = freezeJsonValue(v);
  }
  return Object.freeze(out);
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
    case "shutdown": {
      assertNoUnknownRequestKey(raw, SIMPLE_REQUEST_KEYS, op);
      return { op };
    }
    default:
      throw new ParseError(`unknown control RPC op '${op}'`, "op");
  }
}

/**
 * Validate and encode a {@link RpcRequest} as a single newline-delimited JSON line.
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
    case "choose": {
      payload = {
        op: "choose",
        worker: parseWorkerId(req.worker),
        domain_len: parseChoiceDomain(req.domain_len),
      };
      break;
    }
    case "status":
    case "shutdown": {
      payload = { op: req.op };
      break;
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
        throw new ControlRpcError(`invalid step counter in status response: ${msg}`, "INVALID_RESPONSE");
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
          throw new ControlRpcError(`worker id key out of range: '${key}' (${msg})`, "INVALID_RESPONSE");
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

function parseRecordArray(
  value: unknown,
  field: string,
): readonly JsonObject[] {
  if (!Array.isArray(value)) {
    throw new SidecarError(
      `malformed completed event (${field} must be an array)`,
      "PROTOCOL_ERROR",
    );
  }

  const out: JsonObject[] = [];
  for (let i = 0; i < value.length; i += 1) {
    out.push(freezeJsonObject(value[i], `${field}[${i}]`));
  }

  return Object.freeze(out);
}

function parseDeadlocks(value: unknown): readonly (readonly WorkerId[])[] {
  if (!Array.isArray(value)) {
    throw new SidecarError(
      "malformed completed event (deadlocks must be an array)",
      "PROTOCOL_ERROR",
    );
  }

  const cycles: (readonly WorkerId[])[] = [];
  for (let i = 0; i < value.length; i += 1) {
    const cycle = value[i];
    if (!Array.isArray(cycle) || cycle.length === 0) {
      throw new SidecarError(
        `malformed completed event (deadlocks[${i}] must be a non-empty array)`,
        "PROTOCOL_ERROR",
      );
    }

    const parsedCycle: WorkerId[] = [];
    for (let j = 0; j < cycle.length; j += 1) {
      const entry = cycle[j];
      if (typeof entry !== "number") {
        throw new SidecarError(
          `malformed completed event (deadlocks[${i}][${j}] must be a worker id integer)`,
          "PROTOCOL_ERROR",
        );
      }
      try {
        parsedCycle.push(parseWorkerId(entry));
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new SidecarError(
          `malformed completed event (deadlocks[${i}][${j}]): ${msg}`,
          "PROTOCOL_ERROR",
        );
      }
    }
    cycles.push(Object.freeze(parsedCycle));
  }

  return Object.freeze(cycles);
}

function parseReadyEventObject(obj: Record<string, unknown>, rawLine: string): ReadyEvent {
  assertNoUnknownEventKey(obj, READY_EVENT_KEYS, "ready");
  if (!isU32Integer(obj.protocol_version)) {
    throw new SidecarError(
      `malformed ready event (missing protocol_version): ${rawLine}`,
      "PROTOCOL_ERROR",
    );
  }
  if (obj.protocol_version !== PROTOCOL_VERSION) {
    throw new SidecarError(
      `pgsim proxy protocol_version mismatch: server=${obj.protocol_version}, expected=${PROTOCOL_VERSION}`,
      "PROTOCOL_MISMATCH",
      { serverVersion: obj.protocol_version, expectedVersion: PROTOCOL_VERSION },
    );
  }
  if (typeof obj.pgsim_version !== "string") {
    throw new SidecarError(
      `malformed ready event (missing pgsim_version): ${rawLine}`,
      "PROTOCOL_ERROR",
    );
  }
  if (typeof obj.proxy_listen !== "string" || typeof obj.rpc_listen !== "string") {
    throw new SidecarError(
      `malformed ready event from pgsim proxy: ${rawLine}`,
      "PROTOCOL_ERROR",
    );
  }

  let proxyEndpoint: HostPort;
  let rpcEndpoint: HostPort;
  try {
    proxyEndpoint = parseHostPort(obj.proxy_listen);
    rpcEndpoint = parseHostPort(obj.rpc_listen);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    throw new SidecarError(`malformed ready event endpoint: ${msg}`, "PROTOCOL_ERROR");
  }

  return {
    event: "ready",
    protocolVersion: obj.protocol_version,
    pgsimVersion: obj.pgsim_version,
    proxyListen: obj.proxy_listen,
    rpcListen: obj.rpc_listen,
    proxyEndpoint,
    rpcEndpoint,
  };
}

function parseCompletedEventObject(obj: Record<string, unknown>): CompletedEvent {
  assertNoUnknownEventKey(obj, COMPLETED_EVENT_KEYS, "completed");
  const trace = freezeJsonObject(obj.trace, "trace");
  const observedSites = parseRecordArray(obj.observed_sites, "observed_sites");
  const faultsFired = parseRecordArray(obj.faults_fired, "faults_fired");
  const deadlocks = parseDeadlocks(obj.deadlocks);
  const choices = parseRecordArray(obj.choices, "choices");

  if (!isNonNegativeSafeInteger(obj.coverage_features)) {
    throw new SidecarError(
      "malformed completed event (coverage_features must be a non-negative safe integer)",
      "PROTOCOL_ERROR",
    );
  }
  if (!isNonNegativeSafeInteger(obj.duration_ms)) {
    throw new SidecarError(
      "malformed completed event (duration_ms must be a non-negative safe integer)",
      "PROTOCOL_ERROR",
    );
  }

  return Object.freeze({
    event: "completed" as const,
    trace,
    observedSites,
    faultsFired,
    deadlocks,
    choices,
    coverageFeatures: obj.coverage_features === 0 ? 0 : obj.coverage_features,
    durationMs: obj.duration_ms === 0 ? 0 : obj.duration_ms,
  });
}

function parseErrorEventObject(obj: Record<string, unknown>): ErrorEvent {
  assertNoUnknownEventKey(obj, ERROR_EVENT_KEYS, "error");
  if (!isPlainObject(obj.error)) {
    throw new SidecarError(
      "malformed error event (error must be an object)",
      "PROTOCOL_ERROR",
    );
  }
  const extra = hasOnlyKeys(obj.error, ERROR_DETAIL_KEYS);
  if (extra !== null) {
    throw new SidecarError(
      `malformed error event (unexpected field '${extra}' in error detail)`,
      "PROTOCOL_ERROR",
    );
  }
  if (typeof obj.error.code !== "string" || obj.error.code.length === 0) {
    throw new SidecarError(
      "malformed error event (error.code must be a non-empty string)",
      "PROTOCOL_ERROR",
    );
  }
  if (typeof obj.error.message !== "string") {
    throw new SidecarError(
      "malformed error event (error.message must be a string)",
      "PROTOCOL_ERROR",
    );
  }

  return {
    event: "error",
    error: {
      code: obj.error.code,
      message: obj.error.message,
    },
  };
}

/**
 * Parse and strictly validate a single NDJSON event line emitted by `pgsim proxy`
 * or `pgsim replay` according to `spec/schemas/cli-output.v1.schema.json`.
 *
 * Returns `null` for blank lines or unrecognized future event names once envelope
 * validity (`schema_version === 1` and non-empty string `event`) is verified.
 */
export function parseSidecarEvent(rawJsonLine: string): SidecarEvent | null {
  const trimmed = rawJsonLine.trim();
  if (trimmed.length === 0) {
    return null;
  }

  let decoded: unknown;
  try {
    decoded = JSON.parse(trimmed);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    throw new SidecarError(
      `invalid JSON from pgsim proxy stdout: ${msg}: ${trimmed}`,
      "PROTOCOL_ERROR",
    );
  }

  if (!isPlainObject(decoded)) {
    throw new SidecarError(
      `malformed event JSON from pgsim proxy stdout (expected object): ${trimmed}`,
      "PROTOCOL_ERROR",
    );
  }

  const eventName = decoded.event;
  if (typeof eventName !== "string" || eventName.length === 0) {
    throw new SidecarError(
      `malformed event JSON from pgsim proxy stdout (missing string 'event' field): ${trimmed}`,
      "PROTOCOL_ERROR",
    );
  }

  if (!isNonNegativeSafeInteger(decoded.schema_version)) {
    throw new SidecarError(
      `malformed event JSON from pgsim proxy stdout (missing integer 'schema_version' field): ${trimmed}`,
      "PROTOCOL_ERROR",
    );
  }
  if (decoded.schema_version !== CLI_SCHEMA_VERSION) {
    throw new SidecarError(
      `pgsim proxy schema_version mismatch: server=${decoded.schema_version}, expected=${CLI_SCHEMA_VERSION}`,
      "PROTOCOL_MISMATCH",
      { serverVersion: decoded.schema_version, expectedVersion: CLI_SCHEMA_VERSION },
    );
  }

  switch (eventName) {
    case "ready":
      return parseReadyEventObject(decoded, trimmed);
    case "completed":
      return parseCompletedEventObject(decoded);
    case "error":
      return parseErrorEventObject(decoded);
    default:
      return null;
  }
}
