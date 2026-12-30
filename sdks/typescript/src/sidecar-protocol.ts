import { SidecarError } from "./errors.ts";
import {
  freezeJsonObject,
  hasOnlyKeys,
  isNonNegativeSafeInteger,
  isPlainObject,
  isU32Integer,
} from "./json.ts";
import type { JsonObject } from "./json.ts";
import { PROTOCOL_VERSION } from "./rpc-protocol.ts";
import { parseHostPort, parseWorkerId } from "./types.ts";
import type { HostPort, WorkerId } from "./types.ts";

export const CLI_SCHEMA_VERSION = 1;

export interface ReadyEvent {
  readonly event: "ready";
  readonly protocolVersion: number;
  readonly pgsimVersion: string;
  readonly proxyListen: string;
  readonly rpcListen: string;
  readonly proxyEndpoint: HostPort;
  readonly rpcEndpoint: HostPort;
}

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

function completedProtocolError(message: string): SidecarError {
  return new SidecarError(`malformed completed event (${message})`, "PROTOCOL_ERROR");
}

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

function parseRecordArray(value: unknown, field: string): readonly JsonObject[] {
  if (!Array.isArray(value)) {
    throw completedProtocolError(`${field} must be an array`);
  }

  const out: JsonObject[] = [];
  for (let i = 0; i < value.length; i += 1) {
    out.push(freezeJsonObject(value[i], `${field}[${i}]`, completedProtocolError));
  }

  return Object.freeze(out);
}

function parseDeadlocks(value: unknown): readonly (readonly WorkerId[])[] {
  if (!Array.isArray(value)) {
    throw completedProtocolError("deadlocks must be an array");
  }

  const cycles: (readonly WorkerId[])[] = [];
  for (let i = 0; i < value.length; i += 1) {
    const cycle = value[i];
    if (!Array.isArray(cycle) || cycle.length === 0) {
      throw completedProtocolError(`deadlocks[${i}] must be a non-empty array`);
    }

    const parsedCycle: WorkerId[] = [];
    for (let j = 0; j < cycle.length; j += 1) {
      const entry = cycle[j];
      if (typeof entry !== "number") {
        throw completedProtocolError(`deadlocks[${i}][${j}] must be a worker id integer`);
      }
      try {
        parsedCycle.push(parseWorkerId(entry));
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        throw completedProtocolError(`deadlocks[${i}][${j}]: ${msg}`);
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
  const trace = freezeJsonObject(obj.trace, "trace", completedProtocolError);
  const observedSites = parseRecordArray(obj.observed_sites, "observed_sites");
  const faultsFired = parseRecordArray(obj.faults_fired, "faults_fired");
  const deadlocks = parseDeadlocks(obj.deadlocks);
  const choices = parseRecordArray(obj.choices, "choices");

  if (!isNonNegativeSafeInteger(obj.coverage_features)) {
    throw completedProtocolError("coverage_features must be a non-negative safe integer");
  }
  if (!isNonNegativeSafeInteger(obj.duration_ms)) {
    throw completedProtocolError("duration_ms must be a non-negative safe integer");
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
