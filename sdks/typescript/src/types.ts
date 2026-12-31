import { ParseError } from "./errors.ts";
import { CANONICAL_DECIMAL_KEY } from "./json.ts";
import { parseHostPort, parsePostgresEndpoint } from "./url.ts";
import type { HostPort, PostgresEndpoint } from "./url.ts";

export {
  DEFAULT_POSTGRES_PORT,
  MAX_TCP_PORT,
  formatHostPort,
  formatListenAddress,
  formatPostgresEndpoint,
  parseHostPort,
  parseListenAddress,
  parsePostgresEndpoint,
  rewritePostgresEndpoint,
} from "./url.ts";
export type { HostPort, HostPortInput, ListenAddress, PostgresEndpoint } from "./url.ts";

export const APP_NAME_PREFIX = "pgsim:";
export const MAX_CHECKPOINT_LABEL_BYTES = 128;
/**
 * Maximum UTF-8 byte length permitted for an {@link EffectLabel}.
 */
export const MAX_EFFECT_LABEL_BYTES = MAX_CHECKPOINT_LABEL_BYTES;
export const MAX_WORKER_ID = 0xffff_ffff;
/**
 * Minimum representable virtual UTC timestamp (`1970-01-01T00:00:00.000000Z`).
 */
export const MIN_SIM_TIMESTAMP_MICROS = 0n;
/**
 * Maximum representable virtual UTC timestamp (`9999-12-31T23:59:59.999999Z`).
 *
 * Stored as a `bigint` because `253_402_300_799_999_999` exceeds `Number.MAX_SAFE_INTEGER`.
 */
export const MAX_SIM_TIMESTAMP_MICROS = 253_402_300_799_999_999n;
/**
 * Session `search_path` override routing `NOW()` and `clock_timestamp()` to `pgsim_clock`.
 *
 * SQL-standard `CURRENT_TIMESTAMP` binds directly to `pg_catalog.now()` in PostgreSQL's
 * grammar and is unaffected.
 */
export const VIRTUAL_CLOCK_SEARCH_PATH_SQL =
  'SET search_path = pgsim_clock, "$user", public, pg_catalog;';

const ASCII_WHITESPACE_EDGE = /^[ \t\r\n\f\v]+|[ \t\r\n\f\v]+$/g;
const ASCII_DIGITS = /^[0-9]+$/;
const SQL_FINGERPRINT_HEX = /^[0-9a-f]{16}$/;
const ASCII_HEX = /^[0-9a-fA-F]+$/;
const MAX_U64 = 0xffff_ffff_ffff_ffffn;
const utf8Encoder = new TextEncoder();

declare const workerIdBrand: unique symbol;
export type WorkerId = number & { readonly [workerIdBrand]: true };

declare const choiceDomainBrand: unique symbol;
export type ChoiceDomain = number & { readonly [choiceDomainBrand]: true };

declare const checkpointLabelBrand: unique symbol;
export type CheckpointLabel = string & { readonly [checkpointLabelBrand]: true };

declare const effectLabelBrand: unique symbol;
/**
 * Validated non-empty external effect label of at most {@link MAX_EFFECT_LABEL_BYTES} UTF-8 bytes
 * with no ASCII control characters (`0x00..=0x1f` or `0x7f`).
 */
export type EffectLabel = string & { readonly [effectLabelBrand]: true };

declare const externalFaultSpecBrand: unique symbol;
/**
 * Validated `--external-fault` specification in `<worker>:<occurrence>:<fault>` or
 * `<worker>:<label>:<occurrence>:<fault>` format.
 */
export type ExternalFaultSpec = string & { readonly [externalFaultSpecBrand]: true };

declare const stepIndexBrand: unique symbol;
export type StepIndex = number & { readonly [stepIndexBrand]: true };

declare const sqlFingerprintBrand: unique symbol;
/**
 * Validated 16-character lowercase hexadecimal SQL statement fingerprint.
 */
export type SqlFingerprint = string & { readonly [sqlFingerprintBrand]: true };

declare const nonEmptyCommandBrand: unique symbol;
/**
 * Validated non-empty CLI command argv tuple whose entries are all non-empty strings.
 */
export type NonEmptyCommand = readonly [string, ...string[]] & {
  readonly [nonEmptyCommandBrand]: true;
};

export type FaultKind =
  | "ambiguous_commit"
  | "serialization_failure"
  | "deadlock_detected"
  | "lock_not_available"
  | "statement_timeout"
  | "read_only_transaction"
  | "disconnect";

/**
 * Fault classes injectable at cross-service external side-effect boundaries.
 */
export type ExternalFault = "timeout" | "unavailable" | "ambiguous_outcome";

export type SiteKind = "executable_query" | "commit_boundary" | "autocommit_dml";

export type IsolationLevel =
  | "read_uncommitted"
  | "read_committed"
  | "repeatable_read"
  | "serializable";

export type SamplingStrategy = "uniform" | "prefix";
export type ExploreDivergence = "fail_fast" | "skip_and_continue";
export type FaultPolicy = "strict" | "permissive";
export type AttributionMode = "explicit" | "dynamic_session" | "auto_assign";
/**
 * Upstream TLS mode for proxy-to-PostgreSQL and control connections.
 */
export type UpstreamTlsMode = "disabled" | "require" | "verify_ca" | "verify_full";
export type ReplayDivergence = "strict" | "fallback";
export type VerifyTraceStatus = "passed" | "failed" | "diverged" | "error";

const FAULT_KINDS: ReadonlySet<string> = new Set<FaultKind>([
  "ambiguous_commit",
  "serialization_failure",
  "deadlock_detected",
  "lock_not_available",
  "statement_timeout",
  "read_only_transaction",
  "disconnect",
]);

const EXTERNAL_FAULTS: ReadonlySet<string> = new Set<ExternalFault>([
  "timeout",
  "unavailable",
  "ambiguous_outcome",
]);

const SITE_KINDS: ReadonlySet<string> = new Set<SiteKind>([
  "executable_query",
  "commit_boundary",
  "autocommit_dml",
]);

const ISOLATION_LEVELS: ReadonlySet<string> = new Set<IsolationLevel>([
  "read_uncommitted",
  "read_committed",
  "repeatable_read",
  "serializable",
]);

const SAMPLING_STRATEGIES: ReadonlySet<string> = new Set<SamplingStrategy>([
  "uniform",
  "prefix",
]);

const EXPLORE_DIVERGENCES: ReadonlySet<string> = new Set<ExploreDivergence>([
  "fail_fast",
  "skip_and_continue",
]);

const FAULT_POLICIES: ReadonlySet<string> = new Set<FaultPolicy>(["strict", "permissive"]);
const ATTRIBUTION_MODES: ReadonlySet<string> = new Set<AttributionMode>([
  "explicit",
  "dynamic_session",
  "auto_assign",
]);
const UPSTREAM_TLS_MODES: ReadonlySet<string> = new Set<UpstreamTlsMode>([
  "disabled",
  "require",
  "verify_ca",
  "verify_full",
]);
const REPLAY_DIVERGENCES: ReadonlySet<string> = new Set<ReplayDivergence>(["strict", "fallback"]);
const VERIFY_TRACE_STATUSES: ReadonlySet<string> = new Set<VerifyTraceStatus>([
  "passed",
  "failed",
  "diverged",
  "error",
]);

export type ActiveWorkers =
  | { readonly kind: "all" }
  | { readonly kind: "subset"; readonly ids: ReadonlySet<WorkerId> };

export interface HarnessEnv {
  readonly rpcAddr: HostPort;
  readonly proxyAddr: HostPort;
  readonly upstreamUrl: PostgresEndpoint;
  readonly proxyUrl: PostgresEndpoint;
  readonly runIndex: number;
  readonly phase: string;
  readonly activeWorkers: ActiveWorkers;
}

/**
 * Parse and validate an unsigned 32-bit worker identifier.
 *
 * Accepts exact integers in `0..=4294967295` or canonical ASCII decimal strings
 * with no surrounding whitespace, signs, or trailing characters.
 */
export function parseWorkerId(raw: number | string): WorkerId {
  let value: number;

  if (typeof raw === "number") {
    if (!Number.isSafeInteger(raw) || raw < 0 || raw > MAX_WORKER_ID) {
      throw new ParseError(
        `workerId must be an integer in 0..=${MAX_WORKER_ID}, got ${String(raw)}`,
        "workerId",
      );
    }
    value = raw === 0 ? 0 : raw;
  } else if (typeof raw === "string") {
    if (!CANONICAL_DECIMAL_KEY.test(raw)) {
      throw new ParseError(`invalid workerId '${raw}'`, "workerId");
    }
    const parsed = Number.parseInt(raw, 10);
    if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > MAX_WORKER_ID) {
      throw new ParseError(`workerId out of range (${raw})`, "workerId");
    }
    value = parsed;
  } else {
    throw new ParseError(
      `workerId must be a number or decimal string, got ${typeof raw}`,
      "workerId",
    );
  }

  return value as WorkerId;
}

/**
 * Parse and validate a CLI `--worker` identifier (`<u32>` or `w<u32>`).
 *
 * Rejects leading zeros, signs, whitespace, and values outside `0..=4294967295`.
 */
export function parseWorkerIdCli(raw: WorkerId | number | string, field = "worker"): WorkerId {
  if (typeof raw === "number") {
    return parseWorkerId(raw);
  }
  if (typeof raw !== "string") {
    throw new ParseError(
      `${field} must be a number or decimal string, got ${typeof raw}`,
      field,
    );
  }

  const digits = raw.startsWith("w") ? raw.slice(1) : raw;
  if (!CANONICAL_DECIMAL_KEY.test(digits)) {
    throw new ParseError(`invalid ${field} '${raw}': expected non-negative integer or 'w<id>'`, field);
  }

  const parsed = Number.parseInt(digits, 10);
  if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > MAX_WORKER_ID) {
    throw new ParseError(`${field} out of range (${raw})`, field);
  }

  return parsed as WorkerId;
}

/**
 * Return the PostgreSQL `application_name` tag for a worker identifier.
 */
export function workerApplicationName(id: WorkerId): string {
  return `${APP_NAME_PREFIX}${id}`;
}

/**
 * Parse and validate a non-empty choice domain length (`>= 1` safe integer).
 */
export function parseChoiceDomain(raw: number): ChoiceDomain {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 1) {
    throw new ParseError(`domain must be a safe integer >= 1, got ${String(raw)}`, "domain");
  }

  return raw as ChoiceDomain;
}

/**
 * Validate a half-open integer range `[start, stop)` and return its offset and choice domain.
 */
export function choiceRange(
  start: number,
  stop: number,
): { readonly offset: number; readonly domain: ChoiceDomain } {
  if (typeof start !== "number" || !Number.isSafeInteger(start)) {
    throw new ParseError(`choiceRange start must be a safe integer, got ${String(start)}`, "start");
  }
  if (typeof stop !== "number" || !Number.isSafeInteger(stop)) {
    throw new ParseError(`choiceRange stop must be a safe integer, got ${String(stop)}`, "stop");
  }
  if (stop <= start) {
    throw new ParseError(`choiceRange requires stop > start, got [${start}, ${stop})`, "stop");
  }

  const span = stop - start;
  if (!Number.isSafeInteger(span) || span < 1) {
    throw new ParseError(
      `choiceRange span exceeds safe integer range for [${start}, ${stop})`,
      "stop",
    );
  }

  return { offset: start === 0 ? 0 : start, domain: span as ChoiceDomain };
}

function validateLabel(raw: string, kind: string): string {
  if (typeof raw !== "string") {
    throw new ParseError(`${kind} must be a string, got ${typeof raw}`, "label");
  }
  if (raw.length === 0) {
    throw new ParseError(`${kind} must not be empty`, "label");
  }

  const encoded = utf8Encoder.encode(raw);
  if (encoded.byteLength > MAX_CHECKPOINT_LABEL_BYTES) {
    throw new ParseError(
      `${kind} exceeds ${MAX_CHECKPOINT_LABEL_BYTES} UTF-8 bytes (${encoded.byteLength})`,
      "label",
    );
  }
  for (const byte of encoded) {
    if (byte <= 0x1f || byte === 0x7f) {
      throw new ParseError(`${kind} must not contain ASCII control characters`, "label");
    }
  }

  return raw;
}

/**
 * Parse and validate a non-empty checkpoint label of at most 128 UTF-8 bytes
 * with no ASCII control characters (`0x00..=0x1f` or `0x7f`).
 */
export function parseCheckpointLabel(raw: string): CheckpointLabel {
  return validateLabel(raw, "checkpoint label") as CheckpointLabel;
}

/**
 * Parse and validate a non-empty external effect label of at most 128 UTF-8 bytes
 * with no ASCII control characters (`0x00..=0x1f` or `0x7f`).
 */
export function parseEffectLabel(raw: string): EffectLabel {
  return validateLabel(raw, "effect label") as EffectLabel;
}

/**
 * Parse and validate a non-negative safe integer step index.
 */
export function parseStepIndex(raw: unknown): StepIndex {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0) {
    throw new ParseError(`step must be a non-negative safe integer, got ${String(raw)}`, "step");
  }

  return (raw === 0 ? 0 : raw) as StepIndex;
}

/**
 * Parse and validate a virtual UTC timestamp in microseconds since the Unix epoch.
 *
 * Accepts a safe integer `number` or a `bigint`, returning a `bigint` in
 * `MIN_SIM_TIMESTAMP_MICROS..=MAX_SIM_TIMESTAMP_MICROS` (`0n..=253_402_300_799_999_999n`).
 * Rejects unsafe `number` values (outside `Number.MIN_SAFE_INTEGER..=Number.MAX_SAFE_INTEGER`)
 * rather than silently losing microsecond precision.
 */
export function parseSimTimestamp(raw: unknown, field = "now_us"): bigint {
  let value: bigint;
  if (typeof raw === "bigint") {
    value = raw;
  } else if (typeof raw === "number") {
    if (!Number.isSafeInteger(raw)) {
      throw new ParseError(
        `${field} must be a safe integer or bigint (got ${String(raw)})`,
        field,
      );
    }
    value = BigInt(raw === 0 ? 0 : raw);
  } else {
    throw new ParseError(
      `${field} must be a safe integer or bigint, got ${typeof raw}`,
      field,
    );
  }

  if (value < MIN_SIM_TIMESTAMP_MICROS || value > MAX_SIM_TIMESTAMP_MICROS) {
    throw new ParseError(
      `${field} out of range: expected ${MIN_SIM_TIMESTAMP_MICROS}..=${MAX_SIM_TIMESTAMP_MICROS}, got ${value}`,
      field,
    );
  }

  return value;
}

/**
 * Parse and validate a non-negative virtual clock delta in microseconds (`u64`).
 *
 * Accepts a non-negative safe integer `number` or a `bigint`, returning a `bigint` in
 * `0n..=u64::MAX`. Rejects unsafe `number` values rather than silently losing microsecond
 * precision.
 */
export function parseClockDelta(raw: unknown, field = "delta_us"): bigint {
  let value: bigint;
  if (typeof raw === "bigint") {
    value = raw;
  } else if (typeof raw === "number") {
    if (!Number.isSafeInteger(raw) || raw < 0) {
      throw new ParseError(
        `${field} must be a non-negative safe integer or bigint (got ${String(raw)})`,
        field,
      );
    }
    value = BigInt(raw === 0 ? 0 : raw);
  } else {
    throw new ParseError(
      `${field} must be a non-negative safe integer or bigint, got ${typeof raw}`,
      field,
    );
  }

  if (value < 0n || value > MAX_U64) {
    throw new ParseError(`${field} out of range: expected 0..=${MAX_U64}, got ${value}`, field);
  }

  return value;
}

/**
 * Parse and validate a 16-character lowercase hexadecimal SQL fingerprint.
 */
export function parseSqlFingerprint(raw: unknown, field = "sql_fingerprint"): SqlFingerprint {
  if (typeof raw !== "string" || !SQL_FINGERPRINT_HEX.test(raw)) {
    throw new ParseError(
      `${field} must be a 16-char lowercase hex string, got ${String(raw)}`,
      field,
    );
  }

  return raw as SqlFingerprint;
}

/**
 * Parse a CLI `--fingerprint` filter accepting an optional `0x`/`0X` prefix and
 * one or more ASCII hex digits fitting in `u64`, normalized to 16 lowercase hex chars.
 */
export function parseSqlFingerprintCli(
  raw: unknown,
  field = "sql_fingerprint",
): SqlFingerprint {
  if (typeof raw !== "string") {
    throw new ParseError(`${field} must be a hexadecimal string, got ${String(raw)}`, field);
  }

  const trimmed = raw.startsWith("0x") || raw.startsWith("0X") ? raw.slice(2) : raw;
  if (trimmed.length === 0 || !ASCII_HEX.test(trimmed)) {
    throw new ParseError(
      `invalid ${field} '${raw}': expected hexadecimal u64 fingerprint`,
      field,
    );
  }

  const numeric = BigInt(`0x${trimmed}`);
  if (numeric > MAX_U64) {
    throw new ParseError(
      `invalid ${field} '${raw}': hexadecimal fingerprint overflows u64`,
      field,
    );
  }

  return numeric.toString(16).padStart(16, "0") as SqlFingerprint;
}

/**
 * Validate a proxy `--fault` specification in `<worker:site:kind>` format.
 */
export function parseFaultSpec(raw: unknown, field = "faults"): string {
  if (typeof raw !== "string") {
    throw new ParseError(`${field} entries must be strings, got ${typeof raw}`, field);
  }

  const parts = raw.split(":");
  if (parts.length !== 3) {
    throw new ParseError(
      `invalid fault spec '${raw}': expected <worker:site:kind>`,
      field,
    );
  }

  const [workerPart, sitePart, kindPart] = parts as [string, string, string];
  parseWorkerIdCli(workerPart, field);
  if (!CANONICAL_DECIMAL_KEY.test(sitePart)) {
    throw new ParseError(
      `invalid fault spec '${raw}': site index must be a canonical unsigned integer`,
      field,
    );
  }
  const siteIndex = Number.parseInt(sitePart, 10);
  if (!Number.isSafeInteger(siteIndex) || siteIndex < 0) {
    throw new ParseError(`invalid fault spec '${raw}': invalid site index '${sitePart}'`, field);
  }
  parseFaultKind(kindPart, field);

  return raw;
}

/**
 * Validate an `extraArgs` array of strings, rejecting bare `"--"` separators.
 */
export function parseExtraArgs(raw: unknown, field = "extraArgs"): readonly string[] {
  if (!Array.isArray(raw) || !raw.every((a) => typeof a === "string")) {
    throw new ParseError(`${field} must be an array of strings`, field);
  }
  if (raw.some((a) => a === "--")) {
    throw new ParseError(`${field} must not contain '--'`, field);
  }

  return raw;
}

/**
 * Parse and validate a snake_case {@link FaultKind}.
 */
export function parseFaultKind(raw: unknown, field = "faultKind"): FaultKind {
  if (typeof raw !== "string" || !FAULT_KINDS.has(raw)) {
    throw new ParseError(`invalid ${field} '${String(raw)}'`, field);
  }

  return raw as FaultKind;
}

/**
 * Parse and validate a snake_case {@link ExternalFault}.
 */
export function parseExternalFault(raw: unknown, field = "fault"): ExternalFault {
  if (typeof raw !== "string" || !EXTERNAL_FAULTS.has(raw)) {
    throw new ParseError(
      `invalid ${field} '${String(raw)}': expected 'timeout', 'unavailable', or 'ambiguous_outcome'`,
      field,
    );
  }

  return raw as ExternalFault;
}

function parseU32Digits(
  raw: string,
  context: string,
  fieldName: string,
  field: string,
): number {
  if (!ASCII_DIGITS.test(raw)) {
    throw new ParseError(
      `invalid external fault spec '${context}': ${fieldName} must be an unsigned integer`,
      field,
    );
  }

  const parsed = Number.parseInt(raw, 10);
  if (!Number.isSafeInteger(parsed) || parsed > MAX_WORKER_ID) {
    throw new ParseError(
      `invalid external fault spec '${context}': ${fieldName} overflows u32`,
      field,
    );
  }

  return parsed;
}

/**
 * Parse and validate a single `--external-fault` specification matching
 * `<worker>:<occurrence>:<fault>` or `<worker>:<label>:<occurrence>:<fault>`.
 *
 * Colons inside `<label>` are preserved losslessly by splitting off `<worker>` at the
 * first `:`, `<fault>` at the last `:`, and `<occurrence>` at the last `:` of the remainder.
 */
export function parseExternalFaultSpec(
  raw: unknown,
  field = "externalFaults",
): ExternalFaultSpec {
  if (typeof raw !== "string") {
    throw new ParseError(`${field} entries must be strings`, field);
  }

  const workerSep = raw.indexOf(":");
  if (workerSep === -1) {
    throw new ParseError(
      `invalid external fault spec '${raw}': expected <worker>:<occurrence>:<fault> or <worker>:<label>:<occurrence>:<fault>`,
      field,
    );
  }

  const workerRaw = raw.slice(0, workerSep);
  const rest = raw.slice(workerSep + 1);
  const faultSep = rest.lastIndexOf(":");
  if (faultSep === -1) {
    throw new ParseError(
      `invalid external fault spec '${raw}': expected <worker>:<occurrence>:<fault> or <worker>:<label>:<occurrence>:<fault>`,
      field,
    );
  }

  const beforeFault = rest.slice(0, faultSep);
  const faultRaw = rest.slice(faultSep + 1);
  const labelSep = beforeFault.lastIndexOf(":");
  let occurrenceRaw: string;
  if (labelSep !== -1) {
    const labelRaw = beforeFault.slice(0, labelSep);
    occurrenceRaw = beforeFault.slice(labelSep + 1);
    try {
      parseEffectLabel(labelRaw);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new ParseError(`invalid external fault spec '${raw}': ${msg}`, field);
    }
  } else {
    occurrenceRaw = beforeFault;
  }

  const workerDigits = workerRaw.startsWith("w") ? workerRaw.slice(1) : workerRaw;
  parseU32Digits(workerDigits, raw, "worker id", field);
  parseU32Digits(occurrenceRaw, raw, "occurrence index", field);
  parseExternalFault(faultRaw, field);

  return raw as ExternalFaultSpec;
}

/**
 * Parse and validate an `externalFaults` array of `--external-fault` specifications,
 * rejecting non-arrays, non-string entries, and malformed specs.
 */
export function parseExternalFaultSpecs(
  raw: unknown,
  field = "externalFaults",
): readonly ExternalFaultSpec[] {
  if (!Array.isArray(raw)) {
    throw new ParseError(`${field} must be an array of strings`, field);
  }

  return raw.map((entry) => parseExternalFaultSpec(entry, field));
}

/**
 * Parse and validate a snake_case {@link SiteKind}.
 */
export function parseSiteKind(raw: unknown, field = "siteKind"): SiteKind {
  if (typeof raw !== "string" || !SITE_KINDS.has(raw)) {
    throw new ParseError(`invalid ${field} '${String(raw)}'`, field);
  }

  return raw as SiteKind;
}

/**
 * Parse and validate a snake_case {@link IsolationLevel}.
 */
export function parseIsolationLevel(raw: unknown, field = "isolation"): IsolationLevel {
  if (typeof raw !== "string" || !ISOLATION_LEVELS.has(raw)) {
    throw new ParseError(`invalid ${field} '${String(raw)}'`, field);
  }

  return raw as IsolationLevel;
}

/**
 * Parse and validate a sweep {@link SamplingStrategy}.
 */
export function parseSamplingStrategy(raw: unknown, field = "sampling"): SamplingStrategy {
  if (typeof raw !== "string" || !SAMPLING_STRATEGIES.has(raw)) {
    throw new ParseError(
      `invalid ${field} '${String(raw)}': expected 'uniform' or 'prefix'`,
      field,
    );
  }

  return raw as SamplingStrategy;
}

/**
 * Parse and validate an explore {@link ExploreDivergence} mode.
 */
export function parseExploreDivergence(raw: unknown, field = "divergence"): ExploreDivergence {
  if (typeof raw !== "string" || !EXPLORE_DIVERGENCES.has(raw)) {
    throw new ParseError(
      `invalid ${field} '${String(raw)}': expected 'fail_fast' or 'skip_and_continue'`,
      field,
    );
  }

  return raw as ExploreDivergence;
}

/**
 * Parse and validate a {@link FaultPolicy}.
 */
export function parseFaultPolicy(raw: unknown, field = "faultPolicy"): FaultPolicy {
  if (typeof raw !== "string" || !FAULT_POLICIES.has(raw)) {
    throw new ParseError(
      `invalid ${field} '${String(raw)}': expected 'strict' or 'permissive'`,
      field,
    );
  }

  return raw as FaultPolicy;
}

/**
 * Parse and validate a connection-to-worker {@link AttributionMode}.
 */
export function parseAttributionMode(raw: unknown, field = "attribution"): AttributionMode {
  if (typeof raw !== "string" || !ATTRIBUTION_MODES.has(raw)) {
    throw new ParseError(
      `invalid ${field} '${String(raw)}': expected 'explicit', 'dynamic_session', or 'auto_assign'`,
      field,
    );
  }

  return raw as AttributionMode;
}

/**
 * Parse and validate an {@link UpstreamTlsMode}.
 */
export function parseUpstreamTlsMode(raw: unknown, field = "upstreamTls"): UpstreamTlsMode {
  if (typeof raw !== "string" || !UPSTREAM_TLS_MODES.has(raw)) {
    throw new ParseError(
      `invalid ${field} '${String(raw)}': expected 'disabled', 'require', 'verify_ca', or 'verify_full'`,
      field,
    );
  }

  return raw as UpstreamTlsMode;
}

/**
 * Raw upstream and client TLS flag inputs shared by sidecar and runner builders.
 */
export interface TlsConfigInput {
  readonly upstreamTls?: UpstreamTlsMode;
  readonly upstreamCaCert?: string;
  readonly clientTlsCert?: string;
  readonly clientTlsKey?: string;
}

/**
 * Validated upstream and client TLS flag values.
 */
export interface ParsedTlsConfig {
  readonly upstreamTls?: UpstreamTlsMode;
  readonly upstreamCaCert?: string;
  readonly clientTlsCert?: string;
  readonly clientTlsKey?: string;
}

function parseTlsFlagPath(raw: unknown, field: string): string {
  const path = parseNonEmptyPath(raw, field);
  if (path.startsWith("-")) {
    throw new ParseError(`${field} must not start with '-'`, field);
  }

  return path;
}

/**
 * Validate upstream and client TLS option combinations and path invariants.
 */
export function parseTlsConfig(input: TlsConfigInput): ParsedTlsConfig {
  const upstreamTls =
    input.upstreamTls !== undefined
      ? parseUpstreamTlsMode(input.upstreamTls, "upstreamTls")
      : undefined;
  const upstreamCaCert =
    input.upstreamCaCert !== undefined
      ? parseTlsFlagPath(input.upstreamCaCert, "upstreamCaCert")
      : undefined;
  const clientTlsCert =
    input.clientTlsCert !== undefined
      ? parseTlsFlagPath(input.clientTlsCert, "clientTlsCert")
      : undefined;
  const clientTlsKey =
    input.clientTlsKey !== undefined
      ? parseTlsFlagPath(input.clientTlsKey, "clientTlsKey")
      : undefined;

  if (upstreamCaCert !== undefined) {
    if (upstreamTls === undefined || upstreamTls === "disabled") {
      throw new ParseError(
        "upstreamCaCert cannot be set when upstreamTls is omitted or 'disabled'",
        "upstreamCaCert",
      );
    }
    if (upstreamTls === "require") {
      throw new ParseError(
        "upstreamCaCert cannot be set when upstreamTls is 'require'",
        "upstreamCaCert",
      );
    }
  }

  if (clientTlsCert !== undefined && clientTlsKey === undefined) {
    throw new ParseError("clientTlsCert requires clientTlsKey", "clientTlsKey");
  }
  if (clientTlsKey !== undefined && clientTlsCert === undefined) {
    throw new ParseError("clientTlsKey requires clientTlsCert", "clientTlsCert");
  }

  return {
    ...(upstreamTls !== undefined ? { upstreamTls } : {}),
    ...(upstreamCaCert !== undefined ? { upstreamCaCert } : {}),
    ...(clientTlsCert !== undefined ? { clientTlsCert } : {}),
    ...(clientTlsKey !== undefined ? { clientTlsKey } : {}),
  };
}

/**
 * Append validated TLS CLI flags from a {@link ParsedTlsConfig} to `args`.
 */
export function appendTlsArgs(args: string[], tls: ParsedTlsConfig): void {
  if (tls.upstreamTls !== undefined) {
    args.push("--upstream-tls", tls.upstreamTls);
  }
  if (tls.upstreamCaCert !== undefined) {
    args.push("--upstream-ca-cert", tls.upstreamCaCert);
  }
  if (tls.clientTlsCert !== undefined) {
    args.push("--client-tls-cert", tls.clientTlsCert);
  }
  if (tls.clientTlsKey !== undefined) {
    args.push("--client-tls-key", tls.clientTlsKey);
  }
}

/**
 * Parse and validate a {@link ReplayDivergence} mode.
 */
export function parseReplayDivergence(raw: unknown, field = "divergence"): ReplayDivergence {
  if (typeof raw !== "string" || !REPLAY_DIVERGENCES.has(raw)) {
    throw new ParseError(
      `invalid ${field} '${String(raw)}': expected 'strict' or 'fallback'`,
      field,
    );
  }

  return raw as ReplayDivergence;
}

/**
 * Parse and validate a per-trace {@link VerifyTraceStatus}.
 */
export function parseVerifyTraceStatus(raw: unknown, field = "status"): VerifyTraceStatus {
  if (typeof raw !== "string" || !VERIFY_TRACE_STATUSES.has(raw)) {
    throw new ParseError(`unexpected ${field} '${String(raw)}'`, field);
  }

  return raw as VerifyTraceStatus;
}

/**
 * Parse and validate a non-empty command argv array whose entries are all non-empty strings.
 *
 * Returns a frozen shallow copy so subsequent caller mutation cannot violate the guarantee.
 */
export function parseNonEmptyCommand(raw: readonly string[], field = "command"): NonEmptyCommand {
  if (!Array.isArray(raw) || raw.length === 0) {
    throw new ParseError(`${field} must be a non-empty array of strings`, field);
  }

  const copy: string[] = [];
  for (const part of raw) {
    if (typeof part !== "string" || part.length === 0) {
      throw new ParseError(`${field} entries must be non-empty strings`, field);
    }
    copy.push(part);
  }

  return Object.freeze(copy) as unknown as NonEmptyCommand;
}

/**
 * Validate a non-empty, non-whitespace-only file path string.
 */
export function parseNonEmptyPath(raw: unknown, field: string): string {
  if (typeof raw !== "string" || raw.trim().length === 0) {
    throw new ParseError(`${field} must be a non-empty string`, field);
  }

  return raw;
}

/**
 * Validate that a timeout in milliseconds is a finite positive number.
 */
export function validatePositiveTimeout(value: number, field: string): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    throw new ParseError(`${field} must be a finite number > 0, got ${String(value)}`, field);
  }

  return value;
}

/**
 * Parse `PGSIM_WORKERS` matching `spec/vectors/env-parse.json`.
 *
 * Returns `{ kind: "all" }` when unset, or `{ kind: "subset", ids }` containing
 * deduplicated unsigned 32-bit worker identifiers.
 */
export function parseActiveWorkers(raw: string | undefined): ActiveWorkers {
  if (raw === undefined) {
    return { kind: "all" };
  }
  if (typeof raw !== "string") {
    throw new ParseError(`PGSIM_WORKERS must be a string or undefined, got ${typeof raw}`, "PGSIM_WORKERS");
  }

  const trimmedWhole = raw.replace(ASCII_WHITESPACE_EDGE, "");
  if (trimmedWhole.length === 0) {
    throw new ParseError("PGSIM_WORKERS must not be empty or whitespace-only", "PGSIM_WORKERS");
  }

  const ids = new Set<WorkerId>();
  for (const part of raw.split(",")) {
    const token = part.replace(ASCII_WHITESPACE_EDGE, "");
    if (!CANONICAL_DECIMAL_KEY.test(token)) {
      throw new ParseError(`invalid worker id '${part}' in PGSIM_WORKERS='${raw}'`, "PGSIM_WORKERS");
    }
    ids.add(parseWorkerId(token));
  }

  return { kind: "subset", ids };
}

/**
 * Return whether `id` is active under the parsed {@link ActiveWorkers} filter.
 */
export function isWorkerActive(aw: ActiveWorkers, id: WorkerId): boolean {
  return aw.kind === "all" || aw.ids.has(id);
}

function requireEnv(env: Readonly<Record<string, string | undefined>>, key: string): string {
  const value = env[key];
  if (value === undefined || value.length === 0) {
    throw new ParseError(`missing required environment variable ${key}`, key);
  }

  return value;
}

function parseRunIndex(raw: string | undefined): number {
  if (raw === undefined) {
    return 0;
  }
  if (typeof raw !== "string" || !CANONICAL_DECIMAL_KEY.test(raw)) {
    throw new ParseError(`invalid PGSIM_RUN_INDEX='${String(raw)}'`, "PGSIM_RUN_INDEX");
  }

  const parsed = Number.parseInt(raw, 10);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new ParseError(`PGSIM_RUN_INDEX out of safe integer range: '${raw}'`, "PGSIM_RUN_INDEX");
  }

  return parsed;
}

/**
 * Parse and validate all `PGSIM_*` environment variables required by {@link Harness}.
 */
export function parseHarnessEnv(
  env: Readonly<Record<string, string | undefined>>,
): HarnessEnv {
  const rpcAddr = parseHostPort(requireEnv(env, "PGSIM_RPC_ADDR"));
  const proxyAddr = parseHostPort(requireEnv(env, "PGSIM_PROXY_ADDR"));
  const upstreamUrl = parsePostgresEndpoint(requireEnv(env, "PGSIM_UPSTREAM_URL"));
  const rawProxyUrl = env.PGSIM_PROXY_URL;
  const proxyUrl =
    rawProxyUrl !== undefined && rawProxyUrl.length > 0
      ? parsePostgresEndpoint(rawProxyUrl)
      : upstreamUrl;
  const runIndex = parseRunIndex(env.PGSIM_RUN_INDEX);
  const phase = env.PGSIM_PHASE ?? "";
  const activeWorkers = parseActiveWorkers(env.PGSIM_WORKERS);

  return {
    rpcAddr,
    proxyAddr,
    upstreamUrl,
    proxyUrl,
    runIndex,
    phase,
    activeWorkers,
  };
}
