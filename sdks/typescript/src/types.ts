import { ParseError } from "./errors.ts";
import { parseHostPort, parsePostgresEndpoint } from "./url.ts";
import type { HostPort, PostgresEndpoint } from "./url.ts";

export {
  DEFAULT_POSTGRES_PORT,
  MAX_TCP_PORT,
  formatHostPort,
  formatPostgresEndpoint,
  parseHostPort,
  parsePostgresEndpoint,
  rewritePostgresEndpoint,
} from "./url.ts";
export type { HostPort, PostgresEndpoint } from "./url.ts";

export const APP_NAME_PREFIX = "pgsim:";
export const MAX_CHECKPOINT_LABEL_BYTES = 128;
export const MAX_WORKER_ID = 0xffff_ffff;

const ASCII_WHITESPACE_EDGE = /^[ \t\r\n\f\v]+|[ \t\r\n\f\v]+$/g;
const DECIMAL_DIGITS = /^(0|[1-9][0-9]*)$/;
const utf8Encoder = new TextEncoder();

declare const workerIdBrand: unique symbol;
export type WorkerId = number & { readonly [workerIdBrand]: true };

declare const choiceDomainBrand: unique symbol;
export type ChoiceDomain = number & { readonly [choiceDomainBrand]: true };

declare const checkpointLabelBrand: unique symbol;
export type CheckpointLabel = string & { readonly [checkpointLabelBrand]: true };

declare const stepIndexBrand: unique symbol;
export type StepIndex = number & { readonly [stepIndexBrand]: true };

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
    if (!DECIMAL_DIGITS.test(raw)) {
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

/**
 * Parse and validate a non-empty checkpoint label of at most 128 UTF-8 bytes
 * with no ASCII control characters (`0x00..=0x1f` or `0x7f`).
 */
export function parseCheckpointLabel(raw: string): CheckpointLabel {
  if (typeof raw !== "string") {
    throw new ParseError(`checkpoint label must be a string, got ${typeof raw}`, "label");
  }
  if (raw.length === 0) {
    throw new ParseError("checkpoint label must not be empty", "label");
  }

  const encoded = utf8Encoder.encode(raw);
  if (encoded.byteLength > MAX_CHECKPOINT_LABEL_BYTES) {
    throw new ParseError(
      `checkpoint label exceeds ${MAX_CHECKPOINT_LABEL_BYTES} UTF-8 bytes (${encoded.byteLength})`,
      "label",
    );
  }
  for (const byte of encoded) {
    if (byte <= 0x1f || byte === 0x7f) {
      throw new ParseError("checkpoint label must not contain ASCII control characters", "label");
    }
  }

  return raw as CheckpointLabel;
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
    if (!DECIMAL_DIGITS.test(token)) {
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
  if (typeof raw !== "string" || !DECIMAL_DIGITS.test(raw)) {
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
