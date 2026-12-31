/**
 * Canonical non-negative integer JSON object key (`"0"`, `"1"`, `"42"`, ...),
 * rejecting leading zeros, signs, and whitespace.
 */
export const CANONICAL_DECIMAL_KEY = /^(0|[1-9][0-9]*)$/;

const MAX_U32 = 0xffff_ffff;
const MIN_I32 = -0x8000_0000;
const MAX_I32 = 0x7fff_ffff;

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonObject | JsonArray;
export interface JsonObject {
  readonly [key: string]: JsonValue;
}
export type JsonArray = readonly JsonValue[];

/**
 * Return whether `value` is a non-null, non-array object.
 */
export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Return whether `value` is an unsigned 32-bit safe integer (`0..=4294967295`).
 */
export function isU32Integer(value: unknown): value is number {
  return (
    typeof value === "number" &&
    Number.isSafeInteger(value) &&
    value >= 0 &&
    value <= MAX_U32
  );
}

/**
 * Return whether `value` is a signed 32-bit safe integer (`-2147483648..=2147483647`).
 */
export function isI32Integer(value: unknown): value is number {
  return (
    typeof value === "number" &&
    Number.isSafeInteger(value) &&
    value >= MIN_I32 &&
    value <= MAX_I32
  );
}

/**
 * Return whether `value` is a non-negative safe integer (`>= 0`).
 */
export function isNonNegativeSafeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

/**
 * Return whether `value` is a positive safe integer (`>= 1`).
 */
export function isPositiveSafeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 1;
}

/**
 * Return the first key in `obj` not present in `allowed`, or `null` when all keys are allowed.
 */
export function hasOnlyKeys(obj: Record<string, unknown>, allowed: ReadonlySet<string>): string | null {
  for (const key of Object.keys(obj)) {
    if (!allowed.has(key)) {
      return key;
    }
  }

  return null;
}

/**
 * Deeply clone and freeze a decoded JSON value.
 *
 * Calls `onError` with a descriptive message if an unsupported runtime value type is encountered.
 */
export function freezeJsonValue(value: unknown, onError: (message: string) => Error): JsonValue {
  if (
    value === null ||
    typeof value === "string" ||
    typeof value === "number" ||
    typeof value === "boolean"
  ) {
    return value;
  }
  if (Array.isArray(value)) {
    const out: JsonValue[] = value.map((item) => freezeJsonValue(item, onError));
    return Object.freeze(out);
  }
  if (isPlainObject(value)) {
    const out: Record<string, JsonValue> = {};
    for (const [k, v] of Object.entries(value)) {
      out[k] = freezeJsonValue(v, onError);
    }
    return Object.freeze(out);
  }

  throw onError(`unsupported JSON value type '${typeof value}'`);
}

/**
 * Validate that `value` is a plain object, then deeply clone and freeze it.
 *
 * Calls `onError` with a descriptive message if validation fails.
 */
export function freezeJsonObject(
  value: unknown,
  field: string,
  onError: (message: string) => Error,
): JsonObject {
  if (!isPlainObject(value)) {
    throw onError(`${field} must be an object`);
  }

  const out: Record<string, JsonValue> = {};
  for (const [k, v] of Object.entries(value)) {
    out[k] = freezeJsonValue(v, onError);
  }

  return Object.freeze(out);
}

function skipJsonWhitespace(text: string, index: number): number {
  let i = index;
  while (i < text.length) {
    const ch = text.charCodeAt(i);
    if (ch === 0x20 || ch === 0x09 || ch === 0x0a || ch === 0x0d) {
      i += 1;
    } else {
      break;
    }
  }
  return i;
}

function scanJsonStringEnd(text: string, start: number): number {
  let i = start + 1;
  while (i < text.length) {
    const ch = text.charCodeAt(i);
    if (ch === 0x5c) {
      i += 2;
    } else if (ch === 0x22) {
      return i + 1;
    } else {
      i += 1;
    }
  }
  return text.length;
}

function skipJsonValue(text: string, start: number): number {
  const ch = text.charCodeAt(start);
  if (ch === 0x22) {
    return scanJsonStringEnd(text, start);
  }
  if (ch === 0x7b || ch === 0x5b) {
    let depth = 1;
    let i = start + 1;
    while (i < text.length && depth > 0) {
      const c = text.charCodeAt(i);
      if (c === 0x22) {
        i = scanJsonStringEnd(text, i);
        continue;
      }
      if (c === 0x7b || c === 0x5b) {
        depth += 1;
      } else if (c === 0x7d || c === 0x5d) {
        depth -= 1;
      }
      i += 1;
    }
    return i;
  }

  let i = start;
  while (i < text.length) {
    const c = text.charCodeAt(i);
    if (
      c === 0x20 ||
      c === 0x09 ||
      c === 0x0a ||
      c === 0x0d ||
      c === 0x2c ||
      c === 0x7d
    ) {
      break;
    }
    i += 1;
  }
  return i;
}

/**
 * Extract the exact raw JSON token for a top-level object member from a string
 * already validated by `JSON.parse` as a plain object.
 *
 * Preserves full integer precision beyond `Number.MAX_SAFE_INTEGER` (such as
 * microsecond timestamps up to year 9999 and `u64` deltas) on Node 20.11+ without
 * relying on `JSON.parse` reviver `context.source`.
 */
export function extractTopLevelJsonValueToken(json: string, targetKey: string): string | null {
  let i = skipJsonWhitespace(json, 0);
  if (json.charCodeAt(i) !== 0x7b) {
    return null;
  }
  i += 1;

  let found: string | null = null;
  while (i < json.length) {
    i = skipJsonWhitespace(json, i);
    if (json.charCodeAt(i) === 0x7d) {
      break;
    }

    const keyEnd = scanJsonStringEnd(json, i);
    const key = JSON.parse(json.slice(i, keyEnd)) as string;
    i = skipJsonWhitespace(json, keyEnd);
    if (json.charCodeAt(i) !== 0x3a) {
      return null;
    }
    i = skipJsonWhitespace(json, i + 1);

    const valueEnd = skipJsonValue(json, i);
    if (key === targetKey) {
      found = json.slice(i, valueEnd);
    }

    i = skipJsonWhitespace(json, valueEnd);
    if (json.charCodeAt(i) === 0x2c) {
      i += 1;
    } else {
      break;
    }
  }

  return found;
}
