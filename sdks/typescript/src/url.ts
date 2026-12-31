import { ParseError } from "./errors.ts";
import { CANONICAL_DECIMAL_KEY } from "./json.ts";

export const DEFAULT_POSTGRES_PORT = 5432;
export const MAX_TCP_PORT = 65_535;

/**
 * Unbranded structural input shape for host/port objects accepted at coercion boundaries.
 */
export interface HostPortInput {
  readonly host: string;
  readonly port: number;
}

declare const hostPortBrand: unique symbol;
/**
 * Validated socket endpoint with a non-empty host (IPv6 unbracketed) and TCP port in `1..=65535`.
 */
export type HostPort = HostPortInput & { readonly [hostPortBrand]: true };

declare const listenAddressBrand: unique symbol;
/**
 * Validated bind address with a non-empty host (IPv6 unbracketed) and TCP port in `0..=65535`
 * (port `0` requests an OS-assigned ephemeral port).
 */
export type ListenAddress = HostPortInput & { readonly [listenAddressBrand]: true };

declare const postgresEndpointBrand: unique symbol;
/**
 * Parsed `postgres://` or `postgresql://` connection URL components.
 */
export interface PostgresEndpoint {
  readonly scheme: "postgres" | "postgresql";
  readonly userinfo: string | null;
  readonly hostPort: HostPort;
  readonly path: string;
  readonly queryParams: readonly string[];
  readonly fragment: string | null;
  readonly [postgresEndpointBrand]?: true;
}

function parseTcpPort(raw: string, context: string, allowPortZero: boolean): number {
  if (!CANONICAL_DECIMAL_KEY.test(raw)) {
    throw new ParseError(`invalid TCP port '${raw}' in '${context}'`, "port");
  }

  const minPort = allowPortZero ? 0 : 1;
  const port = Number.parseInt(raw, 10);
  if (!Number.isSafeInteger(port) || port < minPort || port > MAX_TCP_PORT) {
    throw new ParseError(`TCP port out of range (${raw}) in '${context}'`, "port");
  }

  return port;
}

function normalizeHostPortValue(
  hp: HostPortInput,
  allowPortZero: boolean,
  field: string,
): HostPortInput {
  if (typeof hp !== "object" || hp === null) {
    throw new ParseError(`${field} must be an object`, field);
  }
  if (typeof hp.host !== "string" || hp.host.length === 0) {
    throw new ParseError("target host must be a non-empty string", "host");
  }
  const minPort = allowPortZero ? 0 : 1;
  if (
    typeof hp.port !== "number" ||
    !Number.isInteger(hp.port) ||
    hp.port < minPort ||
    hp.port > MAX_TCP_PORT
  ) {
    throw new ParseError(
      `target port must be an integer in ${minPort}..=${MAX_TCP_PORT}, got ${String(hp.port)}`,
      "port",
    );
  }

  let normalized = hp.host;
  if (normalized.startsWith("[") && normalized.endsWith("]")) {
    normalized = normalized.slice(1, -1);
  }
  if (normalized.length === 0) {
    throw new ParseError("target host must be a non-empty string", "host");
  }
  if (normalized.includes("[") || normalized.includes("]")) {
    throw new ParseError(`invalid brackets in host '${hp.host}'`, "host");
  }

  return { host: normalized, port: hp.port === 0 ? 0 : hp.port };
}

/**
 * Normalize and validate an already-structured {@link HostPortInput} value.
 *
 * Strips a single pair of surrounding brackets from IPv6 literals and enforces
 * a non-empty host and TCP port in `1..=65535`.
 */
export function normalizeHostPort(hp: HostPort | HostPortInput): HostPort {
  return normalizeHostPortValue(hp, false, "hostPort") as HostPort;
}

function parseAuthorityInternal(
  authority: string,
  context: string,
  defaultPort: number | undefined,
  allowPortZero: boolean,
): HostPortInput {
  if (typeof authority !== "string" || authority.length === 0) {
    throw new ParseError(`invalid address '${context}': missing host`, "hostPort");
  }

  let host: string;
  let port: number;

  if (authority.startsWith("[")) {
    const closing = authority.indexOf("]");
    if (closing === -1) {
      throw new ParseError(`invalid address '${context}': unclosed IPv6 bracket`, "hostPort");
    }
    host = authority.slice(1, closing);
    const after = authority.slice(closing + 1);
    if (after === "") {
      if (defaultPort === undefined) {
        throw new ParseError(`invalid address '${context}': missing port`, "port");
      }
      port = defaultPort;
    } else if (after.startsWith(":")) {
      port = parseTcpPort(after.slice(1), context, allowPortZero);
    } else {
      throw new ParseError(
        `invalid address '${context}': unexpected characters after IPv6 host`,
        "hostPort",
      );
    }
  } else {
    const colon = authority.lastIndexOf(":");
    if (colon !== -1) {
      host = authority.slice(0, colon);
      if (host.includes(":")) {
        throw new ParseError(`invalid address '${context}': IPv6 host must be bracketed`, "hostPort");
      }
      port = parseTcpPort(authority.slice(colon + 1), context, allowPortZero);
    } else {
      if (defaultPort === undefined) {
        throw new ParseError(`invalid address '${context}': missing port`, "port");
      }
      host = authority;
      port = defaultPort;
    }
  }

  if (host.length === 0) {
    throw new ParseError(`invalid address '${context}': missing host`, "host");
  }
  if (host.includes("[") || host.includes("]")) {
    throw new ParseError(`invalid address '${context}': invalid brackets in host`, "host");
  }

  return { host, port };
}

/**
 * Parse an authority `host[:port]` or `[ipv6][:port]` string.
 *
 * When `defaultPort` is omitted, an explicit port in `1..=65535` is required.
 */
export function parseAuthorityHostPort(
  authority: string,
  context: string,
  defaultPort?: number,
): HostPort {
  return parseAuthorityInternal(authority, context, defaultPort, false) as HostPort;
}

/**
 * Parse a socket address requiring an explicit port in `1..=65535`.
 * IPv6 hosts must be bracketed and are returned unbracketed.
 */
export function parseHostPort(raw: string): HostPort {
  if (typeof raw !== "string" || raw.length === 0) {
    throw new ParseError("socket address must not be empty", "hostPort");
  }

  return parseAuthorityInternal(raw, raw, undefined, false) as HostPort;
}

/**
 * Parse a bind/listen address requiring an explicit port in `0..=65535`.
 * IPv6 hosts must be bracketed and are returned unbracketed.
 */
export function parseListenAddress(
  raw: ListenAddress | string,
  field = "listen",
): ListenAddress {
  if (typeof raw === "string") {
    if (raw.length === 0) {
      throw new ParseError(`${field} must be a non-empty host:port string`, field);
    }
    try {
      return parseAuthorityInternal(raw, raw, undefined, true) as ListenAddress;
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new ParseError(`invalid ${field} address: ${msg}`, field);
    }
  }

  return normalizeHostPortValue(raw, true, field) as ListenAddress;
}

/**
 * Format a {@link HostPort} or {@link ListenAddress} as `host:port` or `[ipv6]:port`.
 */
export function formatListenAddress(addr: ListenAddress | HostPort | HostPortInput): string {
  const normalized = normalizeHostPortValue(addr, true, "listen");
  if (normalized.host.includes(":")) {
    return `[${normalized.host}]:${normalized.port}`;
  }

  return `${normalized.host}:${normalized.port}`;
}

/**
 * Format a {@link HostPort} as `host:port` or `[ipv6]:port`.
 */
export function formatHostPort(hp: HostPort | HostPortInput): string {
  const normalized = normalizeHostPort(hp);
  if (normalized.host.includes(":")) {
    return `[${normalized.host}]:${normalized.port}`;
  }

  return `${normalized.host}:${normalized.port}`;
}

function encodeAppName(appName: string): string {
  return encodeURIComponent(appName)
    .replace(/%3A/gi, ":")
    .replace(/[!'()*]/g, (ch) => `%${ch.charCodeAt(0).toString(16).toUpperCase()}`);
}

const SECRET_KV_KEYS = new Set(["password", "sslpassword"]);

function redactQueryCredentials(query: string): string {
  const pairs = query.split("&");
  for (let i = 0; i < pairs.length; i += 1) {
    const pair = pairs[i]!;
    const eqIdx = pair.indexOf("=");
    if (eqIdx === -1) {
      continue;
    }
    const key = pair.slice(0, eqIdx);
    if (SECRET_KV_KEYS.has(key.trim().toLowerCase())) {
      pairs[i] = `${key}=***`;
    }
  }
  return pairs.join("&");
}

function isKvBoundaryChar(ch: string): boolean {
  return (
    ch === " " ||
    ch === "\t" ||
    ch === "\r" ||
    ch === "\n" ||
    ch === "?" ||
    ch === "&" ||
    ch === ";" ||
    ch === "," ||
    ch === "(" ||
    ch === "[" ||
    ch === "{" ||
    ch === '"' ||
    ch === "'"
  );
}

function isUnquotedStopChar(ch: string): boolean {
  return (
    ch === " " ||
    ch === "\t" ||
    ch === "\r" ||
    ch === "\n" ||
    ch === "&" ||
    ch === ";" ||
    ch === "," ||
    ch === ")" ||
    ch === "]" ||
    ch === "}" ||
    ch === '"' ||
    ch === "'"
  );
}

function redactKvCredentials(text: string): string {
  let out = "";
  let i = 0;
  const n = text.length;

  while (i < n) {
    const atBoundary = i === 0 || isKvBoundaryChar(text[i - 1]!);
    if (atBoundary) {
      let matchedKey: string | null = null;
      const lowerSlice = text.slice(i, i + 12).toLowerCase();
      for (const candidate of ["sslpassword", "password"]) {
        if (lowerSlice.startsWith(candidate)) {
          let j = i + candidate.length;
          while (j < n && (text[j] === " " || text[j] === "\t")) {
            j += 1;
          }
          if (j < n && text[j] === "=") {
            matchedKey = text.slice(i, j + 1);
            i = j + 1;
            while (i < n && (text[i] === " " || text[i] === "\t")) {
              matchedKey += text[i]!;
              i += 1;
            }
            break;
          }
        }
      }
      if (matchedKey !== null) {
        out += matchedKey;
        if (i < n && (text[i] === "'" || text[i] === '"')) {
          const quote = text[i]!;
          i += 1;
          while (i < n) {
            const ch = text[i]!;
            if (ch === "\\" && i + 1 < n) {
              i += 2;
              continue;
            }
            if (ch === quote) {
              i += 1;
              break;
            }
            i += 1;
          }
          out += `${quote}***${quote}`;
        } else {
          while (i < n && !isUnquotedStopChar(text[i]!)) {
            i += 1;
          }
          out += "***";
        }
        continue;
      }
    }
    out += text[i]!;
    i += 1;
  }

  return out;
}

function redactUserinfoSegment(segment: string): string {
  const colonIdx = segment.indexOf(":");
  if (colonIdx === -1) {
    return segment;
  }
  return `${segment.slice(0, colonIdx)}:***`;
}

function redactSuffixQuery(suffix: string): string {
  const qIdx = suffix.indexOf("?");
  if (qIdx === -1) {
    return suffix;
  }
  const beforeQuery = suffix.slice(0, qIdx + 1);
  const afterQmark = suffix.slice(qIdx + 1);
  const hashIdx = afterQmark.indexOf("#");
  if (hashIdx !== -1) {
    const queryPart = afterQmark.slice(0, hashIdx);
    const fragPart = afterQmark.slice(hashIdx);
    return `${beforeQuery}${redactQueryCredentials(queryPart)}${fragPart}`;
  }
  return `${beforeQuery}${redactQueryCredentials(afterQmark)}`;
}

function firstDelimIndex(text: string): number {
  let end = text.length;
  for (const sep of ["/", "?", "#"]) {
    const idx = text.indexOf(sep);
    if (idx !== -1 && idx < end) {
      end = idx;
    }
  }
  return end;
}

function isHostPortLike(segment: string): boolean {
  if (segment.startsWith("[")) {
    const closeIdx = segment.indexOf("]");
    if (closeIdx === -1) {
      return false;
    }
    const rest = segment.slice(closeIdx + 1);
    if (rest === "") {
      return true;
    }
    return rest.startsWith(":") && rest.length > 1 && /^[0-9]+$/.test(rest.slice(1));
  }
  const colonIdx = segment.lastIndexOf(":");
  if (colonIdx <= 0 || colonIdx === segment.length - 1) {
    return false;
  }
  return /^[0-9]+$/.test(segment.slice(colonIdx + 1));
}

function afterLooksLikeHostTarget(after: string): boolean {
  const delim = firstDelimIndex(after);
  const auth = after.slice(0, delim);
  return isHostPortLike(auth) || (delim < after.length && after[delim] === "/");
}

function shouldSkipUserinfoCandidate(rest: string, atPos: number): boolean {
  const before = rest.slice(0, atPos);
  const after = rest.slice(atPos + 1);
  if (afterLooksLikeHostTarget(after)) {
    return false;
  }

  let searchEnd = before.length;
  while (true) {
    const prevAt = before.lastIndexOf("@", searchEnd - 1);
    if (prevAt === -1) {
      break;
    }
    searchEnd = prevAt;
    if (!rest.slice(0, prevAt).includes(":")) {
      continue;
    }
    const between = rest.slice(prevAt + 1, atPos);
    const qPos = between.indexOf("?");
    const hPos = between.indexOf("#");
    if (qPos !== -1 && (hPos === -1 || qPos < hPos) && between.slice(qPos + 1).includes("=")) {
      return true;
    }
    if (hPos !== -1) {
      const beforeHash = between.slice(0, hPos);
      if (beforeHash.includes("/") || isHostPortLike(beforeHash)) {
        return true;
      }
    }
  }
  return false;
}

function findUserinfoAtPos(rest: string): number {
  const authEnd = firstDelimIndex(rest);
  const authority = rest.slice(0, authEnd);
  const suffix = rest.slice(authEnd);
  if (authority.includes("@") && !suffix.includes("@")) {
    const atIdx = authority.lastIndexOf("@");
    if (authority.slice(0, atIdx).includes(":")) {
      return atIdx;
    }
  }

  let searchEnd = rest.length;
  while (true) {
    const atPos = rest.lastIndexOf("@", searchEnd - 1);
    if (atPos === -1) {
      return -1;
    }
    searchEnd = atPos;
    if (!rest.slice(0, atPos).includes(":")) {
      continue;
    }
    if (shouldSkipUserinfoCandidate(rest, atPos)) {
      continue;
    }
    return atPos;
  }
}

function redactSchemelessToken(token: string): string {
  const atPos = findUserinfoAtPos(token);
  if (atPos === -1) {
    return token;
  }
  const userinfo = token.slice(0, atPos);
  const afterAt = redactSuffixQuery(token.slice(atPos + 1));
  return `${redactUserinfoSegment(userinfo)}@${afterAt}`;
}

/**
 * Redact passwords from PostgreSQL URLs, malformed URLs (including unencoded `/`, `?`, `#`,
 * or `@` inside userinfo), query parameters (`password`/`sslpassword`), and libpq conninfo strings.
 */
export function redactUrlCredentials(raw: string): string {
  const schemeSep = raw.indexOf("://");
  if (schemeSep !== -1) {
    const scheme = raw.slice(0, schemeSep);
    const rest = raw.slice(schemeSep + 3);
    const atPos = findUserinfoAtPos(rest);
    if (atPos !== -1) {
      const userinfo = rest.slice(0, atPos);
      const afterAt = redactSuffixQuery(rest.slice(atPos + 1));
      return `${scheme}://${redactUserinfoSegment(userinfo)}@${afterAt}`;
    }

    return `${scheme}://${redactSuffixQuery(rest)}`;
  }

  // Missing '://': redact libpq key=value passwords first, then any user:pass@host token.
  const redacted = redactKvCredentials(raw);
  if (!redacted.includes("@") || !redacted.includes(":")) {
    return redacted;
  }

  if (!/\s/.test(redacted)) {
    return redactSchemelessToken(redacted);
  }

  const parts = redacted.split(/(\s+)/);
  for (let i = 0; i < parts.length; i += 2) {
    parts[i] = redactSchemelessToken(parts[i]!);
  }
  return parts.join("");
}

/**
 * Parse a `postgres://` or `postgresql://` connection URL into structured components.
 */
export function parsePostgresEndpoint(raw: string): PostgresEndpoint {
  if (typeof raw !== "string" || raw.length === 0) {
    throw new ParseError("postgres URL must not be empty", "url");
  }

  const safeUrl = redactUrlCredentials(raw);
  let scheme: "postgres" | "postgresql";
  let rest: string;

  if (raw.startsWith("postgres://")) {
    scheme = "postgres";
    rest = raw.slice("postgres://".length);
  } else if (raw.startsWith("postgresql://")) {
    scheme = "postgresql";
    rest = raw.slice("postgresql://".length);
  } else {
    throw new ParseError(
      `invalid postgres URL '${safeUrl}': expected postgres:// or postgresql:// scheme`,
      "url",
    );
  }

  const hashIdx = rest.indexOf("#");
  const beforeFragment = hashIdx === -1 ? rest : rest.slice(0, hashIdx);
  const fragment = hashIdx === -1 ? null : rest.slice(hashIdx + 1);

  const queryIdx = beforeFragment.indexOf("?");
  const beforeQuery = queryIdx === -1 ? beforeFragment : beforeFragment.slice(0, queryIdx);
  const query = queryIdx === -1 ? null : beforeFragment.slice(queryIdx + 1);

  const slashIdx = beforeQuery.indexOf("/");
  const authority = slashIdx === -1 ? beforeQuery : beforeQuery.slice(0, slashIdx);
  const path = slashIdx === -1 ? "" : beforeQuery.slice(slashIdx);

  const atIdx = authority.lastIndexOf("@");
  const userinfo = atIdx === -1 ? null : authority.slice(0, atIdx);
  const hostPortRaw = atIdx === -1 ? authority : authority.slice(atIdx + 1);
  const hostPort = parseAuthorityHostPort(hostPortRaw, safeUrl, DEFAULT_POSTGRES_PORT);

  const queryParams: string[] = [];
  if (query !== null) {
    for (const pair of query.split("&")) {
      if (pair.length > 0) {
        queryParams.push(pair);
      }
    }
  }

  return {
    scheme,
    userinfo,
    hostPort,
    path,
    queryParams,
    fragment,
  };
}

/**
 * Resolve and validate an upstream PostgreSQL endpoint supplied as either a URL string
 * or a structured {@link PostgresEndpoint}.
 */
export function resolveUpstreamEndpoint(
  upstream: PostgresEndpoint | string,
  field = "upstream",
): PostgresEndpoint {
  if (typeof upstream === "string") {
    return parsePostgresEndpoint(upstream);
  }
  if (
    typeof upstream !== "object" ||
    upstream === null ||
    (upstream.scheme !== "postgres" && upstream.scheme !== "postgresql")
  ) {
    throw new ParseError(
      `${field} must be a postgres:// URL string or PostgresEndpoint`,
      field,
    );
  }

  return {
    ...upstream,
    hostPort: normalizeHostPort(upstream.hostPort),
  };
}

/**
 * Return a new {@link PostgresEndpoint} routed through `target` with any prior
 * `application_name` query parameters replaced by `appName`.
 */
export function rewritePostgresEndpoint(
  ep: PostgresEndpoint,
  target: HostPort | HostPortInput,
  appName: string,
): PostgresEndpoint {
  const normalizedTarget = normalizeHostPort(target);
  if (typeof appName !== "string") {
    throw new ParseError("application_name must be a string", "appName");
  }

  const queryParams: string[] = [];
  for (const pair of ep.queryParams) {
    if (pair.length === 0) {
      continue;
    }
    const eqIdx = pair.indexOf("=");
    const existingKey = eqIdx === -1 ? pair : pair.slice(0, eqIdx);
    if (existingKey === "application_name") {
      continue;
    }
    queryParams.push(pair);
  }
  queryParams.push(`application_name=${encodeAppName(appName)}`);

  return {
    scheme: ep.scheme,
    userinfo: ep.userinfo,
    hostPort: normalizedTarget,
    path: ep.path,
    queryParams,
    fragment: ep.fragment,
  };
}

/**
 * Format a {@link PostgresEndpoint} back into a connection URL string.
 */
export function formatPostgresEndpoint(ep: PostgresEndpoint): string {
  const prefix = ep.userinfo === null ? `${ep.scheme}://` : `${ep.scheme}://${ep.userinfo}@`;
  const authority = formatHostPort(ep.hostPort);
  const queryPart = ep.queryParams.length === 0 ? "" : `?${ep.queryParams.join("&")}`;
  const rebuilt = `${prefix}${authority}${ep.path}${queryPart}`;

  return ep.fragment === null ? rebuilt : `${rebuilt}#${ep.fragment}`;
}

/**
 * Parse, rewrite target host/port and `application_name`, and format a PostgreSQL URL.
 */
export function rewriteEndpointWithAppName(
  url: string,
  host: string,
  port: number,
  appName: string,
): string {
  const endpoint = parsePostgresEndpoint(url);
  const target = normalizeHostPort({ host, port });

  return formatPostgresEndpoint(rewritePostgresEndpoint(endpoint, target, appName));
}
