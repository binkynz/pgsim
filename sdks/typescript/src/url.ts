import { ParseError } from "./errors.ts";

export const DEFAULT_POSTGRES_PORT = 5432;
export const MAX_TCP_PORT = 65_535;

export interface HostPort {
  readonly host: string;
  readonly port: number;
}

export interface PostgresEndpoint {
  readonly scheme: "postgres" | "postgresql";
  readonly userinfo: string | null;
  readonly hostPort: HostPort;
  readonly path: string;
  readonly queryParams: readonly string[];
  readonly fragment: string | null;
}

function parseTcpPort(raw: string, context: string): number {
  if (!/^[0-9]+$/.test(raw)) {
    throw new ParseError(`invalid TCP port '${raw}' in '${context}'`, "port");
  }

  const port = Number.parseInt(raw, 10);
  if (!Number.isSafeInteger(port) || port < 1 || port > MAX_TCP_PORT) {
    throw new ParseError(`TCP port out of range (${raw}) in '${context}'`, "port");
  }

  return port;
}

/**
 * Normalize and validate an already-structured {@link HostPort} value.
 *
 * Strips a single pair of surrounding brackets from IPv6 literals and enforces
 * a non-empty host and TCP port in `1..=65535`.
 */
export function normalizeHostPort(hp: HostPort): HostPort {
  if (typeof hp !== "object" || hp === null) {
    throw new ParseError("hostPort must be an object", "hostPort");
  }
  if (typeof hp.host !== "string" || hp.host.length === 0) {
    throw new ParseError("target host must be a non-empty string", "host");
  }
  if (typeof hp.port !== "number" || !Number.isInteger(hp.port) || hp.port < 1 || hp.port > MAX_TCP_PORT) {
    throw new ParseError(`target port must be an integer in 1..=${MAX_TCP_PORT}, got ${String(hp.port)}`, "port");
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

  return { host: normalized, port: hp.port };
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
      port = parseTcpPort(after.slice(1), context);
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
        throw new ParseError(`invalid address '${context}': IPv6 host must be bracketed`, "host");
      }
      port = parseTcpPort(authority.slice(colon + 1), context);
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

  return { host, port };
}

/**
 * Parse a socket address requiring an explicit port in `1..=65535`.
 * IPv6 hosts must be bracketed and are returned unbracketed.
 */
export function parseHostPort(raw: string): HostPort {
  if (typeof raw !== "string" || raw.length === 0) {
    throw new ParseError("socket address must not be empty", "hostPort");
  }

  return parseAuthorityHostPort(raw, raw);
}

/**
 * Format a {@link HostPort} as `host:port` or `[ipv6]:port`.
 */
export function formatHostPort(hp: HostPort): string {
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

/**
 * Parse a `postgres://` or `postgresql://` connection URL into structured components.
 */
export function parsePostgresEndpoint(raw: string): PostgresEndpoint {
  if (typeof raw !== "string" || raw.length === 0) {
    throw new ParseError("postgres URL must not be empty", "url");
  }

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
      `invalid postgres URL '${raw}': expected postgres:// or postgresql:// scheme`,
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
  const hostPort = parseAuthorityHostPort(hostPortRaw, raw, DEFAULT_POSTGRES_PORT);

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
 * Return a new {@link PostgresEndpoint} routed through `target` with any prior
 * `application_name` query parameters replaced by `appName`.
 */
export function rewritePostgresEndpoint(
  ep: PostgresEndpoint,
  target: HostPort,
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
