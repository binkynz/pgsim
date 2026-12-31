import { ParseError } from "./errors.ts";
import { ControlRpcClient } from "./rpc.ts";
import {
  VIRTUAL_CLOCK_SEARCH_PATH_SQL,
  choiceRange,
  parseCheckpointLabel,
  parseChoiceDomain,
  parseEffectLabel,
  parseHostPort,
  parseWorkerId,
  workerApplicationName,
} from "./types.ts";
import type { CheckpointLabel, EffectLabel, ExternalFault, WorkerId } from "./types.ts";
import {
  formatPostgresEndpoint,
  normalizeHostPort,
  resolveUpstreamEndpoint,
  rewritePostgresEndpoint,
} from "./url.ts";
import type { HostPort, HostPortInput, PostgresEndpoint } from "./url.ts";

export { APP_NAME_PREFIX } from "./types.ts";

export type WorkerOptions =
  | {
      readonly proxyEndpoint?: HostPort | HostPortInput | string;
      readonly proxyUrl?: PostgresEndpoint | string;
      readonly proxyAddr?: never;
      readonly proxyHost?: never;
      readonly proxyPort?: never;
    }
  | {
      readonly proxyAddr?: string;
      readonly proxyUrl?: PostgresEndpoint | string;
      readonly proxyEndpoint?: never;
      readonly proxyHost?: never;
      readonly proxyPort?: never;
    }
  | {
      readonly proxyHost: string;
      readonly proxyPort: number;
      readonly proxyUrl?: PostgresEndpoint | string;
      readonly proxyEndpoint?: never;
      readonly proxyAddr?: never;
    };

function resolveProxyEndpoint(options: WorkerOptions): HostPort | undefined {
  const hasEndpoint = options.proxyEndpoint !== undefined;
  const hasAddr = options.proxyAddr !== undefined;
  const hasHost = options.proxyHost !== undefined;
  const hasPort = options.proxyPort !== undefined;

  if (hasEndpoint && (hasAddr || hasHost || hasPort)) {
    throw new ParseError(
      "specify only one of proxyEndpoint, proxyAddr, or proxyHost/proxyPort",
      "proxyEndpoint",
    );
  }
  if (hasAddr && (hasHost || hasPort)) {
    throw new ParseError(
      "specify either proxyAddr or proxyHost/proxyPort, not both",
      "proxyAddr",
    );
  }

  if (hasEndpoint) {
    return typeof options.proxyEndpoint === "string"
      ? parseHostPort(options.proxyEndpoint)
      : normalizeHostPort(options.proxyEndpoint);
  }
  if (hasAddr) {
    return parseHostPort(options.proxyAddr);
  }
  if (hasHost || hasPort) {
    if (!hasHost || !hasPort) {
      throw new ParseError("both proxyHost and proxyPort must be provided together", "proxyHost");
    }
    return normalizeHostPort({ host: options.proxyHost, port: options.proxyPort });
  }

  return undefined;
}

function resolveProxyUrl(options: WorkerOptions): PostgresEndpoint | undefined {
  if (options.proxyUrl === undefined) {
    return undefined;
  }

  return resolveUpstreamEndpoint(options.proxyUrl, "proxyUrl");
}

/**
 * Handle for a single simulation worker registered with the Control RPC server.
 */
export class Worker {
  readonly id: WorkerId;
  readonly proxyEndpoint: HostPort | undefined;
  readonly proxyUrl: PostgresEndpoint | undefined;
  private readonly rpc: ControlRpcClient;

  constructor(
    workerId: WorkerId | number,
    rpc: ControlRpcClient,
    options: WorkerOptions = {},
  ) {
    this.id = parseWorkerId(workerId);
    this.rpc = rpc;
    this.proxyEndpoint = resolveProxyEndpoint(options);
    this.proxyUrl = resolveProxyUrl(options);
    if (this.proxyUrl !== undefined && this.proxyEndpoint === undefined) {
      throw new ParseError("proxyUrl requires a proxy endpoint", "proxyEndpoint");
    }
  }

  get applicationName(): string {
    return workerApplicationName(this.id);
  }

  /**
   * SQL statement binding the current transaction's `application_name` to this worker
   * (`is_local = true`).
   */
  bindTxSql(): string {
    return `SELECT set_config('application_name', '${this.applicationName}', true)`;
  }

  /**
   * SQL statement binding the current session's `application_name` to this worker
   * (`is_local = false`).
   */
  bindSessionSql(): string {
    return `SELECT set_config('application_name', '${this.applicationName}', false)`;
  }

  /**
   * SQL statement routing `NOW()` and `clock_timestamp()` to the `pgsim_clock` schema.
   *
   * SQL-standard `CURRENT_TIMESTAMP` binds directly to `pg_catalog.now()` in PostgreSQL's
   * grammar and is not affected by `search_path`.
   */
  virtualClockSearchPathSql(): string {
    return VIRTUAL_CLOCK_SEARCH_PATH_SQL;
  }

  get url(): string {
    if (this.proxyEndpoint === undefined) {
      throw new ParseError("Worker has no proxy endpoint configured", "proxyEndpoint");
    }
    if (this.proxyUrl === undefined) {
      throw new ParseError("Worker has no proxy URL configured", "proxyUrl");
    }

    return formatPostgresEndpoint(
      rewritePostgresEndpoint(this.proxyUrl, this.proxyEndpoint, this.applicationName),
    );
  }

  connectionUrl(baseUrl: PostgresEndpoint | string): string {
    if (this.proxyEndpoint === undefined) {
      throw new ParseError("Worker has no proxy endpoint configured", "proxyEndpoint");
    }

    const parsed = resolveUpstreamEndpoint(baseUrl, "baseUrl");
    return formatPostgresEndpoint(
      rewritePostgresEndpoint(parsed, this.proxyEndpoint, this.applicationName),
    );
  }

  register(): Promise<void> {
    return this.rpc.register(this.id);
  }

  checkpoint(label: CheckpointLabel | string): Promise<void> {
    let parsed: CheckpointLabel;
    try {
      parsed = parseCheckpointLabel(label);
    } catch (err) {
      return Promise.reject(err);
    }

    return this.rpc.checkpoint(this.id, parsed);
  }

  /**
   * Schedule a cross-service external side-effect step for this worker and `label`.
   *
   * Returns the injected {@link ExternalFault}, or `undefined` when execution may proceed.
   */
  externalStep(label: EffectLabel | string): Promise<ExternalFault | undefined> {
    let parsed: EffectLabel;
    try {
      parsed = parseEffectLabel(label);
    } catch (err) {
      return Promise.reject(err);
    }

    return this.rpc.externalStep(this.id, parsed);
  }

  parked(): Promise<void> {
    return this.rpc.parked(this.id);
  }

  unparked(): Promise<void> {
    return this.rpc.unparked(this.id);
  }

  done(): Promise<void> {
    return this.rpc.done(this.id);
  }

  /**
   * Query the current virtual clock timestamp in microseconds since the Unix epoch.
   *
   * Returns a `bigint` to preserve exact microsecond precision up to `MAX_SIM_TIMESTAMP_MICROS`.
   */
  clockNow(): Promise<bigint> {
    return this.rpc.clockNow();
  }

  /**
   * Advance the virtual clock by `deltaUs` microseconds on behalf of this worker and return
   * the updated UTC timestamp in microseconds since the Unix epoch.
   *
   * Accepts a non-negative safe integer `number` or a `bigint` in `0n..=u64::MAX`.
   */
  advanceClock(deltaUs: number | bigint): Promise<bigint> {
    return this.rpc.advanceClock(deltaUs, this.id);
  }

  async anyRange(start: number, stop: number): Promise<number> {
    const { offset, domain } = choiceRange(start, stop);
    const chosen = await this.rpc.choose(this.id, domain);

    return offset + chosen;
  }

  anyChoice<const T extends readonly [unknown, ...unknown[]]>(items: T): Promise<T[number]>;
  anyChoice<T>(items: readonly T[]): Promise<T>;
  async anyChoice<T>(items: readonly T[]): Promise<T> {
    if (items.length === 0) {
      throw new ParseError("anyChoice requires a non-empty array", "items");
    }

    const domain = parseChoiceDomain(items.length);
    const idx = await this.rpc.choose(this.id, domain);

    return items[idx];
  }
}
