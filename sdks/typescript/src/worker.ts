import { ParseError } from "./errors.ts";
import { ControlRpcClient } from "./rpc.ts";
import {
  choiceRange,
  parseCheckpointLabel,
  parseChoiceDomain,
  parseHostPort,
  parsePostgresEndpoint,
  parseWorkerId,
  workerApplicationName,
} from "./types.ts";
import type { CheckpointLabel, WorkerId } from "./types.ts";
import { formatPostgresEndpoint, normalizeHostPort, rewritePostgresEndpoint } from "./url.ts";
import type { HostPort } from "./url.ts";

export { APP_NAME_PREFIX } from "./types.ts";

export type WorkerOptions =
  | {
      readonly proxyEndpoint?: HostPort | string;
      readonly proxyAddr?: never;
      readonly proxyHost?: never;
      readonly proxyPort?: never;
    }
  | {
      readonly proxyAddr?: string;
      readonly proxyEndpoint?: never;
      readonly proxyHost?: never;
      readonly proxyPort?: never;
    }
  | {
      readonly proxyHost: string;
      readonly proxyPort: number;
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

/**
 * Handle for a single simulation worker registered with the Control RPC server.
 */
export class Worker {
  readonly id: WorkerId;
  readonly proxyEndpoint: HostPort | undefined;
  private readonly rpc: ControlRpcClient;

  constructor(
    workerId: WorkerId | number,
    rpc: ControlRpcClient,
    options: WorkerOptions = {},
  ) {
    this.id = parseWorkerId(workerId);
    this.rpc = rpc;
    this.proxyEndpoint = resolveProxyEndpoint(options);
  }

  get applicationName(): string {
    return workerApplicationName(this.id);
  }

  connectionUrl(baseUrl: string): string {
    if (this.proxyEndpoint === undefined) {
      throw new ParseError("Worker has no proxy endpoint configured", "proxyEndpoint");
    }

    const parsed = parsePostgresEndpoint(baseUrl);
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

  parked(): Promise<void> {
    return this.rpc.parked(this.id);
  }

  unparked(): Promise<void> {
    return this.rpc.unparked(this.id);
  }

  done(): Promise<void> {
    return this.rpc.done(this.id);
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
