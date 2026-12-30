import { ParseError } from "./errors.ts";
import { ControlRpcClient } from "./rpc.ts";
import {
  formatPostgresEndpoint,
  isWorkerActive as isWorkerIdActive,
  parseHarnessEnv,
  parseWorkerId,
} from "./types.ts";
import type {
  ActiveWorkers,
  HarnessEnv,
  HostPort,
  PostgresEndpoint,
  WorkerId,
} from "./types.ts";
import { Worker } from "./worker.ts";

export { isWorkerActive, parseActiveWorkers, parseHarnessEnv } from "./types.ts";
export type { ActiveWorkers, HarnessEnv } from "./types.ts";

export type WorkerHandler<T> = (worker: Worker) => Promise<T> | T;

export interface HarnessOptions {
  readonly timeoutMs?: number;
}

/**
 * Harness helper for external `pgsim sweep/shrink/explore/fuzz` runs.
 */
export class Harness {
  readonly rpc: ControlRpcClient;
  readonly env: HarnessEnv;
  readonly proxyAddr: HostPort;
  readonly proxyUrl: PostgresEndpoint;
  readonly proxyUrlString: string;
  readonly upstreamUrl: PostgresEndpoint;
  readonly upstreamUrlString: string;
  readonly runIndex: number;
  readonly phase: string;
  readonly activeWorkers: ActiveWorkers;

  private constructor(rpc: ControlRpcClient, env: HarnessEnv) {
    this.rpc = rpc;
    this.env = env;
    this.proxyAddr = env.proxyAddr;
    this.proxyUrl = env.proxyUrl;
    this.proxyUrlString = formatPostgresEndpoint(env.proxyUrl);
    this.upstreamUrl = env.upstreamUrl;
    this.upstreamUrlString = formatPostgresEndpoint(env.upstreamUrl);
    this.runIndex = env.runIndex;
    this.phase = env.phase;
    this.activeWorkers = env.activeWorkers;
  }

  static async fromEnv(
    env: Readonly<Record<string, string | undefined>> = process.env,
    options: HarnessOptions = {},
  ): Promise<Harness> {
    const parsed = parseHarnessEnv(env);
    const rpc = await ControlRpcClient.fromEndpoint(
      parsed.rpcAddr,
      options.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs },
    );

    return new Harness(rpc, parsed);
  }

  isWorkerActive(workerId: WorkerId | number): boolean {
    return isWorkerIdActive(this.activeWorkers, parseWorkerId(workerId));
  }

  worker(workerId: WorkerId | number): Worker {
    return new Worker(parseWorkerId(workerId), this.rpc, {
      proxyEndpoint: this.proxyAddr,
      proxyUrl: this.proxyUrl,
    });
  }

  async run<T>(...handlers: ReadonlyArray<WorkerHandler<T>>): Promise<Map<WorkerId, T>> {
    const entries = new Map<WorkerId, WorkerHandler<T>>();
    for (let i = 0; i < handlers.length; i += 1) {
      entries.set(parseWorkerId(i + 1), handlers[i]);
    }

    return this.runWorkers(entries);
  }

  async runWorkers<T>(
    handlers:
      | Readonly<Record<string, WorkerHandler<T>>>
      | ReadonlyMap<WorkerId | number, WorkerHandler<T>>,
  ): Promise<Map<WorkerId, T>> {
    const seenIds = new Set<WorkerId>();
    const entries: Array<[WorkerId, WorkerHandler<T>]> = [];

    if (handlers instanceof Map) {
      for (const [rawId, fn] of handlers.entries()) {
        const wid = parseWorkerId(rawId);
        if (seenIds.has(wid)) {
          throw new ParseError(`duplicate worker id ${wid} in runWorkers`, "handlers");
        }
        seenIds.add(wid);
        entries.push([wid, fn]);
      }
    } else {
      for (const [key, fn] of Object.entries(handlers)) {
        const wid = parseWorkerId(key);
        if (seenIds.has(wid)) {
          throw new ParseError(`duplicate worker id ${wid} in runWorkers`, "handlers");
        }
        seenIds.add(wid);
        entries.push([wid, fn]);
      }
    }

    const active = entries.filter(([wid]) => isWorkerIdActive(this.activeWorkers, wid));
    const results = new Map<WorkerId, T>();
    if (active.length === 0) {
      return results;
    }

    const registered: Array<{
      readonly wid: WorkerId;
      readonly worker: Worker;
      readonly fn: WorkerHandler<T>;
    }> = [];
    let allSettledStarted = false;

    try {
      for (const [wid, fn] of active) {
        const w = this.worker(wid);
        await w.register();
        registered.push({ wid, worker: w, fn });
      }

      allSettledStarted = true;
      const outcomes = await Promise.allSettled(
        registered.map(async ({ wid, worker, fn }) => {
          try {
            const val = await fn(worker);
            results.set(wid, val);
          } finally {
            try {
              await worker.done();
            } catch {
              // Preserve primary callback error if proxy already stopped.
            }
          }
        }),
      );

      for (const outcome of outcomes) {
        if (outcome.status === "rejected") {
          throw outcome.reason;
        }
      }
    } finally {
      if (!allSettledStarted) {
        for (const { worker } of registered) {
          try {
            await worker.done();
          } catch {
            // Preserve primary registration error if proxy already stopped.
          }
        }
      }
    }

    return results;
  }

  close(): void {
    this.rpc.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.close();
  }
}
