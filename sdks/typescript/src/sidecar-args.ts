import { ParseError } from "./errors.ts";
import { isNonNegativeSafeInteger, isPositiveSafeInteger, isU32Integer } from "./json.ts";
import {
  MAX_WORKER_ID,
  parseAttributionMode,
  parseClockDelta,
  parseExternalFaultSpecs,
  parseExtraArgs,
  parseFaultPolicy,
  parseFaultSpec,
  parseNonEmptyPath,
  parseReplayDivergence,
  parseSimTimestamp,
  parseTlsConfig,
} from "./types.ts";
import type {
  AttributionMode,
  FaultPolicy,
  ParsedTlsConfig,
  ReplayDivergence,
  UpstreamTlsMode,
} from "./types.ts";
import {
  formatListenAddress,
  formatPostgresEndpoint,
  parseListenAddress,
  resolveUpstreamEndpoint,
} from "./url.ts";
import type { ListenAddress, PostgresEndpoint } from "./url.ts";

export type { AttributionMode, FaultPolicy, ReplayDivergence, UpstreamTlsMode } from "./types.ts";

export type SidecarMode =
  | {
      readonly kind: "proxy";
      readonly upstream: PostgresEndpoint;
      readonly listen?: ListenAddress | string;
      readonly rpcListen?: ListenAddress | string;
      readonly seed?: number;
      readonly maxPreemptions?: number;
      readonly yieldBudget?: number;
      readonly faults?: readonly string[];
      readonly faultPolicy?: FaultPolicy;
      readonly attribution?: AttributionMode;
      readonly clockInitialUs?: number | bigint;
      readonly clockStepUs?: number | bigint;
      readonly upstreamTls?: UpstreamTlsMode;
      readonly upstreamCaCert?: string;
      readonly clientTlsCert?: string;
      readonly clientTlsKey?: string;
      readonly externalFaults?: readonly string[];
      readonly setupSql?: string;
      readonly resetSql?: string;
      readonly traceOut?: string;
      readonly extraArgs?: readonly string[];
    }
  | {
      readonly kind: "replay";
      readonly tracePath: string;
      readonly upstream: PostgresEndpoint;
      readonly listen?: ListenAddress | string;
      readonly rpcListen?: ListenAddress | string;
      readonly faultPolicy?: FaultPolicy;
      readonly attribution?: AttributionMode;
      readonly clockInitialUs?: number | bigint;
      readonly clockStepUs?: number | bigint;
      readonly upstreamTls?: UpstreamTlsMode;
      readonly upstreamCaCert?: string;
      readonly clientTlsCert?: string;
      readonly clientTlsKey?: string;
      readonly externalFaults?: readonly string[];
      readonly setupSql?: string;
      readonly resetSql?: string;
      readonly divergence?: ReplayDivergence;
      readonly traceOut?: string;
      readonly extraArgs?: readonly string[];
    };

export interface ProxySidecarOptions {
  readonly binary?: string;
  readonly listen?: ListenAddress | string;
  readonly rpcListen?: ListenAddress | string;
  readonly seed?: number;
  readonly maxPreemptions?: number;
  readonly yieldBudget?: number;
  readonly faults?: readonly string[];
  readonly faultPolicy?: FaultPolicy;
  readonly attribution?: AttributionMode;
  readonly clockInitialUs?: number | bigint;
  readonly clockStepUs?: number | bigint;
  readonly upstreamTls?: UpstreamTlsMode;
  readonly upstreamCaCert?: string;
  readonly clientTlsCert?: string;
  readonly clientTlsKey?: string;
  readonly externalFaults?: readonly string[];
  readonly setupSql?: string;
  readonly resetSql?: string;
  readonly traceOut?: string;
  readonly extraArgs?: readonly string[];
  readonly startupTimeoutMs?: number;
  readonly shutdownTimeoutMs?: number;
}

export interface ReplaySidecarOptions {
  readonly upstream: PostgresEndpoint | string;
  readonly binary?: string;
  readonly listen?: ListenAddress | string;
  readonly rpcListen?: ListenAddress | string;
  readonly faultPolicy?: FaultPolicy;
  readonly attribution?: AttributionMode;
  readonly clockInitialUs?: number | bigint;
  readonly clockStepUs?: number | bigint;
  readonly upstreamTls?: UpstreamTlsMode;
  readonly upstreamCaCert?: string;
  readonly clientTlsCert?: string;
  readonly clientTlsKey?: string;
  readonly externalFaults?: readonly string[];
  readonly setupSql?: string;
  readonly resetSql?: string;
  readonly divergence?: ReplayDivergence;
  readonly traceOut?: string;
  readonly extraArgs?: readonly string[];
  readonly startupTimeoutMs?: number;
  readonly shutdownTimeoutMs?: number;
}

const DEFAULT_LISTEN_ADDR = "127.0.0.1:0";

function parseCommonFields(mode: SidecarMode): {
  readonly upstreamUrl: string;
  readonly listen: string;
  readonly rpcListen: string;
  readonly faultPolicy?: FaultPolicy;
  readonly attribution?: AttributionMode;
  readonly clockInitialUs?: bigint;
  readonly clockStepUs?: bigint;
  readonly tls: ParsedTlsConfig;
  readonly externalFaults: readonly string[];
  readonly setupSql?: string;
  readonly resetSql?: string;
  readonly traceOut?: string;
  readonly extraArgs: readonly string[];
} {
  const upstreamUrl = formatPostgresEndpoint(resolveUpstreamEndpoint(mode.upstream));
  const listen =
    mode.listen !== undefined
      ? formatListenAddress(parseListenAddress(mode.listen, "listen"))
      : DEFAULT_LISTEN_ADDR;
  const rpcListen =
    mode.rpcListen !== undefined
      ? formatListenAddress(parseListenAddress(mode.rpcListen, "rpcListen"))
      : DEFAULT_LISTEN_ADDR;
  const faultPolicy =
    mode.faultPolicy !== undefined ? parseFaultPolicy(mode.faultPolicy) : undefined;
  const attribution =
    mode.attribution !== undefined ? parseAttributionMode(mode.attribution) : undefined;
  const clockInitialUs =
    mode.clockInitialUs !== undefined
      ? parseSimTimestamp(mode.clockInitialUs, "clockInitialUs")
      : undefined;
  const clockStepUs =
    mode.clockStepUs !== undefined ? parseClockDelta(mode.clockStepUs, "clockStepUs") : undefined;
  const tls = parseTlsConfig(mode);
  const externalFaults =
    mode.externalFaults !== undefined
      ? parseExternalFaultSpecs(mode.externalFaults, "externalFaults")
      : [];

  if (mode.setupSql !== undefined && typeof mode.setupSql !== "string") {
    throw new ParseError("setupSql must be a string", "setupSql");
  }
  if (mode.resetSql !== undefined && typeof mode.resetSql !== "string") {
    throw new ParseError("resetSql must be a string", "resetSql");
  }
  if (mode.traceOut !== undefined) {
    parseNonEmptyPath(mode.traceOut, "traceOut");
  }
  if (mode.extraArgs !== undefined) {
    parseExtraArgs(mode.extraArgs, "extraArgs");
  }

  return {
    upstreamUrl,
    listen,
    rpcListen,
    ...(faultPolicy !== undefined ? { faultPolicy } : {}),
    ...(attribution !== undefined ? { attribution } : {}),
    ...(clockInitialUs !== undefined ? { clockInitialUs } : {}),
    ...(clockStepUs !== undefined ? { clockStepUs } : {}),
    tls,
    externalFaults,
    ...(mode.setupSql !== undefined ? { setupSql: mode.setupSql } : {}),
    ...(mode.resetSql !== undefined ? { resetSql: mode.resetSql } : {}),
    ...(mode.traceOut !== undefined ? { traceOut: mode.traceOut } : {}),
    extraArgs: mode.extraArgs ?? [],
  };
}

/**
 * Construct CLI arguments for launching `pgsim proxy` or `pgsim replay`.
 */
export function buildSidecarArgs(mode: SidecarMode): readonly string[] {
  const common = parseCommonFields(mode);
  const args: string[] = [];

  if (mode.kind === "replay") {
    const tracePath = parseNonEmptyPath(mode.tracePath, "tracePath");
    const divergence =
      mode.divergence !== undefined ? parseReplayDivergence(mode.divergence) : undefined;

    args.push(
      "replay",
      tracePath,
      "--listen",
      common.listen,
      "--rpc-listen",
      common.rpcListen,
      "--upstream",
      common.upstreamUrl,
    );
    if (divergence !== undefined) {
      args.push("--divergence", divergence);
    }
  } else {
    args.push(
      "proxy",
      "--listen",
      common.listen,
      "--rpc-listen",
      common.rpcListen,
      "--upstream",
      common.upstreamUrl,
    );

    if (mode.seed !== undefined) {
      if (!isNonNegativeSafeInteger(mode.seed)) {
        throw new ParseError(
          `seed must be a non-negative safe integer, got ${String(mode.seed)}`,
          "seed",
        );
      }
      args.push("--seed", String(mode.seed));
    }
    if (mode.maxPreemptions !== undefined) {
      if (!isU32Integer(mode.maxPreemptions)) {
        throw new ParseError(
          `maxPreemptions must be an integer in 0..=${MAX_WORKER_ID}, got ${String(mode.maxPreemptions)}`,
          "maxPreemptions",
        );
      }
      args.push("--max-preemptions", String(mode.maxPreemptions));
    }
    if (mode.yieldBudget !== undefined) {
      if (!isPositiveSafeInteger(mode.yieldBudget)) {
        throw new ParseError(
          `yieldBudget must be a safe integer >= 1, got ${String(mode.yieldBudget)}`,
          "yieldBudget",
        );
      }
      args.push("--yield-budget", String(mode.yieldBudget));
    }
    if (mode.faults !== undefined) {
      if (!Array.isArray(mode.faults) || !mode.faults.every((f) => typeof f === "string")) {
        throw new ParseError("faults must be an array of strings", "faults");
      }
      for (const fault of mode.faults) {
        args.push("--fault", parseFaultSpec(fault, "faults"));
      }
    }
  }

  if (common.faultPolicy !== undefined) {
    args.push("--fault-policy", common.faultPolicy);
  }
  if (common.attribution !== undefined) {
    args.push("--attribution", common.attribution);
  }
  if (common.clockInitialUs !== undefined) {
    args.push("--clock-initial-us", common.clockInitialUs.toString(10));
  }
  if (common.clockStepUs !== undefined) {
    args.push("--clock-step-us", common.clockStepUs.toString(10));
  }
  if (common.tls.upstreamTls !== undefined) {
    args.push("--upstream-tls", common.tls.upstreamTls);
  }
  if (common.tls.upstreamCaCert !== undefined) {
    args.push("--upstream-ca-cert", common.tls.upstreamCaCert);
  }
  if (common.tls.clientTlsCert !== undefined) {
    args.push("--client-tls-cert", common.tls.clientTlsCert);
  }
  if (common.tls.clientTlsKey !== undefined) {
    args.push("--client-tls-key", common.tls.clientTlsKey);
  }
  for (const externalFault of common.externalFaults) {
    args.push("--external-fault", externalFault);
  }
  if (common.setupSql !== undefined) {
    args.push("--setup-sql", common.setupSql);
  }
  if (common.resetSql !== undefined) {
    args.push("--reset-sql", common.resetSql);
  }
  if (common.traceOut !== undefined) {
    args.push("--trace-out", common.traceOut);
  }
  for (const extra of common.extraArgs) {
    args.push(extra);
  }

  return args;
}
