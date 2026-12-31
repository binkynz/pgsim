import { ParseError } from "./errors.ts";
import { isNonNegativeSafeInteger, isPositiveSafeInteger, isU32Integer } from "./json.ts";
import type {
  CommonRunnerOptions,
  ExploreOptions,
  FuzzOptions,
  ReplayOptions,
  ShrinkOptions,
  SweepOptions,
  VerifyOptions,
} from "./runner-types.ts";
import {
  MAX_WORKER_ID,
  parseAttributionMode,
  parseClockDelta,
  parseExploreDivergence,
  parseExternalFaultSpecs,
  parseExtraArgs,
  parseFaultKind,
  parseFaultPolicy,
  parseNonEmptyCommand,
  parseNonEmptyPath,
  parseReplayDivergence,
  parseSamplingStrategy,
  parseSimTimestamp,
  parseSiteKind,
  parseSqlFingerprintCli,
  parseTlsConfig,
  parseWorkerIdCli,
  validatePositiveTimeout,
} from "./types.ts";
import type {
  FaultKind,
  NonEmptyCommand,
  ParsedTlsConfig,
  PostgresEndpoint,
  SiteKind,
  WorkerId,
} from "./types.ts";
import { formatPostgresEndpoint, resolveUpstreamEndpoint } from "./url.ts";

type BaseRunnerOptions = Omit<CommonRunnerOptions, "upstream" | "traceOut"> & {
  readonly upstream?: PostgresEndpoint | string;
};

function parseFaultKindsOption(faultKinds: readonly FaultKind[]): readonly FaultKind[] {
  return faultKinds.map((kind) => parseFaultKind(kind, "faultKinds"));
}

function parseSiteKindsOption(siteKinds: readonly SiteKind[]): readonly SiteKind[] {
  return siteKinds.map((kind) => parseSiteKind(kind, "siteKinds"));
}

function parseBaseOptions(options: BaseRunnerOptions): {
  readonly upstreamUrl: string | undefined;
  readonly tls: ParsedTlsConfig;
  readonly externalFaults: readonly string[];
} {
  const upstreamUrl =
    options.upstream !== undefined
      ? formatPostgresEndpoint(resolveUpstreamEndpoint(options.upstream))
      : undefined;
  if (options.setupSql !== undefined && typeof options.setupSql !== "string") {
    throw new ParseError("setupSql must be a string", "setupSql");
  }
  if (options.resetSql !== undefined && typeof options.resetSql !== "string") {
    throw new ParseError("resetSql must be a string", "resetSql");
  }
  if (options.attribution !== undefined) {
    parseAttributionMode(options.attribution);
  }
  if (options.clockInitialUs !== undefined) {
    parseSimTimestamp(options.clockInitialUs, "clockInitialUs");
  }
  if (options.clockStepUs !== undefined) {
    parseClockDelta(options.clockStepUs, "clockStepUs");
  }
  const tls = parseTlsConfig(options);
  const externalFaults =
    options.externalFaults !== undefined
      ? parseExternalFaultSpecs(options.externalFaults, "externalFaults")
      : [];
  if (options.extraArgs !== undefined) {
    parseExtraArgs(options.extraArgs, "extraArgs");
  }
  if (options.timeoutMs !== undefined) {
    validatePositiveTimeout(options.timeoutMs, "timeoutMs");
  }

  return { upstreamUrl, tls, externalFaults };
}

function parseCommonOptions(options: CommonRunnerOptions): {
  readonly upstreamUrl: string;
  readonly tls: ParsedTlsConfig;
  readonly externalFaults: readonly string[];
} {
  const upstreamUrl = formatPostgresEndpoint(resolveUpstreamEndpoint(options.upstream));
  const { tls, externalFaults } = parseBaseOptions({ ...options, upstream: undefined });
  if (options.traceOut !== undefined) {
    parseNonEmptyPath(options.traceOut, "traceOut");
  }

  return { upstreamUrl, tls, externalFaults };
}

function appendBaseArgs(
  args: string[],
  upstreamUrl: string | undefined,
  tls: ParsedTlsConfig,
  externalFaults: readonly string[],
  options: BaseRunnerOptions,
): void {
  if (upstreamUrl !== undefined) {
    args.push("--upstream", upstreamUrl);
  }
  if (options.setupSql !== undefined) {
    args.push("--setup-sql", options.setupSql);
  }
  if (options.resetSql !== undefined) {
    args.push("--reset-sql", options.resetSql);
  }
  if (options.attribution !== undefined) {
    args.push("--attribution", options.attribution);
  }
  if (options.clockInitialUs !== undefined) {
    args.push(
      "--clock-initial-us",
      parseSimTimestamp(options.clockInitialUs, "clockInitialUs").toString(10),
    );
  }
  if (options.clockStepUs !== undefined) {
    args.push("--clock-step-us", parseClockDelta(options.clockStepUs, "clockStepUs").toString(10));
  }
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
  for (const externalFault of externalFaults) {
    args.push("--external-fault", externalFault);
  }
}

function appendExtraArgs(args: string[], options: BaseRunnerOptions): void {
  for (const extra of options.extraArgs ?? []) {
    args.push(extra);
  }
}

function appendCommonArgs(
  args: string[],
  upstreamUrl: string,
  tls: ParsedTlsConfig,
  externalFaults: readonly string[],
  options: CommonRunnerOptions,
): void {
  appendBaseArgs(args, upstreamUrl, tls, externalFaults, options);
  if (options.traceOut !== undefined) {
    args.push("--trace-out", options.traceOut);
  }
  appendExtraArgs(args, options);
}

function pushNonNegativeInt(args: string[], flag: string, value: number, field: string): void {
  if (!isNonNegativeSafeInteger(value)) {
    throw new ParseError(`${field} must be a non-negative safe integer, got ${String(value)}`, field);
  }
  args.push(flag, String(value));
}

function pushPositiveInt(args: string[], flag: string, value: number, field: string): void {
  if (!isPositiveSafeInteger(value)) {
    throw new ParseError(`${field} must be a safe integer >= 1, got ${String(value)}`, field);
  }
  args.push(flag, String(value));
}

function pushU32Int(args: string[], flag: string, value: number, field: string): void {
  if (!isU32Integer(value)) {
    throw new ParseError(`${field} must be an integer in 0..=${MAX_WORKER_ID}, got ${String(value)}`, field);
  }
  args.push(flag, String(value));
}

export function buildExploreArgs(
  command: NonEmptyCommand | readonly string[],
  options: ExploreOptions,
): string[] {
  const parsedCommand = parseNonEmptyCommand(command);
  const { upstreamUrl, tls, externalFaults } = parseCommonOptions(options);
  const args: string[] = ["explore"];

  if (options.maxChoiceDepth !== undefined) {
    pushNonNegativeInt(args, "--max-choice-depth", options.maxChoiceDepth, "maxChoiceDepth");
  }
  if (options.maxChoiceRuns !== undefined) {
    pushPositiveInt(args, "--max-choice-runs", options.maxChoiceRuns, "maxChoiceRuns");
  }
  if (options.maxPreemptions !== undefined) {
    pushU32Int(args, "--max-preemptions", options.maxPreemptions, "maxPreemptions");
  }
  if (options.maxDporRuns !== undefined) {
    pushPositiveInt(args, "--max-dpor-runs", options.maxDporRuns, "maxDporRuns");
  }
  if (options.maxSteps !== undefined) {
    pushPositiveInt(args, "--max-steps", options.maxSteps, "maxSteps");
  }
  if (options.divergence !== undefined) {
    args.push("--divergence", parseExploreDivergence(options.divergence));
  }
  if (options.autoShrink !== undefined) {
    if (typeof options.autoShrink !== "boolean") {
      throw new ParseError("autoShrink must be a boolean", "autoShrink");
    }
    if (options.autoShrink) {
      args.push("--auto-shrink");
    }
  }

  appendCommonArgs(args, upstreamUrl, tls, externalFaults, options);
  args.push("--", ...parsedCommand);

  return args;
}

export function buildSweepArgs(
  command: NonEmptyCommand | readonly string[],
  options: SweepOptions,
): string[] {
  const parsedCommand = parseNonEmptyCommand(command);
  const { upstreamUrl, tls, externalFaults } = parseCommonOptions(options);
  const args: string[] = ["sweep"];

  if (options.seed !== undefined) {
    pushNonNegativeInt(args, "--seed", options.seed, "seed");
  }
  if (options.maxPreemptions !== undefined) {
    pushU32Int(args, "--max-preemptions", options.maxPreemptions, "maxPreemptions");
  }
  if (options.yieldBudget !== undefined) {
    pushPositiveInt(args, "--yield-budget", options.yieldBudget, "yieldBudget");
  }
  if (options.faultKinds !== undefined) {
    for (const faultKind of parseFaultKindsOption(options.faultKinds)) {
      args.push("--fault-kind", faultKind);
    }
  }
  if (options.faultPolicy !== undefined) {
    args.push("--fault-policy", parseFaultPolicy(options.faultPolicy));
  }
  if (options.maxFaults !== undefined) {
    pushNonNegativeInt(args, "--max-faults", options.maxFaults, "maxFaults");
  }
  for (const rawWorker of options.workers ?? []) {
    let workerId: WorkerId;
    try {
      workerId = parseWorkerIdCli(rawWorker, "workers");
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new ParseError(`invalid workers entry: ${msg}`, "workers");
    }
    args.push("--worker", String(workerId));
  }
  if (options.siteKinds !== undefined) {
    for (const siteKind of parseSiteKindsOption(options.siteKinds)) {
      args.push("--site-kind", siteKind);
    }
  }
  for (const rawFingerprint of options.fingerprints ?? []) {
    args.push("--fingerprint", parseSqlFingerprintCli(rawFingerprint, "fingerprints"));
  }
  if (options.sampling !== undefined) {
    args.push("--sampling", parseSamplingStrategy(options.sampling));
  }
  if (options.includeTxControl !== undefined) {
    if (typeof options.includeTxControl !== "boolean") {
      throw new ParseError("includeTxControl must be a boolean", "includeTxControl");
    }
    if (options.includeTxControl) {
      args.push("--include-tx-control");
    }
  }
  if (options.autoShrink !== undefined) {
    if (typeof options.autoShrink !== "boolean") {
      throw new ParseError("autoShrink must be a boolean", "autoShrink");
    }
    if (options.autoShrink) {
      args.push("--auto-shrink");
    }
  }

  appendCommonArgs(args, upstreamUrl, tls, externalFaults, options);
  args.push("--", ...parsedCommand);

  return args;
}

export function buildFuzzArgs(
  command: NonEmptyCommand | readonly string[],
  options: FuzzOptions,
): string[] {
  const parsedCommand = parseNonEmptyCommand(command);
  const { upstreamUrl, tls, externalFaults } = parseCommonOptions(options);
  const args: string[] = ["fuzz"];

  if (options.seed !== undefined) {
    pushNonNegativeInt(args, "--seed", options.seed, "seed");
  }
  if (options.maxIterations !== undefined) {
    pushPositiveInt(args, "--max-iterations", options.maxIterations, "maxIterations");
  }
  if (options.initialSeeds !== undefined) {
    pushNonNegativeInt(args, "--initial-seeds", options.initialSeeds, "initialSeeds");
  }
  if (options.maxFaults !== undefined) {
    pushNonNegativeInt(args, "--max-faults", options.maxFaults, "maxFaults");
  }
  if (options.faultKinds !== undefined) {
    for (const faultKind of parseFaultKindsOption(options.faultKinds)) {
      args.push("--fault-kind", faultKind);
    }
  }
  if (options.faultPolicy !== undefined) {
    args.push("--fault-policy", parseFaultPolicy(options.faultPolicy));
  }
  if (options.maxPreemptions !== undefined) {
    pushU32Int(args, "--max-preemptions", options.maxPreemptions, "maxPreemptions");
  }
  if (options.yieldBudget !== undefined) {
    pushPositiveInt(args, "--yield-budget", options.yieldBudget, "yieldBudget");
  }
  if (options.autoShrink !== undefined) {
    if (typeof options.autoShrink !== "boolean") {
      throw new ParseError("autoShrink must be a boolean", "autoShrink");
    }
    if (options.autoShrink) {
      args.push("--auto-shrink");
    }
  }

  appendCommonArgs(args, upstreamUrl, tls, externalFaults, options);
  args.push("--", ...parsedCommand);

  return args;
}

function positionalTracePathArg(tracePath: string): string {
  return tracePath.startsWith("-") ? `./${tracePath}` : tracePath;
}

export function buildShrinkArgs(
  tracePath: string,
  command: NonEmptyCommand | readonly string[],
  options: ShrinkOptions,
): string[] {
  const validatedTracePath = parseNonEmptyPath(tracePath, "tracePath");
  const parsedCommand = parseNonEmptyCommand(command);
  const { upstreamUrl, tls, externalFaults } = parseCommonOptions(options);
  const args: string[] = ["shrink", positionalTracePathArg(validatedTracePath)];

  if (options.yieldBudget !== undefined) {
    pushPositiveInt(args, "--yield-budget", options.yieldBudget, "yieldBudget");
  }
  if (options.faultPolicy !== undefined) {
    args.push("--fault-policy", parseFaultPolicy(options.faultPolicy));
  }

  appendCommonArgs(args, upstreamUrl, tls, externalFaults, options);
  args.push("--", ...parsedCommand);

  return args;
}

export function buildReplayArgs(
  tracePath: string,
  command: NonEmptyCommand | readonly string[],
  options: ReplayOptions,
): string[] {
  const validatedTracePath = parseNonEmptyPath(tracePath, "tracePath");
  const parsedCommand = parseNonEmptyCommand(command);
  const { upstreamUrl, tls, externalFaults } = parseCommonOptions(options);
  const args: string[] = ["replay", positionalTracePathArg(validatedTracePath)];

  if (options.divergence !== undefined) {
    args.push("--divergence", parseReplayDivergence(options.divergence));
  }
  if (options.faultPolicy !== undefined) {
    args.push("--fault-policy", parseFaultPolicy(options.faultPolicy));
  }

  appendCommonArgs(args, upstreamUrl, tls, externalFaults, options);
  args.push("--", ...parsedCommand);

  return args;
}

export function buildVerifyArgs(
  traceDir: string,
  command: NonEmptyCommand | readonly string[],
  options: VerifyOptions = {},
): string[] {
  const validatedTraceDir = parseNonEmptyPath(traceDir, "traceDir");
  const parsedCommand = parseNonEmptyCommand(command);
  const { upstreamUrl, tls, externalFaults } = parseBaseOptions(options);
  const args: string[] = ["verify", positionalTracePathArg(validatedTraceDir)];

  if (options.divergence !== undefined) {
    args.push("--divergence", parseReplayDivergence(options.divergence));
  }
  if (options.faultPolicy !== undefined) {
    args.push("--fault-policy", parseFaultPolicy(options.faultPolicy));
  }
  if (options.failFast !== undefined) {
    if (typeof options.failFast !== "boolean") {
      throw new ParseError("failFast must be a boolean", "failFast");
    }
    if (options.failFast) {
      args.push("--fail-fast");
    }
  }

  appendBaseArgs(args, upstreamUrl, tls, externalFaults, options);
  appendExtraArgs(args, options);
  args.push("--", ...parsedCommand);

  return args;
}
