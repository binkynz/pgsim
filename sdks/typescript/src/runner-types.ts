import type { JsonObject } from "./json.ts";
import type {
  AttributionMode,
  ChoiceDomain,
  ExploreDivergence,
  FaultKind,
  FaultPolicy,
  IsolationLevel,
  PostgresEndpoint,
  ReplayDivergence,
  SamplingStrategy,
  SiteKind,
  SqlFingerprint,
  StepIndex,
  UpstreamTlsMode,
  VerifyTraceStatus,
  WorkerId,
} from "./types.ts";

export type {
  AttributionMode,
  ExploreDivergence,
  FaultKind,
  FaultPolicy,
  IsolationLevel,
  NonEmptyCommand,
  ReplayDivergence,
  SamplingStrategy,
  SiteKind,
  SqlFingerprint,
  UpstreamTlsMode,
  VerifyTraceStatus,
} from "./types.ts";

export interface ScheduledFault {
  readonly worker: WorkerId;
  readonly site_index: number;
  readonly kind: FaultKind;
}

export interface TriggeredFault {
  readonly worker: WorkerId;
  readonly site_index: number;
  readonly kind: FaultKind;
  readonly site_kind?: SiteKind;
  readonly sql_fingerprint?: SqlFingerprint;
  readonly isolation?: IsolationLevel;
}

export interface ChoiceDecision {
  readonly index: number;
  readonly worker: WorkerId;
  readonly domain_len: ChoiceDomain;
  readonly value: number;
}

export interface PreemptionPoint {
  readonly step: StepIndex;
  readonly next_worker: WorkerId;
}

export interface NextCommands {
  readonly inspect: string;
  readonly replay: string;
  readonly shrink: string;
}

export interface EvolutionInput {
  readonly seed: number;
  readonly max_preemptions: number;
  readonly yield_budget: number;
  readonly faults: readonly ScheduledFault[];
  readonly choice_prefix: readonly number[];
  readonly preemption_overrides: Readonly<Record<string, WorkerId>>;
}

export type ExploreOutcome = "all_passed" | "failure_found";
export type SweepOutcome = "all_passed" | "baseline_failed" | "failure_found";
export type FuzzOutcome = "all_passed" | "failure_found";
export type ShrinkOutcome = "reproduced" | "not_reproduced";
export type ReplayOutcome = "passed" | "failed";
export type VerifyOutcome = "passed" | "failed";

export type ShrunkSummary =
  | {
      readonly outcome: "reproduced";
      readonly initialSize: number;
      readonly finalSize: number;
      readonly evaluations: number;
      readonly workers: readonly WorkerId[];
      readonly faults: readonly ScheduledFault[];
      readonly preemptions: readonly PreemptionPoint[];
      readonly choices: readonly ChoiceDecision[];
    }
  | {
      readonly outcome: "not_reproduced";
      readonly initialSize: number;
      readonly evaluations: number;
    };

export type RunnerCommand = "explore" | "sweep" | "fuzz" | "shrink" | "replay" | "verify";

export interface CommonRunnerOptions {
  readonly upstream: PostgresEndpoint | string;
  readonly binary?: string;
  readonly setupSql?: string;
  readonly resetSql?: string;
  readonly attribution?: AttributionMode;
  /**
   * Initial virtual UTC timestamp in microseconds since the Unix epoch.
   * Accepts a safe integer `number` or a `bigint` in `MIN_SIM_TIMESTAMP_MICROS..=MAX_SIM_TIMESTAMP_MICROS`.
   */
  readonly clockInitialUs?: number | bigint;
  /**
   * Automatic virtual clock increment in microseconds applied after every completed step.
   * Accepts a non-negative safe integer `number` or a `bigint` in `0n..=u64::MAX`.
   */
  readonly clockStepUs?: number | bigint;
  /**
   * Upstream TLS mode for proxy-to-PostgreSQL and control connections.
   */
  readonly upstreamTls?: UpstreamTlsMode;
  /**
   * Optional PEM root CA bundle for `upstreamTls: "verify_ca" | "verify_full"`.
   */
  readonly upstreamCaCert?: string;
  /**
   * PEM certificate chain for client-facing TLS termination (requires `clientTlsKey`).
   */
  readonly clientTlsCert?: string;
  /**
   * PEM private key for client-facing TLS termination (requires `clientTlsCert`).
   */
  readonly clientTlsKey?: string;
  /**
   * Optional repeatable external side-effect fault schedules in
   * `<worker>:<occurrence>:<fault>` or `<worker>:<label>:<occurrence>:<fault>` format.
   */
  readonly externalFaults?: readonly string[];
  readonly traceOut?: string;
  readonly extraArgs?: readonly string[];
  readonly env?: Readonly<Record<string, string | undefined>>;
  readonly cwd?: string;
  /**
   * Maximum execution time in milliseconds. Defaults to `DEFAULT_CLI_TIMEOUT_MS` (120,000ms).
   */
  readonly timeoutMs?: number;
}

/**
 * Options for invoking `pgsim explore`.
 */
export interface ExploreOptions extends CommonRunnerOptions {
  readonly maxChoiceDepth?: number;
  readonly maxChoiceRuns?: number;
  readonly maxPreemptions?: number;
  readonly maxDporRuns?: number;
  readonly maxSteps?: number;
  readonly divergence?: ExploreDivergence;
  readonly autoShrink?: boolean;
}

/**
 * Structured result parsed from `pgsim explore`.
 */
export interface ExploreResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly outcome: ExploreOutcome;
  readonly durationMs: number;
  readonly runsExecuted: number;
  readonly prunedBranches?: number;
  readonly divergedBranches?: number;
  readonly runIndex?: number;
  readonly reason?: string;
  readonly choices: readonly ChoiceDecision[];
  readonly traceOut?: string;
  readonly observedSiteCount: number;
  readonly deadlocks: readonly (readonly WorkerId[])[];
  readonly coverageFeatures: number;
  readonly harnessStdoutTail?: string;
  readonly harnessStderrTail?: string;
  readonly harnessExitCode?: number;
  readonly nextCommands?: NextCommands;
  readonly shrunk?: ShrunkSummary;
  readonly stderr: string;
  readonly raw: JsonObject;
}

/**
 * Options for invoking `pgsim sweep`.
 */
export interface SweepOptions extends CommonRunnerOptions {
  readonly seed?: number;
  readonly maxPreemptions?: number;
  readonly yieldBudget?: number;
  readonly faultKinds?: readonly FaultKind[];
  readonly faultPolicy?: FaultPolicy;
  readonly maxFaults?: number;
  readonly workers?: readonly (WorkerId | number | string)[];
  readonly siteKinds?: readonly SiteKind[];
  readonly fingerprints?: readonly (SqlFingerprint | string)[];
  readonly sampling?: SamplingStrategy;
  readonly includeTxControl?: boolean;
  readonly autoShrink?: boolean;
}

/**
 * Structured result parsed from `pgsim sweep`.
 */
export interface SweepResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly outcome: SweepOutcome;
  readonly durationMs: number;
  readonly faultsTested: number;
  readonly reason?: string;
  readonly fault?: ScheduledFault;
  readonly triggeredFault?: TriggeredFault;
  readonly traceOut?: string;
  readonly observedSiteCount: number;
  readonly faultsFired: readonly ScheduledFault[];
  readonly deadlocks: readonly (readonly WorkerId[])[];
  readonly coverageFeatures: number;
  readonly harnessStdoutTail?: string;
  readonly harnessStderrTail?: string;
  readonly harnessExitCode?: number;
  readonly nextCommands?: NextCommands;
  readonly shrunk?: ShrunkSummary;
  readonly stderr: string;
  readonly raw: JsonObject;
}

/**
 * Options for invoking `pgsim fuzz`.
 */
export interface FuzzOptions extends CommonRunnerOptions {
  readonly seed?: number;
  readonly maxIterations?: number;
  readonly initialSeeds?: number;
  readonly maxFaults?: number;
  readonly faultKinds?: readonly FaultKind[];
  readonly faultPolicy?: FaultPolicy;
  readonly maxPreemptions?: number;
  readonly yieldBudget?: number;
  readonly autoShrink?: boolean;
}

/**
 * Structured result parsed from `pgsim fuzz`.
 */
export interface FuzzResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly outcome: FuzzOutcome;
  readonly durationMs: number;
  readonly runsExecuted: number;
  readonly runsAttempted: number;
  readonly corpusSize?: number;
  readonly coverageFeatures: number;
  readonly runIndex?: number;
  readonly reason?: string;
  readonly input?: EvolutionInput;
  readonly traceOut?: string;
  readonly observedSiteCount: number;
  readonly faultsFired: readonly ScheduledFault[];
  readonly deadlocks: readonly (readonly WorkerId[])[];
  readonly choices: readonly ChoiceDecision[];
  readonly harnessStdoutTail?: string;
  readonly harnessStderrTail?: string;
  readonly harnessExitCode?: number;
  readonly nextCommands?: NextCommands;
  readonly shrunk?: ShrunkSummary;
  readonly stderr: string;
  readonly raw: JsonObject;
}

/**
 * Options for invoking `pgsim shrink`.
 */
export interface ShrinkOptions extends CommonRunnerOptions {
  readonly yieldBudget?: number;
  readonly faultPolicy?: FaultPolicy;
}

/**
 * Structured result parsed from `pgsim shrink`.
 */
export interface ShrinkResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly outcome: ShrinkOutcome;
  readonly durationMs: number;
  readonly initialSize: number;
  readonly finalSize?: number;
  readonly evaluations: number;
  readonly workers: readonly WorkerId[];
  readonly faults: readonly ScheduledFault[];
  readonly preemptions: readonly PreemptionPoint[];
  readonly choices: readonly ChoiceDecision[];
  readonly traceOut?: string;
  readonly nextCommands?: NextCommands;
  readonly stderr: string;
  readonly raw: JsonObject;
}

/**
 * Options for invoking one-shot `pgsim replay <trace> -- <cmd>`.
 */
export interface ReplayOptions extends CommonRunnerOptions {
  readonly divergence?: ReplayDivergence;
  readonly faultPolicy?: FaultPolicy;
}

interface ReplayResultBase {
  readonly exitCode: number;
  readonly durationMs: number;
  readonly observedSiteCount: number;
  readonly faultsFired: readonly ScheduledFault[];
  readonly deadlocks: readonly (readonly WorkerId[])[];
  readonly choices: readonly ChoiceDecision[];
  readonly coverageFeatures: number;
  readonly stderr: string;
  readonly raw: JsonObject;
}

/**
 * Passing result parsed from one-shot `pgsim replay <trace> -- <cmd>`.
 */
export interface ReplayPassedResult extends ReplayResultBase {
  readonly ok: true;
  readonly outcome: "passed";
}

/**
 * Failing result parsed from one-shot `pgsim replay <trace> -- <cmd>`.
 */
export interface ReplayFailedResult extends ReplayResultBase {
  readonly ok: false;
  readonly outcome: "failed";
  readonly reason: string;
  readonly traceOut?: string;
  readonly harnessStdoutTail?: string;
  readonly harnessStderrTail?: string;
  readonly harnessExitCode?: number;
  readonly nextCommands?: NextCommands;
}

/**
 * Discriminated union result parsed from one-shot `pgsim replay <trace> -- <cmd>`.
 */
export type ReplayResult = ReplayPassedResult | ReplayFailedResult;

/**
 * Options for invoking `pgsim verify <trace_dir> -- <cmd>`.
 *
 * `upstream` may be omitted to rely on the CLI's `DATABASE_URL` environment variable fallback.
 */
export interface VerifyOptions extends Omit<CommonRunnerOptions, "upstream" | "traceOut"> {
  readonly upstream?: PostgresEndpoint | string;
  readonly divergence?: ReplayDivergence;
  readonly faultPolicy?: FaultPolicy;
  readonly failFast?: boolean;
}

interface VerifyEntryResultBase {
  readonly name: string;
  readonly path: string;
  readonly durationMs: number;
  readonly observedSiteCount: number;
  readonly faultsFired: readonly ScheduledFault[];
  readonly deadlocks: readonly (readonly WorkerId[])[];
  readonly choices: readonly ChoiceDecision[];
  readonly coverageFeatures: number;
}

/**
 * Passing per-trace replay result reported by `pgsim verify`.
 */
export interface VerifyPassedEntryResult extends VerifyEntryResultBase {
  readonly status: "passed";
}

/**
 * Failing, diverged, or errored per-trace replay result reported by `pgsim verify`.
 */
export interface VerifyFailedEntryResult extends VerifyEntryResultBase {
  readonly status: "failed" | "diverged" | "error";
  readonly reason: string;
  readonly harnessStdoutTail?: string;
  readonly harnessStderrTail?: string;
  readonly harnessExitCode?: number;
}

/**
 * Discriminated union per-trace replay result reported by `pgsim verify`.
 */
export type VerifyEntryResult = VerifyPassedEntryResult | VerifyFailedEntryResult;

interface VerifyResultBase {
  readonly durationMs: number;
  readonly tracesReplayed: number;
  readonly passedCount: number;
  readonly stderr: string;
  readonly raw: JsonObject;
}

/**
 * Passing result parsed from `pgsim verify <trace_dir> -- <cmd>`.
 */
export interface VerifyPassedResult extends VerifyResultBase {
  readonly ok: true;
  readonly outcome: "passed";
  readonly exitCode: 0;
  readonly failedCount: 0;
  readonly results: readonly VerifyPassedEntryResult[];
}

/**
 * Failing result parsed from `pgsim verify <trace_dir> -- <cmd>`.
 */
export interface VerifyFailedResult extends VerifyResultBase {
  readonly ok: false;
  readonly outcome: "failed";
  readonly exitCode: 1 | 3;
  readonly failedCount: number;
  readonly results: readonly VerifyEntryResult[];
}

/**
 * Discriminated union result parsed from `pgsim verify <trace_dir> -- <cmd>`.
 */
export type VerifyResult = VerifyPassedResult | VerifyFailedResult;
