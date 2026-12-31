import type { JsonObject } from "./json.ts";
import type {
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
  WorkerId,
} from "./types.ts";

export type {
  ExploreDivergence,
  FaultKind,
  FaultPolicy,
  IsolationLevel,
  NonEmptyCommand,
  ReplayDivergence,
  SamplingStrategy,
  SiteKind,
  SqlFingerprint,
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

export type RunnerCommand = "explore" | "sweep" | "fuzz" | "shrink" | "replay";

export interface CommonRunnerOptions {
  readonly upstream: PostgresEndpoint | string;
  readonly binary?: string;
  readonly setupSql?: string;
  readonly resetSql?: string;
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
