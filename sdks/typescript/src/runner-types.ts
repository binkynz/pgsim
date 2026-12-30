import type { JsonObject } from "./json.ts";
import type {
  ChoiceDomain,
  ExploreDivergence,
  FaultKind,
  FaultPolicy,
  IsolationLevel,
  PostgresEndpoint,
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
  SamplingStrategy,
  SiteKind,
  SqlFingerprint,
} from "./types.ts";

/**
 * Backward-compatible alias for {@link SamplingStrategy}.
 */
export type SweepSamplingStrategy = SamplingStrategy;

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
  readonly domain: ChoiceDomain;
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

export type ExploreStatus = "all_passed" | "failure_found";
export type SweepStatus = "all_passed" | "baseline_failed" | "failure_found";
export type FuzzStatus = "all_passed" | "failure_found";
export type ShrinkOutcome = "reproduced" | "not_reproduced";

export type RunnerCommand = "explore" | "sweep" | "fuzz" | "shrink";

export interface CommonRunnerOptions {
  readonly upstream: PostgresEndpoint | string;
  readonly binary?: string;
  readonly resetSql?: string;
  readonly traceOut?: string;
  readonly extraArgs?: readonly string[];
  readonly env?: Readonly<Record<string, string | undefined>>;
  readonly cwd?: string;
  readonly timeoutMs?: number;
}

/**
 * Options for invoking `pgsim explore --json`.
 */
export interface ExploreOptions extends CommonRunnerOptions {
  readonly maxChoiceDepth?: number;
  readonly maxChoiceRuns?: number;
  readonly maxPreemptions?: number;
  readonly maxDporRuns?: number;
  readonly maxSteps?: number;
  readonly divergence?: ExploreDivergence;
}

/**
 * Structured result parsed from `pgsim explore --json`.
 */
export interface ExploreResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly outcome: ExploreStatus;
  readonly status: ExploreStatus;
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
  readonly stderr: string;
  readonly raw: JsonObject;
}

/**
 * Options for invoking `pgsim sweep --json`.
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
}

/**
 * Structured result parsed from `pgsim sweep --json`.
 */
export interface SweepResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly outcome: SweepStatus;
  readonly status: SweepStatus;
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
  readonly stderr: string;
  readonly raw: JsonObject;
}

/**
 * Options for invoking `pgsim fuzz --json`.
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
}

/**
 * Structured result parsed from `pgsim fuzz --json`.
 */
export interface FuzzResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly outcome: FuzzStatus;
  readonly status: FuzzStatus;
  readonly durationMs: number;
  readonly runsExecuted: number;
  readonly runsAttempted: number;
  readonly corpusSize?: number;
  readonly totalFeatures: number;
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
  readonly stderr: string;
  readonly raw: JsonObject;
}

/**
 * Options for invoking `pgsim shrink --json`.
 */
export interface ShrinkOptions extends CommonRunnerOptions {
  readonly yieldBudget?: number;
  readonly faultPolicy?: FaultPolicy;
}

/**
 * Structured result parsed from `pgsim shrink --json`.
 */
export interface ShrinkResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly outcome: ShrinkOutcome;
  readonly reproduced: boolean;
  readonly durationMs: number;
  readonly initialSize: number;
  readonly finalSize: number;
  readonly evaluations: number;
  readonly workers: readonly WorkerId[];
  readonly faults: readonly ScheduledFault[];
  readonly preemptions: readonly PreemptionPoint[];
  readonly choices: readonly ChoiceDecision[];
  readonly traceOut?: string;
  readonly harnessStdoutTail?: string;
  readonly harnessStderrTail?: string;
  readonly harnessExitCode?: number;
  readonly nextCommands?: NextCommands;
  readonly stderr: string;
  readonly raw: JsonObject;
}
