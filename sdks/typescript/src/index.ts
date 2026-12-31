export { resolveBinary } from "./binary.ts";
export { ControlRpcError, ParseError, SidecarError } from "./errors.ts";
export { Harness } from "./harness.ts";
export type { HarnessOptions, WorkerHandler } from "./harness.ts";
export { ControlRpcClient } from "./rpc.ts";
export { DEFAULT_CLI_TIMEOUT_MS, explore, fuzz, replay, shrink, sweep } from "./runner.ts";
export type {
  ChoiceDecision,
  EvolutionInput,
  ExploreDivergence,
  ExploreOptions,
  ExploreResult,
  FaultKind,
  FuzzOptions,
  FuzzResult,
  IsolationLevel,
  NextCommands,
  PreemptionPoint,
  ReplayFailedResult,
  ReplayOptions,
  ReplayOutcome,
  ReplayPassedResult,
  ReplayResult,
  SamplingStrategy,
  ScheduledFault,
  ShrinkOptions,
  ShrinkResult,
  ShrunkSummary,
  SiteKind,
  SweepOptions,
  SweepResult,
  TriggeredFault,
} from "./runner.ts";
export { ProxySidecar } from "./sidecar.ts";
export type {
  FaultPolicy,
  ProxySidecarOptions,
  ReplayDivergence,
  ReplaySidecarOptions,
} from "./sidecar.ts";
export { Worker } from "./worker.ts";
