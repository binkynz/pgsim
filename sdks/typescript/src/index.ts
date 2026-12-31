export { resolveBinary } from "./binary.ts";
export { ControlRpcError, ParseError, SidecarError } from "./errors.ts";
export { Harness } from "./harness.ts";
export type { HarnessOptions, WorkerHandler } from "./harness.ts";
export { ControlRpcClient } from "./rpc.ts";
export { DEFAULT_CLI_TIMEOUT_MS, explore, fuzz, replay, shrink, sweep, verify } from "./runner.ts";
export type {
  AttributionMode,
  ChoiceDecision,
  EvolutionInput,
  ExploreDivergence,
  ExploreOptions,
  ExploreOutcome,
  ExploreResult,
  FaultKind,
  FuzzOptions,
  FuzzOutcome,
  FuzzResult,
  IsolationLevel,
  NextCommands,
  NonEmptyCommand,
  PreemptionPoint,
  ReplayFailedResult,
  ReplayOptions,
  ReplayOutcome,
  ReplayPassedResult,
  ReplayResult,
  SamplingStrategy,
  ScheduledFault,
  ShrinkOptions,
  ShrinkOutcome,
  ShrinkResult,
  ShrunkSummary,
  SiteKind,
  SqlFingerprint,
  SweepOptions,
  SweepOutcome,
  SweepResult,
  TriggeredFault,
  UpstreamTlsMode,
  VerifyEntryResult,
  VerifyFailedEntryResult,
  VerifyFailedResult,
  VerifyOptions,
  VerifyOutcome,
  VerifyPassedEntryResult,
  VerifyPassedResult,
  VerifyResult,
  VerifyTraceStatus,
} from "./runner.ts";
export { ProxySidecar } from "./sidecar.ts";
export type {
  FaultPolicy,
  ProxySidecarOptions,
  ReplayDivergence,
  ReplaySidecarOptions,
} from "./sidecar.ts";
export {
  MAX_EFFECT_LABEL_BYTES,
  MAX_SIM_TIMESTAMP_MICROS,
  MIN_SIM_TIMESTAMP_MICROS,
  VIRTUAL_CLOCK_SEARCH_PATH_SQL,
  parseAttributionMode,
  parseEffectLabel,
  parseExternalFault,
  parseUpstreamTlsMode,
} from "./types.ts";
export type { EffectLabel, ExternalFault } from "./types.ts";
export { Worker } from "./worker.ts";
