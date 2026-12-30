export { platformPackageName, resolveBinary } from "./binary.ts";
export { ControlRpcError, ParseError, SidecarError } from "./errors.ts";
export type {
  ControlRpcErrorCode,
  ControlRpcErrorDetails,
  SidecarErrorCode,
  SidecarErrorDetails,
} from "./errors.ts";
export { LineFrameDecoder } from "./framing.ts";
export { Harness } from "./harness.ts";
export type { HarnessOptions, WorkerHandler } from "./harness.ts";
export {
  CLI_SCHEMA_VERSION,
  PROTOCOL_VERSION,
  SDK_VERSION,
  encodeRpcRequestLine,
  parseRpcRequest,
  parseRpcResponse,
  parseSidecarEvent,
} from "./protocol.ts";
export type {
  ChoiceResponse,
  CompletedEvent,
  ErrorDetail,
  ErrorEvent,
  ErrorResponse,
  HelloResponse,
  JsonArray,
  JsonObject,
  JsonPrimitive,
  JsonValue,
  OkResponse,
  ReadyEvent,
  RpcRequest,
  RpcResponse,
  SidecarEvent,
  StatusResponse,
  WorkerState,
} from "./protocol.ts";
export {
  ControlRpcClient,
  DEFAULT_MAX_LINE_BYTES,
  DEFAULT_RPC_TIMEOUT_MS,
} from "./rpc.ts";
export type { ControlRpcOptions, HelloOptions } from "./rpc.ts";
export { explore, fuzz, shrink, sweep } from "./runner.ts";
export type {
  ChoiceDecision,
  EvolutionInput,
  ExploreDivergence,
  ExploreOptions,
  ExploreResult,
  ExploreStatus,
  FaultKind,
  FuzzOptions,
  FuzzResult,
  FuzzStatus,
  IsolationLevel,
  NextCommands,
  PreemptionPoint,
  ScheduledFault,
  ShrinkOptions,
  ShrinkOutcome,
  ShrinkResult,
  SiteKind,
  SweepOptions,
  SweepResult,
  SweepSamplingStrategy,
  SweepStatus,
  TriggeredFault,
} from "./runner.ts";
export {
  DEFAULT_SHUTDOWN_TIMEOUT_MS,
  DEFAULT_STARTUP_TIMEOUT_MS,
  ProxySidecar,
  buildSidecarArgs,
} from "./sidecar.ts";
export type {
  FaultPolicy,
  ProxySidecarOptions,
  ReplayDivergence,
  ReplaySidecarOptions,
  SidecarMode,
} from "./sidecar.ts";
export {
  APP_NAME_PREFIX,
  DEFAULT_POSTGRES_PORT,
  MAX_CHECKPOINT_LABEL_BYTES,
  MAX_TCP_PORT,
  MAX_WORKER_ID,
  choiceRange,
  formatHostPort,
  formatListenAddress,
  formatPostgresEndpoint,
  isWorkerActive,
  parseActiveWorkers,
  parseCheckpointLabel,
  parseChoiceDomain,
  parseExploreDivergence,
  parseFaultKind,
  parseFaultPolicy,
  parseFaultSpec,
  parseHarnessEnv,
  parseHostPort,
  parseIsolationLevel,
  parseListenAddress,
  parseNonEmptyCommand,
  parsePostgresEndpoint,
  parseReplayDivergence,
  parseSamplingStrategy,
  parseSiteKind,
  parseSqlFingerprint,
  parseSqlFingerprintCli,
  parseStepIndex,
  parseWorkerId,
  parseWorkerIdCli,
  rewritePostgresEndpoint,
  workerApplicationName,
} from "./types.ts";
export type {
  ActiveWorkers,
  CheckpointLabel,
  ChoiceDomain,
  HarnessEnv,
  HostPort,
  HostPortInput,
  ListenAddress,
  NonEmptyCommand,
  PostgresEndpoint,
  SamplingStrategy,
  SqlFingerprint,
  StepIndex,
  WorkerId,
} from "./types.ts";
export {
  normalizeHostPort,
  parseAuthorityHostPort,
  rewriteEndpointWithAppName,
} from "./url.ts";
export { Worker } from "./worker.ts";
export type { WorkerOptions } from "./worker.ts";
