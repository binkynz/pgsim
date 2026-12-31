export { platformPackageName, resolveBinary } from "./binary.ts";
export { ControlRpcError, ParseError, SidecarError } from "./errors.ts";
export type {
  ControlRpcErrorCode,
  ControlRpcErrorDetails,
  SidecarErrorCode,
  SidecarErrorDetails,
} from "./errors.ts";
export { LineFrameDecoder } from "./framing.ts";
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
  ClockResponse,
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
export { DEFAULT_MAX_LINE_BYTES, DEFAULT_RPC_TIMEOUT_MS } from "./rpc.ts";
export type { ControlRpcOptions, HelloOptions } from "./rpc.ts";
export type {
  ExploreOutcome,
  FuzzOutcome,
  ShrinkOutcome,
  SweepOutcome,
} from "./runner-types.ts";
export {
  DEFAULT_SHUTDOWN_TIMEOUT_MS,
  DEFAULT_STARTUP_TIMEOUT_MS,
  buildSidecarArgs,
} from "./sidecar.ts";
export type { SidecarMode } from "./sidecar.ts";
export {
  APP_NAME_PREFIX,
  DEFAULT_POSTGRES_PORT,
  MAX_CHECKPOINT_LABEL_BYTES,
  MAX_SIM_TIMESTAMP_MICROS,
  MAX_TCP_PORT,
  MAX_WORKER_ID,
  MIN_SIM_TIMESTAMP_MICROS,
  VIRTUAL_CLOCK_SEARCH_PATH_SQL,
  choiceRange,
  formatHostPort,
  formatListenAddress,
  formatPostgresEndpoint,
  isWorkerActive,
  parseActiveWorkers,
  parseAttributionMode,
  parseCheckpointLabel,
  parseChoiceDomain,
  parseClockDelta,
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
  parseSimTimestamp,
  parseSiteKind,
  parseSqlFingerprint,
  parseSqlFingerprintCli,
  parseStepIndex,
  parseUpstreamTlsMode,
  parseVerifyTraceStatus,
  parseWorkerId,
  parseWorkerIdCli,
  rewritePostgresEndpoint,
  workerApplicationName,
} from "./types.ts";
export type {
  ActiveWorkers,
  AttributionMode,
  CheckpointLabel,
  ChoiceDomain,
  HarnessEnv,
  HostPort,
  HostPortInput,
  ListenAddress,
  NonEmptyCommand,
  PostgresEndpoint,
  SqlFingerprint,
  StepIndex,
  UpstreamTlsMode,
  VerifyTraceStatus,
  WorkerId,
} from "./types.ts";
export {
  normalizeHostPort,
  parseAuthorityHostPort,
  rewriteEndpointWithAppName,
} from "./url.ts";
export type { WorkerOptions } from "./worker.ts";
