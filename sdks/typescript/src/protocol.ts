export const SDK_VERSION = "0.1.0-dev";

export type { JsonArray, JsonObject, JsonPrimitive, JsonValue } from "./json.ts";
export {
  PROTOCOL_VERSION,
  encodeRpcRequestLine,
  parseRpcRequest,
  parseRpcResponse,
} from "./rpc-protocol.ts";
export type {
  ChoiceResponse,
  ClockResponse,
  ErrorResponse,
  ExternalStepResponse,
  HelloResponse,
  OkResponse,
  RpcRequest,
  RpcResponse,
  StatusResponse,
  WorkerState,
} from "./rpc-protocol.ts";
export { CLI_SCHEMA_VERSION, parseSidecarEvent } from "./sidecar-protocol.ts";
export type {
  CompletedEvent,
  ErrorDetail,
  ErrorEvent,
  ReadyEvent,
  SidecarEvent,
} from "./sidecar-protocol.ts";
