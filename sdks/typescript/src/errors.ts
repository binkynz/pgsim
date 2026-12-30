/**
 * Error thrown when parsing or validating untrusted SDK inputs or environment values fails.
 */
export class ParseError extends RangeError {
  readonly code = "PARSE_ERROR" as const;
  readonly field: string | undefined;

  constructor(message: string, field?: string) {
    super(message);
    this.name = "ParseError";
    this.field = field;
  }
}

export type ControlRpcErrorCode =
  | "PROTOCOL_MISMATCH"
  | "RPC_ERROR"
  | "UNEXPECTED_STATUS"
  | "CLIENT_CLOSED"
  | "INVALID_RESPONSE"
  | "TIMEOUT";

export interface ControlRpcErrorDetails {
  readonly serverVersion?: number;
  readonly expectedVersion?: number;
}

/**
 * Error thrown by the Control RPC client or RPC response decoder.
 */
export class ControlRpcError extends Error {
  readonly code: ControlRpcErrorCode;
  readonly serverVersion: number | undefined;
  readonly expectedVersion: number | undefined;

  constructor(
    message: string,
    code: ControlRpcErrorCode,
    details: ControlRpcErrorDetails = {},
  ) {
    super(message);
    this.name = "ControlRpcError";
    this.code = code;
    this.serverVersion = details.serverVersion;
    this.expectedVersion = details.expectedVersion;
  }
}

export type SidecarErrorCode =
  | "STARTUP_FAILED"
  | "PROTOCOL_ERROR"
  | "PROTOCOL_MISMATCH"
  | "INVALID_STATE"
  | "PROCESS_EXITED";

export interface SidecarErrorDetails {
  readonly stderr?: string;
  readonly serverVersion?: number;
  readonly expectedVersion?: number;
  readonly exitCode?: number | null;
  readonly errorCode?: string;
}

/**
 * Error thrown by the proxy sidecar process manager or NDJSON event decoder.
 */
export class SidecarError extends Error {
  readonly code: SidecarErrorCode;
  readonly stderr: string;
  readonly serverVersion: number | undefined;
  readonly expectedVersion: number | undefined;
  readonly exitCode: number | null | undefined;
  readonly errorCode: string | undefined;

  constructor(
    message: string,
    code: SidecarErrorCode,
    details: SidecarErrorDetails = {},
  ) {
    super(message);
    this.name = "SidecarError";
    this.code = code;
    this.stderr = details.stderr ?? "";
    this.serverVersion = details.serverVersion;
    this.expectedVersion = details.expectedVersion;
    this.exitCode = details.exitCode;
    this.errorCode = details.errorCode;
  }
}
