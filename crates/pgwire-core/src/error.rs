//! Error types for PostgreSQL v3.0/v3.2 wire-protocol framing, validation, and session state.

use std::fmt;

use thiserror::Error;

use crate::version;

/// Wire message kind referenced by [`WireError::InvalidPayload`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WireMessageKind {
    /// `Query` (`'Q'`).
    Query,
    /// `Parse` (`'P'`).
    Parse,
    /// `Describe` (`'D'`).
    Describe,
    /// `Execute` (`'E'`).
    Execute,
    /// `Close` (`'C'`).
    Close,
    /// `Flush` (`'H'`).
    Flush,
    /// `Sync` (`'S'`).
    Sync,
    /// `CopyDone` (`'c'`).
    CopyDone,
    /// `CopyFail` (`'f'`).
    CopyFail,
    /// `Terminate` (`'X'`).
    Terminate,
    /// `StartupMessage`.
    StartupMessage,
    /// `BackendKeyData` (`'K'`).
    BackendKeyData,
    /// `NegotiateProtocolVersion` (`'v'`).
    NegotiateProtocolVersion,
    /// `ParameterStatus` (`'S'`).
    ParameterStatus,
    /// `ReadyForQuery` (`'Z'`).
    ReadyForQuery,
    /// `CommandComplete` (`'C'`).
    CommandComplete,
    /// `EmptyQueryResponse` (`'I'`).
    EmptyQueryResponse,
    /// `NotificationResponse` (`'A'`).
    NotificationResponse,
    /// `ParseComplete` (`'1'`).
    ParseComplete,
    /// `BindComplete` (`'2'`).
    BindComplete,
    /// `CloseComplete` (`'3'`).
    CloseComplete,
    /// `NoData` (`'n'`).
    NoData,
    /// `PortalSuspended` (`'s'`).
    PortalSuspended,
    /// `RowDescription` (`'T'`).
    RowDescription,
    /// `ParameterDescription` (`'t'`).
    ParameterDescription,
    /// `DataRow` (`'D'`).
    DataRow,
    /// `CopyResponse` constructor validation.
    CopyResponse,
    /// `CopyInResponse` (`'G'`).
    CopyInResponse,
    /// `CopyOutResponse` (`'H'`).
    CopyOutResponse,
    /// `CopyBothResponse` (`'W'`).
    CopyBothResponse,
    /// `ErrorResponse` (`'E'`).
    ErrorResponse,
    /// `NoticeResponse` (`'N'`).
    NoticeResponse,
    /// `ErrorFields` iterator decoding.
    ErrorFields,
    /// `Authentication` (`'R'`).
    Authentication,
    /// `AuthenticationOk`.
    AuthenticationOk,
    /// `AuthenticationCleartextPassword`.
    AuthenticationCleartextPassword,
    /// `AuthenticationMD5Password`.
    AuthenticationMd5Password,
    /// `AuthenticationSASL`.
    AuthenticationSasl,
}

impl WireMessageKind {
    /// Returns the canonical wire message name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Query => "Query",
            Self::Parse => "Parse",
            Self::Describe => "Describe",
            Self::Execute => "Execute",
            Self::Close => "Close",
            Self::Flush => "Flush",
            Self::Sync => "Sync",
            Self::CopyDone => "CopyDone",
            Self::CopyFail => "CopyFail",
            Self::Terminate => "Terminate",
            Self::StartupMessage => "StartupMessage",
            Self::BackendKeyData => "BackendKeyData",
            Self::NegotiateProtocolVersion => "NegotiateProtocolVersion",
            Self::ParameterStatus => "ParameterStatus",
            Self::ReadyForQuery => "ReadyForQuery",
            Self::CommandComplete => "CommandComplete",
            Self::EmptyQueryResponse => "EmptyQueryResponse",
            Self::NotificationResponse => "NotificationResponse",
            Self::ParseComplete => "ParseComplete",
            Self::BindComplete => "BindComplete",
            Self::CloseComplete => "CloseComplete",
            Self::NoData => "NoData",
            Self::PortalSuspended => "PortalSuspended",
            Self::RowDescription => "RowDescription",
            Self::ParameterDescription => "ParameterDescription",
            Self::DataRow => "DataRow",
            Self::CopyResponse => "CopyResponse",
            Self::CopyInResponse => "CopyInResponse",
            Self::CopyOutResponse => "CopyOutResponse",
            Self::CopyBothResponse => "CopyBothResponse",
            Self::ErrorResponse => "ErrorResponse",
            Self::NoticeResponse => "NoticeResponse",
            Self::ErrorFields => "ErrorFields",
            Self::Authentication => "Authentication",
            Self::AuthenticationOk => "AuthenticationOk",
            Self::AuthenticationCleartextPassword => "AuthenticationCleartextPassword",
            Self::AuthenticationMd5Password => "AuthenticationMD5Password",
            Self::AuthenticationSasl => "AuthenticationSASL",
        }
    }
}

impl fmt::Display for WireMessageKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Structural payload violation reported by [`WireError::InvalidPayload`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PayloadViolation {
    /// Payload ended before the required field completed.
    UnexpectedEnd,
    /// A count field that must be non-negative was negative.
    NegativeCount,
    /// Extra bytes remained after the last expected field.
    TrailingBytes,
    /// `Parse` parameter type OID array did not match `param_count`.
    ParameterTypeLengthMismatch,
    /// `ParameterDescription` OID array did not match `param_count`.
    ParameterOidLengthMismatch,
    /// `NegotiateProtocolVersion` declared a negative `newest_minor_version`.
    NegativeNewestMinorVersion,
    /// `NegotiateProtocolVersion` declared a negative unrecognized option count.
    NegativeUnrecognizedOptionCount,
    /// `Copy*Response` column format array length did not match expected `i16` elements.
    ColumnFormatLengthMismatch,
    /// `Copy*Response` column count exceeded `u16::MAX`.
    ColumnCountOverflow,
    /// Extra bytes followed a list terminator byte (`0x00`).
    TrailingBytesAfterTerminator,
}

impl PayloadViolation {
    /// Returns a human-readable description of this violation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UnexpectedEnd => "unexpected end of payload",
            Self::NegativeCount => "negative count",
            Self::TrailingBytes => "unexpected trailing bytes",
            Self::ParameterTypeLengthMismatch => "parameter type array length mismatch",
            Self::ParameterOidLengthMismatch => "parameter OID array length mismatch",
            Self::NegativeNewestMinorVersion => "negative newest_minor_version",
            Self::NegativeUnrecognizedOptionCount => "negative unrecognized option count",
            Self::ColumnFormatLengthMismatch => "column format array length mismatch",
            Self::ColumnCountOverflow => "column count exceeds u16::MAX",
            Self::TrailingBytesAfterTerminator => "trailing bytes after terminator",
        }
    }
}

impl fmt::Display for PayloadViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Protocol phase reported by [`WireError::InvalidProtocolState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ProtocolPhase {
    /// Initial connection handshake / TLS negotiation phase.
    Handshake,
    /// Post-startup authentication phase.
    Authenticating,
    /// Post-auth session idle between exchanges.
    Idle,
    /// Simple query exchange running.
    SimpleQuery,
    /// Simple `COPY FROM STDIN` exchange.
    SimpleCopyIn,
    /// Simple `COPY TO STDOUT` exchange.
    SimpleCopyOut,
    /// Extended-query pipeline active.
    ExtendedPipeline,
    /// Extended-query portal suspended.
    PortalSuspended,
    /// Extended `COPY FROM STDIN` exchange.
    ExtendedCopyIn,
    /// Extended `COPY FROM STDIN` aborted by backend `ErrorResponse`.
    ExtendedCopyInAborted,
    /// Extended `COPY TO STDOUT` exchange.
    ExtendedCopyOut,
    /// Terminal streaming-replication `COPY BOTH` bypass phase.
    BypassCopyBoth,
    /// Terminal post-`Terminate` phase.
    Terminated,
}

impl ProtocolPhase {
    /// Returns the canonical phase name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Handshake => "Handshake",
            Self::Authenticating => "Authenticating",
            Self::Idle => "Idle",
            Self::SimpleQuery => "SimpleQuery",
            Self::SimpleCopyIn => "SimpleCopyIn",
            Self::SimpleCopyOut => "SimpleCopyOut",
            Self::ExtendedPipeline => "ExtendedPipeline",
            Self::PortalSuspended => "PortalSuspended",
            Self::ExtendedCopyIn => "ExtendedCopyIn",
            Self::ExtendedCopyInAborted => "ExtendedCopyInAborted",
            Self::ExtendedCopyOut => "ExtendedCopyOut",
            Self::BypassCopyBoth => "BypassCopyBoth",
            Self::Terminated => "Terminated",
        }
    }
}

impl fmt::Display for ProtocolPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Protocol event reported by [`WireError::InvalidProtocolState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ProtocolEvent {
    /// Startup packet received outside expected handshake step.
    StartupPacket,
    /// TLS upgrade requested without a terminating server TLS config.
    UpgradeTls,
    /// Client pipelined bytes prior to completing TLS upgrade.
    PipelinedBytesBeforeTls,
    /// Attempted nested TLS upgrade on an already-upgraded client stream.
    NestedTlsUpgrade,
    /// Upstream sent unexpected bytes prior to completing TLS upgrade.
    UnexpectedUpstreamBytesBeforeTls,
    /// Attempted nested TLS upgrade on an already-upgraded upstream stream.
    NestedUpstreamTlsUpgrade,
    /// Unexpected `AuthStep` outcome variant.
    AuthStepOutcome,
    /// Unexpected `AuthFrontendStep` outcome variant.
    AuthFrontendStepOutcome,
    /// Frontend `Password` (`'p'`).
    Password,
    /// Frontend `Query` (`'Q'`).
    Query,
    /// Frontend `FunctionCall` (`'F'`).
    FunctionCall,
    /// Frontend `Parse` (`'P'`).
    Parse,
    /// Frontend `Bind` (`'B'`).
    Bind,
    /// Frontend `Describe` (`'D'`).
    Describe,
    /// Frontend `Execute` (`'E'`).
    Execute,
    /// Frontend `Close` (`'C'`).
    Close,
    /// Frontend `Flush` (`'H'`).
    Flush,
    /// Frontend `Sync` (`'S'`).
    Sync,
    /// `CopyData` (`'d'`).
    CopyData,
    /// `CopyDone` (`'c'`).
    CopyDone,
    /// Frontend `CopyFail` (`'f'`).
    CopyFail,
    /// Frontend `Terminate` (`'X'`).
    Terminate,
    /// Backend `NegotiateProtocolVersion` (`'v'`).
    NegotiateProtocolVersion,
    /// Backend `Authentication` (`'R'`).
    Authentication,
    /// Backend `BackendKeyData` (`'K'`).
    BackendKeyData,
    /// Backend `ReadyForQuery` (`'Z'`).
    ReadyForQuery,
    /// Backend `CommandComplete` (`'C'`).
    CommandComplete,
    /// Backend `EmptyQueryResponse` (`'I'`).
    EmptyQueryResponse,
    /// Backend `ParseComplete` (`'1'`).
    ParseComplete,
    /// Backend `BindComplete` (`'2'`).
    BindComplete,
    /// Backend `CloseComplete` (`'3'`).
    CloseComplete,
    /// Backend `NoData` (`'n'`).
    NoData,
    /// Backend `RowDescription` (`'T'`).
    RowDescription,
    /// Backend `ParameterDescription` (`'t'`).
    ParameterDescription,
    /// Backend `DataRow` (`'D'`).
    DataRow,
    /// Backend `NotificationResponse` (`'A'`).
    NotificationResponse,
    /// Backend `NoticeResponse` (`'N'`).
    NoticeResponse,
    /// Backend `ParameterStatus` (`'S'`).
    ParameterStatus,
    /// Backend `ErrorResponse` (`'E'`).
    ErrorResponse,
    /// Backend `PortalSuspended` (`'s'`).
    PortalSuspended,
    /// Backend `CopyInResponse` (`'G'`).
    CopyInResponse,
    /// Backend `CopyOutResponse` (`'H'`).
    CopyOutResponse,
    /// Backend `CopyBothResponse` (`'W'`).
    CopyBothResponse,
    /// Unclassified frontend message tag.
    FrontendTag(u8),
    /// Unclassified backend message tag.
    BackendTag(u8),
}

impl ProtocolEvent {
    /// Classifies a decoded frontend view as a [`ProtocolEvent`].
    #[must_use]
    pub const fn from_frontend(msg: &crate::frontend::FrontendView<'_>) -> Self {
        use crate::frontend::FrontendView;

        match msg {
            FrontendView::Password { .. } => Self::Password,
            FrontendView::Query { .. } => Self::Query,
            FrontendView::FunctionCall { .. } => Self::FunctionCall,
            FrontendView::Parse { .. } => Self::Parse,
            FrontendView::Bind { .. } => Self::Bind,
            FrontendView::Describe { .. } => Self::Describe,
            FrontendView::Execute { .. } => Self::Execute,
            FrontendView::Close { .. } => Self::Close,
            FrontendView::Flush => Self::Flush,
            FrontendView::Sync => Self::Sync,
            FrontendView::CopyData { .. } => Self::CopyData,
            FrontendView::CopyDone => Self::CopyDone,
            FrontendView::CopyFail { .. } => Self::CopyFail,
            FrontendView::Terminate => Self::Terminate,
            FrontendView::Other { tag, .. } => Self::FrontendTag(*tag),
        }
    }

    /// Classifies a decoded backend view as a [`ProtocolEvent`].
    #[must_use]
    pub const fn from_backend(msg: &crate::backend::BackendView<'_>) -> Self {
        use crate::backend::BackendView;

        match msg {
            BackendView::NegotiateProtocolVersion { .. } => Self::NegotiateProtocolVersion,
            BackendView::Authentication(_) => Self::Authentication,
            BackendView::BackendKeyData(_) => Self::BackendKeyData,
            BackendView::ReadyForQuery { .. } => Self::ReadyForQuery,
            BackendView::CommandComplete(_) => Self::CommandComplete,
            BackendView::EmptyQueryResponse => Self::EmptyQueryResponse,
            BackendView::ParseComplete => Self::ParseComplete,
            BackendView::BindComplete => Self::BindComplete,
            BackendView::CloseComplete => Self::CloseComplete,
            BackendView::NoData => Self::NoData,
            BackendView::RowDescription { .. } => Self::RowDescription,
            BackendView::ParameterDescription { .. } => Self::ParameterDescription,
            BackendView::DataRow { .. } => Self::DataRow,
            BackendView::NotificationResponse { .. } => Self::NotificationResponse,
            BackendView::NoticeResponse(_) => Self::NoticeResponse,
            BackendView::ParameterStatus { .. } => Self::ParameterStatus,
            BackendView::ErrorResponse(_) => Self::ErrorResponse,
            BackendView::PortalSuspended => Self::PortalSuspended,
            BackendView::CopyInResponse(_) => Self::CopyInResponse,
            BackendView::CopyOutResponse(_) => Self::CopyOutResponse,
            BackendView::CopyBothResponse(_) => Self::CopyBothResponse,
            BackendView::CopyData { .. } => Self::CopyData,
            BackendView::CopyDone => Self::CopyDone,
            BackendView::Other { tag, .. } => Self::BackendTag(*tag),
        }
    }

    /// Returns the static event name when available.
    #[must_use]
    pub const fn as_str(self) -> Option<&'static str> {
        match self {
            Self::StartupPacket => Some("StartupPacket"),
            Self::UpgradeTls => Some("UpgradeTls"),
            Self::PipelinedBytesBeforeTls => Some("PipelinedBytesBeforeTls"),
            Self::NestedTlsUpgrade => Some("NestedTlsUpgrade"),
            Self::UnexpectedUpstreamBytesBeforeTls => Some("UnexpectedUpstreamBytesBeforeTls"),
            Self::NestedUpstreamTlsUpgrade => Some("NestedUpstreamTlsUpgrade"),
            Self::AuthStepOutcome => Some("AuthStepOutcome"),
            Self::AuthFrontendStepOutcome => Some("AuthFrontendStepOutcome"),
            Self::Password => Some("Password"),
            Self::Query => Some("Query"),
            Self::FunctionCall => Some("FunctionCall"),
            Self::Parse => Some("Parse"),
            Self::Bind => Some("Bind"),
            Self::Describe => Some("Describe"),
            Self::Execute => Some("Execute"),
            Self::Close => Some("Close"),
            Self::Flush => Some("Flush"),
            Self::Sync => Some("Sync"),
            Self::CopyData => Some("CopyData"),
            Self::CopyDone => Some("CopyDone"),
            Self::CopyFail => Some("CopyFail"),
            Self::Terminate => Some("Terminate"),
            Self::NegotiateProtocolVersion => Some("NegotiateProtocolVersion"),
            Self::Authentication => Some("Authentication"),
            Self::BackendKeyData => Some("BackendKeyData"),
            Self::ReadyForQuery => Some("ReadyForQuery"),
            Self::CommandComplete => Some("CommandComplete"),
            Self::EmptyQueryResponse => Some("EmptyQueryResponse"),
            Self::ParseComplete => Some("ParseComplete"),
            Self::BindComplete => Some("BindComplete"),
            Self::CloseComplete => Some("CloseComplete"),
            Self::NoData => Some("NoData"),
            Self::RowDescription => Some("RowDescription"),
            Self::ParameterDescription => Some("ParameterDescription"),
            Self::DataRow => Some("DataRow"),
            Self::NotificationResponse => Some("NotificationResponse"),
            Self::NoticeResponse => Some("NoticeResponse"),
            Self::ParameterStatus => Some("ParameterStatus"),
            Self::ErrorResponse => Some("ErrorResponse"),
            Self::PortalSuspended => Some("PortalSuspended"),
            Self::CopyInResponse => Some("CopyInResponse"),
            Self::CopyOutResponse => Some("CopyOutResponse"),
            Self::CopyBothResponse => Some("CopyBothResponse"),
            Self::FrontendTag(_) | Self::BackendTag(_) => None,
        }
    }
}

impl fmt::Display for ProtocolEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FrontendTag(tag) => write!(f, "Frontend(0x{tag:02x})"),
            Self::BackendTag(tag) => write!(f, "Backend(0x{tag:02x})"),
            other => {
                if let Some(name) = other.as_str() {
                    f.write_str(name)
                } else {
                    f.write_str("UnknownEvent")
                }
            }
        }
    }
}

/// Errors produced while decoding, encoding, or validating PostgreSQL wire frames.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum WireError {
    /// A frame declared a length smaller than the 4-byte length prefix itself.
    #[error("frame length {length} is smaller than minimum header length 4")]
    LengthTooSmall {
        /// Declared 32-bit length field.
        length: u32,
    },
    /// A frame exceeded the configured [`crate::limits::MaxFrameBytes`] limit.
    #[error("frame length {length} exceeds limit {limit}")]
    FrameTooLarge {
        /// Declared frame size in bytes.
        length: usize,
        /// Configured cap in bytes.
        limit: usize,
    },
    /// Frame length arithmetic overflowed `usize` or `u32`.
    #[error("frame length overflow")]
    LengthOverflow,
    /// A configured maximum frame size fell outside `4..=u32::MAX`.
    #[error("invalid max frame bytes {value} (expected 4..=u32::MAX)")]
    InvalidMaxFrameBytes {
        /// Requested byte limit.
        value: usize,
    },
    /// A configured maximum pipeline depth was zero.
    #[error("invalid max pipeline depth {value} (expected >= 1)")]
    InvalidMaxPipelineDepth {
        /// Requested depth limit.
        value: usize,
    },
    /// A client exceeded [`crate::limits::MaxPipelineDepth`] without sending `Sync`.
    #[error("extended query pipeline depth {depth} exceeds limit {limit}")]
    PipelineTooDeep {
        /// Observed pipeline depth or in-flight sync count.
        depth: usize,
        /// Configured cap.
        limit: usize,
    },
    /// An unrecognized `ReadyForQuery` transaction status indicator byte was received.
    #[error("invalid ReadyForQuery transaction status byte: 0x{0:02x}")]
    InvalidTransactionStatus(u8),
    /// A SQLSTATE code was not exactly 5 ASCII uppercase alphanumeric bytes.
    #[error("invalid SQLSTATE code (expected 5 ASCII uppercase alphanumeric bytes)")]
    InvalidSqlState,
    /// A cancel secret key length violated the negotiated protocol version's bounds.
    #[error("invalid cancel secret key length {len} for {version:?}")]
    InvalidCancelKeyLength {
        /// Observed byte length.
        len: usize,
        /// Negotiated protocol version.
        version: version::ProtocolVersion,
    },
    /// A `CancelRequest` carried a secret key outside the valid v3.0/v3.2 range (`4..=256`).
    #[error("invalid CancelRequest secret key length {len} (expected 4..=256)")]
    InvalidCancelRequestKeyLength {
        /// Observed byte length.
        len: usize,
    },
    /// The client opened with PG 17+ direct TLS (`0x16`), which is out of boundary without key sharing.
    #[error("direct TLS negotiation (sslnegotiation=direct) is not supported in MITM proxy mode")]
    DirectTlsUnsupported,
    /// A startup-phase frame had an invalid length for its request code.
    #[error("invalid startup frame length {length} for code 0x{code:08x}")]
    InvalidStartupFrame {
        /// 32-bit startup code (`0` if shorter than 8 bytes).
        code: u32,
        /// Declared frame length in bytes.
        length: usize,
    },
    /// A startup packet requested an unsupported protocol major version.
    #[error("unsupported PostgreSQL protocol version: 0x{0:08x}")]
    UnsupportedProtocolVersion(u32),
    /// A message payload was structurally invalid.
    #[error("invalid {message} payload: {reason}")]
    InvalidPayload {
        /// Wire message kind.
        message: WireMessageKind,
        /// Structural violation.
        reason: PayloadViolation,
    },
    /// A C-string field lacked its terminating NUL byte.
    #[error("missing NUL terminator in wire string field")]
    MissingNullTerminator,
    /// A wire string field contained an interior NUL byte.
    #[error("interior NUL byte in wire string field")]
    InteriorNullByte,
    /// A wire string field was not valid UTF-8.
    #[error("invalid UTF-8 in wire string field")]
    InvalidUtf8,
    /// An unrecognized `Describe`/`Close` target byte was received.
    #[error("invalid target kind byte: 0x{0:02x}")]
    InvalidTargetKind(u8),
    /// An unrecognized `Copy*Response` format code was received.
    #[error("invalid COPY format code: {0}")]
    InvalidCopyFormat(i16),
    /// An unrecognized response byte to `SSLRequest`/`GSSENCRequest` was received.
    #[error("invalid SSL/GSS response byte: 0x{0:02x}")]
    InvalidSslResponse(u8),
    /// A message arrived in a session state that forbids it.
    #[error("event {event} is not valid in session phase {phase}")]
    InvalidProtocolState {
        /// Active session phase.
        phase: ProtocolPhase,
        /// Rejected protocol event.
        event: ProtocolEvent,
    },
}
