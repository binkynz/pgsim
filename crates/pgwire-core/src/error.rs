//! Error types for PostgreSQL v3.0/v3.2 wire-protocol framing, validation, and session state.

use thiserror::Error;

use crate::version;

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
        /// Wire message name.
        message: &'static str,
        /// Static description of the violation.
        reason: &'static str,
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
        /// Active session state name.
        phase: &'static str,
        /// Rejected event name.
        event: &'static str,
    },
}
