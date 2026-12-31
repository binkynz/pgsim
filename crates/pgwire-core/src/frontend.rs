//! Zero-copy PostgreSQL v3.0/v3.2 frontend (client-to-server) message views and encoders.
//!
//! Only framing and routing metadata are decoded; `Bind` parameters remain raw slices.

use bytes::BufMut;

use crate::{error, frame, limits, wire};

/// Frontend tag: simple `Query`.
pub const FE_QUERY: u8 = b'Q';

/// Frontend tag: extended `Parse`.
pub const FE_PARSE: u8 = b'P';

/// Frontend tag: extended `Bind`.
pub const FE_BIND: u8 = b'B';

/// Frontend tag: extended `Describe`.
pub const FE_DESCRIBE: u8 = b'D';

/// Frontend tag: extended `Execute`.
pub const FE_EXECUTE: u8 = b'E';

/// Frontend tag: extended `Close`.
pub const FE_CLOSE: u8 = b'C';

/// Frontend tag: extended `Flush`.
pub const FE_FLUSH: u8 = b'H';

/// Frontend tag: extended `Sync`.
pub const FE_SYNC: u8 = b'S';

/// Frontend tag: `CopyData`.
pub const FE_COPY_DATA: u8 = b'd';

/// Frontend tag: `CopyDone`.
pub const FE_COPY_DONE: u8 = b'c';

/// Frontend tag: `CopyFail`.
pub const FE_COPY_FAIL: u8 = b'f';

/// Frontend tag: `PasswordMessage` / `SASLInitialResponse` / `SASLResponse`.
pub const FE_PASSWORD: u8 = b'p';

/// Frontend tag: `Terminate`.
pub const FE_TERMINATE: u8 = b'X';

/// Frontend tag: legacy `FunctionCall`.
pub const FE_FUNCTION_CALL: u8 = b'F';

/// `Describe` / `Close` target byte for a prepared statement.
pub const TARGET_STATEMENT: u8 = b'S';

/// `Describe` / `Close` target byte for a portal.
pub const TARGET_PORTAL: u8 = b'P';

/// Wire mechanism prefix selected in a `SASLInitialResponse` for `SCRAM-SHA-256-PLUS`.
pub const SCRAM_SHA_256_PLUS_INITIAL_PREFIX: &[u8] = b"SCRAM-SHA-256-PLUS\0";

/// Target object kind for `Describe` (`'D'`) and `Close` (`'C'`) messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TargetKind {
    /// `'S'`: prepared statement.
    Statement,
    /// `'P'`: portal.
    Portal,
}

impl TargetKind {
    /// Parses a `Describe`/`Close` target byte (`b'S'` or `b'P'`).
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidTargetKind`] for any other byte.
    pub const fn from_byte(byte: u8) -> Result<Self, error::WireError> {
        match byte {
            TARGET_STATEMENT => Ok(Self::Statement),
            TARGET_PORTAL => Ok(Self::Portal),
            other => Err(error::WireError::InvalidTargetKind(other)),
        }
    }

    /// Returns the wire byte (`b'S'` or `b'P'`).
    #[must_use]
    pub const fn to_byte(self) -> u8 {
        match self {
            Self::Statement => TARGET_STATEMENT,
            Self::Portal => TARGET_PORTAL,
        }
    }
}

impl TryFrom<u8> for TargetKind {
    type Error = error::WireError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_byte(value)
    }
}

impl From<TargetKind> for u8 {
    fn from(value: TargetKind) -> Self {
        value.to_byte()
    }
}

/// Zero-copy decoded view of a PostgreSQL frontend (client-to-server) frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FrontendView<'a> {
    /// Simple query (`'Q'`).
    Query {
        /// SQL query text.
        sql: wire::WireStr<'a>,
    },
    /// Extended `Parse` (`'P'`).
    Parse {
        /// Destination prepared statement name (empty string for unnamed).
        statement: wire::WireStr<'a>,
        /// SQL query text.
        sql: wire::WireStr<'a>,
        /// Number of declared parameter type OIDs.
        param_count: u16,
        /// Raw big-endian `u32` parameter type OID bytes (`param_count * 4` bytes).
        raw_param_types: &'a [u8],
    },
    /// Extended `Bind` (`'B'`); parameter values remain undecoded in `raw_payload`.
    Bind {
        /// Destination portal name (empty string for unnamed).
        portal: wire::WireStr<'a>,
        /// Source prepared statement name (empty string for unnamed).
        statement: wire::WireStr<'a>,
        /// Full wire payload starting with `portal\0statement\0`.
        raw_payload: &'a [u8],
    },
    /// Extended `Describe` (`'D'`).
    Describe {
        /// Target object kind (statement or portal).
        kind: TargetKind,
        /// Target name (empty string for unnamed).
        name: wire::WireStr<'a>,
    },
    /// Extended `Execute` (`'E'`).
    Execute {
        /// Target portal name (empty string for unnamed).
        portal: wire::WireStr<'a>,
        /// Maximum number of rows to return (`0` means unlimited).
        max_rows: i32,
    },
    /// Extended `Close` (`'C'`).
    Close {
        /// Target object kind (statement or portal).
        kind: TargetKind,
        /// Target name (empty string for unnamed).
        name: wire::WireStr<'a>,
    },
    /// Extended `Flush` (`'H'`).
    Flush,
    /// Extended `Sync` (`'S'`).
    Sync,
    /// COPY data chunk (`'d'`).
    CopyData {
        /// Raw COPY payload bytes.
        data: &'a [u8],
    },
    /// COPY completion marker (`'c'`).
    CopyDone,
    /// COPY failure marker (`'f'`).
    CopyFail {
        /// Client-supplied failure reason.
        message: wire::WireStr<'a>,
    },
    /// Authentication response (`'p'`), covering password, MD5, and SASL frames.
    Password {
        /// Raw secret or SASL payload bytes.
        data: &'a [u8],
    },
    /// Session termination (`'X'`).
    Terminate,
    /// Legacy `FunctionCall` (`'F'`); payload remains raw in `raw_payload`.
    FunctionCall {
        /// Raw `FunctionCall` wire payload bytes.
        raw_payload: &'a [u8],
    },
    /// Unparsed or unrecognized frontend message preserved verbatim.
    Other {
        /// Original 1-byte message tag.
        tag: u8,
        /// Raw payload bytes.
        payload: &'a [u8],
    },
}

impl<'a> FrontendView<'a> {
    /// Decodes a validated [`frame::RawFrame`] into a zero-copy [`FrontendView`].
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError`] if the payload is truncated, has trailing bytes, contains
    /// invalid UTF-8 or missing NUL terminators, or violates target/count constraints.
    pub fn decode(frame: &'a frame::RawFrame) -> Result<Self, error::WireError> {
        let payload = frame.payload();
        let mut reader = wire::WireReader::new(payload);

        match frame.tag() {
            FE_QUERY => {
                let sql = reader.read_cstr()?;
                reader.ensure_eof(error::WireMessageKind::Query)?;

                Ok(Self::Query { sql })
            }
            FE_PARSE => {
                let statement = reader.read_cstr()?;
                let sql = reader.read_cstr()?;
                let param_count = reader.read_non_negative_i16(error::WireMessageKind::Parse)?;

                let expected_bytes = usize::from(param_count)
                    .checked_mul(size_of::<u32>())
                    .ok_or(error::WireError::LengthOverflow)?;
                let raw_param_types = reader.remaining();
                if raw_param_types.len() != expected_bytes {
                    return Err(error::WireError::InvalidPayload {
                        message: error::WireMessageKind::Parse,
                        reason: error::PayloadViolation::ParameterTypeLengthMismatch,
                    });
                }

                Ok(Self::Parse {
                    statement,
                    sql,
                    param_count,
                    raw_param_types,
                })
            }
            FE_BIND => {
                let portal = reader.read_cstr()?;
                let statement = reader.read_cstr()?;

                Ok(Self::Bind {
                    portal,
                    statement,
                    raw_payload: payload,
                })
            }
            FE_DESCRIBE => {
                let (kind, name) =
                    Self::decode_target_and_name(&mut reader, error::WireMessageKind::Describe)?;

                Ok(Self::Describe { kind, name })
            }
            FE_EXECUTE => {
                let portal = reader.read_cstr()?;
                let max_rows = reader.read_i32(error::WireMessageKind::Execute)?;
                reader.ensure_eof(error::WireMessageKind::Execute)?;

                Ok(Self::Execute { portal, max_rows })
            }
            FE_CLOSE => {
                let (kind, name) =
                    Self::decode_target_and_name(&mut reader, error::WireMessageKind::Close)?;

                Ok(Self::Close { kind, name })
            }
            FE_FLUSH => {
                reader.ensure_eof(error::WireMessageKind::Flush)?;

                Ok(Self::Flush)
            }
            FE_SYNC => {
                reader.ensure_eof(error::WireMessageKind::Sync)?;

                Ok(Self::Sync)
            }
            FE_COPY_DATA => Ok(Self::CopyData { data: payload }),
            FE_COPY_DONE => {
                reader.ensure_eof(error::WireMessageKind::CopyDone)?;

                Ok(Self::CopyDone)
            }
            FE_COPY_FAIL => {
                let message = reader.read_cstr()?;
                reader.ensure_eof(error::WireMessageKind::CopyFail)?;

                Ok(Self::CopyFail { message })
            }
            FE_PASSWORD => Ok(Self::Password { data: payload }),
            FE_TERMINATE => {
                reader.ensure_eof(error::WireMessageKind::Terminate)?;

                Ok(Self::Terminate)
            }
            FE_FUNCTION_CALL => Ok(Self::FunctionCall {
                raw_payload: payload,
            }),
            tag => Ok(Self::Other { tag, payload }),
        }
    }

    /// Returns the 1-byte PostgreSQL frontend message tag.
    #[must_use]
    pub const fn tag(&self) -> u8 {
        match self {
            Self::Query { .. } => FE_QUERY,
            Self::Parse { .. } => FE_PARSE,
            Self::Bind { .. } => FE_BIND,
            Self::Describe { .. } => FE_DESCRIBE,
            Self::Execute { .. } => FE_EXECUTE,
            Self::Close { .. } => FE_CLOSE,
            Self::Flush => FE_FLUSH,
            Self::Sync => FE_SYNC,
            Self::CopyData { .. } => FE_COPY_DATA,
            Self::CopyDone => FE_COPY_DONE,
            Self::CopyFail { .. } => FE_COPY_FAIL,
            Self::Password { .. } => FE_PASSWORD,
            Self::Terminate => FE_TERMINATE,
            Self::FunctionCall { .. } => FE_FUNCTION_CALL,
            Self::Other { tag, .. } => *tag,
        }
    }

    /// Returns `true` when this `Password` frame is a `SASLInitialResponse` selecting
    /// `SCRAM-SHA-256-PLUS`.
    #[must_use]
    pub fn selects_scram_sha_256_plus(&self) -> bool {
        matches!(
            self,
            Self::Password { data } if data.starts_with(SCRAM_SHA_256_PLUS_INITIAL_PREFIX)
        )
    }

    fn decode_target_and_name(
        reader: &mut wire::WireReader<'a>,
        message: error::WireMessageKind,
    ) -> Result<(TargetKind, wire::WireStr<'a>), error::WireError> {
        let kind_byte = reader.read_u8(message)?;
        let kind = TargetKind::from_byte(kind_byte)?;
        let name = reader.read_cstr()?;
        reader.ensure_eof(message)?;

        Ok((kind, name))
    }
}

/// Synthetic frontend encoder for a simple `Query` (`'Q'`) frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimpleQuery<'a>(pub wire::WireStr<'a>);

impl<'a> SimpleQuery<'a> {
    /// Wraps a validated SQL string as a simple query frame encoder.
    #[must_use]
    pub const fn new(sql: wire::WireStr<'a>) -> Self {
        Self(sql)
    }
}

impl wire::Encode for SimpleQuery<'_> {
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        limits: limits::FrameLimits,
    ) -> Result<(), error::WireError> {
        let body_len = self
            .0
            .as_str()
            .len()
            .checked_add(1)
            .ok_or(error::WireError::LengthOverflow)?;

        wire::WireWriter::new(dst, limits.max_frame_bytes)
            .write_tagged(FE_QUERY, body_len, |w| w.put_cstr(self.0))
    }
}

/// Synthetic frontend encoder for an extended-query `Sync` (`'S'`) frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct SyncFrame;

impl wire::Encode for SyncFrame {
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        limits: limits::FrameLimits,
    ) -> Result<(), error::WireError> {
        wire::WireWriter::new(dst, limits.max_frame_bytes).write_tagged(FE_SYNC, 0, |_| {})
    }
}

/// Synthetic frontend encoder for a `Terminate` (`'X'`) frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct TerminateFrame;

impl wire::Encode for TerminateFrame {
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        limits: limits::FrameLimits,
    ) -> Result<(), error::WireError> {
        wire::WireWriter::new(dst, limits.max_frame_bytes).write_tagged(FE_TERMINATE, 0, |_| {})
    }
}
