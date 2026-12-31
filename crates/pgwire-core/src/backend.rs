//! Zero-copy PostgreSQL v3.0/v3.2 backend (server-to-client) message views.
//!
//! Only framing and session metadata are decoded; `RowDescription`, `ParameterDescription`,
//! and `DataRow` column payloads remain raw slices.

use crate::{cancel, command_tag, error, frame, version, wire};

mod auth;
mod copy;
mod fields;

pub use auth::{
    AUTH_CLEARTEXT_PASSWORD, AUTH_MD5_PASSWORD, AUTH_MD5_SALT_LEN, AUTH_OK, AUTH_SASL,
    AUTH_SASL_CONTINUE, AUTH_SASL_FINAL, Authentication, SASL_SCRAM_SHA_256_PLUS, SaslMechanisms,
    SaslMechanismsIter,
};
pub use copy::{COPY_FORMAT_BINARY, COPY_FORMAT_TEXT, CopyFormat, CopyResponse};
pub use fields::{
    ERROR_FIELD_CODE, ERROR_FIELD_MESSAGE, ERROR_FIELD_SEVERITY, ERROR_FIELD_SEVERITY_NONLOCALIZED,
    ErrorFields, ErrorFieldsIter, UnrecognizedOptions, UnrecognizedOptionsIter,
};

/// Backend tag: `Authentication*`.
pub const BE_AUTHENTICATION: u8 = b'R';

/// Backend tag: `BackendKeyData`.
pub const BE_BACKEND_KEY_DATA: u8 = b'K';

/// Backend tag: `BindComplete`.
pub const BE_BIND_COMPLETE: u8 = b'2';

/// Backend tag: `CloseComplete`.
pub const BE_CLOSE_COMPLETE: u8 = b'3';

/// Backend tag: `CommandComplete`.
pub const BE_COMMAND_COMPLETE: u8 = b'C';

/// Backend tag: `CopyData`.
pub const BE_COPY_DATA: u8 = b'd';

/// Backend tag: `CopyDone`.
pub const BE_COPY_DONE: u8 = b'c';

/// Backend tag: `CopyInResponse`.
pub const BE_COPY_IN_RESPONSE: u8 = b'G';

/// Backend tag: `CopyOutResponse`.
pub const BE_COPY_OUT_RESPONSE: u8 = b'H';

/// Backend tag: `CopyBothResponse`.
pub const BE_COPY_BOTH_RESPONSE: u8 = b'W';

/// Backend tag: `DataRow`.
pub const BE_DATA_ROW: u8 = b'D';

/// Backend tag: `EmptyQueryResponse`.
pub const BE_EMPTY_QUERY_RESPONSE: u8 = b'I';

/// Backend tag: `ErrorResponse`.
pub const BE_ERROR_RESPONSE: u8 = b'E';

/// Backend tag: `FunctionCallResponse`.
pub const BE_FUNCTION_CALL_RESPONSE: u8 = b'V';

/// Backend tag: `NegotiateProtocolVersion`.
pub const BE_NEGOTIATE_PROTOCOL_VERSION: u8 = b'v';

/// Backend tag: `NoData`.
pub const BE_NO_DATA: u8 = b'n';

/// Backend tag: `NoticeResponse`.
pub const BE_NOTICE_RESPONSE: u8 = b'N';

/// Backend tag: `NotificationResponse`.
pub const BE_NOTIFICATION_RESPONSE: u8 = b'A';

/// Backend tag: `ParameterDescription`.
pub const BE_PARAMETER_DESCRIPTION: u8 = b't';

/// Backend tag: `ParameterStatus`.
pub const BE_PARAMETER_STATUS: u8 = b'S';

/// Backend tag: `ParseComplete`.
pub const BE_PARSE_COMPLETE: u8 = b'1';

/// Backend tag: `PortalSuspended`.
pub const BE_PORTAL_SUSPENDED: u8 = b's';

/// Backend tag: `ReadyForQuery`.
pub const BE_READY_FOR_QUERY: u8 = b'Z';

/// Backend tag: `RowDescription`.
pub const BE_ROW_DESCRIPTION: u8 = b'T';

/// `ReadyForQuery` status byte: idle (not in a transaction block).
pub const TX_STATUS_IDLE: u8 = b'I';

/// `ReadyForQuery` status byte: in a valid transaction block.
pub const TX_STATUS_IN_TRANSACTION: u8 = b'T';

/// `ReadyForQuery` status byte: in a failed transaction block.
pub const TX_STATUS_FAILED: u8 = b'E';

/// Server-authoritative transaction status reported by `ReadyForQuery` (`'Z'`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum TransactionStatus {
    /// `'I'`: idle (not in a transaction block).
    Idle,
    /// `'T'`: inside a valid transaction block.
    InTransaction,
    /// `'E'`: inside a failed transaction block (queries rejected until rollback).
    Failed,
}

impl TransactionStatus {
    /// Parses a `ReadyForQuery` status byte (`b'I'`, `b'T'`, or `b'E'`).
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidTransactionStatus`] for any other byte.
    pub const fn from_byte(byte: u8) -> Result<Self, error::WireError> {
        match byte {
            TX_STATUS_IDLE => Ok(Self::Idle),
            TX_STATUS_IN_TRANSACTION => Ok(Self::InTransaction),
            TX_STATUS_FAILED => Ok(Self::Failed),
            other => Err(error::WireError::InvalidTransactionStatus(other)),
        }
    }

    /// Encodes the transaction status as its `ReadyForQuery` wire byte.
    #[must_use]
    pub const fn to_byte(self) -> u8 {
        match self {
            Self::Idle => TX_STATUS_IDLE,
            Self::InTransaction => TX_STATUS_IN_TRANSACTION,
            Self::Failed => TX_STATUS_FAILED,
        }
    }
}

impl TryFrom<u8> for TransactionStatus {
    type Error = error::WireError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_byte(value)
    }
}

impl From<TransactionStatus> for u8 {
    fn from(value: TransactionStatus) -> Self {
        value.to_byte()
    }
}

impl std::fmt::Display for TransactionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let label = match self {
            Self::Idle => "idle",
            Self::InTransaction => "in_transaction",
            Self::Failed => "failed",
        };

        f.write_str(label)
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for TransactionStatus {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("TransactionStatus")
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "enum": ["idle", "in_transaction", "failed"]
        })
    }
}

/// Zero-copy decoded view of a PostgreSQL backend (server-to-client) frame.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BackendView<'a> {
    /// `Authentication*` (`'R'`).
    Authentication(Authentication<'a>),
    /// `BackendKeyData` (`'K'`).
    BackendKeyData(cancel::BackendKey),
    /// `NegotiateProtocolVersion` (`'v'`).
    NegotiateProtocolVersion {
        /// Newest minor protocol version supported by the server (validated non-negative `Int32`).
        newest_minor_version: u32,
        /// Startup option names not recognized by the server.
        unrecognized_options: UnrecognizedOptions<'a>,
    },
    /// `ParameterStatus` (`'S'`).
    ParameterStatus {
        /// Runtime parameter name.
        name: wire::WireStr<'a>,
        /// Runtime parameter value.
        value: wire::WireStr<'a>,
    },
    /// `ReadyForQuery` (`'Z'`).
    ReadyForQuery {
        /// Server-authoritative transaction status indicator.
        status: TransactionStatus,
    },
    /// `CommandComplete` (`'C'`).
    CommandComplete(command_tag::CommandTag<'a>),
    /// `EmptyQueryResponse` (`'I'`).
    EmptyQueryResponse,
    /// `ErrorResponse` (`'E'`).
    ErrorResponse(ErrorFields<'a>),
    /// `NoticeResponse` (`'N'`).
    NoticeResponse(ErrorFields<'a>),
    /// `NotificationResponse` (`'A'`).
    NotificationResponse {
        /// Notifying backend process identifier.
        process_id: cancel::BackendPid,
        /// Notification channel name.
        channel: wire::WireStr<'a>,
        /// Notification payload string.
        payload: wire::WireStr<'a>,
    },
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
    /// `RowDescription` (`'T'`); column descriptors remain raw in `raw_payload`.
    RowDescription {
        /// Number of columns declared in the header.
        column_count: u16,
        /// Full wire payload starting with the 2-byte column count.
        raw_payload: &'a [u8],
    },
    /// `ParameterDescription` (`'t'`); parameter OIDs remain raw in `raw_payload`.
    ParameterDescription {
        /// Number of parameters declared in the header.
        param_count: u16,
        /// Full wire payload starting with the 2-byte parameter count.
        raw_payload: &'a [u8],
    },
    /// `DataRow` (`'D'`); column values remain raw in `raw_payload`.
    DataRow {
        /// Number of columns declared in the header.
        column_count: u16,
        /// Full wire payload starting with the 2-byte column count.
        raw_payload: &'a [u8],
    },
    /// `CopyInResponse` (`'G'`).
    CopyInResponse(CopyResponse<'a>),
    /// `CopyOutResponse` (`'H'`).
    CopyOutResponse(CopyResponse<'a>),
    /// `CopyBothResponse` (`'W'`), used by streaming replication.
    CopyBothResponse(CopyResponse<'a>),
    /// `CopyData` (`'d'`).
    CopyData {
        /// Raw COPY payload bytes.
        data: &'a [u8],
    },
    /// `CopyDone` (`'c'`).
    CopyDone,
    /// Unparsed or unrecognized backend message preserved verbatim.
    Other {
        /// Original 1-byte message tag.
        tag: u8,
        /// Raw payload bytes.
        payload: &'a [u8],
    },
}

impl<'a> BackendView<'a> {
    /// Decodes a validated [`frame::RawFrame`] into a zero-copy [`BackendView`] under `version`.
    ///
    /// `version` governs cancel-key length validation in `BackendKeyData` (exact 4 bytes for
    /// [`version::ProtocolVersion::V3_0`], 4–256 bytes for [`version::ProtocolVersion::V3_2`]).
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError`] if the payload violates protocol structure, UTF-8 rules,
    /// transaction-status bytes, COPY format codes, or cancel-key length bounds for `version`.
    pub fn decode(
        frame: &'a frame::RawFrame,
        version: version::ProtocolVersion,
    ) -> Result<Self, error::WireError> {
        let payload = frame.payload();
        let mut reader = wire::WireReader::new(payload);

        match frame.tag() {
            BE_AUTHENTICATION
            | BE_BACKEND_KEY_DATA
            | BE_NEGOTIATE_PROTOCOL_VERSION
            | BE_PARAMETER_STATUS => Self::decode_startup_or_auth(frame, &mut reader, version),
            BE_READY_FOR_QUERY
            | BE_COMMAND_COMPLETE
            | BE_EMPTY_QUERY_RESPONSE
            | BE_ERROR_RESPONSE
            | BE_NOTICE_RESPONSE
            | BE_NOTIFICATION_RESPONSE => {
                Self::decode_status_or_notice(frame.tag(), payload, &mut reader)
            }
            BE_PARSE_COMPLETE
            | BE_BIND_COMPLETE
            | BE_CLOSE_COMPLETE
            | BE_NO_DATA
            | BE_PORTAL_SUSPENDED
            | BE_ROW_DESCRIPTION
            | BE_PARAMETER_DESCRIPTION
            | BE_DATA_ROW => Self::decode_extended_or_row(frame.tag(), payload, &mut reader),
            BE_COPY_IN_RESPONSE
            | BE_COPY_OUT_RESPONSE
            | BE_COPY_BOTH_RESPONSE
            | BE_COPY_DATA
            | BE_COPY_DONE => Self::decode_copy(frame.tag(), payload, &mut reader),
            tag => Ok(Self::Other { tag, payload }),
        }
    }

    fn decode_startup_or_auth(
        frame: &'a frame::RawFrame,
        reader: &mut wire::WireReader<'a>,
        version: version::ProtocolVersion,
    ) -> Result<Self, error::WireError> {
        match frame.tag() {
            BE_AUTHENTICATION => Authentication::decode(reader).map(Self::Authentication),
            BE_BACKEND_KEY_DATA => {
                let pid = reader.read_i32(error::WireMessageKind::BackendKeyData)?;
                let secret = cancel::CancelKey::for_version(
                    version,
                    frame.payload_bytes().slice(size_of::<i32>()..),
                )?;

                Ok(Self::BackendKeyData(cancel::BackendKey {
                    pid: cancel::BackendPid(pid),
                    secret,
                }))
            }
            BE_NEGOTIATE_PROTOCOL_VERSION => {
                let newest_minor_raw =
                    reader.read_i32(error::WireMessageKind::NegotiateProtocolVersion)?;
                let newest_minor_version = u32::try_from(newest_minor_raw).map_err(|_| {
                    error::WireError::InvalidPayload {
                        message: error::WireMessageKind::NegotiateProtocolVersion,
                        reason: error::PayloadViolation::NegativeNewestMinorVersion,
                    }
                })?;

                let count_raw =
                    reader.read_i32(error::WireMessageKind::NegotiateProtocolVersion)?;
                let count =
                    usize::try_from(count_raw).map_err(|_| error::WireError::InvalidPayload {
                        message: error::WireMessageKind::NegotiateProtocolVersion,
                        reason: error::PayloadViolation::NegativeUnrecognizedOptionCount,
                    })?;
                let unrecognized_options = UnrecognizedOptions::parse(reader.remaining(), count)?;

                Ok(Self::NegotiateProtocolVersion {
                    newest_minor_version,
                    unrecognized_options,
                })
            }
            BE_PARAMETER_STATUS => {
                let name = reader.read_cstr()?;
                let value = reader.read_cstr()?;
                reader.ensure_eof(error::WireMessageKind::ParameterStatus)?;

                Ok(Self::ParameterStatus { name, value })
            }
            tag => Ok(Self::Other {
                tag,
                payload: frame.payload(),
            }),
        }
    }

    fn decode_status_or_notice(
        tag: u8,
        payload: &'a [u8],
        reader: &mut wire::WireReader<'a>,
    ) -> Result<Self, error::WireError> {
        match tag {
            BE_READY_FOR_QUERY => {
                let status_byte = reader.read_u8(error::WireMessageKind::ReadyForQuery)?;
                reader.ensure_eof(error::WireMessageKind::ReadyForQuery)?;
                let status = TransactionStatus::from_byte(status_byte)?;

                Ok(Self::ReadyForQuery { status })
            }
            BE_COMMAND_COMPLETE => {
                let cmd_tag = reader.read_cstr()?;
                reader.ensure_eof(error::WireMessageKind::CommandComplete)?;

                Ok(Self::CommandComplete(command_tag::CommandTag::parse(
                    cmd_tag.as_str(),
                )))
            }
            BE_EMPTY_QUERY_RESPONSE => {
                reader.ensure_eof(error::WireMessageKind::EmptyQueryResponse)?;

                Ok(Self::EmptyQueryResponse)
            }
            BE_ERROR_RESPONSE => ErrorFields::parse(payload, error::WireMessageKind::ErrorResponse)
                .map(Self::ErrorResponse),
            BE_NOTICE_RESPONSE => {
                ErrorFields::parse(payload, error::WireMessageKind::NoticeResponse)
                    .map(Self::NoticeResponse)
            }
            BE_NOTIFICATION_RESPONSE => {
                let pid = reader.read_i32(error::WireMessageKind::NotificationResponse)?;
                let channel = reader.read_cstr()?;
                let notif_payload = reader.read_cstr()?;
                reader.ensure_eof(error::WireMessageKind::NotificationResponse)?;

                Ok(Self::NotificationResponse {
                    process_id: cancel::BackendPid(pid),
                    channel,
                    payload: notif_payload,
                })
            }
            other => Ok(Self::Other {
                tag: other,
                payload,
            }),
        }
    }

    fn decode_extended_or_row(
        tag: u8,
        payload: &'a [u8],
        reader: &mut wire::WireReader<'a>,
    ) -> Result<Self, error::WireError> {
        match tag {
            BE_PARSE_COMPLETE => {
                reader.ensure_eof(error::WireMessageKind::ParseComplete)?;

                Ok(Self::ParseComplete)
            }
            BE_BIND_COMPLETE => {
                reader.ensure_eof(error::WireMessageKind::BindComplete)?;

                Ok(Self::BindComplete)
            }
            BE_CLOSE_COMPLETE => {
                reader.ensure_eof(error::WireMessageKind::CloseComplete)?;

                Ok(Self::CloseComplete)
            }
            BE_NO_DATA => {
                reader.ensure_eof(error::WireMessageKind::NoData)?;

                Ok(Self::NoData)
            }
            BE_PORTAL_SUSPENDED => {
                reader.ensure_eof(error::WireMessageKind::PortalSuspended)?;

                Ok(Self::PortalSuspended)
            }
            BE_ROW_DESCRIPTION => {
                let column_count =
                    reader.read_non_negative_i16(error::WireMessageKind::RowDescription)?;

                Ok(Self::RowDescription {
                    column_count,
                    raw_payload: payload,
                })
            }
            BE_PARAMETER_DESCRIPTION => {
                let param_count =
                    reader.read_non_negative_i16(error::WireMessageKind::ParameterDescription)?;
                let expected_bytes = usize::from(param_count)
                    .checked_mul(size_of::<u32>())
                    .ok_or(error::WireError::LengthOverflow)?;
                if reader.remaining().len() != expected_bytes {
                    return Err(error::WireError::InvalidPayload {
                        message: error::WireMessageKind::ParameterDescription,
                        reason: error::PayloadViolation::ParameterOidLengthMismatch,
                    });
                }

                Ok(Self::ParameterDescription {
                    param_count,
                    raw_payload: payload,
                })
            }
            BE_DATA_ROW => {
                let column_count = reader.read_non_negative_i16(error::WireMessageKind::DataRow)?;

                Ok(Self::DataRow {
                    column_count,
                    raw_payload: payload,
                })
            }
            other => Ok(Self::Other {
                tag: other,
                payload,
            }),
        }
    }

    fn decode_copy(
        tag: u8,
        payload: &'a [u8],
        reader: &mut wire::WireReader<'a>,
    ) -> Result<Self, error::WireError> {
        match tag {
            BE_COPY_IN_RESPONSE => {
                CopyResponse::decode(reader, error::WireMessageKind::CopyInResponse)
                    .map(Self::CopyInResponse)
            }
            BE_COPY_OUT_RESPONSE => {
                CopyResponse::decode(reader, error::WireMessageKind::CopyOutResponse)
                    .map(Self::CopyOutResponse)
            }
            BE_COPY_BOTH_RESPONSE => {
                CopyResponse::decode(reader, error::WireMessageKind::CopyBothResponse)
                    .map(Self::CopyBothResponse)
            }
            BE_COPY_DATA => Ok(Self::CopyData { data: payload }),
            BE_COPY_DONE => {
                reader.ensure_eof(error::WireMessageKind::CopyDone)?;

                Ok(Self::CopyDone)
            }
            other => Ok(Self::Other {
                tag: other,
                payload,
            }),
        }
    }

    /// Returns `true` for asynchronous backend messages that never advance exchange state.
    #[must_use]
    pub const fn is_async(&self) -> bool {
        matches!(
            self,
            Self::NotificationResponse { .. }
                | Self::NoticeResponse(_)
                | Self::ParameterStatus { .. }
        )
    }

    /// Returns the 1-byte PostgreSQL backend message tag.
    #[must_use]
    pub const fn tag(&self) -> u8 {
        match self {
            Self::Authentication(_) => BE_AUTHENTICATION,
            Self::BackendKeyData(_) => BE_BACKEND_KEY_DATA,
            Self::NegotiateProtocolVersion { .. } => BE_NEGOTIATE_PROTOCOL_VERSION,
            Self::ParameterStatus { .. } => BE_PARAMETER_STATUS,
            Self::ReadyForQuery { .. } => BE_READY_FOR_QUERY,
            Self::CommandComplete(_) => BE_COMMAND_COMPLETE,
            Self::EmptyQueryResponse => BE_EMPTY_QUERY_RESPONSE,
            Self::ErrorResponse(_) => BE_ERROR_RESPONSE,
            Self::NoticeResponse(_) => BE_NOTICE_RESPONSE,
            Self::NotificationResponse { .. } => BE_NOTIFICATION_RESPONSE,
            Self::ParseComplete => BE_PARSE_COMPLETE,
            Self::BindComplete => BE_BIND_COMPLETE,
            Self::CloseComplete => BE_CLOSE_COMPLETE,
            Self::NoData => BE_NO_DATA,
            Self::PortalSuspended => BE_PORTAL_SUSPENDED,
            Self::RowDescription { .. } => BE_ROW_DESCRIPTION,
            Self::ParameterDescription { .. } => BE_PARAMETER_DESCRIPTION,
            Self::DataRow { .. } => BE_DATA_ROW,
            Self::CopyInResponse(_) => BE_COPY_IN_RESPONSE,
            Self::CopyOutResponse(_) => BE_COPY_OUT_RESPONSE,
            Self::CopyBothResponse(_) => BE_COPY_BOTH_RESPONSE,
            Self::CopyData { .. } => BE_COPY_DATA,
            Self::CopyDone => BE_COPY_DONE,
            Self::Other { tag, .. } => *tag,
        }
    }
}
