//! Backend process identifiers, validated cancel secret keys, and `CancelRequest` framing.
//!
//! Protocol v3.0 requires fixed 4-byte cancel keys; protocol v3.2 allows 4–256 bytes.

use std::fmt;

use bytes::{BufMut, Bytes};

use crate::{error, frame, limits, version, wire};

/// Fixed byte length of a protocol v3.0 cancel secret key.
pub const CANCEL_KEY_LEN_V3_0: usize = 4;

/// Minimum byte length of a protocol v3.2 cancel secret key.
pub const MIN_CANCEL_KEY_LEN_V3_2: usize = 4;

/// Maximum byte length of a protocol v3.2 cancel secret key.
pub const MAX_CANCEL_KEY_LEN_V3_2: usize = 256;

/// PostgreSQL backend process identifier carried by `BackendKeyData` and `CancelRequest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BackendPid(pub i32);

impl fmt::Display for BackendPid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<i32> for BackendPid {
    fn from(value: i32) -> Self {
        Self(value)
    }
}

impl From<BackendPid> for i32 {
    fn from(value: BackendPid) -> Self {
        value.0
    }
}

/// Validated cancel secret key carried by `BackendKeyData` and `CancelRequest`.
///
/// Protocol v3.0 requires exactly 4 bytes; protocol v3.2 requires 4–256 bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CancelKey(Bytes);

impl CancelKey {
    /// Validates and wraps a cancel secret key for the negotiated `version`.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidCancelKeyLength`] if the byte length violates `version`.
    pub fn for_version(
        version: version::ProtocolVersion,
        bytes: impl Into<Bytes>,
    ) -> Result<Self, error::WireError> {
        let bytes = bytes.into();
        let len = bytes.len();
        let valid = match version {
            version::ProtocolVersion::V3_0 => len == CANCEL_KEY_LEN_V3_0,
            version::ProtocolVersion::V3_2 => {
                (MIN_CANCEL_KEY_LEN_V3_2..=MAX_CANCEL_KEY_LEN_V3_2).contains(&len)
            }
        };
        if !valid {
            return Err(error::WireError::InvalidCancelKeyLength { len, version });
        }

        Ok(Self(bytes))
    }

    /// Validates and wraps a cancel secret key received in an out-of-band `CancelRequest`.
    ///
    /// Accepts the union of v3.0 and v3.2 lengths (`4..=256` bytes) because `CancelRequest`
    /// arrives on a separate connection without prior version negotiation.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidCancelRequestKeyLength`] if the byte length is outside
    /// `4..=256`.
    pub fn from_request(bytes: impl Into<Bytes>) -> Result<Self, error::WireError> {
        let bytes = bytes.into();
        let len = bytes.len();
        if !(MIN_CANCEL_KEY_LEN_V3_2..=MAX_CANCEL_KEY_LEN_V3_2).contains(&len) {
            return Err(error::WireError::InvalidCancelRequestKeyLength { len });
        }

        Ok(Self(bytes))
    }

    pub(crate) fn from_validated_request(bytes: Bytes) -> Self {
        debug_assert!(
            (MIN_CANCEL_KEY_LEN_V3_2..=MAX_CANCEL_KEY_LEN_V3_2).contains(&bytes.len()),
            "CancelRequest key length must be validated before wrapping"
        );

        Self(bytes)
    }

    /// Returns the secret key bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Consumes the wrapper and returns the underlying [`Bytes`].
    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        self.0
    }

    /// Returns the byte length of the secret key.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if the key has zero length (always `false` for validated keys).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl AsRef<[u8]> for CancelKey {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

/// Backend process ID and secret key reported by `BackendKeyData` (`'K'`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BackendKey {
    /// Target backend process identifier.
    pub pid: BackendPid,
    /// Protocol-version-validated cancel secret key.
    pub secret: CancelKey,
}

/// Out-of-band `CancelRequest` targeting an active backend session.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CancelRequest {
    /// Target backend process identifier.
    pub pid: BackendPid,
    /// Validated cancel secret key (`4..=256` bytes).
    pub secret: CancelKey,
}

impl wire::Encode for CancelRequest {
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        limits: limits::FrameLimits,
    ) -> Result<(), error::WireError> {
        let body_len = size_of::<i32>()
            .checked_add(self.secret.len())
            .ok_or(error::WireError::LengthOverflow)?;

        wire::WireWriter::new(dst, limits.max_frame_bytes).write_untagged(
            frame::CANCEL_REQUEST_CODE,
            body_len,
            |w| {
                w.put_i32(self.pid.0);
                w.put_slice(self.secret.as_bytes());
            },
        )
    }
}
