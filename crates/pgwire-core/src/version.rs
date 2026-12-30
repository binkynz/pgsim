//! PostgreSQL wire-protocol version codes and minor-version negotiation.
//!
//! Values follow <https://www.postgresql.org/docs/current/protocol-message-formats.html>.

use crate::error;

/// Protocol version 3.0 wire code (major 3, minor 0; fixed 4-byte cancel secret key).
pub const PROTOCOL_VERSION_3_0: u32 = 0x0003_0000;

/// Protocol version 3.2 wire code (major 3, minor 2; variable-length 4–256 byte cancel secret key).
pub const PROTOCOL_VERSION_3_2: u32 = 0x0003_0002;

/// Major protocol version number encoded in the upper 16 bits of the startup version word.
pub const PROTOCOL_MAJOR_3: u32 = 3;

/// Minor protocol version number for PostgreSQL wire protocol 3.2.
pub const PROTOCOL_MINOR_3_2: u32 = 2;

/// Negotiated PostgreSQL frontend/backend protocol minor version family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum ProtocolVersion {
    /// PostgreSQL wire protocol 3.0 (fixed 4-byte cancel secret key).
    V3_0,
    /// PostgreSQL wire protocol 3.2 (variable-length 4–256 byte cancel secret key).
    V3_2,
}

impl ProtocolVersion {
    /// Returns the canonical 32-bit wire protocol version code.
    #[must_use]
    pub const fn code(self) -> u32 {
        match self {
            Self::V3_0 => PROTOCOL_VERSION_3_0,
            Self::V3_2 => PROTOCOL_VERSION_3_2,
        }
    }

    /// Maps a 32-bit startup protocol version word into its supported major-3 family.
    ///
    /// Minor versions `>= 2` map to [`Self::V3_2`] so future minor versions preserve v3.2
    /// cancel-key framing until downgraded by `NegotiateProtocolVersion`.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::UnsupportedProtocolVersion`] if the major version is not `3`.
    pub const fn from_wire_code(code: u32) -> Result<Self, error::WireError> {
        let major = code >> 16;
        if major != PROTOCOL_MAJOR_3 {
            return Err(error::WireError::UnsupportedProtocolVersion(code));
        }

        let minor = code & 0xffff;
        if minor >= PROTOCOL_MINOR_3_2 {
            Ok(Self::V3_2)
        } else {
            Ok(Self::V3_0)
        }
    }

    /// Applies a `NegotiateProtocolVersion` `newest_minor_version` response.
    ///
    /// Downgrades [`Self::V3_2`] to [`Self::V3_0`] when `newest_minor < 2`.
    #[must_use]
    pub const fn negotiate(self, newest_minor: u32) -> Self {
        match (self, newest_minor < PROTOCOL_MINOR_3_2) {
            (Self::V3_2, true) => Self::V3_0,
            _ => self,
        }
    }
}

impl From<ProtocolVersion> for u32 {
    fn from(value: ProtocolVersion) -> Self {
        value.code()
    }
}

impl TryFrom<u32> for ProtocolVersion {
    type Error = error::WireError;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        Self::from_wire_code(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_code_mapping_and_negotiation() {
        assert_eq!(
            ProtocolVersion::from_wire_code(PROTOCOL_VERSION_3_0),
            Ok(ProtocolVersion::V3_0)
        );
        assert_eq!(
            ProtocolVersion::from_wire_code(0x0003_0001),
            Ok(ProtocolVersion::V3_0)
        );
        assert_eq!(
            ProtocolVersion::from_wire_code(PROTOCOL_VERSION_3_2),
            Ok(ProtocolVersion::V3_2)
        );
        assert_eq!(
            ProtocolVersion::from_wire_code(0x0003_0003),
            Ok(ProtocolVersion::V3_2)
        );
        assert_eq!(
            ProtocolVersion::from_wire_code(0x0002_0000),
            Err(error::WireError::UnsupportedProtocolVersion(0x0002_0000))
        );

        assert_eq!(ProtocolVersion::V3_2.negotiate(2), ProtocolVersion::V3_2);
        assert_eq!(ProtocolVersion::V3_2.negotiate(1), ProtocolVersion::V3_0);
        assert_eq!(ProtocolVersion::V3_0.negotiate(0), ProtocolVersion::V3_0);
        assert_eq!(u32::from(ProtocolVersion::V3_0), PROTOCOL_VERSION_3_0);
        assert_eq!(u32::from(ProtocolVersion::V3_2), PROTOCOL_VERSION_3_2);
        assert_eq!(
            ProtocolVersion::try_from(PROTOCOL_VERSION_3_2),
            Ok(ProtocolVersion::V3_2)
        );
        assert_eq!(
            ProtocolVersion::try_from(0x0002_0000),
            Err(error::WireError::UnsupportedProtocolVersion(0x0002_0000))
        );
    }
}
