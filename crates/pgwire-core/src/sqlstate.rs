//! Validated 5-byte PostgreSQL SQLSTATE error codes.
//!
//! Format follows <https://www.postgresql.org/docs/current/errcodes-appendix.html>:
//! five ASCII uppercase alphanumeric characters (`'0'..='9'` or `'A'..='Z'`).

use std::{fmt, str::FromStr};

use crate::error;

/// Fixed byte length of a PostgreSQL SQLSTATE error code.
pub const SQLSTATE_LEN: usize = 5;

/// Validated 5-byte ASCII uppercase alphanumeric PostgreSQL SQLSTATE code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SqlState([u8; SQLSTATE_LEN]);

impl SqlState {
    /// Serialization failure (`40001`).
    pub const SERIALIZATION_FAILURE: Self = Self(*b"40001");

    /// Deadlock detected (`40P01`).
    pub const DEADLOCK_DETECTED: Self = Self(*b"40P01");

    /// Lock not available (`55P03`).
    pub const LOCK_NOT_AVAILABLE: Self = Self(*b"55P03");

    /// Command issued inside a failed SQL transaction block (`25P02`).
    pub const IN_FAILED_SQL_TRANSACTION: Self = Self(*b"25P02");

    /// Query canceled, including `statement_timeout` expiration (`57014`).
    pub const QUERY_CANCELED: Self = Self(*b"57014");

    /// Write operation attempted inside a read-only SQL transaction (`25006`).
    pub const READ_ONLY_SQL_TRANSACTION: Self = Self(*b"25006");

    /// Validates and wraps a 5-byte ASCII uppercase alphanumeric SQLSTATE slice.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidSqlState`] if `bytes.len() != 5` or any byte is outside
    /// `'0'..='9' | 'A'..='Z'`.
    pub const fn from_bytes(bytes: &[u8]) -> Result<Self, error::WireError> {
        if bytes.len() != SQLSTATE_LEN {
            return Err(error::WireError::InvalidSqlState);
        }

        let mut i = 0;
        while i < SQLSTATE_LEN {
            let b = bytes[i];
            if !matches!(b, b'0'..=b'9' | b'A'..=b'Z') {
                return Err(error::WireError::InvalidSqlState);
            }

            i += 1;
        }

        Ok(Self([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4]]))
    }

    /// Returns the raw 5-byte ASCII uppercase alphanumeric SQLSTATE code.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; SQLSTATE_LEN] {
        &self.0
    }

    /// Returns the SQLSTATE code as a validated UTF-8 string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0).unwrap_or("")
    }
}

impl AsRef<str> for SqlState {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for SqlState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SqlState {
    type Err = error::WireError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_bytes(s.as_bytes())
    }
}

impl TryFrom<&str> for SqlState {
    type Error = error::WireError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::from_bytes(value.as_bytes())
    }
}

impl PartialEq<&str> for SqlState {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for SqlState {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("SqlState")
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^[0-9A-Z]{5}$",
            "minLength": 5,
            "maxLength": 5
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_sqlstate_format() {
        assert_eq!(SqlState::SERIALIZATION_FAILURE, "40001");
        assert_eq!(SqlState::DEADLOCK_DETECTED.as_str(), "40P01");
        assert_eq!(SqlState::LOCK_NOT_AVAILABLE.to_string(), "55P03");
        assert_eq!(
            "25P02".parse::<SqlState>(),
            Ok(SqlState::IN_FAILED_SQL_TRANSACTION)
        );
        assert_eq!(SqlState::QUERY_CANCELED, "57014");
        assert_eq!("57014".parse::<SqlState>(), Ok(SqlState::QUERY_CANCELED));
        assert_eq!(SqlState::READ_ONLY_SQL_TRANSACTION, "25006");
        assert_eq!(
            "25006".parse::<SqlState>(),
            Ok(SqlState::READ_ONLY_SQL_TRANSACTION)
        );
        assert_eq!(
            SqlState::from_bytes(b"4000"),
            Err(error::WireError::InvalidSqlState)
        );
        assert_eq!(
            SqlState::from_bytes(b"40p01"),
            Err(error::WireError::InvalidSqlState)
        );
        assert_eq!(
            SqlState::try_from("400011"),
            Err(error::WireError::InvalidSqlState)
        );
    }
}
