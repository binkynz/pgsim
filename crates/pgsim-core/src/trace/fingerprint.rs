//! Redacted SQL fingerprints, validated checkpoint labels, and per-step trace metadata.

use std::{fmt, str::FromStr};

use pgwire_core::{backend, sqlstate};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{error, ids, observer};

/// Maximum UTF-8 byte length permitted for a [`CheckpointLabel`].
///
/// Keeps redacted trace files compact while accommodating descriptive milestone names.
pub const MAX_CHECKPOINT_LABEL_BYTES: usize = 128;

/// Standard 64-bit FNV-1a offset basis.
const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;

/// Standard 64-bit FNV-1a prime multiplier.
const FNV1A_PRIME: u64 = 0x0100_0000_01b3;

/// Redacted 64-bit FNV-1a fingerprint of SQL text for trace metadata.
///
/// This hash is deterministic across runs and non-cryptographic: raw SQL text is never retained,
/// though an observer who already knows a query template could test low-entropy inline literals
/// (for example in simple queries) offline against an emitted value.
///
/// In JSON, `SqlFingerprint` always serializes as a 16-character lowercase hexadecimal string
/// (`{:016x}`) to avoid precision loss in JavaScript/JSON parsers whose numbers are IEEE 754
/// doubles. While the v1 JSON Schemas specify `^[0-9a-f]{16}$`, deserialization intentionally
/// delegates to [`FromStr`] (accepting an optional `0x` prefix, uppercase hex, and shorter hex
/// forms for CLI and hand-edited input compatibility) and rejects non-strings or invalid hex.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SqlFingerprint(pub u64);

impl Serialize for SqlFingerprint {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for SqlFingerprint {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;

        Self::from_str(&raw).map_err(serde::de::Error::custom)
    }
}

impl SqlFingerprint {
    /// Computes the deterministic 64-bit FNV-1a hash of `sql`.
    #[must_use]
    pub const fn from_sql(sql: &str) -> Self {
        let bytes = sql.as_bytes();
        let mut hash = FNV1A_OFFSET_BASIS;
        let mut idx = 0;

        while idx < bytes.len() {
            hash ^= bytes[idx] as u64;
            hash = hash.wrapping_mul(FNV1A_PRIME);
            idx += 1;
        }

        Self(hash)
    }

    /// Returns the raw 64-bit fingerprint value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for SqlFingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

impl FromStr for SqlFingerprint {
    type Err = error::CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s
            .strip_prefix("0x")
            .or_else(|| s.strip_prefix("0X"))
            .unwrap_or(s);

        if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(error::CoreError::InvalidSqlFingerprint {
                raw: s.to_owned(),
                reason: "expected hexadecimal u64 fingerprint",
            });
        }

        let value = u64::from_str_radix(trimmed, 16).map_err(|_| {
            error::CoreError::InvalidSqlFingerprint {
                raw: s.to_owned(),
                reason: "hexadecimal fingerprint overflows u64",
            }
        })?;

        Ok(Self(value))
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for SqlFingerprint {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("SqlFingerprint")
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^[0-9a-f]{16}$"
        })
    }
}

/// Validated non-secret developer tag recorded as [`crate::trace::TraceEvent::Checkpoint`].
///
/// Guarantees non-empty content, length `<= MAX_CHECKPOINT_LABEL_BYTES`, and zero ASCII control
/// characters (`0x00..=0x1f`, `0x7f`). Callers must never place credentials, SQL text, or parameter
/// values in checkpoint labels.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct CheckpointLabel(String);

impl CheckpointLabel {
    /// Validates and wraps a checkpoint label string.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::InvalidCheckpointLabel`] if `raw` is empty, exceeds
    /// [`MAX_CHECKPOINT_LABEL_BYTES`], or contains ASCII control characters.
    pub fn new(raw: impl Into<String>) -> Result<Self, error::CoreError> {
        let value = raw.into();

        if value.is_empty() {
            return Err(error::CoreError::InvalidCheckpointLabel {
                reason: "label must not be empty",
            });
        }

        if value.len() > MAX_CHECKPOINT_LABEL_BYTES {
            return Err(error::CoreError::InvalidCheckpointLabel {
                reason: "label exceeds maximum length of 128 bytes",
            });
        }

        if value.bytes().any(|b| b <= 0x1f || b == 0x7f) {
            return Err(error::CoreError::InvalidCheckpointLabel {
                reason: "label must not contain ASCII control characters",
            });
        }

        Ok(Self(value))
    }

    /// Returns the validated label string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for CheckpointLabel {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for CheckpointLabel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for CheckpointLabel {
    type Err = error::CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl TryFrom<String> for CheckpointLabel {
    type Error = error::CoreError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for CheckpointLabel {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("CheckpointLabel")
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": MAX_CHECKPOINT_LABEL_BYTES,
            "pattern": "^[^\\u0000-\\u001f\\u007f]+$",
            "description": "Non-empty label without ASCII control characters. Rust validation enforces a 128 UTF-8 byte maximum; JSON Schema Draft 2020-12 maxLength counts Unicode scalar values (code points), so 65-128-character multi-byte strings exceeding 128 UTF-8 bytes pass schema validation but fail deserialization."
        })
    }
}

/// Redacted per-step protocol metadata optionally attached to [`crate::trace::TraceEvent::Step`].
///
/// Contains only coarse command buckets, transaction status, SQLSTATE codes, hashed SQL
/// fingerprints, and blocking worker IDs — never raw SQL text or parameter values.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct StepMetadata {
    /// Coarse `CommandComplete` buckets observed during this step.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<observer::CommandBucket>,
    /// Backend transaction status reported on `ReadyForQuery` at step completion.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "option_tx_status_serde"
    )]
    #[cfg_attr(
        feature = "schema",
        schemars(with = "Option<backend::TransactionStatus>")
    )]
    pub tx_status: Option<backend::TransactionStatus>,
    /// Validated SQLSTATE error observed during this step, if any.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "option_sqlstate_serde"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Option<sqlstate::SqlState>"))]
    pub sqlstate: Option<sqlstate::SqlState>,
    /// Optional redacted 64-bit FNV-1a SQL fingerprint attributed to this step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_fingerprint: Option<SqlFingerprint>,
    /// Workers currently blocking this worker when the step completed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocked_by: Vec<ids::WorkerId>,
}

impl StepMetadata {
    /// Creates an empty [`StepMetadata`] record.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            commands: Vec::new(),
            tx_status: None,
            sqlstate: None,
            sql_fingerprint: None,
            blocked_by: Vec::new(),
        }
    }

    /// Returns `true` when every metadata field is empty or `None`.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.commands.is_empty()
            && self.tx_status.is_none()
            && self.sqlstate.is_none()
            && self.sql_fingerprint.is_none()
            && self.blocked_by.is_empty()
    }

    /// Normalizes empty metadata to `None` so emitted traces omit empty metadata objects.
    #[must_use]
    pub fn non_empty(self) -> Option<Self> {
        (!self.is_empty()).then_some(self)
    }
}

mod option_tx_status_serde {
    use pgwire_core::backend;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S>(
        value: &Option<backend::TransactionStatus>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(status) => crate::observer::tx_status_serde::serialize(status, serializer),
            None => serializer.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<Option<backend::TransactionStatus>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = Option::<String>::deserialize(deserializer)?;

        raw.map(|label| {
            crate::observer::tx_status_serde::parse(&label).map_err(serde::de::Error::custom)
        })
        .transpose()
    }
}

mod option_sqlstate_serde {
    use std::str::FromStr;

    use pgwire_core::sqlstate;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S>(
        value: &Option<sqlstate::SqlState>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(code) => serializer.serialize_str(code.as_str()),
            None => serializer.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<Option<sqlstate::SqlState>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = Option::<String>::deserialize(deserializer)?;

        raw.map(|code| sqlstate::SqlState::from_str(&code).map_err(serde::de::Error::custom))
            .transpose()
    }
}
