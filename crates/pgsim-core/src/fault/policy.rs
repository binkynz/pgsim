//! Isolation gating policies, wire boundary site classification, and scheduled fault specs.

use std::{fmt, str::FromStr};

use pgwire_core::{backend, command_tag};
use serde::{Deserialize, Serialize};

use crate::{error, fault, ids, trace};

/// Whether [`fault::FaultKind::SerializationFailure`] (`40001`) requires `REPEATABLE READ` or
/// higher.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SerializationGate {
    /// Allow `40001` only under `REPEATABLE READ` or `SERIALIZABLE` isolation.
    IsolationChecked,
    /// Allow `40001` under any isolation level (explicit opt-in).
    AllowAnyIsolation,
}

/// Result of checking a [`fault::FaultKind`] against a [`FaultPolicy`] and
/// [`fault::IsolationLevel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FaultPermission {
    /// Fault injection is permitted.
    Allowed,
    /// Fault injection is suppressed by policy.
    Denied,
}

/// Policy gating which faults may be injected at a given transaction isolation level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct FaultPolicy {
    /// Gate controlling SQLSTATE `40001` injection across isolation levels.
    pub serialization_gate: SerializationGate,
}

impl FaultPolicy {
    /// Constructs a fault policy with the given serialization gate.
    #[must_use]
    pub const fn new(serialization_gate: SerializationGate) -> Self {
        Self { serialization_gate }
    }

    /// Strict default policy permitting `40001` only under `REPEATABLE READ` or `SERIALIZABLE`.
    #[must_use]
    pub const fn strict() -> Self {
        Self {
            serialization_gate: SerializationGate::IsolationChecked,
        }
    }

    /// Permissive policy allowing `40001` under any isolation level.
    #[must_use]
    pub const fn permissive() -> Self {
        Self {
            serialization_gate: SerializationGate::AllowAnyIsolation,
        }
    }

    /// Evaluates whether `kind` may be injected under `isolation`.
    #[must_use]
    pub const fn permits(
        &self,
        kind: fault::FaultKind,
        isolation: fault::IsolationLevel,
    ) -> FaultPermission {
        if matches!(kind, fault::FaultKind::SerializationFailure)
            && matches!(self.serialization_gate, SerializationGate::IsolationChecked)
            && !isolation.allows_default_serialization_failure()
        {
            return FaultPermission::Denied;
        }

        FaultPermission::Allowed
    }

    /// Evaluates whether `kind` is both structurally valid at `site` and permitted under the
    /// site's effective isolation level (preferring [`FaultSite::isolation`] over
    /// `default_isolation`).
    #[must_use]
    pub const fn permits_at(
        &self,
        kind: fault::FaultKind,
        site: &FaultSite,
        default_isolation: fault::IsolationLevel,
    ) -> FaultPermission {
        if !site.kind.allows(kind) {
            return FaultPermission::Denied;
        }

        let effective_isolation = match site.isolation {
            Some(iso) => iso,
            None => default_isolation,
        };

        self.permits(kind, effective_isolation)
    }
}

impl Default for FaultPolicy {
    fn default() -> Self {
        Self::strict()
    }
}

/// Wire boundary classification of an observed fault-injection site.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SiteKind {
    /// An executable frontend query (`Query` or `Execute`) eligible for SQLSTATE injection.
    ExecutableQuery,
    /// A backend `CommandComplete` tag ending a transaction (`COMMIT`, `PREPARE TRANSACTION`, etc.).
    CommitBoundary,
    /// A backend write-capable DML/COPY `CommandComplete` tag returning directly to `Idle`.
    AutocommitDml,
}

impl SiteKind {
    /// Classifies a backend `CommandComplete` tag and subsequent `ReadyForQuery` status.
    ///
    /// Returns `None` for non-commit commands inside an explicit transaction block and for
    /// read-only commands.
    #[must_use]
    pub const fn from_command_complete(
        tag: command_tag::CommandTag<'_>,
        tx_status: backend::TransactionStatus,
    ) -> Option<Self> {
        if tag.is_commit() {
            return Some(Self::CommitBoundary);
        }

        if tag.is_dml_write() && matches!(tx_status, backend::TransactionStatus::Idle) {
            return Some(Self::AutocommitDml);
        }

        None
    }

    /// Returns `true` when `kind` is structurally valid at this site kind.
    ///
    /// Rejects [`fault::FaultKind::AmbiguousCommit`] on [`Self::ExecutableQuery`] sites because
    /// ambiguous commits occur only after a backend `CommandComplete` tag.
    #[must_use]
    pub const fn allows(self, kind: fault::FaultKind) -> bool {
        match self {
            Self::ExecutableQuery => matches!(
                kind,
                fault::FaultKind::SerializationFailure
                    | fault::FaultKind::DeadlockDetected
                    | fault::FaultKind::LockNotAvailable
                    | fault::FaultKind::StatementTimeout
                    | fault::FaultKind::ReadOnlyTransaction
                    | fault::FaultKind::Disconnect
            ),
            Self::CommitBoundary | Self::AutocommitDml => {
                matches!(
                    kind,
                    fault::FaultKind::AmbiguousCommit | fault::FaultKind::Disconnect
                )
            }
        }
    }
}

/// Whether a candidate fault site consists purely of transaction-control SQL directives.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TxControlSite {
    /// Regular query or multi-statement batch containing non-transaction-control SQL.
    #[default]
    Regular,
    /// Query consisting exclusively of transaction-control directives (for example, `BEGIN`,
    /// `COMMIT`, `ROLLBACK`, `SAVEPOINT`, or `SET TRANSACTION`).
    TxControl,
}

/// An observed candidate fault-injection site recorded during a baseline run.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct FaultSite {
    /// Worker that traversed this site.
    pub worker: ids::WorkerId,
    /// Zero-based per-worker site index.
    #[serde(rename = "site_index")]
    pub index: ids::SiteIndex,
    /// Wire boundary kind observed at this site.
    pub kind: SiteKind,
    /// Optional redacted 64-bit FNV-1a SQL fingerprint attributed to this site.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_fingerprint: Option<trace::SqlFingerprint>,
    /// Optional observed transaction or session isolation level active at this site.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolation: Option<fault::IsolationLevel>,
    /// Whether this site consists purely of transaction-control SQL directives.
    #[serde(default)]
    pub tx_control: TxControlSite,
}

impl FaultSite {
    /// Creates a new [`FaultSite`] with no SQL fingerprint or isolation override attached.
    #[must_use]
    pub const fn new(worker: ids::WorkerId, index: ids::SiteIndex, kind: SiteKind) -> Self {
        Self {
            worker,
            index,
            kind,
            sql_fingerprint: None,
            isolation: None,
            tx_control: TxControlSite::Regular,
        }
    }

    /// Attaches a redacted [`trace::SqlFingerprint`] to this site.
    #[must_use]
    pub const fn with_fingerprint(
        mut self,
        sql_fingerprint: Option<trace::SqlFingerprint>,
    ) -> Self {
        self.sql_fingerprint = sql_fingerprint;
        self
    }

    /// Attaches an observed [`fault::IsolationLevel`] active at this site.
    #[must_use]
    pub const fn with_isolation(mut self, isolation: Option<fault::IsolationLevel>) -> Self {
        self.isolation = isolation;
        self
    }

    /// Classifies whether this site consists purely of transaction-control SQL directives.
    #[must_use]
    pub const fn with_tx_control(mut self, tx_control: TxControlSite) -> Self {
        self.tx_control = tx_control;
        self
    }
}

/// A fault scheduled for at-most-once injection at a specific worker site.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ScheduledFault {
    /// Target worker identifier.
    pub worker: ids::WorkerId,
    /// Target per-worker site index.
    pub site_index: ids::SiteIndex,
    /// Fault class to inject.
    pub kind: fault::FaultKind,
}

impl fmt::Display for ScheduledFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.worker, self.site_index, self.kind)
    }
}

impl FromStr for ScheduledFault {
    type Err = error::CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut parts = s.split(':');
        let (Some(worker_raw), Some(site_raw), Some(kind_raw), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(error::CoreError::InvalidScheduledFault {
                raw: s.to_owned(),
                reason: "expected w<id>:<site>:<kind>",
            });
        };

        let Some(worker_digits) = worker_raw.strip_prefix('w') else {
            return Err(error::CoreError::InvalidScheduledFault {
                raw: s.to_owned(),
                reason: "worker prefix must be `w`",
            });
        };

        if worker_digits.is_empty() || !worker_digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(error::CoreError::InvalidScheduledFault {
                raw: s.to_owned(),
                reason: "worker id must be an unsigned integer",
            });
        }

        let worker_id =
            worker_digits
                .parse::<u32>()
                .map_err(|_| error::CoreError::InvalidScheduledFault {
                    raw: s.to_owned(),
                    reason: "worker id overflows u32",
                })?;

        if site_raw.is_empty() || !site_raw.bytes().all(|b| b.is_ascii_digit()) {
            return Err(error::CoreError::InvalidScheduledFault {
                raw: s.to_owned(),
                reason: "site index must be an unsigned integer",
            });
        }

        let site_index =
            site_raw
                .parse::<u32>()
                .map_err(|_| error::CoreError::InvalidScheduledFault {
                    raw: s.to_owned(),
                    reason: "site index overflows u32",
                })?;

        let kind = fault::FaultKind::from_str(kind_raw)?;

        Ok(Self {
            worker: ids::WorkerId(worker_id),
            site_index: ids::SiteIndex(site_index),
            kind,
        })
    }
}
