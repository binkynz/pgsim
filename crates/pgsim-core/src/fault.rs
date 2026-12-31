//! Server-authoritative fault specifications, isolation gates, plans, and baseline sweeps.
//!
//! SQLSTATE faults execute on the real PostgreSQL backend via PL/pgSQL `RAISE EXCEPTION`
//! (<https://www.postgresql.org/docs/current/plpgsql-errors-and-messages.html>) so transaction
//! abort state, savepoints, and `COMMIT`-in-failed-block semantics remain server-authoritative.

use std::{fmt, str::FromStr};

use pgwire_core::{session, sqlstate};
use serde::{Deserialize, Serialize};

use crate::error;

mod injector;
mod policy;
mod set;
mod sweep;

pub use injector::{
    CommitFaultAction, ExecutableFaultAction, FaultAction, FaultInjector, FaultPlan, FaultRule,
    NoFaults, RuleFaultInjector,
};
pub use policy::{
    FaultPermission, FaultPolicy, FaultSite, ScheduledFault, SerializationGate, SiteKind,
    TxControlSite,
};
pub use set::{FaultSet, FaultSetIter};
pub use sweep::{
    SamplingStrategy, SiteFilter, SweepFilter, SweepGenerator, SweepLimit, TxControlFilter,
};

/// PL/pgSQL statement raising SQLSTATE `40001` (`serialization_failure`) on the real backend.
pub const RAISE_SERIALIZATION_FAILURE_SQL: &str =
    "DO $$ BEGIN RAISE EXCEPTION 'pgsim injected fault' USING ERRCODE = '40001'; END $$;";

/// PL/pgSQL statement raising SQLSTATE `40P01` (`deadlock_detected`) on the real backend.
pub const RAISE_DEADLOCK_DETECTED_SQL: &str =
    "DO $$ BEGIN RAISE EXCEPTION 'pgsim injected fault' USING ERRCODE = '40P01'; END $$;";

/// PL/pgSQL statement raising SQLSTATE `55P03` (`lock_not_available`) on the real backend.
pub const RAISE_LOCK_NOT_AVAILABLE_SQL: &str =
    "DO $$ BEGIN RAISE EXCEPTION 'pgsim injected fault' USING ERRCODE = '55P03'; END $$;";

/// PL/pgSQL statement raising SQLSTATE `57014` (`query_canceled` / `statement_timeout`) on the
/// real backend.
pub const RAISE_STATEMENT_TIMEOUT_SQL: &str =
    "DO $$ BEGIN RAISE EXCEPTION 'pgsim injected fault' USING ERRCODE = '57014'; END $$;";

/// PL/pgSQL statement raising SQLSTATE `25006` (`read_only_sql_transaction`) on the real backend.
pub const RAISE_READ_ONLY_TRANSACTION_SQL: &str =
    "DO $$ BEGIN RAISE EXCEPTION 'pgsim injected fault' USING ERRCODE = '25006'; END $$;";

/// Fault classes injectable at PostgreSQL wire boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum FaultKind {
    /// Forward `COMMIT` or autocommit DML, observe `CommandComplete`, then RST the client socket.
    AmbiguousCommit,
    /// Inject server-side SQLSTATE `40001` via [`RAISE_SERIALIZATION_FAILURE_SQL`].
    SerializationFailure,
    /// Inject server-side SQLSTATE `40P01` via [`RAISE_DEADLOCK_DETECTED_SQL`].
    DeadlockDetected,
    /// Inject server-side SQLSTATE `55P03` via [`RAISE_LOCK_NOT_AVAILABLE_SQL`].
    LockNotAvailable,
    /// Inject server-side SQLSTATE `57014` via [`RAISE_STATEMENT_TIMEOUT_SQL`].
    StatementTimeout,
    /// Inject server-side SQLSTATE `25006` via [`RAISE_READ_ONLY_TRANSACTION_SQL`].
    ReadOnlyTransaction,
    /// Drop client and backend connections cleanly with synchronous backend teardown.
    Disconnect,
}

impl FaultKind {
    /// All built-in fault classes supported by PostgreSQL wire injection.
    pub const ALL: [Self; 7] = [
        Self::AmbiguousCommit,
        Self::SerializationFailure,
        Self::DeadlockDetected,
        Self::LockNotAvailable,
        Self::StatementTimeout,
        Self::ReadOnlyTransaction,
        Self::Disconnect,
    ];

    /// Maps this fault class to its [`SqlStateFault`] variant, or `None` for transport faults.
    #[must_use]
    pub const fn as_sqlstate_fault(self) -> Option<SqlStateFault> {
        match self {
            Self::SerializationFailure => Some(SqlStateFault::SerializationFailure),
            Self::DeadlockDetected => Some(SqlStateFault::DeadlockDetected),
            Self::LockNotAvailable => Some(SqlStateFault::LockNotAvailable),
            Self::StatementTimeout => Some(SqlStateFault::StatementTimeout),
            Self::ReadOnlyTransaction => Some(SqlStateFault::ReadOnlyTransaction),
            Self::AmbiguousCommit | Self::Disconnect => None,
        }
    }

    /// Returns the validated PostgreSQL [`sqlstate::SqlState`] injected by this fault, if any.
    #[must_use]
    pub const fn sqlstate(self) -> Option<sqlstate::SqlState> {
        match self.as_sqlstate_fault() {
            Some(fault) => Some(fault.sqlstate()),
            None => None,
        }
    }

    /// Returns the PL/pgSQL injection query for SQLSTATE faults, or `None` for transport faults.
    #[must_use]
    pub const fn injection_sql(self) -> Option<&'static str> {
        match self.as_sqlstate_fault() {
            Some(fault) => Some(fault.sql()),
            None => None,
        }
    }

    /// Returns the canonical snake_case identifier for this fault class.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AmbiguousCommit => "ambiguous_commit",
            Self::SerializationFailure => "serialization_failure",
            Self::DeadlockDetected => "deadlock_detected",
            Self::LockNotAvailable => "lock_not_available",
            Self::StatementTimeout => "statement_timeout",
            Self::ReadOnlyTransaction => "read_only_transaction",
            Self::Disconnect => "disconnect",
        }
    }

    /// Returns `true` when this fault injects a server-side SQLSTATE error.
    #[must_use]
    pub const fn is_sqlstate_fault(self) -> bool {
        self.as_sqlstate_fault().is_some()
    }

    /// Returns the unique single-bit mask identifying this fault class inside [`FaultSet`].
    pub(crate) const fn bit(self) -> u8 {
        match self {
            Self::AmbiguousCommit => 1 << 0,
            Self::SerializationFailure => 1 << 1,
            Self::DeadlockDetected => 1 << 2,
            Self::LockNotAvailable => 1 << 3,
            Self::StatementTimeout => 1 << 4,
            Self::ReadOnlyTransaction => 1 << 5,
            Self::Disconnect => 1 << 6,
        }
    }
}

impl fmt::Display for FaultKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for FaultKind {
    type Err = error::CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "ambiguous_commit" => Ok(Self::AmbiguousCommit),
            "serialization_failure" => Ok(Self::SerializationFailure),
            "deadlock_detected" => Ok(Self::DeadlockDetected),
            "lock_not_available" => Ok(Self::LockNotAvailable),
            "statement_timeout" => Ok(Self::StatementTimeout),
            "read_only_transaction" => Ok(Self::ReadOnlyTransaction),
            "disconnect" => Ok(Self::Disconnect),
            _ => Err(error::CoreError::InvalidFaultKind { raw: s.to_owned() }),
        }
    }
}

/// Server-side SQLSTATE error injected via PL/pgSQL `RAISE EXCEPTION`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SqlStateFault {
    /// Inject SQLSTATE `40001` (`serialization_failure`).
    SerializationFailure,
    /// Inject SQLSTATE `40P01` (`deadlock_detected`).
    DeadlockDetected,
    /// Inject SQLSTATE `55P03` (`lock_not_available`).
    LockNotAvailable,
    /// Inject SQLSTATE `57014` (`query_canceled` / `statement_timeout`).
    StatementTimeout,
    /// Inject SQLSTATE `25006` (`read_only_sql_transaction`).
    ReadOnlyTransaction,
}

impl SqlStateFault {
    /// Returns the validated PostgreSQL [`sqlstate::SqlState`] error code.
    #[must_use]
    pub const fn sqlstate(self) -> sqlstate::SqlState {
        match self {
            Self::SerializationFailure => sqlstate::SqlState::SERIALIZATION_FAILURE,
            Self::DeadlockDetected => sqlstate::SqlState::DEADLOCK_DETECTED,
            Self::LockNotAvailable => sqlstate::SqlState::LOCK_NOT_AVAILABLE,
            Self::StatementTimeout => sqlstate::SqlState::QUERY_CANCELED,
            Self::ReadOnlyTransaction => sqlstate::SqlState::READ_ONLY_SQL_TRANSACTION,
        }
    }

    /// Returns the PL/pgSQL `DO $$ ... $$` statement raising this fault's SQLSTATE.
    #[must_use]
    pub const fn sql(self) -> &'static str {
        match self {
            Self::SerializationFailure => RAISE_SERIALIZATION_FAILURE_SQL,
            Self::DeadlockDetected => RAISE_DEADLOCK_DETECTED_SQL,
            Self::LockNotAvailable => RAISE_LOCK_NOT_AVAILABLE_SQL,
            Self::StatementTimeout => RAISE_STATEMENT_TIMEOUT_SQL,
            Self::ReadOnlyTransaction => RAISE_READ_ONLY_TRANSACTION_SQL,
        }
    }

    /// Returns the canonical [`FaultKind`] corresponding to this SQLSTATE fault.
    #[must_use]
    pub const fn fault_kind(self) -> FaultKind {
        match self {
            Self::SerializationFailure => FaultKind::SerializationFailure,
            Self::DeadlockDetected => FaultKind::DeadlockDetected,
            Self::LockNotAvailable => FaultKind::LockNotAvailable,
            Self::StatementTimeout => FaultKind::StatementTimeout,
            Self::ReadOnlyTransaction => FaultKind::ReadOnlyTransaction,
        }
    }
}

/// PostgreSQL transaction isolation level controlling realistic fault gating.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum IsolationLevel {
    /// `READ UNCOMMITTED` (treated by PostgreSQL as `READ COMMITTED`).
    ReadUncommitted,
    /// `READ COMMITTED` (PostgreSQL default).
    ReadCommitted,
    /// `REPEATABLE READ`.
    RepeatableRead,
    /// `SERIALIZABLE`.
    Serializable,
}

impl IsolationLevel {
    /// Returns the canonical lowercase PostgreSQL isolation level name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadUncommitted => "read uncommitted",
            Self::ReadCommitted => "read committed",
            Self::RepeatableRead => "repeatable read",
            Self::Serializable => "serializable",
        }
    }

    /// Returns `true` when PostgreSQL may naturally emit SQLSTATE `40001` at this level.
    #[must_use]
    pub const fn allows_default_serialization_failure(self) -> bool {
        matches!(self, Self::RepeatableRead | Self::Serializable)
    }
}

impl fmt::Display for IsolationLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for IsolationLevel {
    type Err = error::CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut parts = s.split_whitespace();

        match (parts.next(), parts.next(), parts.next()) {
            (Some(single), None, None) if single.eq_ignore_ascii_case("serializable") => {
                Ok(Self::Serializable)
            }
            (Some(first), Some(second), None)
                if first.eq_ignore_ascii_case("read")
                    && second.eq_ignore_ascii_case("committed") =>
            {
                Ok(Self::ReadCommitted)
            }
            (Some(first), Some(second), None)
                if first.eq_ignore_ascii_case("read")
                    && second.eq_ignore_ascii_case("uncommitted") =>
            {
                Ok(Self::ReadUncommitted)
            }
            (Some(first), Some(second), None)
                if first.eq_ignore_ascii_case("repeatable")
                    && second.eq_ignore_ascii_case("read") =>
            {
                Ok(Self::RepeatableRead)
            }
            _ => Err(error::CoreError::InvalidIsolationLevel { raw: s.to_owned() }),
        }
    }
}

/// Fault-injection eligibility of a protocol frontend event.
///
/// Only simple `Query` and extended `Execute` may trigger SQLSTATE fault injection;
/// cache-mutating and control frames pass through untouched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FaultEligibility {
    /// Eligible for server-authoritative fault injection (`Query` or `Execute`).
    Injectable,
    /// Must be forwarded without fault injection.
    PassThrough,
}

impl FaultEligibility {
    /// Classifies a decoded [`session::FrontendEvent`] for SQLSTATE fault-injection eligibility.
    #[must_use]
    pub const fn from_frontend_event(event: session::FrontendEvent) -> Self {
        match event {
            session::FrontendEvent::SimpleQuery
            | session::FrontendEvent::Extended {
                op: session::ExtendedOp::Execute,
                ..
            } => Self::Injectable,
            _ => Self::PassThrough,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn as_sqlstate_fault_agrees_with_sqlstate_and_sql() {
        for kind in FaultKind::ALL {
            match kind.as_sqlstate_fault() {
                Some(sf) => {
                    assert_eq!(sf.fault_kind(), kind);
                    assert_eq!(kind.sqlstate(), Some(sf.sqlstate()));
                    assert_eq!(kind.injection_sql(), Some(sf.sql()));
                    assert!(kind.is_sqlstate_fault());
                }
                None => {
                    assert_eq!(kind.sqlstate(), None);
                    assert_eq!(kind.injection_sql(), None);
                    assert!(!kind.is_sqlstate_fault());
                }
            }
        }
    }

    #[test]
    fn scoped_fault_actions_agree_with_site_kind_allows() {
        for kind in FaultKind::ALL {
            let action = FaultAction::from_kind(kind);

            assert_eq!(
                SiteKind::ExecutableQuery.allows(kind),
                action.for_executable().is_some(),
                "executable mismatch for {kind}"
            );
            assert_eq!(
                SiteKind::CommitBoundary.allows(kind),
                action.for_commit().is_some(),
                "commit boundary mismatch for {kind}"
            );
            assert_eq!(
                SiteKind::AutocommitDml.allows(kind),
                action.for_commit().is_some(),
                "autocommit dml mismatch for {kind}"
            );

            if let Some(exec) = action.for_executable() {
                assert_eq!(exec.fault_kind(), Some(kind));
            }
            if let Some(commit) = action.for_commit() {
                assert_eq!(commit.fault_kind(), Some(kind));
            }
        }

        assert_eq!(
            FaultAction::PassThrough.for_executable(),
            Some(ExecutableFaultAction::PassThrough)
        );
        assert_eq!(
            FaultAction::PassThrough.for_commit(),
            Some(CommitFaultAction::PassThrough)
        );
    }
}
