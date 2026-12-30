//! Server-authoritative fault specifications, isolation gates, plans, and baseline sweeps.
//!
//! SQLSTATE faults execute on the real PostgreSQL backend via PL/pgSQL `RAISE EXCEPTION`
//! (<https://www.postgresql.org/docs/current/plpgsql-errors-and-messages.html>) so transaction
//! abort state, savepoints, and `COMMIT`-in-failed-block semantics remain server-authoritative.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroUsize,
    str::FromStr,
};

use pgwire_core::{backend, command_tag, session, sqlstate};
use serde::{Deserialize, Serialize};

use crate::{error, ids, trace};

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

    /// Returns the validated PostgreSQL [`sqlstate::SqlState`] injected by this fault, if any.
    #[must_use]
    pub const fn sqlstate(self) -> Option<sqlstate::SqlState> {
        match self {
            Self::SerializationFailure => Some(sqlstate::SqlState::SERIALIZATION_FAILURE),
            Self::DeadlockDetected => Some(sqlstate::SqlState::DEADLOCK_DETECTED),
            Self::LockNotAvailable => Some(sqlstate::SqlState::LOCK_NOT_AVAILABLE),
            Self::StatementTimeout => Some(sqlstate::SqlState::QUERY_CANCELED),
            Self::ReadOnlyTransaction => Some(sqlstate::SqlState::READ_ONLY_SQL_TRANSACTION),
            Self::AmbiguousCommit | Self::Disconnect => None,
        }
    }

    /// Returns the PL/pgSQL injection query for SQLSTATE faults, or `None` for transport faults.
    #[must_use]
    pub const fn injection_sql(self) -> Option<&'static str> {
        match self {
            Self::SerializationFailure => Some(RAISE_SERIALIZATION_FAILURE_SQL),
            Self::DeadlockDetected => Some(RAISE_DEADLOCK_DETECTED_SQL),
            Self::LockNotAvailable => Some(RAISE_LOCK_NOT_AVAILABLE_SQL),
            Self::StatementTimeout => Some(RAISE_STATEMENT_TIMEOUT_SQL),
            Self::ReadOnlyTransaction => Some(RAISE_READ_ONLY_TRANSACTION_SQL),
            Self::AmbiguousCommit | Self::Disconnect => None,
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
        self.sqlstate().is_some()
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

/// PostgreSQL transaction isolation level controlling realistic fault gating.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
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

/// Whether [`FaultKind::SerializationFailure`] (`40001`) requires `REPEATABLE READ` or higher.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum SerializationGate {
    /// Allow `40001` only under `REPEATABLE READ` or `SERIALIZABLE` isolation.
    IsolationChecked,
    /// Allow `40001` under any isolation level (explicit opt-in).
    AllowAnyIsolation,
}

/// Result of checking a [`FaultKind`] against a [`FaultPolicy`] and [`IsolationLevel`].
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
    pub const fn permits(&self, kind: FaultKind, isolation: IsolationLevel) -> FaultPermission {
        if matches!(kind, FaultKind::SerializationFailure)
            && matches!(self.serialization_gate, SerializationGate::IsolationChecked)
            && !isolation.allows_default_serialization_failure()
        {
            return FaultPermission::Denied;
        }

        FaultPermission::Allowed
    }
}

impl Default for FaultPolicy {
    fn default() -> Self {
        Self::strict()
    }
}

/// Wire boundary classification of an observed fault-injection site.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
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
    /// Rejects [`FaultKind::AmbiguousCommit`] on [`Self::ExecutableQuery`] sites because ambiguous
    /// commits occur only after a backend `CommandComplete` tag.
    #[must_use]
    pub const fn allows(self, kind: FaultKind) -> bool {
        match self {
            Self::ExecutableQuery => matches!(
                kind,
                FaultKind::SerializationFailure
                    | FaultKind::DeadlockDetected
                    | FaultKind::LockNotAvailable
                    | FaultKind::StatementTimeout
                    | FaultKind::ReadOnlyTransaction
                    | FaultKind::Disconnect
            ),
            Self::CommitBoundary | Self::AutocommitDml => {
                matches!(kind, FaultKind::AmbiguousCommit | FaultKind::Disconnect)
            }
        }
    }
}

/// Whether a candidate fault site consists purely of transaction-control SQL directives.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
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
#[non_exhaustive]
pub struct FaultSite {
    /// Worker that traversed this site.
    pub worker: ids::WorkerId,
    /// Zero-based per-worker site index.
    pub index: ids::SiteIndex,
    /// Wire boundary kind observed at this site.
    pub kind: SiteKind,
    /// Optional redacted 64-bit FNV-1a SQL fingerprint attributed to this site.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_fingerprint: Option<trace::SqlFingerprint>,
    /// Optional observed transaction or session isolation level active at this site.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolation: Option<IsolationLevel>,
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

    /// Attaches an observed [`IsolationLevel`] active at this site.
    #[must_use]
    pub const fn with_isolation(mut self, isolation: Option<IsolationLevel>) -> Self {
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
pub struct ScheduledFault {
    /// Target worker identifier.
    pub worker: ids::WorkerId,
    /// Target per-worker site index.
    pub site_index: ids::SiteIndex,
    /// Fault class to inject.
    pub kind: FaultKind,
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

        let kind = FaultKind::from_str(kind_raw)?;

        Ok(Self {
            worker: ids::WorkerId(worker_id),
            site_index: ids::SiteIndex(site_index),
            kind,
        })
    }
}

/// Server-side SQLSTATE error injected via PL/pgSQL `RAISE EXCEPTION`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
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

/// Action returned by a [`FaultInjector`] when a worker reaches a [`FaultSite`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FaultAction {
    /// Forward the traffic without fault injection.
    PassThrough,
    /// Execute a server-side PL/pgSQL `RAISE EXCEPTION` for the given [`SqlStateFault`].
    InjectSqlState(SqlStateFault),
    /// Forward `CommandComplete`, then emit TCP RST (`SO_LINGER(0)`) before replying to client.
    RstAfterCommandComplete,
    /// Close client and backend connections cleanly and wait for backend teardown.
    DisconnectAndTerminate,
}

impl FaultAction {
    /// Returns the canonical [`FaultKind`] corresponding to this action, if any.
    #[must_use]
    pub const fn fault_kind(self) -> Option<FaultKind> {
        match self {
            Self::PassThrough => None,
            Self::RstAfterCommandComplete => Some(FaultKind::AmbiguousCommit),
            Self::DisconnectAndTerminate => Some(FaultKind::Disconnect),
            Self::InjectSqlState(fault) => Some(fault.fault_kind()),
        }
    }

    const fn from_kind(kind: FaultKind) -> Self {
        match kind {
            FaultKind::AmbiguousCommit => Self::RstAfterCommandComplete,
            FaultKind::SerializationFailure => {
                Self::InjectSqlState(SqlStateFault::SerializationFailure)
            }
            FaultKind::DeadlockDetected => Self::InjectSqlState(SqlStateFault::DeadlockDetected),
            FaultKind::LockNotAvailable => Self::InjectSqlState(SqlStateFault::LockNotAvailable),
            FaultKind::StatementTimeout => Self::InjectSqlState(SqlStateFault::StatementTimeout),
            FaultKind::ReadOnlyTransaction => {
                Self::InjectSqlState(SqlStateFault::ReadOnlyTransaction)
            }
            FaultKind::Disconnect => Self::DisconnectAndTerminate,
        }
    }
}

/// Strategy evaluating whether to inject a fault when a worker reaches a [`FaultSite`].
pub trait FaultInjector {
    /// Evaluates the action to take at `site` under the active `isolation` level.
    fn evaluate(&mut self, site: &FaultSite, isolation: IsolationLevel) -> FaultAction;
}

impl<T: FaultInjector + ?Sized> FaultInjector for &mut T {
    fn evaluate(&mut self, site: &FaultSite, isolation: IsolationLevel) -> FaultAction {
        (**self).evaluate(site, isolation)
    }
}

impl<T: FaultInjector + ?Sized> FaultInjector for Box<T> {
    fn evaluate(&mut self, site: &FaultSite, isolation: IsolationLevel) -> FaultAction {
        (**self).evaluate(site, isolation)
    }
}

/// Zero-sized fault injector that passes every site through untouched.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NoFaults;

impl FaultInjector for NoFaults {
    fn evaluate(&mut self, _site: &FaultSite, _isolation: IsolationLevel) -> FaultAction {
        FaultAction::PassThrough
    }
}

/// Deterministic fault injector firing each [`ScheduledFault`] at most once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultPlan {
    faults: Vec<ScheduledFault>,
    fired: BTreeSet<usize>,
    policy: FaultPolicy,
}

impl FaultPlan {
    /// Creates a fault plan from scheduled faults and a gating policy.
    #[must_use]
    pub fn new(faults: Vec<ScheduledFault>, policy: FaultPolicy) -> Self {
        Self {
            faults,
            fired: BTreeSet::new(),
            policy,
        }
    }

    /// Creates a single-fault plan.
    #[must_use]
    pub fn single(fault: ScheduledFault, policy: FaultPolicy) -> Self {
        Self::new(vec![fault], policy)
    }

    /// Returns the scheduled faults carried by this plan.
    #[must_use]
    pub fn faults(&self) -> &[ScheduledFault] {
        &self.faults
    }

    /// Returns the isolation gating policy associated with this plan.
    #[must_use]
    pub const fn policy(&self) -> FaultPolicy {
        self.policy
    }

    /// Returns the number of scheduled faults already evaluated and consumed.
    #[must_use]
    pub fn fired_count(&self) -> usize {
        self.fired.len()
    }

    /// Clears fired markers so the plan can be replayed from the beginning.
    pub fn reset(&mut self) {
        self.fired.clear();
    }
}

impl FaultInjector for FaultPlan {
    fn evaluate(&mut self, site: &FaultSite, isolation: IsolationLevel) -> FaultAction {
        let Some((pos, scheduled)) = self.faults.iter().enumerate().find(|(idx, f)| {
            !self.fired.contains(idx) && f.worker == site.worker && f.site_index == site.index
        }) else {
            return FaultAction::PassThrough;
        };

        self.fired.insert(pos);

        if matches!(
            self.policy.permits(scheduled.kind, isolation),
            FaultPermission::Denied
        ) {
            return FaultAction::PassThrough;
        }

        if !site.kind.allows(scheduled.kind) {
            return FaultAction::PassThrough;
        }

        FaultAction::from_kind(scheduled.kind)
    }
}

/// Declarative fault-injection rule matching candidate sites without brittle `SiteIndex` counts.
///
/// Unspecified matchers (`None`) act as wildcards. Each rule fires at most once when its
/// 1-based match occurrence (defaulting to `1`) is reached, subject to [`FaultPolicy`] and
/// [`SiteKind::allows`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct FaultRule {
    /// Optional target worker identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<ids::WorkerId>,
    /// Optional wire boundary kind matcher.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site_kind: Option<SiteKind>,
    /// Optional redacted SQL fingerprint matcher.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_fingerprint: Option<trace::SqlFingerprint>,
    /// Optional 1-based match occurrence at which this rule fires (defaults to `1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub occurrence: Option<NonZeroUsize>,
    /// Fault class to inject when this rule triggers.
    pub kind: FaultKind,
}

impl FaultRule {
    /// Creates a rule injecting `kind` on the first matching site.
    #[must_use]
    pub const fn new(kind: FaultKind) -> Self {
        Self {
            worker: None,
            site_kind: None,
            sql_fingerprint: None,
            occurrence: None,
            kind,
        }
    }

    /// Restricts this rule to sites traversed by `worker`.
    #[must_use]
    pub const fn with_worker(mut self, worker: ids::WorkerId) -> Self {
        self.worker = Some(worker);
        self
    }

    /// Restricts this rule to sites with the given [`SiteKind`].
    #[must_use]
    pub const fn with_site_kind(mut self, site_kind: SiteKind) -> Self {
        self.site_kind = Some(site_kind);
        self
    }

    /// Restricts this rule to sites carrying `sql_fingerprint`.
    #[must_use]
    pub const fn with_fingerprint(mut self, sql_fingerprint: trace::SqlFingerprint) -> Self {
        self.sql_fingerprint = Some(sql_fingerprint);
        self
    }

    /// Restricts this rule to sites matching the redacted fingerprint of `sql`.
    #[must_use]
    pub fn on_sql(self, sql: &str) -> Self {
        self.with_fingerprint(trace::SqlFingerprint::from_sql(sql))
    }

    /// Fires on the given 1-based matching occurrence instead of the first match.
    #[must_use]
    pub const fn with_occurrence(mut self, occurrence: NonZeroUsize) -> Self {
        self.occurrence = Some(occurrence);
        self
    }

    /// Returns `true` when `site` satisfies every populated matcher on this rule.
    #[must_use]
    pub fn matches_site(&self, site: &FaultSite) -> bool {
        if let Some(worker) = self.worker
            && site.worker != worker
        {
            return false;
        }

        if let Some(site_kind) = self.site_kind
            && site.kind != site_kind
        {
            return false;
        }

        if let Some(fp) = self.sql_fingerprint
            && site.sql_fingerprint != Some(fp)
        {
            return false;
        }

        true
    }

    /// Returns the effective 1-based occurrence target (`1` when unset).
    #[must_use]
    pub fn target_occurrence(&self) -> usize {
        self.occurrence.map_or(1, NonZeroUsize::get)
    }
}

/// Deterministic fault injector evaluating declarative [`FaultRule`]s with per-rule counters.
///
/// Enforces [`FaultPolicy`] isolation gating and [`SiteKind::allows`] identically to
/// [`FaultPlan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleFaultInjector {
    rules: Vec<FaultRule>,
    counts: BTreeMap<usize, usize>,
    fired: BTreeSet<usize>,
    policy: FaultPolicy,
}

impl RuleFaultInjector {
    /// Creates a rule-based fault injector with the given rules and isolation gating policy.
    #[must_use]
    pub fn new(rules: Vec<FaultRule>, policy: FaultPolicy) -> Self {
        Self {
            rules,
            counts: BTreeMap::new(),
            fired: BTreeSet::new(),
            policy,
        }
    }

    /// Returns the declarative rules carried by this injector.
    #[must_use]
    pub fn rules(&self) -> &[FaultRule] {
        &self.rules
    }

    /// Returns the isolation gating policy associated with this injector.
    #[must_use]
    pub const fn policy(&self) -> FaultPolicy {
        self.policy
    }

    /// Returns the number of rules that have reached their target occurrence and fired.
    #[must_use]
    pub fn fired_count(&self) -> usize {
        self.fired.len()
    }

    /// Clears match counters and fired markers so the injector can be replayed.
    pub fn reset(&mut self) {
        self.counts.clear();
        self.fired.clear();
    }
}

impl FaultInjector for RuleFaultInjector {
    fn evaluate(&mut self, site: &FaultSite, isolation: IsolationLevel) -> FaultAction {
        let mut selected: Option<FaultAction> = None;

        for (idx, rule) in self.rules.iter().enumerate() {
            if self.fired.contains(&idx) || !site.kind.allows(rule.kind) || !rule.matches_site(site)
            {
                continue;
            }

            let target = rule.target_occurrence();
            let next_count = self
                .counts
                .get(&idx)
                .copied()
                .unwrap_or(0)
                .saturating_add(1);

            if next_count < target {
                self.counts.insert(idx, next_count);
                continue;
            }

            if selected.is_some() {
                continue;
            }

            self.counts.insert(idx, next_count);
            self.fired.insert(idx);

            if matches!(
                self.policy.permits(rule.kind, isolation),
                FaultPermission::Allowed
            ) {
                selected = Some(FaultAction::from_kind(rule.kind));
            }
        }

        selected.unwrap_or(FaultAction::PassThrough)
    }
}

/// Strategy used to downsample candidate faults when [`SweepFilter::max_faults`] is set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum SamplingStrategy {
    /// Select deterministically evenly spaced indices across the expanded fault list.
    #[default]
    UniformStride,
    /// Keep only the first `max_faults` expanded faults in observation order.
    Prefix,
}

/// Whether [`SweepFilter`] excludes or includes pure transaction-control executable queries.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[non_exhaustive]
pub enum TxControlFilter {
    /// Exclude [`SiteKind::ExecutableQuery`] sites tagged [`TxControlSite::TxControl`].
    #[default]
    Skip,
    /// Include pure transaction-control [`SiteKind::ExecutableQuery`] sites in sweeps.
    Include,
}

/// Filter restricting which baseline sites and how many single-fault runs a sweep generates.
///
/// Empty filter sets match all values. When [`Self::sql_fingerprints`] is non-empty, sites
/// without a recorded fingerprint (`None`) are excluded. By default,
/// [`SiteKind::ExecutableQuery`] sites tagged [`TxControlSite::TxControl`] are skipped;
/// [`SiteKind::CommitBoundary`] and [`SiteKind::AutocommitDml`] sites are never filtered by
/// [`Self::tx_control`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SweepFilter {
    /// Restrict sweep to these workers (empty matches all workers).
    pub workers: BTreeSet<ids::WorkerId>,
    /// Restrict sweep to these wire boundary kinds (empty matches all site kinds).
    pub site_kinds: BTreeSet<SiteKind>,
    /// Restrict sweep to these SQL fingerprints (empty matches all sites including `None`).
    pub sql_fingerprints: BTreeSet<trace::SqlFingerprint>,
    /// Optional maximum number of single-fault runs emitted after filtering and expansion.
    pub max_faults: Option<usize>,
    /// Downsampling strategy applied when `max_faults` is smaller than the expanded list.
    pub sampling: SamplingStrategy,
    /// Whether pure transaction-control executable queries are excluded from sweeps.
    #[serde(default)]
    pub tx_control: TxControlFilter,
}

impl SweepFilter {
    /// Creates an empty filter that matches all non-transaction-control sites with unlimited faults.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            workers: BTreeSet::new(),
            site_kinds: BTreeSet::new(),
            sql_fingerprints: BTreeSet::new(),
            max_faults: None,
            sampling: SamplingStrategy::UniformStride,
            tx_control: TxControlFilter::Skip,
        }
    }

    /// Restricts generated faults to the given workers.
    #[must_use]
    pub fn with_workers(mut self, workers: impl IntoIterator<Item = ids::WorkerId>) -> Self {
        self.workers = workers.into_iter().collect();
        self
    }

    /// Restricts generated faults to the given wire boundary kinds.
    #[must_use]
    pub fn with_site_kinds(mut self, site_kinds: impl IntoIterator<Item = SiteKind>) -> Self {
        self.site_kinds = site_kinds.into_iter().collect();
        self
    }

    /// Restricts generated faults to sites carrying one of the given SQL fingerprints.
    #[must_use]
    pub fn with_sql_fingerprints(
        mut self,
        sql_fingerprints: impl IntoIterator<Item = trace::SqlFingerprint>,
    ) -> Self {
        self.sql_fingerprints = sql_fingerprints.into_iter().collect();
        self
    }

    /// Adds the redacted fingerprint of `sql` to [`Self::sql_fingerprints`].
    #[must_use]
    pub fn with_sql(mut self, sql: &str) -> Self {
        self.sql_fingerprints
            .insert(trace::SqlFingerprint::from_sql(sql));
        self
    }

    /// Adds redacted fingerprints for all SQL strings in `queries` to [`Self::sql_fingerprints`].
    #[must_use]
    pub fn with_sql_list<'a>(mut self, queries: impl IntoIterator<Item = &'a str>) -> Self {
        for sql in queries {
            self.sql_fingerprints
                .insert(trace::SqlFingerprint::from_sql(sql));
        }
        self
    }

    /// Excludes pure transaction-control executable queries from sweeps (default).
    #[must_use]
    pub const fn skip_tx_control(mut self) -> Self {
        self.tx_control = TxControlFilter::Skip;
        self
    }

    /// Includes pure transaction-control executable queries in sweeps.
    #[must_use]
    pub const fn include_tx_control(mut self) -> Self {
        self.tx_control = TxControlFilter::Include;
        self
    }

    /// Caps the number of generated single-fault runs after filtering and expansion.
    #[must_use]
    pub const fn with_max_faults(mut self, max_faults: Option<usize>) -> Self {
        self.max_faults = max_faults;
        self
    }

    /// Selects the downsampling strategy used when `max_faults` trims the expanded fault list.
    #[must_use]
    pub const fn with_sampling(mut self, sampling: SamplingStrategy) -> Self {
        self.sampling = sampling;
        self
    }

    /// Returns `true` when `site` satisfies every non-empty constraint in this filter.
    #[must_use]
    pub fn matches_site(&self, site: &FaultSite) -> bool {
        if self.tx_control == TxControlFilter::Skip
            && site.kind == SiteKind::ExecutableQuery
            && site.tx_control == TxControlSite::TxControl
        {
            return false;
        }

        if !self.workers.is_empty() && !self.workers.contains(&site.worker) {
            return false;
        }

        if !self.site_kinds.is_empty() && !self.site_kinds.contains(&site.kind) {
            return false;
        }

        if !self.sql_fingerprints.is_empty() {
            let Some(fp) = site.sql_fingerprint else {
                return false;
            };

            if !self.sql_fingerprints.contains(&fp) {
                return false;
            }
        }

        true
    }
}

/// Generates single-fault plans for every valid `(site, fault_kind)` pair in a baseline run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepGenerator {
    scheduled: Vec<ScheduledFault>,
    policy: FaultPolicy,
}

impl SweepGenerator {
    /// Expands baseline `sites` and `fault_kinds` into policy-permitted single-fault schedules.
    ///
    /// Sites carrying an observed [`FaultSite::isolation`] override evaluate `policy` against
    /// that level instead of the server default `isolation`.
    #[must_use]
    pub fn from_baseline(
        sites: &[FaultSite],
        fault_kinds: &[FaultKind],
        policy: FaultPolicy,
        isolation: IsolationLevel,
    ) -> Self {
        Self::from_baseline_filtered(sites, fault_kinds, policy, isolation, &SweepFilter::new())
    }

    /// Expands baseline `sites` and `fault_kinds` into filtered, policy-permitted, and
    /// optionally downsampled single-fault schedules.
    ///
    /// Sites carrying an observed [`FaultSite::isolation`] override evaluate `policy` against
    /// that level instead of the server default `isolation`.
    #[must_use]
    pub fn from_baseline_filtered(
        sites: &[FaultSite],
        fault_kinds: &[FaultKind],
        policy: FaultPolicy,
        isolation: IsolationLevel,
        filter: &SweepFilter,
    ) -> Self {
        let mut scheduled = Vec::new();

        for site in sites {
            if !filter.matches_site(site) {
                continue;
            }

            let effective_isolation = site.isolation.unwrap_or(isolation);

            for &kind in fault_kinds {
                if !site.kind.allows(kind) {
                    continue;
                }

                if matches!(
                    policy.permits(kind, effective_isolation),
                    FaultPermission::Denied
                ) {
                    continue;
                }

                scheduled.push(ScheduledFault {
                    worker: site.worker,
                    site_index: site.index,
                    kind,
                });
            }
        }

        if let Some(limit) = filter.max_faults
            && limit < scheduled.len()
        {
            scheduled = Self::downsample(scheduled, limit, filter.sampling);
        }

        Self { scheduled, policy }
    }

    fn downsample(
        mut items: Vec<ScheduledFault>,
        limit: usize,
        strategy: SamplingStrategy,
    ) -> Vec<ScheduledFault> {
        match strategy {
            SamplingStrategy::Prefix => {
                items.truncate(limit);
                items
            }
            SamplingStrategy::UniformStride => {
                if limit == 0 {
                    return Vec::new();
                }

                if limit == 1 {
                    return vec![items.swap_remove(0)];
                }

                let max_idx = items.len() - 1;
                let denom = limit - 1;
                let mut sampled = Vec::with_capacity(limit);

                for i in 0..limit {
                    let num = u128::try_from(i).unwrap_or(0) * u128::try_from(max_idx).unwrap_or(0);
                    let den = u128::try_from(denom).unwrap_or(1);
                    let idx = usize::try_from(num / den).unwrap_or(max_idx);

                    sampled.push(items[idx].clone());
                }

                sampled
            }
        }
    }

    /// Returns all generated [`ScheduledFault`] entries.
    #[must_use]
    pub fn scheduled_faults(&self) -> &[ScheduledFault] {
        &self.scheduled
    }

    /// Materializes one single-fault [`FaultPlan`] per generated fault.
    #[must_use]
    pub fn plans(&self) -> Vec<FaultPlan> {
        self.scheduled
            .iter()
            .cloned()
            .map(|fault| FaultPlan::single(fault, self.policy))
            .collect()
    }

    /// Returns the number of scheduled faults in the sweep.
    #[must_use]
    pub fn len(&self) -> usize {
        self.scheduled.len()
    }

    /// Returns `true` when no valid `(site, fault_kind)` pairs were generated.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.scheduled.is_empty()
    }
}

impl IntoIterator for SweepGenerator {
    type Item = ScheduledFault;
    type IntoIter = std::vec::IntoIter<ScheduledFault>;

    fn into_iter(self) -> Self::IntoIter {
        self.scheduled.into_iter()
    }
}

impl<'a> IntoIterator for &'a SweepGenerator {
    type Item = &'a ScheduledFault;
    type IntoIter = std::slice::Iter<'a, ScheduledFault>;

    fn into_iter(self) -> Self::IntoIter {
        self.scheduled.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tx_control_filter_skips_only_tx_control_executable_queries_by_default() {
        let w1 = ids::WorkerId(1);
        let begin_site = FaultSite::new(w1, ids::SiteIndex(0), SiteKind::ExecutableQuery)
            .with_tx_control(TxControlSite::TxControl);
        let select_site = FaultSite::new(w1, ids::SiteIndex(1), SiteKind::ExecutableQuery);
        let commit_site = FaultSite::new(w1, ids::SiteIndex(2), SiteKind::CommitBoundary)
            .with_tx_control(TxControlSite::TxControl);
        let dml_site = FaultSite::new(w1, ids::SiteIndex(3), SiteKind::AutocommitDml)
            .with_tx_control(TxControlSite::TxControl);

        let skip = SweepFilter::new();
        assert_eq!(skip.tx_control, TxControlFilter::Skip);
        assert!(!skip.matches_site(&begin_site));
        assert!(skip.matches_site(&select_site));
        assert!(skip.matches_site(&commit_site));
        assert!(skip.matches_site(&dml_site));

        let include = SweepFilter::new().include_tx_control();
        assert_eq!(include.tx_control, TxControlFilter::Include);
        assert!(include.matches_site(&begin_site));
        assert!(include.matches_site(&select_site));
        assert!(include.matches_site(&commit_site));
        assert!(include.matches_site(&dml_site));

        assert_eq!(include.skip_tx_control().tx_control, TxControlFilter::Skip);
    }

    #[test]
    fn sweep_filter_with_sql_and_fault_rule_on_sql_match_fingerprints() {
        let w1 = ids::WorkerId(1);
        let q1 = "SELECT balance FROM accounts WHERE id = $1";
        let q2 = "UPDATE accounts SET balance = balance - $1 WHERE id = $2";
        let q3 = "INSERT INTO ledger (amt) VALUES ($1)";

        let s1 = FaultSite::new(w1, ids::SiteIndex(0), SiteKind::ExecutableQuery)
            .with_fingerprint(Some(trace::SqlFingerprint::from_sql(q1)));
        let s2 = FaultSite::new(w1, ids::SiteIndex(1), SiteKind::ExecutableQuery)
            .with_fingerprint(Some(trace::SqlFingerprint::from_sql(q2)));
        let s3 = FaultSite::new(w1, ids::SiteIndex(2), SiteKind::ExecutableQuery)
            .with_fingerprint(Some(trace::SqlFingerprint::from_sql(q3)));

        let single = SweepFilter::new().with_sql(q1);
        assert!(single.matches_site(&s1));
        assert!(!single.matches_site(&s2));

        let multi = SweepFilter::new().with_sql_list([q1, q3]);
        assert!(multi.matches_site(&s1));
        assert!(!multi.matches_site(&s2));
        assert!(multi.matches_site(&s3));

        let rule = FaultRule::new(FaultKind::DeadlockDetected).on_sql(q2);
        assert!(!rule.matches_site(&s1));
        assert!(rule.matches_site(&s2));
        assert!(!rule.matches_site(&s3));
    }

    #[test]
    fn fault_site_and_sweep_filter_tx_control_serde_defaults() {
        let legacy_site = r#"{"worker":1,"index":0,"kind":"ExecutableQuery"}"#;
        let site: FaultSite = serde_json::from_str(legacy_site).unwrap();
        assert_eq!(site.tx_control, TxControlSite::Regular);

        let legacy_filter = r#"{"workers":[],"site_kinds":[],"sql_fingerprints":[],"max_faults":null,"sampling":"UniformStride"}"#;
        let filter: SweepFilter = serde_json::from_str(legacy_filter).unwrap();
        assert_eq!(filter.tx_control, TxControlFilter::Skip);
    }
}
