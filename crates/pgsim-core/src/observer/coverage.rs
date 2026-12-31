//! Deterministic wire- and trace-level coverage features, snapshots, and collector.
//!
//! Captures normalized protocol signals (`CommandComplete` row-count buckets, validated SQLSTATE
//! codes, transaction status transitions, lock wait-for edges) alongside trace events (faults,
//! deadlock cycles, choice decisions) in ordered sets so coverage feedback is reproducible across
//! hosts and runs.

use std::{collections::BTreeSet, fmt};

use pgwire_core::{backend, command_tag, sqlstate};
use serde::{Deserialize, Serialize};

use crate::{choice, fault, ids, lock_graph, observer, trace};

/// Coarse row-count bucket distinguishing empty, singleton, and multi-row command results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RowCountBucket {
    /// Zero rows reported (`0`).
    Zero,
    /// Exactly one row reported (`1`).
    One,
    /// Two or more rows reported (`>= 2`).
    Many,
}

impl RowCountBucket {
    /// Classifies a raw command row count into [`Self::Zero`], [`Self::One`], or [`Self::Many`].
    #[must_use]
    pub const fn from_rows(rows: u64) -> Self {
        match rows {
            0 => Self::Zero,
            1 => Self::One,
            _ => Self::Many,
        }
    }
}

impl fmt::Display for RowCountBucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Zero => "zero",
            Self::One => "one",
            Self::Many => "many",
        };

        f.write_str(label)
    }
}

/// Normalized PostgreSQL `CommandComplete` bucket for coverage deduplication.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "CommandBucketWire", into = "CommandBucketWire")]
#[non_exhaustive]
pub enum CommandBucket {
    /// `BEGIN` or `START TRANSACTION`.
    Begin,
    /// `COMMIT`, `PREPARE TRANSACTION`, or `COMMIT PREPARED`.
    Commit,
    /// `ROLLBACK` or `ROLLBACK PREPARED`.
    Rollback,
    /// `SAVEPOINT`.
    Savepoint,
    /// `RELEASE`.
    Release,
    /// `INSERT` grouped by affected row count.
    Insert(RowCountBucket),
    /// `UPDATE` grouped by affected row count.
    Update(RowCountBucket),
    /// `DELETE` grouped by affected row count.
    Delete(RowCountBucket),
    /// `MERGE` grouped by affected row count.
    Merge(RowCountBucket),
    /// `SELECT` grouped by returned row count.
    Select(RowCountBucket),
    /// `COPY` grouped by copied row count.
    Copy(RowCountBucket),
    /// Any other command tag (DDL, `SET`, `MOVE`, `FETCH`, etc.).
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum CommandBucketWire {
    Begin,
    Commit,
    Rollback,
    Savepoint,
    Release,
    Insert { rows: RowCountBucket },
    Update { rows: RowCountBucket },
    Delete { rows: RowCountBucket },
    Merge { rows: RowCountBucket },
    Select { rows: RowCountBucket },
    Copy { rows: RowCountBucket },
    Other,
}

impl From<CommandBucket> for CommandBucketWire {
    fn from(bucket: CommandBucket) -> Self {
        match bucket {
            CommandBucket::Begin => Self::Begin,
            CommandBucket::Commit => Self::Commit,
            CommandBucket::Rollback => Self::Rollback,
            CommandBucket::Savepoint => Self::Savepoint,
            CommandBucket::Release => Self::Release,
            CommandBucket::Insert(rows) => Self::Insert { rows },
            CommandBucket::Update(rows) => Self::Update { rows },
            CommandBucket::Delete(rows) => Self::Delete { rows },
            CommandBucket::Merge(rows) => Self::Merge { rows },
            CommandBucket::Select(rows) => Self::Select { rows },
            CommandBucket::Copy(rows) => Self::Copy { rows },
            CommandBucket::Other => Self::Other,
        }
    }
}

impl From<CommandBucketWire> for CommandBucket {
    fn from(wire: CommandBucketWire) -> Self {
        match wire {
            CommandBucketWire::Begin => Self::Begin,
            CommandBucketWire::Commit => Self::Commit,
            CommandBucketWire::Rollback => Self::Rollback,
            CommandBucketWire::Savepoint => Self::Savepoint,
            CommandBucketWire::Release => Self::Release,
            CommandBucketWire::Insert { rows } => Self::Insert(rows),
            CommandBucketWire::Update { rows } => Self::Update(rows),
            CommandBucketWire::Delete { rows } => Self::Delete(rows),
            CommandBucketWire::Merge { rows } => Self::Merge(rows),
            CommandBucketWire::Select { rows } => Self::Select(rows),
            CommandBucketWire::Copy { rows } => Self::Copy(rows),
            CommandBucketWire::Other => Self::Other,
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for CommandBucket {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("CommandBucket")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        CommandBucketWire::json_schema(generator)
    }
}

impl CommandBucket {
    /// Maps a classified wire [`command_tag::CommandKind`] into its normalized coverage bucket.
    #[must_use]
    pub const fn from_command_kind(kind: command_tag::CommandKind) -> Self {
        match kind {
            command_tag::CommandKind::Begin | command_tag::CommandKind::StartTransaction => {
                Self::Begin
            }
            command_tag::CommandKind::Commit
            | command_tag::CommandKind::PrepareTransaction
            | command_tag::CommandKind::CommitPrepared => Self::Commit,
            command_tag::CommandKind::Rollback | command_tag::CommandKind::RollbackPrepared => {
                Self::Rollback
            }
            command_tag::CommandKind::Savepoint => Self::Savepoint,
            command_tag::CommandKind::Release => Self::Release,
            command_tag::CommandKind::Insert { rows, .. } => {
                Self::Insert(RowCountBucket::from_rows(rows))
            }
            command_tag::CommandKind::Update { rows } => {
                Self::Update(RowCountBucket::from_rows(rows))
            }
            command_tag::CommandKind::Delete { rows } => {
                Self::Delete(RowCountBucket::from_rows(rows))
            }
            command_tag::CommandKind::Merge { rows } => {
                Self::Merge(RowCountBucket::from_rows(rows))
            }
            command_tag::CommandKind::Select { rows } => {
                Self::Select(RowCountBucket::from_rows(rows))
            }
            command_tag::CommandKind::Copy { rows } => Self::Copy(RowCountBucket::from_rows(rows)),
            command_tag::CommandKind::Other => Self::Other,
            // Future `#[non_exhaustive]` `CommandKind` variants normalize to `Self::Other`.
            _ => Self::Other,
        }
    }
}

impl fmt::Display for CommandBucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Begin => f.write_str("begin"),
            Self::Commit => f.write_str("commit"),
            Self::Rollback => f.write_str("rollback"),
            Self::Savepoint => f.write_str("savepoint"),
            Self::Release => f.write_str("release"),
            Self::Insert(rows) => write!(f, "insert({rows})"),
            Self::Update(rows) => write!(f, "update({rows})"),
            Self::Delete(rows) => write!(f, "delete({rows})"),
            Self::Merge(rows) => write!(f, "merge({rows})"),
            Self::Select(rows) => write!(f, "select({rows})"),
            Self::Copy(rows) => write!(f, "copy({rows})"),
            Self::Other => f.write_str("other"),
        }
    }
}

/// Directed transition between server-authoritative `ReadyForQuery` transaction states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TxStatusTransition {
    /// Transaction status active when the unit started.
    #[serde(with = "tx_status_serde")]
    pub from: backend::TransactionStatus,
    /// Transaction status reported when the unit completed.
    #[serde(with = "tx_status_serde")]
    pub to: backend::TransactionStatus,
}

/// Directed wait-for edge between two managed workers (`waiter` waits on `blocker`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LockWaitEdge {
    /// Worker blocked waiting for a lock.
    pub waiter: ids::WorkerId,
    /// Worker holding the blocking lock.
    pub blocker: ids::WorkerId,
}

/// Single deterministic coverage feature observed during a simulation run.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CoverageFeature {
    /// PostgreSQL `ErrorResponse` SQLSTATE code observed on the wire.
    SqlError {
        /// Validated 5-character ASCII uppercase SQLSTATE code.
        #[serde(with = "sqlstate_serde")]
        sqlstate: sqlstate::SqlState,
    },
    /// Normalized `CommandComplete` tag completed on the wire.
    CommandCompleted {
        /// Classified command and row-count bucket.
        bucket: CommandBucket,
    },
    /// Server-authoritative transaction status transition observed across a unit.
    TxTransition(TxStatusTransition),
    /// Directed lock wait edge between two managed workers.
    WaitEdge(LockWaitEdge),
    /// Directed deadlock wait-for cycle detected among managed workers.
    DeadlockCycle(lock_graph::WaitCycle),
    /// Fault class dispatched during site evaluation.
    ///
    /// Records fault dispatch rather than confirmed backend execution (for example, an
    /// extended-query SQLSTATE fault stops before writing `RAISE EXCEPTION` if the client sends
    /// `Terminate` or disconnects before a `Sync`/`Flush` boundary).
    FaultFired {
        /// Fault class dispatched at the evaluated site.
        kind: fault::FaultKind,
    },
    /// Deterministic `any()` choice decision taken during execution.
    ChoiceTaken {
        /// Zero-based sequential choice index.
        index: choice::ChoiceIndex,
        /// Validated `(domain, value)` pair guaranteeing `value < domain.len()`.
        #[serde(flatten)]
        draw: choice::ChoiceDraw,
    },
}

/// Whether inserting a [`CoverageFeature`] expanded a [`CoverageSnapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CoverageNovelty {
    /// The feature was not previously present in the snapshot.
    Novel,
    /// The feature was already recorded in the snapshot.
    Duplicate,
}

/// Ordered set of unique [`CoverageFeature`] values observed across one or more runs.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoverageSnapshot(BTreeSet<CoverageFeature>);

impl CoverageSnapshot {
    /// Creates an empty coverage snapshot.
    #[must_use]
    pub const fn new() -> Self {
        Self(BTreeSet::new())
    }

    /// Inserts `feature`, reporting whether it was previously unseen.
    pub fn insert(&mut self, feature: CoverageFeature) -> CoverageNovelty {
        if self.0.insert(feature) {
            CoverageNovelty::Novel
        } else {
            CoverageNovelty::Duplicate
        }
    }

    /// Merges all features from `other` into `self` and returns the count of newly added features.
    pub fn merge(&mut self, other: &Self) -> usize {
        let mut added = 0usize;

        for feature in &other.0 {
            if self.0.insert(feature.clone()) {
                added = added.saturating_add(1);
            }
        }

        added
    }

    /// Counts how many features in `self` are absent from `baseline`.
    #[must_use]
    pub fn count_new_against(&self, baseline: &Self) -> usize {
        self.0.difference(&baseline.0).count()
    }

    /// Returns the underlying ordered feature set.
    #[must_use]
    pub const fn features(&self) -> &BTreeSet<CoverageFeature> {
        &self.0
    }

    /// Returns the number of distinct features stored.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` when no features have been recorded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns `true` if `feature` is present in this snapshot.
    #[must_use]
    pub fn contains(&self, feature: &CoverageFeature) -> bool {
        self.0.contains(feature)
    }
}

impl FromIterator<CoverageFeature> for CoverageSnapshot {
    fn from_iter<I: IntoIterator<Item = CoverageFeature>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

impl Extend<CoverageFeature> for CoverageSnapshot {
    fn extend<I: IntoIterator<Item = CoverageFeature>>(&mut self, iter: I) {
        self.0.extend(iter);
    }
}

impl IntoIterator for CoverageSnapshot {
    type Item = CoverageFeature;
    type IntoIter = std::collections::btree_set::IntoIter<CoverageFeature>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a CoverageSnapshot {
    type Item = &'a CoverageFeature;
    type IntoIter = std::collections::btree_set::Iter<'a, CoverageFeature>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

/// Observer accumulating both wire-level signals and [`trace::TraceEvent`] coverage features.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CoverageCollector {
    snapshot: CoverageSnapshot,
}

impl CoverageCollector {
    /// Creates an empty coverage collector.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            snapshot: CoverageSnapshot::new(),
        }
    }

    /// Records an observed PostgreSQL [`sqlstate::SqlState`] error code.
    pub fn record_sqlstate(&mut self, code: sqlstate::SqlState) {
        let _ = self
            .snapshot
            .insert(CoverageFeature::SqlError { sqlstate: code });
    }

    /// Records a raw [`command_tag::CommandKind`] normalized into a [`CommandBucket`].
    pub fn record_command(&mut self, kind: command_tag::CommandKind) {
        self.record_command_bucket(CommandBucket::from_command_kind(kind));
    }

    /// Records an already-normalized [`CommandBucket`].
    pub fn record_command_bucket(&mut self, bucket: CommandBucket) {
        let _ = self
            .snapshot
            .insert(CoverageFeature::CommandCompleted { bucket });
    }

    /// Records a server-authoritative transaction status transition.
    pub fn record_tx_transition(
        &mut self,
        from: backend::TransactionStatus,
        to: backend::TransactionStatus,
    ) {
        let _ = self
            .snapshot
            .insert(CoverageFeature::TxTransition(TxStatusTransition {
                from,
                to,
            }));
    }

    /// Records a directed lock wait-for edge (`waiter` waits on `blocker`).
    pub fn record_wait_edge(&mut self, waiter: ids::WorkerId, blocker: ids::WorkerId) {
        let _ = self
            .snapshot
            .insert(CoverageFeature::WaitEdge(LockWaitEdge { waiter, blocker }));
    }

    /// Records an arbitrary [`CoverageFeature`].
    pub fn record_feature(&mut self, feature: CoverageFeature) {
        let _ = self.snapshot.insert(feature);
    }

    /// Returns a shared reference to the accumulated [`CoverageSnapshot`].
    #[must_use]
    pub const fn snapshot(&self) -> &CoverageSnapshot {
        &self.snapshot
    }

    /// Consumes the collector and returns the accumulated [`CoverageSnapshot`].
    #[must_use]
    pub fn into_snapshot(self) -> CoverageSnapshot {
        self.snapshot
    }

    /// Clears all recorded features.
    pub fn clear(&mut self) {
        self.snapshot = CoverageSnapshot::new();
    }
}

impl observer::Observer for CoverageCollector {
    fn on_event(&mut self, event: &trace::TraceEvent) {
        match event {
            trace::TraceEvent::FaultInjected { kind, .. } => {
                self.record_feature(CoverageFeature::FaultFired { kind: *kind });
            }
            trace::TraceEvent::DeadlockObserved { cycle, .. } => {
                let members = cycle.as_slice();
                let len = members.len();

                for (idx, &waiter) in members.iter().enumerate() {
                    let blocker = members[(idx + 1) % len];

                    self.record_wait_edge(waiter, blocker);
                }

                self.record_feature(CoverageFeature::DeadlockCycle(cycle.clone()));
            }
            trace::TraceEvent::ChoiceMade { decision, .. } => {
                self.record_feature(CoverageFeature::ChoiceTaken {
                    index: decision.index(),
                    draw: decision.draw(),
                });
            }
            trace::TraceEvent::Step { .. }
            | trace::TraceEvent::Checkpoint { .. }
            | trace::TraceEvent::WakeupObserved { .. }
            | trace::TraceEvent::TeardownCompleted { .. }
            | trace::TraceEvent::ClockAdvanced { .. } => {}
        }
    }
}

pub(crate) mod tx_status_serde {
    use pgwire_core::backend;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(crate) fn parse(raw: &str) -> Result<backend::TransactionStatus, String> {
        match raw {
            "idle" => Ok(backend::TransactionStatus::Idle),
            "in_transaction" => Ok(backend::TransactionStatus::InTransaction),
            "failed" => Ok(backend::TransactionStatus::Failed),
            other => Err(format!("invalid transaction status `{other}`")),
        }
    }

    pub(crate) fn serialize<S>(
        status: &backend::TransactionStatus,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let label = match status {
            backend::TransactionStatus::Idle => "idle",
            backend::TransactionStatus::InTransaction => "in_transaction",
            backend::TransactionStatus::Failed => "failed",
            other => {
                return Err(serde::ser::Error::custom(format!(
                    "unsupported transaction status byte `{}`",
                    other.to_byte()
                )));
            }
        };

        serializer.serialize_str(label)
    }

    pub(crate) fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<backend::TransactionStatus, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;

        parse(&raw).map_err(serde::de::Error::custom)
    }
}

mod sqlstate_serde {
    use std::str::FromStr;

    use pgwire_core::sqlstate;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S>(code: &sqlstate::SqlState, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(code.as_str())
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<sqlstate::SqlState, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;

        sqlstate::SqlState::from_str(&raw).map_err(serde::de::Error::custom)
    }
}
