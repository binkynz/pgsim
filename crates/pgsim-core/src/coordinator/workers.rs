//! Non-empty worker set newtype and coordinator lifecycle state/action enums.

use std::{collections::BTreeSet, fmt};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{error, ids};

/// Sorted, deduplicated, guaranteed non-empty list of worker IDs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NonEmptyWorkers(Vec<ids::WorkerId>);

impl NonEmptyWorkers {
    /// Collects, sorts, deduplicates, and validates that at least one worker is present.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::EmptyWorkerSet`] if the iterator yields no workers.
    pub fn new(workers: impl IntoIterator<Item = ids::WorkerId>) -> Result<Self, error::CoreError> {
        let sorted: BTreeSet<ids::WorkerId> = workers.into_iter().collect();

        if sorted.is_empty() {
            return Err(error::CoreError::EmptyWorkerSet);
        }

        Ok(Self(sorted.into_iter().collect()))
    }

    /// Returns the sorted unique worker IDs.
    #[must_use]
    pub fn as_slice(&self) -> &[ids::WorkerId] {
        &self.0
    }

    /// Iterates over the sorted unique worker IDs.
    #[must_use = "iterators are lazy and do nothing unless consumed"]
    pub fn iter(&self) -> std::slice::Iter<'_, ids::WorkerId> {
        self.0.iter()
    }

    /// Returns the smallest worker ID in this non-empty set.
    #[must_use]
    pub fn first(&self) -> ids::WorkerId {
        self.0[0]
    }

    /// Returns `true` if `worker` is present in this sorted set.
    #[must_use]
    pub fn contains(&self, worker: ids::WorkerId) -> bool {
        self.0.binary_search(&worker).is_ok()
    }

    /// Returns the number of workers (always `>= 1`).
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Always returns `false` because [`NonEmptyWorkers`] cannot be constructed empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Consumes the wrapper and returns its backing sorted vector.
    #[must_use]
    pub fn into_vec(self) -> Vec<ids::WorkerId> {
        self.0
    }
}

impl AsRef<[ids::WorkerId]> for NonEmptyWorkers {
    fn as_ref(&self) -> &[ids::WorkerId] {
        self.as_slice()
    }
}

impl IntoIterator for NonEmptyWorkers {
    type Item = ids::WorkerId;
    type IntoIter = std::vec::IntoIter<ids::WorkerId>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a NonEmptyWorkers {
    type Item = &'a ids::WorkerId;
    type IntoIter = std::slice::Iter<'a, ids::WorkerId>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl Serialize for NonEmptyWorkers {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for NonEmptyWorkers {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = Vec::<ids::WorkerId>::deserialize(deserializer)?;

        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

/// Lifecycle state of a registered worker inside [`crate::coordinator::Coordinator`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WorkerState {
    /// Eligible to be selected for the next scheduled step.
    Runnable,
    /// Dispatched via [`crate::coordinator::Decision::Step`] and awaiting
    /// [`crate::coordinator::Coordinator::complete_step`].
    InFlight,
    /// Waiting on one or more lock holders recorded in [`crate::lock_graph::LockGraph`].
    Blocked,
    /// Externally paused until explicitly marked runnable.
    Parked,
    /// Disconnecting; blocks all further step dispatches until teardown completes.
    Terminating,
    /// Terminal state after normal completion or confirmed backend teardown.
    Done,
}

impl WorkerState {
    /// Returns the canonical snake_case status label reported over RPC and broker snapshots.
    #[must_use]
    pub const fn as_status_str(self) -> &'static str {
        match self {
            Self::Runnable => "runnable",
            Self::InFlight => "in_flight",
            Self::Blocked => "blocked",
            Self::Parked => "parked",
            Self::Terminating => "terminating",
            Self::Done => "done",
        }
    }
}

impl fmt::Display for WorkerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_status_str())
    }
}

/// Coordinator lifecycle transition action reported in [`error::CoreError::InvalidWorkerState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WorkerAction {
    /// Completing an active step (`complete_step`).
    CompleteStep,
    /// Marking a worker blocked on lock holders (`mark_blocked`).
    MarkBlocked,
    /// Externally parking a worker (`mark_parked`).
    MarkParked,
    /// Returning a worker to runnable (`mark_runnable`).
    MarkRunnable,
    /// Entering the teardown barrier (`mark_terminating`).
    MarkTerminating,
    /// Confirming backend teardown into `Done` (`mark_terminated`).
    MarkTerminated,
    /// Confirming transient backend teardown into `Parked` (`mark_teardown_parked`).
    MarkTeardownParked,
    /// Marking a worker cleanly done (`mark_done`).
    MarkDone,
    /// Recording a polled waiter ready (`record_wakeup_ready`).
    RecordWakeupReady,
    /// Recording a polled waiter re-blocked (`record_wakeup_reblocked`).
    RecordWakeupReblocked,
    /// Answering a nondeterministic choice request (`choose`).
    Choose,
    /// Recording a non-secret developer checkpoint (`record_checkpoint`).
    RecordCheckpoint,
}

impl WorkerAction {
    /// Returns the canonical snake_case method name for this transition action.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CompleteStep => "complete_step",
            Self::MarkBlocked => "mark_blocked",
            Self::MarkParked => "mark_parked",
            Self::MarkRunnable => "mark_runnable",
            Self::MarkTerminating => "mark_terminating",
            Self::MarkTerminated => "mark_terminated",
            Self::MarkTeardownParked => "mark_teardown_parked",
            Self::MarkDone => "mark_done",
            Self::RecordWakeupReady => "record_wakeup_ready",
            Self::RecordWakeupReblocked => "record_wakeup_reblocked",
            Self::Choose => "choose",
            Self::RecordCheckpoint => "record_checkpoint",
        }
    }
}

impl fmt::Display for WorkerAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
