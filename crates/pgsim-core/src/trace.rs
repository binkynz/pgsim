//! Validated `.trace` v1 codec storing redacted simulation metadata only.
//!
//! Traces never persist startup credentials, authentication payloads, or raw SQL parameter values.

use std::{collections::BTreeSet, fmt, str::FromStr};

use pgwire_core::{backend, sqlstate};
use serde::{Deserialize, Serialize};

use crate::{choice, error, fault, ids, lock_graph, observer, policy};

/// Format version written and accepted by [`Trace`].
pub const TRACE_FORMAT_VERSION: u32 = 1;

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
/// (for example in simple queries) offline against an emitted `u64` value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SqlFingerprint(pub u64);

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

/// Validated non-secret developer tag recorded as [`TraceEvent::Checkpoint`].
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

/// Redacted per-step protocol metadata optionally attached to [`TraceEvent::Step`].
///
/// Contains only coarse command buckets, transaction status, SQLSTATE codes, hashed SQL
/// fingerprints, and blocking worker IDs — never raw SQL text or parameter values.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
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
    pub tx_status: Option<backend::TransactionStatus>,
    /// Validated SQLSTATE error observed during this step, if any.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "option_sqlstate_serde"
    )]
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

/// Structured event recorded during a simulation run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "TraceEventWire", into = "TraceEventWire")]
#[non_exhaustive]
pub enum TraceEvent {
    /// A worker completed decision step `step`.
    Step {
        /// Zero-based step index.
        step: ids::StepIndex,
        /// Worker that executed the step.
        worker: ids::WorkerId,
        /// Optional redacted protocol metadata captured during this step.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<StepMetadata>,
    },
    /// A non-secret developer checkpoint tag emitted by `worker` at `step`.
    Checkpoint {
        /// Step index active when the checkpoint was recorded.
        step: ids::StepIndex,
        /// Worker that emitted the checkpoint.
        worker: ids::WorkerId,
        /// Validated non-secret developer label.
        label: CheckpointLabel,
    },
    /// A scheduled fault fired at a worker site.
    FaultInjected {
        /// Step index active when the fault fired.
        step: ids::StepIndex,
        /// Target worker identifier.
        worker: ids::WorkerId,
        /// Target per-worker site index.
        site_index: ids::SiteIndex,
        /// Injected fault class.
        kind: fault::FaultKind,
    },
    /// A previously blocked waiter was observed ready.
    WakeupObserved {
        /// Step index active when readiness was observed.
        step: ids::StepIndex,
        /// Unblocked worker identifier.
        worker: ids::WorkerId,
    },
    /// A directed wait-for cycle was detected.
    DeadlockObserved {
        /// Step index active when the cycle was observed.
        step: ids::StepIndex,
        /// Non-empty directed wait cycle.
        cycle: lock_graph::WaitCycle,
    },
    /// Confirmed backend teardown completed for a terminating worker.
    TeardownCompleted {
        /// Step index active when teardown completed.
        step: ids::StepIndex,
        /// Terminated worker identifier.
        worker: ids::WorkerId,
    },
    /// A deterministic `any()` choice decision was observed.
    ChoiceMade {
        /// Step index active when the choice was made.
        step: ids::StepIndex,
        /// Validated choice decision binding index, worker, domain, and value.
        #[serde(flatten)]
        decision: choice::ChoiceDecision,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum TraceEventWire {
    Step {
        step: ids::StepIndex,
        worker: ids::WorkerId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<StepMetadata>,
    },
    Checkpoint {
        step: ids::StepIndex,
        worker: ids::WorkerId,
        label: CheckpointLabel,
    },
    FaultInjected {
        step: ids::StepIndex,
        worker: ids::WorkerId,
        site_index: ids::SiteIndex,
        kind: fault::FaultKind,
    },
    WakeupObserved {
        step: ids::StepIndex,
        worker: ids::WorkerId,
    },
    DeadlockObserved {
        step: ids::StepIndex,
        cycle: lock_graph::WaitCycle,
    },
    TeardownCompleted {
        step: ids::StepIndex,
        worker: ids::WorkerId,
    },
    ChoiceMade {
        step: ids::StepIndex,
        index: choice::ChoiceIndex,
        worker: ids::WorkerId,
        #[serde(rename = "domain_len")]
        domain: choice::ChoiceDomain,
        value: choice::ChoiceValue,
    },
}

impl From<TraceEvent> for TraceEventWire {
    fn from(event: TraceEvent) -> Self {
        match event {
            TraceEvent::Step { step, worker, meta } => Self::Step { step, worker, meta },
            TraceEvent::Checkpoint {
                step,
                worker,
                label,
            } => Self::Checkpoint {
                step,
                worker,
                label,
            },
            TraceEvent::FaultInjected {
                step,
                worker,
                site_index,
                kind,
            } => Self::FaultInjected {
                step,
                worker,
                site_index,
                kind,
            },
            TraceEvent::WakeupObserved { step, worker } => Self::WakeupObserved { step, worker },
            TraceEvent::DeadlockObserved { step, cycle } => Self::DeadlockObserved { step, cycle },
            TraceEvent::TeardownCompleted { step, worker } => {
                Self::TeardownCompleted { step, worker }
            }
            TraceEvent::ChoiceMade { step, decision } => Self::ChoiceMade {
                step,
                index: decision.index(),
                worker: decision.worker(),
                domain: decision.domain(),
                value: decision.value(),
            },
        }
    }
}

impl TryFrom<TraceEventWire> for TraceEvent {
    type Error = error::CoreError;

    fn try_from(wire: TraceEventWire) -> Result<Self, Self::Error> {
        match wire {
            TraceEventWire::Step { step, worker, meta } => Ok(Self::Step {
                step,
                worker,
                meta: meta.filter(|m| !m.is_empty()),
            }),
            TraceEventWire::Checkpoint {
                step,
                worker,
                label,
            } => Ok(Self::Checkpoint {
                step,
                worker,
                label,
            }),
            TraceEventWire::FaultInjected {
                step,
                worker,
                site_index,
                kind,
            } => Ok(Self::FaultInjected {
                step,
                worker,
                site_index,
                kind,
            }),
            TraceEventWire::WakeupObserved { step, worker } => {
                Ok(Self::WakeupObserved { step, worker })
            }
            TraceEventWire::DeadlockObserved { step, cycle } => {
                Ok(Self::DeadlockObserved { step, cycle })
            }
            TraceEventWire::TeardownCompleted { step, worker } => {
                Ok(Self::TeardownCompleted { step, worker })
            }
            TraceEventWire::ChoiceMade {
                step,
                index,
                worker,
                domain,
                value,
            } => {
                let decision = choice::ChoiceDecision::new(index, worker, domain, value)?;

                Ok(Self::ChoiceMade { step, decision })
            }
        }
    }
}

/// Zero-based index of an event position inside a [`Trace`] event stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EventIndex(pub usize);

impl EventIndex {
    /// Returns the raw zero-based event index.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0
    }
}

impl From<usize> for EventIndex {
    fn from(value: usize) -> Self {
        Self(value)
    }
}

impl fmt::Display for EventIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Validated pair guaranteeing `left != right`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(
    try_from = "(T, T)",
    into = "(T, T)",
    bound(
        serialize = "T: Clone + Serialize",
        deserialize = "T: PartialEq + Deserialize<'de>"
    )
)]
pub struct DistinctPair<T> {
    left: T,
    right: T,
}

impl<T: PartialEq> DistinctPair<T> {
    /// Constructs a validated pair enforcing `left != right`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::TraceCodec`] if `left == right`.
    pub fn new(left: T, right: T) -> Result<Self, error::CoreError> {
        if left == right {
            return Err(error::CoreError::TraceCodec(
                "distinct pair contains equal left and right values".to_owned(),
            ));
        }

        Ok(Self { left, right })
    }

    /// Returns a reference to the left value.
    #[must_use]
    pub const fn left(&self) -> &T {
        &self.left
    }

    /// Returns a reference to the right value.
    #[must_use]
    pub const fn right(&self) -> &T {
        &self.right
    }

    /// Consumes the pair and returns `(left, right)`.
    #[must_use]
    pub fn into_inner(self) -> (T, T) {
        (self.left, self.right)
    }
}

impl<T: PartialEq> TryFrom<(T, T)> for DistinctPair<T> {
    type Error = error::CoreError;

    fn try_from((left, right): (T, T)) -> Result<Self, Self::Error> {
        Self::new(left, right)
    }
}

impl<T> From<DistinctPair<T>> for (T, T) {
    fn from(pair: DistinctPair<T>) -> Self {
        (pair.left, pair.right)
    }
}

/// Validated modified-event record guaranteeing `left != right`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawModifiedEvent", into = "ModifiedEventWire")]
pub struct ModifiedEvent {
    index: EventIndex,
    events: DistinctPair<TraceEvent>,
}

#[derive(Debug, Serialize)]
struct ModifiedEventWire {
    index: EventIndex,
    left: TraceEvent,
    right: TraceEvent,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawModifiedEvent {
    index: EventIndex,
    left: TraceEvent,
    right: TraceEvent,
}

impl ModifiedEvent {
    /// Constructs a validated modified-event record enforcing `left != right`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::TraceCodec`] if `left == right`.
    pub fn new(
        index: EventIndex,
        left: TraceEvent,
        right: TraceEvent,
    ) -> Result<Self, error::CoreError> {
        let events = DistinctPair::new(left, right).map_err(|_| {
            error::CoreError::TraceCodec(format!(
                "EventDivergence::Modified at index {index} has identical events"
            ))
        })?;

        Ok(Self { index, events })
    }

    /// Returns the zero-based event index of the mismatch.
    #[must_use]
    pub const fn index(&self) -> EventIndex {
        self.index
    }

    /// Returns the event present in the left trace.
    #[must_use]
    pub const fn left(&self) -> &TraceEvent {
        self.events.left()
    }

    /// Returns the event present in the right trace.
    #[must_use]
    pub const fn right(&self) -> &TraceEvent {
        self.events.right()
    }

    /// Returns the validated differing `(left, right)` event pair.
    #[must_use]
    pub const fn events(&self) -> &DistinctPair<TraceEvent> {
        &self.events
    }
}

impl From<ModifiedEvent> for ModifiedEventWire {
    fn from(modified: ModifiedEvent) -> Self {
        let (left, right) = modified.events.into_inner();

        Self {
            index: modified.index,
            left,
            right,
        }
    }
}

impl TryFrom<RawModifiedEvent> for ModifiedEvent {
    type Error = error::CoreError;

    fn try_from(raw: RawModifiedEvent) -> Result<Self, Self::Error> {
        Self::new(raw.index, raw.left, raw.right)
    }
}

/// First event position where two traces diverge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub enum EventDivergence {
    /// Both traces contain an event at `index`, but the events differ.
    Modified(ModifiedEvent),
    /// The left trace has an extra event past the end of the right trace.
    LeftExtra {
        /// Zero-based event index of the first extra event.
        index: EventIndex,
        /// First extra event in the left trace.
        event: TraceEvent,
    },
    /// The right trace has an extra event past the end of the left trace.
    RightExtra {
        /// Zero-based event index of the first extra event.
        index: EventIndex,
        /// First extra event in the right trace.
        event: TraceEvent,
    },
}

/// Validated event-stream comparison guaranteeing `first` agrees with `left_count`/`right_count`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventStreamDiff {
    left_count: usize,
    right_count: usize,
    first: Option<EventDivergence>,
}

impl EventStreamDiff {
    /// Constructs a validated event-stream difference.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::TraceCodec`] if `first` is inconsistent with `left_count` or
    /// `right_count`.
    pub fn new(
        left_count: usize,
        right_count: usize,
        first: Option<EventDivergence>,
    ) -> Result<Self, error::CoreError> {
        match &first {
            Some(EventDivergence::Modified(modified)) => {
                if modified.index().get() >= left_count || modified.index().get() >= right_count {
                    return Err(error::CoreError::TraceCodec(
                        "EventDivergence::Modified index is out of bounds for event counts"
                            .to_owned(),
                    ));
                }
            }
            Some(EventDivergence::LeftExtra { index, .. }) => {
                if left_count <= right_count || index.get() != right_count {
                    return Err(error::CoreError::TraceCodec(
                        "EventDivergence::LeftExtra is inconsistent with event counts".to_owned(),
                    ));
                }
            }
            Some(EventDivergence::RightExtra { index, .. }) => {
                if right_count <= left_count || index.get() != left_count {
                    return Err(error::CoreError::TraceCodec(
                        "EventDivergence::RightExtra is inconsistent with event counts".to_owned(),
                    ));
                }
            }
            None => {
                if left_count != right_count {
                    return Err(error::CoreError::TraceCodec(
                        "TraceDifferences has differing event counts without first_event_divergence"
                            .to_owned(),
                    ));
                }
            }
        }

        Ok(Self {
            left_count,
            right_count,
            first,
        })
    }

    /// Returns the total number of events recorded in the left trace.
    #[must_use]
    pub const fn left_count(&self) -> usize {
        self.left_count
    }

    /// Returns the total number of events recorded in the right trace.
    #[must_use]
    pub const fn right_count(&self) -> usize {
        self.right_count
    }

    /// Returns the first event divergence, if the two streams differ.
    #[must_use]
    pub const fn first(&self) -> Option<&EventDivergence> {
        self.first.as_ref()
    }
}

/// Detailed differences between two diverging `.trace` v1 records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawTraceDifferences", into = "TraceDifferencesWire")]
#[non_exhaustive]
pub struct TraceDifferences {
    seed_diff: Option<DistinctPair<ids::Seed>>,
    mode_diff: Option<DistinctPair<policy::ExplorationMode>>,
    workers_diff: Option<DistinctPair<Vec<ids::WorkerId>>>,
    faults_diff: Option<DistinctPair<Vec<fault::ScheduledFault>>>,
    events: EventStreamDiff,
}

#[derive(Debug, Serialize)]
struct TraceDifferencesWire {
    seed_diff: Option<DistinctPair<ids::Seed>>,
    mode_diff: Option<DistinctPair<policy::ExplorationMode>>,
    workers_diff: Option<DistinctPair<Vec<ids::WorkerId>>>,
    faults_diff: Option<DistinctPair<Vec<fault::ScheduledFault>>>,
    left_event_count: usize,
    right_event_count: usize,
    first_event_divergence: Option<EventDivergence>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTraceDifferences {
    seed_diff: Option<DistinctPair<ids::Seed>>,
    mode_diff: Option<DistinctPair<policy::ExplorationMode>>,
    workers_diff: Option<DistinctPair<Vec<ids::WorkerId>>>,
    faults_diff: Option<DistinctPair<Vec<fault::ScheduledFault>>>,
    left_event_count: usize,
    right_event_count: usize,
    first_event_divergence: Option<EventDivergence>,
}

impl TraceDifferences {
    /// Constructs a validated [`TraceDifferences`] containing at least one difference.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::TraceCodec`] if all difference fields are empty.
    pub fn new(
        seed_diff: Option<DistinctPair<ids::Seed>>,
        mode_diff: Option<DistinctPair<policy::ExplorationMode>>,
        workers_diff: Option<DistinctPair<Vec<ids::WorkerId>>>,
        faults_diff: Option<DistinctPair<Vec<fault::ScheduledFault>>>,
        events: EventStreamDiff,
    ) -> Result<Self, error::CoreError> {
        let has_diff = seed_diff.is_some()
            || mode_diff.is_some()
            || workers_diff.is_some()
            || faults_diff.is_some()
            || events.first().is_some();

        if !has_diff {
            return Err(error::CoreError::TraceCodec(
                "TraceDiff::Different must contain at least one difference".to_owned(),
            ));
        }

        Ok(Self {
            seed_diff,
            mode_diff,
            workers_diff,
            faults_diff,
            events,
        })
    }

    /// Returns the differing `(left, right)` seeds, when seeds do not match.
    #[must_use]
    pub const fn seed_diff(&self) -> Option<&DistinctPair<ids::Seed>> {
        self.seed_diff.as_ref()
    }

    /// Returns the differing `(left, right)` exploration modes, when modes do not match.
    #[must_use]
    pub const fn mode_diff(&self) -> Option<&DistinctPair<policy::ExplorationMode>> {
        self.mode_diff.as_ref()
    }

    /// Returns the differing `(left, right)` worker lists, when they do not match.
    #[must_use]
    pub const fn workers_diff(&self) -> Option<&DistinctPair<Vec<ids::WorkerId>>> {
        self.workers_diff.as_ref()
    }

    /// Returns the differing `(left, right)` scheduled fault lists, when they do not match.
    #[must_use]
    pub const fn faults_diff(&self) -> Option<&DistinctPair<Vec<fault::ScheduledFault>>> {
        self.faults_diff.as_ref()
    }

    /// Returns the validated event-stream comparison.
    #[must_use]
    pub const fn events(&self) -> &EventStreamDiff {
        &self.events
    }
}

impl From<TraceDifferences> for TraceDifferencesWire {
    fn from(diff: TraceDifferences) -> Self {
        Self {
            seed_diff: diff.seed_diff,
            mode_diff: diff.mode_diff,
            workers_diff: diff.workers_diff,
            faults_diff: diff.faults_diff,
            left_event_count: diff.events.left_count,
            right_event_count: diff.events.right_count,
            first_event_divergence: diff.events.first,
        }
    }
}

impl TryFrom<RawTraceDifferences> for TraceDifferences {
    type Error = error::CoreError;

    fn try_from(raw: RawTraceDifferences) -> Result<Self, Self::Error> {
        let events = EventStreamDiff::new(
            raw.left_event_count,
            raw.right_event_count,
            raw.first_event_divergence,
        )?;

        Self::new(
            raw.seed_diff,
            raw.mode_diff,
            raw.workers_diff,
            raw.faults_diff,
            events,
        )
    }
}

/// Structured comparison between two validated `.trace` v1 records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub enum TraceDiff {
    /// Traces have matching metadata, workers, faults, and events.
    Identical {
        /// Number of events in each identical trace.
        event_count: usize,
    },
    /// Traces differ in metadata, workers, faults, or events.
    Different(Box<TraceDifferences>),
}

impl TraceDiff {
    /// Returns `true` when both traces are completely identical.
    #[must_use]
    pub const fn is_identical(&self) -> bool {
        matches!(self, Self::Identical { .. })
    }
}

/// Validated `.trace` v1 record guaranteeing unique workers and referential integrity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawTrace", into = "TraceWire")]
pub struct Trace {
    seed: ids::Seed,
    mode: policy::ExplorationMode,
    workers: Vec<ids::WorkerId>,
    faults: Vec<fault::ScheduledFault>,
    events: Vec<TraceEvent>,
}

#[derive(Debug, Serialize)]
struct TraceWire {
    format_version: u32,
    seed: ids::Seed,
    mode: policy::ExplorationMode,
    workers: Vec<ids::WorkerId>,
    faults: Vec<fault::ScheduledFault>,
    events: Vec<TraceEvent>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTrace {
    format_version: u32,
    seed: ids::Seed,
    mode: policy::ExplorationMode,
    workers: Vec<ids::WorkerId>,
    faults: Vec<fault::ScheduledFault>,
    events: Vec<TraceEvent>,
}

impl From<Trace> for TraceWire {
    fn from(trace: Trace) -> Self {
        Self {
            format_version: TRACE_FORMAT_VERSION,
            seed: trace.seed,
            mode: trace.mode,
            workers: trace.workers,
            faults: trace.faults,
            events: trace.events,
        }
    }
}

impl TryFrom<RawTrace> for Trace {
    type Error = error::CoreError;

    fn try_from(raw: RawTrace) -> Result<Self, Self::Error> {
        Self::from_raw(raw)
    }
}

impl Trace {
    /// Constructs a validated trace with [`TRACE_FORMAT_VERSION`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::DuplicateWorker`] if `workers` contains duplicates, or
    /// [`error::CoreError::UnknownWorker`] if any fault or event references an unregistered worker.
    pub fn new(
        seed: ids::Seed,
        mode: policy::ExplorationMode,
        workers: Vec<ids::WorkerId>,
        faults: Vec<fault::ScheduledFault>,
        events: Vec<TraceEvent>,
    ) -> Result<Self, error::CoreError> {
        let mut registered = BTreeSet::new();

        for &worker in &workers {
            if !registered.insert(worker) {
                return Err(error::CoreError::DuplicateWorker(worker));
            }
        }

        for scheduled in &faults {
            if !registered.contains(&scheduled.worker) {
                return Err(error::CoreError::UnknownWorker(scheduled.worker));
            }
        }

        let mut next_choice_index = Some(choice::ChoiceIndex::ZERO);

        for event in &events {
            Self::validate_event(event, &registered, &mut next_choice_index)?;
        }

        Ok(Self {
            seed,
            mode,
            workers,
            faults,
            events,
        })
    }

    /// Returns the trace format version (always [`TRACE_FORMAT_VERSION`]).
    #[must_use]
    pub const fn format_version(&self) -> u32 {
        TRACE_FORMAT_VERSION
    }

    /// Returns the seed used for the recorded run.
    #[must_use]
    pub const fn seed(&self) -> ids::Seed {
        self.seed
    }

    /// Returns the exploration mode used for the recorded run.
    #[must_use]
    pub const fn mode(&self) -> policy::ExplorationMode {
        self.mode
    }

    /// Returns the registered workers in trace order.
    #[must_use]
    pub fn workers(&self) -> &[ids::WorkerId] {
        &self.workers
    }

    /// Returns the scheduled faults attached to this trace.
    #[must_use]
    pub fn faults(&self) -> &[fault::ScheduledFault] {
        &self.faults
    }

    /// Returns the recorded events in emission order.
    #[must_use]
    pub fn events(&self) -> &[TraceEvent] {
        &self.events
    }

    /// Serializes this trace as deterministic pretty-printed JSON.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::TraceCodec`] if JSON serialization fails.
    pub fn to_json(&self) -> Result<String, error::CoreError> {
        serde_json::to_string_pretty(self)
            .map_err(|err| error::CoreError::TraceCodec(err.to_string()))
    }

    /// Parses and validates a `.trace` v1 JSON document.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::TraceCodec`] on malformed JSON,
    /// [`error::CoreError::UnsupportedTraceVersion`] if `format_version != 1`, or structural
    /// validation errors from [`Self::new`].
    pub fn from_json(json: &str) -> Result<Self, error::CoreError> {
        let raw: RawTrace = serde_json::from_str(json)
            .map_err(|err| error::CoreError::TraceCodec(err.to_string()))?;

        Self::from_raw(raw)
    }

    /// Extracts the ordered sequence of stepped workers for scripted replay.
    #[must_use]
    pub fn to_scripted_steps(&self) -> Vec<ids::WorkerId> {
        self.events
            .iter()
            .filter_map(|event| match event {
                TraceEvent::Step { worker, .. } => Some(*worker),
                TraceEvent::Checkpoint { .. }
                | TraceEvent::FaultInjected { .. }
                | TraceEvent::WakeupObserved { .. }
                | TraceEvent::DeadlockObserved { .. }
                | TraceEvent::TeardownCompleted { .. }
                | TraceEvent::ChoiceMade { .. } => None,
            })
            .collect()
    }

    /// Extracts validated [`choice::ChoiceDecision`] entries recorded in this trace.
    #[must_use]
    pub fn to_choice_decisions(&self) -> Vec<choice::ChoiceDecision> {
        self.events
            .iter()
            .filter_map(|event| match event {
                TraceEvent::ChoiceMade { decision, .. } => Some(*decision),
                TraceEvent::Step { .. }
                | TraceEvent::Checkpoint { .. }
                | TraceEvent::FaultInjected { .. }
                | TraceEvent::WakeupObserved { .. }
                | TraceEvent::DeadlockObserved { .. }
                | TraceEvent::TeardownCompleted { .. } => None,
            })
            .collect()
    }

    /// Materializes the trace's scheduled faults as a replayable [`fault::FaultPlan`].
    #[must_use]
    pub fn to_fault_plan(&self, policy: fault::FaultPolicy) -> fault::FaultPlan {
        fault::FaultPlan::new(self.faults.clone(), policy)
    }

    /// Computes a structured comparison between `self` (left) and `other` (right).
    #[must_use]
    pub fn diff(&self, other: &Self) -> TraceDiff {
        let seed_diff = (self.seed != other.seed).then_some(DistinctPair {
            left: self.seed,
            right: other.seed,
        });
        let mode_diff = (self.mode != other.mode).then_some(DistinctPair {
            left: self.mode,
            right: other.mode,
        });
        let workers_diff = (self.workers != other.workers).then(|| DistinctPair {
            left: self.workers.clone(),
            right: other.workers.clone(),
        });
        let faults_diff = (self.faults != other.faults).then(|| DistinctPair {
            left: self.faults.clone(),
            right: other.faults.clone(),
        });
        let left_count = self.events.len();
        let right_count = other.events.len();
        let first = Self::find_first_event_divergence(&self.events, &other.events);

        let is_same = seed_diff.is_none()
            && mode_diff.is_none()
            && workers_diff.is_none()
            && faults_diff.is_none()
            && first.is_none();

        if is_same {
            TraceDiff::Identical {
                event_count: left_count,
            }
        } else {
            TraceDiff::Different(Box::new(TraceDifferences {
                seed_diff,
                mode_diff,
                workers_diff,
                faults_diff,
                events: EventStreamDiff {
                    left_count,
                    right_count,
                    first,
                },
            }))
        }
    }

    fn find_first_event_divergence(
        left: &[TraceEvent],
        right: &[TraceEvent],
    ) -> Option<EventDivergence> {
        let max_len = left.len().max(right.len());

        for index in 0..max_len {
            match (left.get(index), right.get(index)) {
                (Some(l), Some(r)) if l != r => {
                    return Some(EventDivergence::Modified(ModifiedEvent {
                        index: EventIndex(index),
                        events: DistinctPair {
                            left: l.clone(),
                            right: r.clone(),
                        },
                    }));
                }
                (Some(l), None) => {
                    return Some(EventDivergence::LeftExtra {
                        index: EventIndex(index),
                        event: l.clone(),
                    });
                }
                (None, Some(r)) => {
                    return Some(EventDivergence::RightExtra {
                        index: EventIndex(index),
                        event: r.clone(),
                    });
                }
                _ => {}
            }
        }

        None
    }

    fn from_raw(raw: RawTrace) -> Result<Self, error::CoreError> {
        if raw.format_version != TRACE_FORMAT_VERSION {
            return Err(error::CoreError::UnsupportedTraceVersion {
                found: raw.format_version,
                expected: TRACE_FORMAT_VERSION,
            });
        }

        Self::new(raw.seed, raw.mode, raw.workers, raw.faults, raw.events)
    }

    fn validate_event(
        event: &TraceEvent,
        registered: &BTreeSet<ids::WorkerId>,
        next_choice_index: &mut Option<choice::ChoiceIndex>,
    ) -> Result<(), error::CoreError> {
        match event {
            TraceEvent::Step { worker, .. }
            | TraceEvent::Checkpoint { worker, .. }
            | TraceEvent::FaultInjected { worker, .. }
            | TraceEvent::WakeupObserved { worker, .. }
            | TraceEvent::TeardownCompleted { worker, .. } => {
                if !registered.contains(worker) {
                    return Err(error::CoreError::UnknownWorker(*worker));
                }
            }
            TraceEvent::DeadlockObserved { cycle, .. } => {
                for &worker in cycle.as_slice() {
                    if !registered.contains(&worker) {
                        return Err(error::CoreError::UnknownWorker(worker));
                    }
                }
            }
            TraceEvent::ChoiceMade { decision, .. } => {
                if !registered.contains(&decision.worker()) {
                    return Err(error::CoreError::UnknownWorker(decision.worker()));
                }

                let expected = next_choice_index.ok_or(error::CoreError::ChoiceIndexOverflow)?;

                if decision.index() != expected {
                    return Err(error::CoreError::ChoiceDiverged {
                        index: decision.index(),
                    });
                }

                *next_choice_index = expected.next().ok();
            }
        }

        Ok(())
    }
}
