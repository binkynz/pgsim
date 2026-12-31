//! Validated structural comparison types and diffing for `.trace` v1 records.

use std::{fmt, num::NonZeroUsize};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{clock, error, fault, ids, policy, trace};

/// Structural validation errors returned when constructing trace diff types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum DiffValidationError {
    /// A [`DistinctPair`] was constructed with equal left and right values.
    #[error("distinct pair contains equal left and right values")]
    EqualPair,
    /// A [`ModifiedEvent`] was constructed with identical left and right events.
    #[error("EventDivergence::Modified at index {index} has identical events")]
    EqualModifiedEvent {
        /// Zero-based index where identical events were provided.
        index: EventIndex,
    },
    /// A [`EventDivergence::Modified`] index exceeded the shorter event stream length.
    #[error(
        "EventDivergence::Modified index {index} is out of bounds for counts ({left_count}, {right_count})"
    )]
    ModifiedIndexOutOfBounds {
        /// Out-of-bounds zero-based divergence index.
        index: EventIndex,
        /// Event count of the left trace.
        left_count: usize,
        /// Event count of the right trace.
        right_count: usize,
    },
    /// A [`EventDivergence::LeftExtra`] did not match `left_count > right_count` at `right_count`.
    #[error(
        "EventDivergence::LeftExtra at index {index} is inconsistent with counts ({left_count}, {right_count})"
    )]
    InconsistentLeftExtra {
        /// Reported zero-based extra event index.
        index: EventIndex,
        /// Event count of the left trace.
        left_count: usize,
        /// Event count of the right trace.
        right_count: usize,
    },
    /// A [`EventDivergence::RightExtra`] did not match `right_count > left_count` at `left_count`.
    #[error(
        "EventDivergence::RightExtra at index {index} is inconsistent with counts ({left_count}, {right_count})"
    )]
    InconsistentRightExtra {
        /// Reported zero-based extra event index.
        index: EventIndex,
        /// Event count of the left trace.
        left_count: usize,
        /// Event count of the right trace.
        right_count: usize,
    },
    /// Event counts differed without a [`EventDivergence`] witness.
    #[error(
        "TraceDifferences has differing event counts ({left_count} vs {right_count}) without first_event_divergence"
    )]
    MissingDivergence {
        /// Event count of the left trace.
        left_count: usize,
        /// Event count of the right trace.
        right_count: usize,
    },
    /// [`TraceDifferences`] was constructed with zero differing fields.
    #[error("TraceDiff::Different must contain at least one difference")]
    EmptyDifferences,
}

/// Zero-based index of an event position inside a [`trace::Trace`] event stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
    /// Returns [`error::CoreError::DiffValidation`] with [`DiffValidationError::EqualPair`] if
    /// `left == right`.
    pub fn new(left: T, right: T) -> Result<Self, error::CoreError> {
        if left == right {
            return Err(DiffValidationError::EqualPair.into());
        }

        Ok(Self { left, right })
    }

    /// Returns a validated pair when `left != right`, or `None` when equal.
    fn diff_of(left: &T, right: &T) -> Option<Self>
    where
        T: Clone,
    {
        if left == right {
            return None;
        }

        Self::new(left.clone(), right.clone()).ok()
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

#[cfg(feature = "schema")]
impl<T: schemars::JsonSchema> schemars::JsonSchema for DistinctPair<T> {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Owned(format!("DistinctPair_{}", T::schema_name()))
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        <(T, T)>::json_schema(generator)
    }
}

/// Validated modified-event record guaranteeing `left != right`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawModifiedEvent", into = "ModifiedEventWire")]
pub struct ModifiedEvent {
    index: EventIndex,
    events: DistinctPair<trace::TraceEvent>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct ModifiedEventWire {
    index: EventIndex,
    left: trace::TraceEvent,
    right: trace::TraceEvent,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawModifiedEvent {
    index: EventIndex,
    left: trace::TraceEvent,
    right: trace::TraceEvent,
}

impl ModifiedEvent {
    /// Constructs a validated modified-event record enforcing `left != right`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::DiffValidation`] with
    /// [`DiffValidationError::EqualModifiedEvent`] if `left == right`.
    pub fn new(
        index: EventIndex,
        left: trace::TraceEvent,
        right: trace::TraceEvent,
    ) -> Result<Self, error::CoreError> {
        let events = DistinctPair::new(left, right)
            .map_err(|_| DiffValidationError::EqualModifiedEvent { index })?;

        Ok(Self { index, events })
    }

    /// Returns the zero-based event index of the mismatch.
    #[must_use]
    pub const fn index(&self) -> EventIndex {
        self.index
    }

    /// Returns the event present in the left trace.
    #[must_use]
    pub const fn left(&self) -> &trace::TraceEvent {
        self.events.left()
    }

    /// Returns the event present in the right trace.
    #[must_use]
    pub const fn right(&self) -> &trace::TraceEvent {
        self.events.right()
    }

    /// Returns the validated differing `(left, right)` event pair.
    #[must_use]
    pub const fn events(&self) -> &DistinctPair<trace::TraceEvent> {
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

#[cfg(feature = "schema")]
impl schemars::JsonSchema for ModifiedEvent {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("ModifiedEvent")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        ModifiedEventWire::json_schema(generator)
    }
}

/// First event position where two traces diverge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "EventDivergenceWire", into = "EventDivergenceWire")]
#[non_exhaustive]
pub enum EventDivergence {
    /// Both traces contain an event at `index`, but the events differ.
    Modified(ModifiedEvent),
    /// The left trace has an extra event past the end of the right trace.
    LeftExtra {
        /// Zero-based event index of the first extra event.
        index: EventIndex,
        /// First extra event in the left trace.
        event: trace::TraceEvent,
    },
    /// The right trace has an extra event past the end of the left trace.
    RightExtra {
        /// Zero-based event index of the first extra event.
        index: EventIndex,
        /// First extra event in the right trace.
        event: trace::TraceEvent,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum EventDivergenceWire {
    Modified {
        index: EventIndex,
        left: trace::TraceEvent,
        right: trace::TraceEvent,
    },
    LeftExtra {
        index: EventIndex,
        event: trace::TraceEvent,
    },
    RightExtra {
        index: EventIndex,
        event: trace::TraceEvent,
    },
}

impl From<EventDivergence> for EventDivergenceWire {
    fn from(divergence: EventDivergence) -> Self {
        match divergence {
            EventDivergence::Modified(modified) => {
                let (left, right) = modified.events.into_inner();
                Self::Modified {
                    index: modified.index,
                    left,
                    right,
                }
            }
            EventDivergence::LeftExtra { index, event } => Self::LeftExtra { index, event },
            EventDivergence::RightExtra { index, event } => Self::RightExtra { index, event },
        }
    }
}

impl TryFrom<EventDivergenceWire> for EventDivergence {
    type Error = error::CoreError;

    fn try_from(wire: EventDivergenceWire) -> Result<Self, Self::Error> {
        match wire {
            EventDivergenceWire::Modified { index, left, right } => {
                Ok(Self::Modified(ModifiedEvent::new(index, left, right)?))
            }
            EventDivergenceWire::LeftExtra { index, event } => Ok(Self::LeftExtra { index, event }),
            EventDivergenceWire::RightExtra { index, event } => {
                Ok(Self::RightExtra { index, event })
            }
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for EventDivergence {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("EventDivergence")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        EventDivergenceWire::json_schema(generator)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum EventStreamDiffKind {
    Equal {
        count: usize,
    },
    Modified {
        left_count: usize,
        right_count: usize,
        first: EventDivergence,
    },
    LeftExtra {
        right_count: usize,
        extra_len: NonZeroUsize,
        first: EventDivergence,
    },
    RightExtra {
        left_count: usize,
        extra_len: NonZeroUsize,
        first: EventDivergence,
    },
}

/// Validated event-stream comparison guaranteeing `first` agrees with `left_count`/`right_count`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventStreamDiff {
    kind: EventStreamDiffKind,
}

impl EventStreamDiff {
    /// Constructs a validated event-stream difference.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::DiffValidation`] if `first` is inconsistent with `left_count`
    /// or `right_count`.
    pub fn new(
        left_count: usize,
        right_count: usize,
        first: Option<EventDivergence>,
    ) -> Result<Self, error::CoreError> {
        let kind = match first {
            Some(EventDivergence::Modified(modified)) => {
                if modified.index().get() >= left_count || modified.index().get() >= right_count {
                    return Err(DiffValidationError::ModifiedIndexOutOfBounds {
                        index: modified.index(),
                        left_count,
                        right_count,
                    }
                    .into());
                }

                EventStreamDiffKind::Modified {
                    left_count,
                    right_count,
                    first: EventDivergence::Modified(modified),
                }
            }
            Some(div @ EventDivergence::LeftExtra { index, .. }) => {
                let Some(extra_len) = left_count
                    .checked_sub(right_count)
                    .and_then(NonZeroUsize::new)
                else {
                    return Err(DiffValidationError::InconsistentLeftExtra {
                        index,
                        left_count,
                        right_count,
                    }
                    .into());
                };

                if index.get() != right_count {
                    return Err(DiffValidationError::InconsistentLeftExtra {
                        index,
                        left_count,
                        right_count,
                    }
                    .into());
                }

                EventStreamDiffKind::LeftExtra {
                    right_count,
                    extra_len,
                    first: div,
                }
            }
            Some(div @ EventDivergence::RightExtra { index, .. }) => {
                let Some(extra_len) = right_count
                    .checked_sub(left_count)
                    .and_then(NonZeroUsize::new)
                else {
                    return Err(DiffValidationError::InconsistentRightExtra {
                        index,
                        left_count,
                        right_count,
                    }
                    .into());
                };

                if index.get() != left_count {
                    return Err(DiffValidationError::InconsistentRightExtra {
                        index,
                        left_count,
                        right_count,
                    }
                    .into());
                }

                EventStreamDiffKind::RightExtra {
                    left_count,
                    extra_len,
                    first: div,
                }
            }
            None => {
                if left_count != right_count {
                    return Err(DiffValidationError::MissingDivergence {
                        left_count,
                        right_count,
                    }
                    .into());
                }

                EventStreamDiffKind::Equal { count: left_count }
            }
        };

        Ok(Self { kind })
    }

    fn from_streams(left: &[trace::TraceEvent], right: &[trace::TraceEvent]) -> Self {
        let left_count = left.len();
        let right_count = right.len();

        for (index, (left_event, right_event)) in left.iter().zip(right.iter()).enumerate() {
            if left_event == right_event {
                continue;
            }

            let modified = ModifiedEvent {
                index: EventIndex(index),
                events: DistinctPair {
                    left: left_event.clone(),
                    right: right_event.clone(),
                },
            };

            return Self {
                kind: EventStreamDiffKind::Modified {
                    left_count,
                    right_count,
                    first: EventDivergence::Modified(modified),
                },
            };
        }

        if let (Some(extra_len), Some(event)) = (
            left_count
                .checked_sub(right_count)
                .and_then(NonZeroUsize::new),
            left.get(right_count),
        ) {
            return Self {
                kind: EventStreamDiffKind::LeftExtra {
                    right_count,
                    extra_len,
                    first: EventDivergence::LeftExtra {
                        index: EventIndex(right_count),
                        event: event.clone(),
                    },
                },
            };
        }

        if let (Some(extra_len), Some(event)) = (
            right_count
                .checked_sub(left_count)
                .and_then(NonZeroUsize::new),
            right.get(left_count),
        ) {
            return Self {
                kind: EventStreamDiffKind::RightExtra {
                    left_count,
                    extra_len,
                    first: EventDivergence::RightExtra {
                        index: EventIndex(left_count),
                        event: event.clone(),
                    },
                },
            };
        }

        Self {
            kind: EventStreamDiffKind::Equal { count: left_count },
        }
    }

    /// Returns the total number of events recorded in the left trace.
    #[must_use]
    pub const fn left_count(&self) -> usize {
        match &self.kind {
            EventStreamDiffKind::Equal { count } => *count,
            EventStreamDiffKind::Modified { left_count, .. }
            | EventStreamDiffKind::RightExtra { left_count, .. } => *left_count,
            EventStreamDiffKind::LeftExtra {
                right_count,
                extra_len,
                ..
            } => right_count.saturating_add(extra_len.get()),
        }
    }

    /// Returns the total number of events recorded in the right trace.
    #[must_use]
    pub const fn right_count(&self) -> usize {
        match &self.kind {
            EventStreamDiffKind::Equal { count } => *count,
            EventStreamDiffKind::Modified { right_count, .. }
            | EventStreamDiffKind::LeftExtra { right_count, .. } => *right_count,
            EventStreamDiffKind::RightExtra {
                left_count,
                extra_len,
                ..
            } => left_count.saturating_add(extra_len.get()),
        }
    }

    /// Returns the first event divergence, if the two streams differ.
    #[must_use]
    pub const fn first(&self) -> Option<&EventDivergence> {
        match &self.kind {
            EventStreamDiffKind::Equal { .. } => None,
            EventStreamDiffKind::Modified { first, .. }
            | EventStreamDiffKind::LeftExtra { first, .. }
            | EventStreamDiffKind::RightExtra { first, .. } => Some(first),
        }
    }

    fn into_parts(self) -> (usize, usize, Option<EventDivergence>) {
        let left_count = self.left_count();
        let right_count = self.right_count();
        let first = match self.kind {
            EventStreamDiffKind::Equal { .. } => None,
            EventStreamDiffKind::Modified { first, .. }
            | EventStreamDiffKind::LeftExtra { first, .. }
            | EventStreamDiffKind::RightExtra { first, .. } => Some(first),
        };

        (left_count, right_count, first)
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
    clock_diff: Option<DistinctPair<Option<clock::VirtualClockConfig>>>,
    events: EventStreamDiff,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct TraceDifferencesWire {
    seed_diff: Option<DistinctPair<ids::Seed>>,
    mode_diff: Option<DistinctPair<policy::ExplorationMode>>,
    workers_diff: Option<DistinctPair<Vec<ids::WorkerId>>>,
    faults_diff: Option<DistinctPair<Vec<fault::ScheduledFault>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    clock_diff: Option<DistinctPair<Option<clock::VirtualClockConfig>>>,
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
    #[serde(default)]
    clock_diff: Option<DistinctPair<Option<clock::VirtualClockConfig>>>,
    left_event_count: usize,
    right_event_count: usize,
    first_event_divergence: Option<EventDivergence>,
}

impl TraceDifferences {
    /// Constructs a validated [`TraceDifferences`] containing at least one difference.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::DiffValidation`] with [`DiffValidationError::EmptyDifferences`]
    /// if all difference fields are empty.
    pub fn new(
        seed_diff: Option<DistinctPair<ids::Seed>>,
        mode_diff: Option<DistinctPair<policy::ExplorationMode>>,
        workers_diff: Option<DistinctPair<Vec<ids::WorkerId>>>,
        faults_diff: Option<DistinctPair<Vec<fault::ScheduledFault>>>,
        events: EventStreamDiff,
    ) -> Result<Self, error::CoreError> {
        Self::new_with_clock(
            seed_diff,
            mode_diff,
            workers_diff,
            faults_diff,
            None,
            events,
        )
    }

    /// Constructs a validated [`TraceDifferences`] including an optional virtual-clock config
    /// difference.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::DiffValidation`] with [`DiffValidationError::EmptyDifferences`]
    /// if all difference fields are empty.
    pub fn new_with_clock(
        seed_diff: Option<DistinctPair<ids::Seed>>,
        mode_diff: Option<DistinctPair<policy::ExplorationMode>>,
        workers_diff: Option<DistinctPair<Vec<ids::WorkerId>>>,
        faults_diff: Option<DistinctPair<Vec<fault::ScheduledFault>>>,
        clock_diff: Option<DistinctPair<Option<clock::VirtualClockConfig>>>,
        events: EventStreamDiff,
    ) -> Result<Self, error::CoreError> {
        let has_diff = seed_diff.is_some()
            || mode_diff.is_some()
            || workers_diff.is_some()
            || faults_diff.is_some()
            || clock_diff.is_some()
            || events.first().is_some();

        if !has_diff {
            return Err(DiffValidationError::EmptyDifferences.into());
        }

        Ok(Self {
            seed_diff,
            mode_diff,
            workers_diff,
            faults_diff,
            clock_diff,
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

    /// Returns the differing `(left, right)` virtual clock configurations, when they do not match.
    #[must_use]
    pub const fn clock_diff(&self) -> Option<&DistinctPair<Option<clock::VirtualClockConfig>>> {
        self.clock_diff.as_ref()
    }

    /// Returns the validated event-stream comparison.
    #[must_use]
    pub const fn events(&self) -> &EventStreamDiff {
        &self.events
    }
}

impl From<TraceDifferences> for TraceDifferencesWire {
    fn from(diff: TraceDifferences) -> Self {
        let (left_event_count, right_event_count, first_event_divergence) =
            diff.events.into_parts();

        Self {
            seed_diff: diff.seed_diff,
            mode_diff: diff.mode_diff,
            workers_diff: diff.workers_diff,
            faults_diff: diff.faults_diff,
            clock_diff: diff.clock_diff,
            left_event_count,
            right_event_count,
            first_event_divergence,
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

        Self::new_with_clock(
            raw.seed_diff,
            raw.mode_diff,
            raw.workers_diff,
            raw.faults_diff,
            raw.clock_diff,
            events,
        )
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for TraceDifferences {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("TraceDifferences")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        TraceDifferencesWire::json_schema(generator)
    }
}

/// Structured comparison between two validated `.trace` v1 records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "TraceDiffWire", into = "TraceDiffWire")]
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum TraceDiffWire {
    Identical {
        event_count: usize,
    },
    Different {
        seed_diff: Option<DistinctPair<ids::Seed>>,
        mode_diff: Option<DistinctPair<policy::ExplorationMode>>,
        workers_diff: Option<DistinctPair<Vec<ids::WorkerId>>>,
        faults_diff: Option<DistinctPair<Vec<fault::ScheduledFault>>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        clock_diff: Option<DistinctPair<Option<clock::VirtualClockConfig>>>,
        left_event_count: usize,
        right_event_count: usize,
        first_event_divergence: Option<Box<EventDivergence>>,
    },
}

impl From<TraceDiff> for TraceDiffWire {
    fn from(diff: TraceDiff) -> Self {
        match diff {
            TraceDiff::Identical { event_count } => Self::Identical { event_count },
            TraceDiff::Different(differences) => {
                let (left_event_count, right_event_count, first_event_divergence) =
                    differences.events.into_parts();

                Self::Different {
                    seed_diff: differences.seed_diff,
                    mode_diff: differences.mode_diff,
                    workers_diff: differences.workers_diff,
                    faults_diff: differences.faults_diff,
                    clock_diff: differences.clock_diff,
                    left_event_count,
                    right_event_count,
                    first_event_divergence: first_event_divergence.map(Box::new),
                }
            }
        }
    }
}

impl TryFrom<TraceDiffWire> for TraceDiff {
    type Error = error::CoreError;

    fn try_from(wire: TraceDiffWire) -> Result<Self, Self::Error> {
        match wire {
            TraceDiffWire::Identical { event_count } => Ok(Self::Identical { event_count }),
            TraceDiffWire::Different {
                seed_diff,
                mode_diff,
                workers_diff,
                faults_diff,
                clock_diff,
                left_event_count,
                right_event_count,
                first_event_divergence,
            } => {
                let events = EventStreamDiff::new(
                    left_event_count,
                    right_event_count,
                    first_event_divergence.map(|div| *div),
                )?;
                let differences = TraceDifferences::new_with_clock(
                    seed_diff,
                    mode_diff,
                    workers_diff,
                    faults_diff,
                    clock_diff,
                    events,
                )?;

                Ok(Self::Different(Box::new(differences)))
            }
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for TraceDiff {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("TraceDiff")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        TraceDiffWire::json_schema(generator)
    }
}

impl TraceDiff {
    /// Returns `true` when both traces are completely identical.
    #[must_use]
    pub const fn is_identical(&self) -> bool {
        matches!(self, Self::Identical { .. })
    }
}

impl trace::Trace {
    /// Computes a structured comparison between `self` (left) and `other` (right).
    #[must_use]
    pub fn diff(&self, other: &Self) -> TraceDiff {
        let seed_diff = DistinctPair::diff_of(&self.seed, &other.seed);
        let mode_diff = DistinctPair::diff_of(&self.mode, &other.mode);
        let workers_diff = DistinctPair::diff_of(&self.workers, &other.workers);
        let faults_diff = DistinctPair::diff_of(&self.faults, &other.faults);
        let clock_diff = DistinctPair::diff_of(&self.clock, &other.clock);
        let events = EventStreamDiff::from_streams(&self.events, &other.events);
        let has_diff = seed_diff.is_some()
            || mode_diff.is_some()
            || workers_diff.is_some()
            || faults_diff.is_some()
            || clock_diff.is_some()
            || events.first().is_some();

        if !has_diff {
            return TraceDiff::Identical {
                event_count: events.left_count(),
            };
        }

        TraceDiff::Different(Box::new(TraceDifferences {
            seed_diff,
            mode_diff,
            workers_diff,
            faults_diff,
            clock_diff,
            events,
        }))
    }
}
