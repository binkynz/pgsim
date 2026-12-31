//! Validated `.trace` v1 codec storing redacted simulation metadata only.
//!
//! Traces never persist startup credentials, authentication payloads, or raw SQL parameter values.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{choice, clock, effect, error, fault, ids, policy};

mod diff;
mod event;
mod fingerprint;
mod timeline;

pub use diff::{
    DiffValidationError, DistinctPair, EventDivergence, EventIndex, EventStreamDiff, ModifiedEvent,
    TraceDiff, TraceDifferences,
};
pub use event::TraceEvent;
pub use fingerprint::{
    CheckpointLabel, EffectLabel, ExternalStepMeta, MAX_CHECKPOINT_LABEL_BYTES,
    MAX_EFFECT_LABEL_BYTES, SqlFingerprint, StepMetadata,
};
pub use timeline::{DEFAULT_MARKDOWN_PREVIEW_EVENTS, TraceSummary, is_unsafe_terminal_char};

/// Format version written and accepted by [`Trace`].
pub const TRACE_FORMAT_VERSION: u32 = 1;

/// Validated `.trace` v1 record guaranteeing unique workers and referential integrity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawTrace", into = "TraceWire")]
pub struct Trace {
    seed: ids::Seed,
    mode: policy::ExplorationMode,
    workers: Vec<ids::WorkerId>,
    faults: Vec<fault::ScheduledFault>,
    events: Vec<TraceEvent>,
    clock: Option<clock::VirtualClockConfig>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct TraceWire {
    #[cfg_attr(feature = "schema", schemars(schema_with = "trace_version_schema"))]
    format_version: u32,
    seed: ids::Seed,
    mode: policy::ExplorationMode,
    workers: Vec<ids::WorkerId>,
    faults: Vec<fault::ScheduledFault>,
    events: Vec<TraceEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    clock: Option<clock::VirtualClockConfig>,
}

#[cfg(feature = "schema")]
fn trace_version_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "integer",
        "const": TRACE_FORMAT_VERSION
    })
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for Trace {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("Trace")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        TraceWire::json_schema(generator)
    }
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
    #[serde(default)]
    clock: Option<clock::VirtualClockConfig>,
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
            clock: trace.clock,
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
            clock: None,
        })
    }

    /// Attaches virtual clock configuration metadata to this trace.
    #[must_use]
    pub const fn with_clock(mut self, clock: clock::VirtualClockConfig) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Returns the virtual clock configuration active during the recorded run, if any.
    #[must_use]
    pub const fn clock(&self) -> Option<clock::VirtualClockConfig> {
        self.clock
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
                | TraceEvent::ChoiceMade { .. }
                | TraceEvent::ClockAdvanced { .. } => None,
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
                | TraceEvent::TeardownCompleted { .. }
                | TraceEvent::ClockAdvanced { .. } => None,
            })
            .collect()
    }

    /// Returns `true` when replaying this trace requires relation-level lock observation
    /// (`BoundedExhaustive` and `Scripted` modes) to preserve deterministic interleavings.
    #[must_use]
    pub const fn requires_relation_lock_observation(&self) -> bool {
        matches!(
            self.mode,
            policy::ExplorationMode::BoundedExhaustive | policy::ExplorationMode::Scripted
        )
    }

    /// Materializes the trace's scheduled faults as a replayable [`fault::FaultPlan`].
    #[must_use]
    pub fn to_fault_plan(&self, policy: fault::FaultPolicy) -> fault::FaultPlan {
        fault::FaultPlan::new(self.faults.clone(), policy)
    }

    /// Reconstructs a replayable [`effect::ExternalFaultPlan`] from [`TraceEvent::Step`] events
    /// recording external effect boundaries and injected external faults.
    ///
    /// Occurrence indices advance monotonically per worker across all steps whose
    /// `meta.external` is `Some(_)`, matching [`effect::ExternalFaultPlan::evaluate`] so replaying
    /// the trace reproduces each external fault at the exact same occurrence.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::SiteOverflow`] if a worker's external-step occurrence counter
    /// overflows `u32::MAX`.
    pub fn to_external_fault_plan(&self) -> Result<effect::ExternalFaultPlan, error::CoreError> {
        let mut counters = ids::SiteCounter::new();
        let mut scheduled = Vec::new();

        for event in &self.events {
            let TraceEvent::Step {
                worker,
                meta: Some(meta),
                ..
            } = event
            else {
                continue;
            };

            let Some(ref ext) = meta.external else {
                continue;
            };

            let occurrence = counters.allocate(*worker)?;

            if let Some(ext_fault) = ext.fault {
                scheduled.push(effect::ScheduledExternalFault {
                    worker: *worker,
                    occurrence,
                    label: Some(ext.label.clone()),
                    fault: ext_fault,
                });
            }
        }

        Ok(effect::ExternalFaultPlan::new(scheduled))
    }

    fn from_raw(raw: RawTrace) -> Result<Self, error::CoreError> {
        if raw.format_version != TRACE_FORMAT_VERSION {
            return Err(error::CoreError::UnsupportedTraceVersion {
                found: raw.format_version,
                expected: TRACE_FORMAT_VERSION,
            });
        }

        let trace = Self::new(raw.seed, raw.mode, raw.workers, raw.faults, raw.events)?;

        Ok(match raw.clock {
            Some(cfg) => trace.with_clock(cfg),
            None => trace,
        })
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
            TraceEvent::ClockAdvanced { worker, .. } => {
                if let Some(worker) = worker
                    && !registered.contains(worker)
                {
                    return Err(error::CoreError::UnknownWorker(*worker));
                }
            }
        }

        Ok(())
    }
}
