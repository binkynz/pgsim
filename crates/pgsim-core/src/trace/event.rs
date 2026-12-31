//! Structured `.trace` v1 event enum and its validated serde wire representation.

use serde::{Deserialize, Serialize};

use crate::{choice, clock, error, fault, ids, lock_graph, trace};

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
        meta: Option<trace::StepMetadata>,
    },
    /// A non-secret developer checkpoint tag emitted by `worker` at `step`.
    Checkpoint {
        /// Step index active when the checkpoint was recorded.
        step: ids::StepIndex,
        /// Worker that emitted the checkpoint.
        worker: ids::WorkerId,
        /// Validated non-secret developer label.
        label: trace::CheckpointLabel,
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
        ///
        /// `TraceEventWire::ChoiceMade` owns the `"domain_len"` wire encoding.
        decision: choice::ChoiceDecision,
    },
    /// The deterministic virtual clock advanced.
    ClockAdvanced {
        /// Step index active when the clock advanced.
        step: ids::StepIndex,
        /// Worker requesting the advance, or `None` for automatic per-step advances.
        worker: Option<ids::WorkerId>,
        /// Microsecond increment applied to the virtual clock.
        delta_us: clock::ClockDelta,
        /// Resulting virtual clock timestamp after the advance.
        now_us: clock::SimTimestamp,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum TraceEventWire {
    Step {
        step: ids::StepIndex,
        worker: ids::WorkerId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<trace::StepMetadata>,
    },
    Checkpoint {
        step: ids::StepIndex,
        worker: ids::WorkerId,
        label: trace::CheckpointLabel,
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
    ClockAdvanced {
        step: ids::StepIndex,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worker: Option<ids::WorkerId>,
        delta_us: clock::ClockDelta,
        now_us: clock::SimTimestamp,
    },
}

impl From<TraceEvent> for TraceEventWire {
    fn from(event: TraceEvent) -> Self {
        match event {
            TraceEvent::Step { step, worker, meta } => Self::Step {
                step,
                worker,
                meta: meta.and_then(trace::StepMetadata::non_empty),
            },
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
            TraceEvent::ClockAdvanced {
                step,
                worker,
                delta_us,
                now_us,
            } => Self::ClockAdvanced {
                step,
                worker,
                delta_us,
                now_us,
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
                meta: meta.and_then(trace::StepMetadata::non_empty),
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
            TraceEventWire::ClockAdvanced {
                step,
                worker,
                delta_us,
                now_us,
            } => Ok(Self::ClockAdvanced {
                step,
                worker,
                delta_us,
                now_us,
            }),
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for TraceEvent {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("TraceEvent")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        TraceEventWire::json_schema(generator)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_event_serialization_omits_empty_metadata() {
        let event = TraceEvent::Step {
            step: ids::StepIndex(0),
            worker: ids::WorkerId(1),
            meta: Some(trace::StepMetadata::new()),
        };
        let encoded = serde_json::to_value(&event).unwrap();

        assert_eq!(encoded["type"], "step");
        assert!(encoded.get("meta").is_none());
        let decoded = serde_json::from_value::<TraceEvent>(encoded).unwrap();
        assert_eq!(
            decoded,
            TraceEvent::Step {
                step: ids::StepIndex(0),
                worker: ids::WorkerId(1),
                meta: None,
            }
        );
    }
}
