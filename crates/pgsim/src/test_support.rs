//! Shared unit-test outcome fixture builder for `pgsim`.

use std::collections::BTreeMap;

use pgsim_core::{choice, fault, ids, policy, trace};
use pgsim_proxy::{broker, pg_control};

use crate::sim;

/// Builds a minimal [`sim::SimOutcome`] with caller-supplied artifacts and isolation level.
pub(crate) fn stub_outcome(
    mode: policy::ExplorationMode,
    workers: Vec<ids::WorkerId>,
    isolation: fault::IsolationLevel,
    configure: impl FnOnce(&mut broker::RunArtifacts),
) -> sim::SimOutcome {
    let recorded = trace::Trace::new(ids::Seed(1), mode, workers, Vec::new(), Vec::new()).unwrap();
    let mut artifacts = broker::RunArtifacts::new();
    configure(&mut artifacts);

    sim::SimOutcome {
        broker: broker::BrokerOutcome::new(recorded, artifacts),
        doctor: pg_control::DoctorReport::new(Vec::new(), fault::IsolationLevel::ReadCommitted),
        effective_isolation: isolation,
        worker_results: BTreeMap::new(),
    }
}

/// Builds a [`sim::SimOutcome`] carrying `choices` and `step_accesses`.
pub(crate) fn stub_dpor_outcome(
    choices: Vec<choice::ChoiceDecision>,
    step_accesses: Vec<policy::dpor::dependence::StepAccessRecord>,
) -> sim::SimOutcome {
    stub_outcome(
        policy::ExplorationMode::BoundedExhaustive,
        vec![ids::WorkerId(1), ids::WorkerId(2)],
        fault::IsolationLevel::ReadCommitted,
        |artifacts| {
            artifacts.choices = choices;
            artifacts.step_accesses = step_accesses;
        },
    )
}
