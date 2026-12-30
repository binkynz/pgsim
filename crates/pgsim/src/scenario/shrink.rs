//! Delta-debugging shrink outcome and execution helpers for [`super::Scenario`].

use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex, PoisonError},
};

use pgsim_core::{
    choice, error as core_error, fault, ids, policy::coverage, shrink as core_shrink, trace,
};
use pgsim_proxy::config as proxy_config;

use crate::{error, shrink, sim, sweep};

/// Result returned by [`super::Scenario::shrink`], [`super::Scenario::shrink_check`], and
/// `auto_shrink()`, pairing the delta-debugging report with the trace of the smallest reproducing
/// candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScenarioShrinkOutcome {
    /// Four-stage delta-debugging minimization report.
    pub report: core_shrink::ShrinkReport,
    /// Validated redacted trace captured for the smallest candidate that reproduced failure during
    /// shrinking, if at least one candidate reproduced failure.
    pub trace: Option<trace::Trace>,
}

impl ScenarioShrinkOutcome {
    /// Returns the size of the initial candidate before shrinking.
    #[must_use]
    pub const fn initial_size(&self) -> usize {
        self.report.initial_size
    }

    /// Returns the size of the minimized candidate after shrinking.
    #[must_use]
    pub const fn final_size(&self) -> usize {
        self.report.final_size
    }

    /// Returns the total number of oracle evaluations executed during shrinking.
    #[must_use]
    pub const fn evaluations(&self) -> usize {
        self.report.evaluations
    }

    /// Returns the minimized causally valid candidate.
    #[must_use]
    pub const fn minimal(&self) -> &core_shrink::ShrinkCandidate {
        &self.report.minimal
    }

    /// Returns the trace captured for the smallest reproducing candidate, if available.
    #[must_use]
    pub const fn trace(&self) -> Option<&trace::Trace> {
        self.trace.as_ref()
    }
}

/// Minimizes a failing trace using an explicit [`proxy_config::LockObservationMode`] and a
/// fallible invariant closure so errors returned by `invariant` abort shrinking directly.
pub(super) async fn shrink_with_lock_observation<Inv, InvFut>(
    scenario: &super::Scenario,
    recorded: &trace::Trace,
    lock_observation: proxy_config::LockObservationMode,
    invariant: Inv,
) -> Result<ScenarioShrinkOutcome, error::SimError>
where
    Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
    InvFut: Future<Output = Result<sweep::InvariantStatus, error::SimError>> + Send,
{
    let initial = core_shrink::ShrinkCandidate::from_trace(recorded);
    let seed = recorded.seed();
    let fault_policy = scenario.fault_policy;
    let best_trace: Arc<Mutex<Option<(usize, trace::Trace)>>> = Arc::new(Mutex::new(None));
    let best_trace_slot = Arc::clone(&best_trace);

    let report = shrink::run(initial, |candidate| {
        let invariant = &invariant;
        let best_trace_slot = Arc::clone(&best_trace_slot);
        async move {
            if candidate.workers().is_empty() {
                return Ok(core_shrink::TestOutcome::PassedOrIrrelevant);
            }

            let candidate_size = candidate.size();
            let outcome = match run_shrink_candidate(
                scenario,
                seed,
                lock_observation,
                fault_policy,
                &candidate,
            )
            .await
            {
                Ok(out) => out,
                Err(err) if err.is_choice_diverged() || err.is_schedule_diverged() => {
                    return Ok(core_shrink::TestOutcome::PassedOrIrrelevant);
                }
                Err(err) => return Err(err),
            };

            let candidate_trace = outcome.broker.trace.clone();
            let status = invariant(outcome).await?;
            if status.is_held() {
                return Ok(core_shrink::TestOutcome::PassedOrIrrelevant);
            }

            update_best_trace(&best_trace_slot, candidate_size, candidate_trace);
            Ok(core_shrink::TestOutcome::ReproducesFailure)
        }
    })
    .await
    .map_err(|err| match err {
        error::ShrinkError::Eval(sim_err) => sim_err,
        error::ShrinkError::UnexpectedShrinkStep => error::SimError::Core(
            core_error::CoreError::TraceCodec("unexpected shrink step".to_owned()),
        ),
    })?;

    let trace = best_trace
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .map(|(_, recorded_trace)| recorded_trace);

    Ok(ScenarioShrinkOutcome { report, trace })
}

async fn run_shrink_candidate(
    scenario: &super::Scenario,
    seed: ids::Seed,
    lock_observation: proxy_config::LockObservationMode,
    fault_policy: fault::FaultPolicy,
    candidate: &core_shrink::ShrinkCandidate,
) -> Result<sim::SimOutcome, error::SimError> {
    let preemption_overrides: BTreeMap<ids::StepIndex, ids::WorkerId> = candidate
        .preemptions()
        .iter()
        .map(|pt| (pt.step, pt.next_worker))
        .collect();
    let max_preemptions =
        ids::PreemptionBound(u32::try_from(candidate.preemptions().len()).unwrap_or(u32::MAX));
    let choice_prefix: Vec<choice::ChoiceValue> =
        candidate.choices().iter().map(|c| c.value()).collect();
    let input = coverage::EvolutionInput::new(
        seed,
        max_preemptions,
        scenario.yield_budget.unwrap_or(ids::YieldBudget::DEFAULT),
        candidate.faults().to_vec(),
        choice_prefix,
        preemption_overrides,
    );
    let sched_policy = coverage::CoveragePolicy::new(&input, ids::EstimatedSteps::DEFAULT);
    let fault_plan = fault::FaultPlan::new(candidate.faults().to_vec(), fault_policy);
    let oracle = choice::SparseChoices::new(candidate.choices());
    let workers: Vec<ids::WorkerId> = candidate.workers().iter().copied().collect();

    scenario
        .builder_for_workers(seed, lock_observation, Some(&workers))
        .policy(seed, sched_policy)
        .fault_injector(fault_plan)
        .choice_oracle(oracle)
        .run()
        .await
}

fn update_best_trace(
    best_trace: &Arc<Mutex<Option<(usize, trace::Trace)>>>,
    candidate_size: usize,
    candidate_trace: trace::Trace,
) {
    let mut guard = best_trace.lock().unwrap_or_else(PoisonError::into_inner);
    if guard
        .as_ref()
        .is_none_or(|(best_size, _)| candidate_size <= *best_size)
    {
        *guard = Some((candidate_size, candidate_trace));
    }
}
