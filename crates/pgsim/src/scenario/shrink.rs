//! Delta-debugging shrink builder and execution helpers for [`super::Scenario`].

use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex, PoisonError},
};

use pgsim_core::{
    choice, error as core_error, fault, ids, policy::coverage, shrink as core_shrink, trace,
};

use crate::{check, error, shrink, sim, sweep};

/// Configurable 4-stage delta-debugging shrink builder returned by [`super::Scenario::shrink`].
pub struct ScenarioShrink<'a> {
    scenario: &'a super::Scenario<super::Ready>,
    recorded: &'a trace::Trace,
    worker_errors: check::WorkerErrors,
}

impl<'a> ScenarioShrink<'a> {
    pub(super) const fn new(
        scenario: &'a super::Scenario<super::Ready>,
        recorded: &'a trace::Trace,
    ) -> Self {
        Self {
            scenario,
            recorded,
            worker_errors: check::WorkerErrors::Fail,
        }
    }

    /// Configures how worker errors are handled (defaults to [`check::WorkerErrors::Fail`]).
    #[must_use]
    pub const fn worker_errors(mut self, handling: check::WorkerErrors) -> Self {
        self.worker_errors = handling;
        self
    }

    /// Allows worker errors to reach the [`Self::check`] closure instead of treating them as
    /// reproducing failures.
    #[must_use]
    pub const fn allow_worker_errors(mut self) -> Self {
        self.worker_errors = check::WorkerErrors::Allow;
        self
    }

    /// Minimizes the recorded trace against `invariant` using 4-stage delta debugging.
    ///
    /// # Errors
    ///
    /// Propagates setup, proxy, scheduler, check-closure, or shrinking errors.
    pub async fn check<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<shrink::ShrinkOutcome, error::SimError>
    where
        Inv: Fn(check::CheckContext) -> InvFut + Send + Sync,
        InvFut: Future<Output = check::CheckResult> + Send,
    {
        self.scenario.run_setup_sql_once().await?;

        let upstream = self.scenario.config.proxy.upstream.clone();
        let worker_errors = self.worker_errors;
        let invariant = Arc::new(invariant);
        let eval_fallible = move |outcome: sim::SimOutcome| {
            let upstream = upstream.clone();
            let invariant = Arc::clone(&invariant);
            async move { check::evaluate_check(outcome, upstream, worker_errors, &*invariant).await }
        };

        let shrink_ctx = super::ShrinkContext {
            lock_observation: self.scenario.config.proxy.lock_observation,
            fault_policy: self.scenario.fault_policy,
            pct_options: self.scenario.pct,
            estimated_steps: ids::EstimatedSteps::DEFAULT,
        };

        shrink_with_lock_observation(self.scenario, self.recorded, shrink_ctx, eval_fallible).await
    }
}

/// Minimizes a failing trace using explicit [`super::ShrinkContext`] overrides and a fallible
/// invariant closure so errors returned by `invariant` abort shrinking directly.
pub(super) async fn shrink_with_lock_observation<Inv, InvFut>(
    scenario: &super::Scenario<super::Ready>,
    recorded: &trace::Trace,
    shrink_ctx: super::ShrinkContext,
    invariant: Inv,
) -> Result<shrink::ShrinkOutcome, error::SimError>
where
    Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
    InvFut: Future<Output = Result<sweep::InvariantStatus, error::SimError>> + Send,
{
    let initial = core_shrink::ShrinkCandidate::from_trace(recorded);
    let seed = recorded.seed();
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
            let outcome = match run_shrink_candidate(scenario, seed, shrink_ctx, &candidate).await {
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

    Ok(shrink::ShrinkOutcome::new(report, trace))
}

fn build_shrink_policy_and_plan(
    seed: ids::Seed,
    shrink_ctx: super::ShrinkContext,
    candidate: &core_shrink::ShrinkCandidate,
) -> (coverage::CoveragePolicy, fault::FaultPlan) {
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
        shrink_ctx.pct_options.yield_budget,
        candidate.faults().to_vec(),
        choice_prefix,
        preemption_overrides,
    );
    let sched_policy = coverage::CoveragePolicy::new(&input, shrink_ctx.estimated_steps);
    let fault_plan = fault::FaultPlan::new(candidate.faults().to_vec(), shrink_ctx.fault_policy);

    (sched_policy, fault_plan)
}

async fn run_shrink_candidate(
    scenario: &super::Scenario<super::Ready>,
    seed: ids::Seed,
    shrink_ctx: super::ShrinkContext,
    candidate: &core_shrink::ShrinkCandidate,
) -> Result<sim::SimOutcome, error::SimError> {
    let (sched_policy, fault_plan) = build_shrink_policy_and_plan(seed, shrink_ctx, candidate);
    let oracle = choice::SparseChoices::new(candidate.choices());
    let workers: Vec<ids::WorkerId> = candidate.workers().iter().copied().collect();

    scenario
        .builder_for_workers(
            seed,
            shrink_ctx.lock_observation,
            Some(&workers),
            shrink_ctx.pct_options,
        )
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use pgsim_core::policy::pct;
    use pgsim_proxy::config as proxy_config;

    use super::*;

    #[test]
    fn build_shrink_policy_and_plan_preserves_override_context() {
        let custom_yield = ids::YieldBudget::new(7).unwrap();
        let custom_steps = ids::EstimatedSteps::new(250).unwrap();
        let ctx = super::super::ShrinkContext {
            lock_observation: proxy_config::LockObservationMode::WaitAndRelationLocks,
            fault_policy: fault::FaultPolicy::permissive(),
            pct_options: pct::PctOptions::new().yield_budget(custom_yield),
            estimated_steps: custom_steps,
        };
        let candidate = core_shrink::ShrinkCandidate::new(
            BTreeSet::from([ids::WorkerId(1)]),
            vec![fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::SerializationFailure,
            }],
            Vec::new(),
        );

        let (sched_policy, fault_plan) =
            build_shrink_policy_and_plan(ids::Seed(9), ctx, &candidate);

        assert_eq!(fault_plan.policy(), fault::FaultPolicy::permissive());
        assert_eq!(sched_policy.pct().config().yield_budget, custom_yield);
        assert_eq!(sched_policy.pct().config().estimated_steps, custom_steps);
    }
}
