//! Delta-debugging shrink builder and execution helpers for [`super::Scenario`].

use std::{
    future::Future,
    sync::{Mutex, PoisonError},
};

use pgsim_core::{
    choice, clock, effect, error as core_error, fault, ids, policy, shrink as core_shrink, trace,
};
use pgsim_proxy::config as proxy_config;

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
        super::SelectedReplayWorkers::parse(self.recorded.workers(), &self.scenario.workers)?;
        self.scenario.run_setup_sql_once().await?;

        let evaluator = self.scenario.check_evaluator(self.worker_errors, invariant);

        let shrink_ctx = super::ShrinkContext {
            lock_observation: self.scenario.config.proxy.lock_observation,
            fault_policy: self.scenario.fault_policy,
            pct_options: self.scenario.pct,
            estimated_steps: ids::EstimatedSteps::DEFAULT,
            clock: self.scenario.config.proxy.clock,
        };

        shrink_with_lock_observation(self.scenario, self.recorded, shrink_ctx, |outcome| {
            evaluator.eval_owned(outcome)
        })
        .await
    }
}

/// Minimizes a failing trace using explicit [`super::ShrinkContext`] overrides and a fallible
/// invariant closure so errors returned by `invariant` abort shrinking directly.
pub(super) async fn shrink_with_lock_observation<Inv, InvFut>(
    scenario: &super::Scenario<super::Ready>,
    recorded: &trace::Trace,
    mut shrink_ctx: super::ShrinkContext,
    invariant: Inv,
) -> Result<shrink::ShrinkOutcome, error::SimError>
where
    Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
    InvFut: Future<Output = Result<sweep::InvariantStatus, error::SimError>> + Send,
{
    let initial = core_shrink::ShrinkCandidate::from_trace(recorded);
    let seed = recorded.seed();
    let schedule_mode = core_shrink::ShrinkScheduleMode::from_trace(recorded);

    if recorded.requires_relation_lock_observation() {
        shrink_ctx.lock_observation = proxy_config::LockObservationMode::WaitAndRelationLocks;
    }

    if let Some(cfg) = recorded.clock() {
        shrink_ctx.clock = clock::ClockPolicy::Virtual(cfg);
    }

    let external_faults = recorded.to_external_fault_plan()?;

    shrink_with_evaluator(initial, |candidate| {
        let invariant = &invariant;
        let external_faults = &external_faults;
        async move {
            if candidate.workers().is_empty() {
                return Ok((core_shrink::TestOutcome::PassedOrIrrelevant, None));
            }

            let outcome = match run_shrink_candidate(
                scenario,
                seed,
                shrink_ctx,
                schedule_mode,
                external_faults,
                &candidate,
            )
            .await
            {
                Ok(out) => out,
                Err(err) if err.is_choice_diverged() || err.is_schedule_diverged() => {
                    return Ok((core_shrink::TestOutcome::PassedOrIrrelevant, None));
                }
                Err(err) => return Err(err),
            };

            let candidate_trace = outcome.broker.trace.clone();
            let status = invariant(outcome).await?;

            if status.is_held() {
                return Ok((core_shrink::TestOutcome::PassedOrIrrelevant, None));
            }

            Ok((
                core_shrink::TestOutcome::ReproducesFailure,
                Some(candidate_trace),
            ))
        }
    })
    .await
}

async fn shrink_with_evaluator<EvalFn, EvalFut>(
    initial: core_shrink::ShrinkCandidate,
    mut eval: EvalFn,
) -> Result<shrink::ShrinkOutcome, error::SimError>
where
    EvalFn: FnMut(core_shrink::ShrinkCandidate) -> EvalFut,
    EvalFut:
        Future<Output = Result<(core_shrink::TestOutcome, Option<trace::Trace>), error::SimError>>,
{
    let initial_size = initial.size();
    let (initial_verdict, initial_trace) = eval(initial.clone()).await?;

    if matches!(
        initial_verdict,
        core_shrink::TestOutcome::PassedOrIrrelevant
    ) {
        let report = core_shrink::ShrinkReport::not_reproduced(initial, 1);

        return Ok(shrink::ShrinkOutcome::not_reproduced(report));
    }

    let best_trace: Mutex<Option<(usize, trace::Trace)>> = Mutex::new(None);

    if let Some(recorded_trace) = initial_trace {
        update_best_trace(&best_trace, initial_size, recorded_trace);
    }

    let mut report = shrink::run(initial, |candidate| {
        let candidate_size = candidate.size();
        let eval_fut = eval(candidate);
        let best_trace = &best_trace;

        async move {
            let (verdict, candidate_trace) = eval_fut.await?;

            if matches!(verdict, core_shrink::TestOutcome::ReproducesFailure)
                && let Some(recorded_trace) = candidate_trace
            {
                update_best_trace(best_trace, candidate_size, recorded_trace);
            }

            Ok(verdict)
        }
    })
    .await
    .map_err(|err| match err {
        error::ShrinkError::Eval(sim_err) => sim_err,
        error::ShrinkError::UnexpectedShrinkStep => {
            error::SimError::Core(core_error::CoreError::UnexpectedShrinkStep)
        }
    })?;

    report.evaluations = report.evaluations.saturating_add(1);

    let trace = best_trace
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .map(|(_, recorded_trace)| recorded_trace);

    Ok(shrink::ShrinkOutcome::reproduced_outcome(report, trace))
}

fn build_shrink_policy_and_plan(
    seed: ids::Seed,
    shrink_ctx: super::ShrinkContext,
    schedule_mode: core_shrink::ShrinkScheduleMode,
    candidate: &core_shrink::ShrinkCandidate,
) -> (
    core_shrink::ShrinkSchedulePolicy,
    policy::ExplorationMode,
    fault::FaultPlan,
) {
    let (sched_policy, recorded_mode) = schedule_mode.build_policy(
        seed,
        shrink_ctx.pct_options.yield_budget,
        shrink_ctx.estimated_steps,
        candidate,
    );
    let fault_plan = fault::FaultPlan::new(candidate.faults().to_vec(), shrink_ctx.fault_policy);

    (sched_policy, recorded_mode, fault_plan)
}

async fn run_shrink_candidate(
    scenario: &super::Scenario<super::Ready>,
    seed: ids::Seed,
    shrink_ctx: super::ShrinkContext,
    schedule_mode: core_shrink::ShrinkScheduleMode,
    external_faults: &effect::ExternalFaultPlan,
    candidate: &core_shrink::ShrinkCandidate,
) -> Result<sim::SimOutcome, error::SimError> {
    let (sched_policy, recorded_mode, fault_plan) =
        build_shrink_policy_and_plan(seed, shrink_ctx, schedule_mode, candidate);
    let oracle = choice::SparseChoices::new(candidate.choices());
    let workers: Vec<ids::WorkerId> = candidate.workers().iter().copied().collect();
    let selected_workers = super::SelectedReplayWorkers::parse(&workers, &scenario.workers)?;

    scenario
        .builder_for_selected_workers_with_clock(
            seed,
            shrink_ctx.lock_observation,
            selected_workers,
            shrink_ctx.pct_options,
            shrink_ctx.clock,
        )
        .policy(seed, sched_policy)
        .trace_mode(recorded_mode)
        .fault_injector(fault_plan)
        .external_faults(external_faults.clone())
        .choice_oracle(oracle)
        .run()
        .await
}

fn update_best_trace(
    best_trace: &Mutex<Option<(usize, trace::Trace)>>,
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
    use std::{
        collections::BTreeSet,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use pgsim_core::policy::pct;

    use super::*;

    #[test]
    fn build_shrink_policy_and_plan_preserves_override_context_and_mode() {
        let custom_yield = ids::YieldBudget::new(7).unwrap();
        let custom_steps = ids::EstimatedSteps::new(250).unwrap();
        let ctx = super::super::ShrinkContext {
            lock_observation: proxy_config::LockObservationMode::WaitAndRelationLocks,
            fault_policy: fault::FaultPolicy::permissive(),
            pct_options: pct::PctOptions::new().yield_budget(custom_yield),
            estimated_steps: custom_steps,
            clock: clock::ClockPolicy::WallClock,
        };
        let candidate = core_shrink::ShrinkCandidate::new(
            BTreeSet::from([ids::WorkerId(1)]),
            vec![fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::SerializationFailure,
            }],
            Vec::new(),
        )
        .unwrap();

        let (sched_policy, recorded_mode, fault_plan) = build_shrink_policy_and_plan(
            ids::Seed(9),
            ctx,
            core_shrink::ShrinkScheduleMode::CoveragePct,
            &candidate,
        );

        assert_eq!(fault_plan.policy(), fault::FaultPolicy::permissive());
        assert_eq!(recorded_mode, policy::ExplorationMode::Pct);
        match sched_policy {
            core_shrink::ShrinkSchedulePolicy::Coverage { inner, .. } => {
                assert_eq!(inner.pct().config().yield_budget, custom_yield);
                assert_eq!(inner.pct().config().estimated_steps, custom_steps);
            }
            other => panic!("expected Coverage policy, got {other:?}"),
        }

        let (sticky_policy, sticky_mode, _) = build_shrink_policy_and_plan(
            ids::Seed(0),
            ctx,
            core_shrink::ShrinkScheduleMode::StickyFromFirstWorker(Some(ids::WorkerId(1))),
            &candidate,
        );

        assert_eq!(sticky_mode, policy::ExplorationMode::Scripted);
        assert!(matches!(
            sticky_policy,
            core_shrink::ShrinkSchedulePolicy::Sticky { .. }
        ));
    }

    #[tokio::test]
    async fn shrink_with_evaluator_stops_after_one_eval_when_initial_does_not_reproduce() {
        let initial = core_shrink::ShrinkCandidate::new(
            BTreeSet::from([ids::WorkerId(1), ids::WorkerId(2)]),
            vec![
                fault::ScheduledFault {
                    worker: ids::WorkerId(1),
                    site_index: ids::SiteIndex(0),
                    kind: fault::FaultKind::Disconnect,
                },
                fault::ScheduledFault {
                    worker: ids::WorkerId(2),
                    site_index: ids::SiteIndex(0),
                    kind: fault::FaultKind::SerializationFailure,
                },
            ],
            vec![core_shrink::PreemptionPoint {
                step: ids::StepIndex(0),
                next_worker: ids::WorkerId(2),
            }],
        )
        .unwrap();
        let calls = AtomicUsize::new(0);

        let outcome = shrink_with_evaluator(initial.clone(), |_| {
            calls.fetch_add(1, Ordering::Relaxed);
            async { Ok((core_shrink::TestOutcome::PassedOrIrrelevant, None)) }
        })
        .await
        .unwrap();

        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            outcome.reproduction(),
            shrink::ReproductionStatus::NotReproduced
        );
        assert!(!outcome.reproduced());
        assert_eq!(outcome.evaluations(), 1);
        assert_eq!(outcome.initial_size(), initial.size());
        assert_eq!(outcome.final_size(), initial.size());
        assert_eq!(outcome.minimal(), &initial);
        assert!(outcome.trace().is_none());
    }

    #[tokio::test]
    async fn shrink_with_evaluator_records_reproduced_status_and_initial_eval_count() {
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let initial = core_shrink::ShrinkCandidate::new(
            BTreeSet::from([w1, w2]),
            vec![fault::ScheduledFault {
                worker: w2,
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::Disconnect,
            }],
            Vec::new(),
        )
        .unwrap();
        let calls = AtomicUsize::new(0);
        let sample_trace = trace::Trace::new(
            ids::Seed(3),
            policy::ExplorationMode::Pct,
            vec![w1, w2],
            Vec::new(),
            Vec::new(),
        )
        .unwrap();

        let outcome = shrink_with_evaluator(initial, |candidate| {
            calls.fetch_add(1, Ordering::Relaxed);
            let t = sample_trace.clone();
            async move {
                if candidate.workers().contains(&w1) {
                    Ok((core_shrink::TestOutcome::ReproducesFailure, Some(t)))
                } else {
                    Ok((core_shrink::TestOutcome::PassedOrIrrelevant, None))
                }
            }
        })
        .await
        .unwrap();

        assert!(outcome.reproduced());
        assert_eq!(
            outcome.reproduction(),
            shrink::ReproductionStatus::Reproduced
        );
        assert_eq!(outcome.evaluations(), calls.load(Ordering::Relaxed));
        assert_eq!(outcome.minimal().workers(), &BTreeSet::from([w1]));
        assert!(outcome.minimal().faults().is_empty());
        assert_eq!(outcome.trace(), Some(&sample_trace));
    }

    #[tokio::test]
    async fn scenario_shrink_rejects_unknown_workers_before_setup_sql() {
        let scenario = super::super::Scenario::connect("postgres://postgres@127.0.0.1:1/postgres")
            .unwrap()
            .setup_sql("CREATE TABLE should_not_run (id int);")
            .worker_at(1u32, |_| async { Ok(()) })
            .unwrap();
        let recorded = trace::Trace::new(
            ids::Seed(7),
            policy::ExplorationMode::Scripted,
            vec![ids::WorkerId(1), ids::WorkerId(2)],
            Vec::new(),
            Vec::new(),
        )
        .unwrap();

        let err = scenario
            .shrink(&recorded)
            .check(|_| async { Ok(()) })
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            error::SimError::Core(core_error::CoreError::UnknownWorker(ids::WorkerId(2)))
        ));
    }
}
