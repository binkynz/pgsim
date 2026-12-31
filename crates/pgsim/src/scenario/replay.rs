//! Deterministic trace-replay builder implementing [`std::future::IntoFuture`] for
//! [`super::Scenario`].

use std::{
    future::{Future, IntoFuture},
    pin::Pin,
};

use pgsim_core::{
    choice, clock,
    policy::{pct, scripted},
    trace,
};
use pgsim_proxy::config as proxy_config;

use crate::{check, error, sim};

/// Controls how [`super::Scenario::replay`] reacts when execution diverges from the recorded trace.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ReplayDivergence {
    /// Fail immediately with a schedule-divergence error.
    #[default]
    Strict,
    /// Fall back to deterministic PCT scheduling seeded from the trace when a scripted step is
    /// unavailable or the script is exhausted.
    Fallback,
}

/// Configurable trace-replay builder returned by [`super::Scenario::replay`].
pub struct ScenarioReplay<'a> {
    scenario: &'a super::Scenario<super::Ready>,
    recorded: &'a trace::Trace,
    divergence: ReplayDivergence,
    worker_errors: check::WorkerErrors,
}

impl<'a> ScenarioReplay<'a> {
    pub(super) const fn new(
        scenario: &'a super::Scenario<super::Ready>,
        recorded: &'a trace::Trace,
    ) -> Self {
        Self {
            scenario,
            recorded,
            divergence: ReplayDivergence::Strict,
            worker_errors: check::WorkerErrors::Fail,
        }
    }

    /// Selects strict fail-fast replay or deterministic PCT fallback on schedule divergence.
    #[must_use]
    pub const fn divergence(mut self, divergence: ReplayDivergence) -> Self {
        self.divergence = divergence;
        self
    }

    /// Configures how worker errors are handled (defaults to [`check::WorkerErrors::Fail`]).
    #[must_use]
    pub const fn worker_errors(mut self, handling: check::WorkerErrors) -> Self {
        self.worker_errors = handling;
        self
    }

    /// Allows worker errors to be inspected in [`sim::SimOutcome::worker_results`] instead of
    /// returning [`error::SimError::WorkerFailed`].
    #[must_use]
    pub const fn allow_worker_errors(mut self) -> Self {
        self.worker_errors = check::WorkerErrors::Allow;
        self
    }

    async fn execute(self) -> Result<sim::SimOutcome, error::SimError> {
        let selected_workers =
            super::SelectedReplayWorkers::parse(self.recorded.workers(), &self.scenario.workers)?;
        self.scenario.run_setup_sql_once().await?;

        execute_without_setup(
            self.scenario,
            self.recorded,
            selected_workers,
            self.divergence,
            self.worker_errors,
        )
        .await
    }
}

/// Replays `recorded` against `scenario` without running `setup_sql`.
///
/// Shared by [`ScenarioReplay`] and [`super::ScenarioReplaySuite`] so lock observation
/// (`WaitAndRelationLocks` for `BoundedExhaustive | Scripted`), choice oracle, and fault-plan
/// reconstruction remain identical.
pub(super) async fn execute_without_setup(
    scenario: &super::Scenario<super::Ready>,
    recorded: &trace::Trace,
    selected_workers: super::SelectedReplayWorkers,
    divergence: ReplayDivergence,
    worker_errors: check::WorkerErrors,
) -> Result<sim::SimOutcome, error::SimError> {
    let steps = recorded.to_scripted_steps();
    let decisions = recorded.to_choice_decisions();
    let fault_plan = recorded.to_fault_plan(scenario.fault_policy);
    let external_faults = recorded.to_external_fault_plan()?;
    let seed = recorded.seed();
    let lock_obs = if recorded.requires_relation_lock_observation() {
        proxy_config::LockObservationMode::WaitAndRelationLocks
    } else {
        scenario.config.proxy.lock_observation
    };

    let clock_policy = recorded
        .clock()
        .map_or(scenario.config.proxy.clock, clock::ClockPolicy::Virtual);

    let base = scenario
        .builder_for_selected_workers_with_clock(
            seed,
            lock_obs,
            selected_workers,
            scenario.pct,
            clock_policy,
        )
        .fault_injector(fault_plan)
        .external_faults(external_faults);

    let outcome = match divergence {
        ReplayDivergence::Strict => {
            base.policy(seed, scripted::Scripted::new(steps))
                .choice_oracle(choice::ScriptedChoices::new(decisions))
                .run()
                .await?
        }
        ReplayDivergence::Fallback => {
            let fallback = pct::Pct::new(scenario.pct.to_pct_config(seed));
            base.policy(seed, scripted::Scripted::with_fallback(steps, fallback))
                .choice_oracle(choice::FallbackChoices::new(decisions, seed))
                .run()
                .await?
        }
    };

    super::Scenario::check_workers(outcome, worker_errors)
}

impl<'a> IntoFuture for ScenarioReplay<'a> {
    type Output = Result<sim::SimOutcome, error::SimError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.execute())
    }
}

#[cfg(test)]
mod tests {
    use pgsim_core::{error as core_error, ids, policy};

    use super::*;

    #[test]
    fn selected_replay_workers_preserves_registered_order_and_rejects_missing_ids() {
        let scenario =
            super::super::Scenario::connect("postgres://postgres@127.0.0.1:5432/postgres")
                .unwrap()
                .worker_at(3u32, |_| async { Ok(()) })
                .unwrap()
                .worker_at(1u32, |_| async { Ok(()) })
                .unwrap()
                .worker_at(2u32, |_| async { Ok(()) })
                .unwrap();

        let selected = super::super::SelectedReplayWorkers::parse(
            &[ids::WorkerId(2), ids::WorkerId(3), ids::WorkerId(2)],
            &scenario.workers,
        )
        .unwrap();
        assert_eq!(selected.ids(), vec![ids::WorkerId(3), ids::WorkerId(2)]);

        let err = super::super::SelectedReplayWorkers::parse(
            &[ids::WorkerId(1), ids::WorkerId(9), ids::WorkerId(8)],
            &scenario.workers,
        )
        .err()
        .expect("missing worker id should fail");
        assert!(matches!(
            err,
            error::SimError::Core(core_error::CoreError::UnknownWorker(ids::WorkerId(9)))
        ));
    }

    #[tokio::test]
    async fn scenario_replay_execute_validates_missing_workers_before_launch() {
        let scenario =
            super::super::Scenario::connect("postgres://postgres@127.0.0.1:5432/postgres")
                .unwrap()
                .worker_at(1u32, |_| async { Ok(()) })
                .unwrap();
        let recorded = trace::Trace::new(
            ids::Seed(5),
            policy::ExplorationMode::Scripted,
            vec![ids::WorkerId(1), ids::WorkerId(2)],
            Vec::new(),
            Vec::new(),
        )
        .unwrap();

        let err = scenario.replay(&recorded).await.unwrap_err();
        assert!(matches!(
            err,
            error::SimError::Core(core_error::CoreError::UnknownWorker(ids::WorkerId(2)))
        ));
    }
}
