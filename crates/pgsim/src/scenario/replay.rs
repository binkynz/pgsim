//! Deterministic trace-replay builder implementing [`std::future::IntoFuture`] for
//! [`super::Scenario`].

use std::{
    collections::BTreeSet,
    future::{Future, IntoFuture},
    pin::Pin,
};

use pgsim_core::{
    choice, error as core_error, ids,
    policy::{self, pct, scripted},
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
        validate_replay_workers(self.recorded.workers(), &self.scenario.workers)?;
        self.scenario.run_setup_sql_once().await?;

        let steps = self.recorded.to_scripted_steps();
        let decisions = self.recorded.to_choice_decisions();
        let fault_plan = self.recorded.to_fault_plan(self.scenario.fault_policy);
        let workers = self.recorded.workers().to_vec();
        let seed = self.recorded.seed();
        let lock_obs = if matches!(
            self.recorded.mode(),
            policy::ExplorationMode::BoundedExhaustive | policy::ExplorationMode::Scripted
        ) {
            proxy_config::LockObservationMode::WaitAndRelationLocks
        } else {
            self.scenario.config.proxy.lock_observation
        };

        let base = self
            .scenario
            .builder_for_workers(seed, lock_obs, Some(&workers), self.scenario.pct)
            .fault_injector(fault_plan);

        let outcome = match self.divergence {
            ReplayDivergence::Strict => {
                base.policy(seed, scripted::Scripted::new(steps))
                    .choice_oracle(choice::ScriptedChoices::new(decisions))
                    .run()
                    .await?
            }
            ReplayDivergence::Fallback => {
                let fallback = pct::Pct::new(self.scenario.pct.to_pct_config(seed));
                base.policy(seed, scripted::Scripted::with_fallback(steps, fallback))
                    .choice_oracle(choice::FallbackChoices::new(decisions, seed))
                    .run()
                    .await?
            }
        };

        super::Scenario::check_workers(outcome, self.worker_errors)
    }
}

fn validate_replay_workers(
    recorded: &[ids::WorkerId],
    registered: &[(ids::WorkerId, super::SharedWorkerFactory)],
) -> Result<(), error::SimError> {
    let available: BTreeSet<ids::WorkerId> = registered.iter().map(|(id, _)| *id).collect();

    if let Some(&missing) = recorded.iter().find(|id| !available.contains(id)) {
        return Err(error::SimError::Core(core_error::CoreError::UnknownWorker(
            missing,
        )));
    }

    Ok(())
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
    use pgsim_core::policy;

    use super::*;

    #[test]
    fn validate_replay_workers_rejects_missing_worker_ids() {
        let scenario =
            super::super::Scenario::connect("postgres://postgres@127.0.0.1:5432/postgres")
                .unwrap()
                .worker_at(1u32, |_| async { Ok(()) })
                .unwrap();

        assert!(validate_replay_workers(&[ids::WorkerId(1)], &scenario.workers).is_ok());

        let err = validate_replay_workers(&[ids::WorkerId(1), ids::WorkerId(9)], &scenario.workers)
            .unwrap_err();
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
