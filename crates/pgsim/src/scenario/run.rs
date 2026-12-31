//! Single-run builder implementing [`std::future::IntoFuture`] for [`super::Scenario`].

use std::{
    future::{Future, IntoFuture},
    pin::Pin,
};

use pgsim_core::{fault, policy::pct};

use crate::{check, error, sim};

/// Configurable single-run builder returned by [`super::Scenario::run`].
pub struct ScenarioRun<'a> {
    scenario: &'a super::Scenario<super::Ready>,
    rules: Vec<fault::FaultRule>,
    pct: pct::PctOptions,
    worker_errors: check::WorkerErrors,
}

impl<'a> ScenarioRun<'a> {
    pub(super) const fn new(scenario: &'a super::Scenario<super::Ready>) -> Self {
        Self {
            scenario,
            rules: Vec::new(),
            pct: scenario.pct,
            worker_errors: check::WorkerErrors::Fail,
        }
    }

    /// Injects declarative [`fault::FaultRule`]s during the run under the scenario's fault policy.
    #[must_use]
    pub fn faults(mut self, rules: impl IntoIterator<Item = fault::FaultRule>) -> Self {
        self.rules = rules.into_iter().collect();
        self
    }

    /// Overrides the PCT preemption bound and yield budget for this run.
    #[must_use]
    pub const fn pct(mut self, options: pct::PctOptions) -> Self {
        self.pct = options;
        self
    }

    /// Configures how worker errors are handled (defaults to [`check::WorkerErrors::Fail`]).
    #[must_use]
    pub const fn worker_errors(mut self, handling: check::WorkerErrors) -> Self {
        self.worker_errors = handling;
        self
    }

    /// Allows worker errors to be returned inside [`sim::SimOutcome::worker_results`] instead of
    /// failing with [`error::SimError::WorkerFailed`].
    #[must_use]
    pub const fn allow_worker_errors(mut self) -> Self {
        self.worker_errors = check::WorkerErrors::Allow;
        self
    }

    async fn execute(self) -> Result<sim::SimOutcome, error::SimError> {
        self.scenario.run_setup_sql_once().await?;

        let injector = fault::RuleFaultInjector::new(self.rules, self.scenario.fault_policy);
        let outcome = self
            .scenario
            .builder_with_pct(
                self.scenario.config.seed,
                self.scenario.config.proxy.lock_observation,
                self.pct,
            )
            .fault_injector(injector)
            .run()
            .await?;

        super::Scenario::check_workers(outcome, self.worker_errors)
    }
}

impl<'a> IntoFuture for ScenarioRun<'a> {
    type Output = Result<sim::SimOutcome, error::SimError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.execute())
    }
}
