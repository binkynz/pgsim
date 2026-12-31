//! Coverage-guided fuzzing builder for [`super::Scenario`].

use std::{future::Future, num::NonZeroUsize, path::PathBuf, sync::Arc};

use pgsim_core::{
    fault,
    policy::{coverage, pct},
};

use crate::{check, error, fuzz, sim};

/// Builder configuring coverage-guided fuzzing for a [`super::Scenario`].
pub struct ScenarioFuzz<'a> {
    scenario: &'a super::Scenario<super::Ready>,
    pub(super) config: coverage::CoverageGuidedConfig,
    run: super::RunOptions,
}

impl<'a> ScenarioFuzz<'a> {
    pub(super) fn new_default(scenario: &'a super::Scenario<super::Ready>) -> Self {
        let mut config = coverage::CoverageGuidedConfig::new(scenario.config.seed);
        config.fault.fault_policy = scenario.fault_policy;

        Self {
            scenario,
            config,
            run: super::RunOptions::new(),
        }
    }

    pub(super) const fn from_config(
        scenario: &'a super::Scenario<super::Ready>,
        config: coverage::CoverageGuidedConfig,
    ) -> Self {
        Self {
            scenario,
            config,
            run: super::RunOptions::new(),
        }
    }

    /// Sets the maximum number of fuzzing iterations.
    #[must_use]
    pub const fn max_iterations(mut self, n: NonZeroUsize) -> Self {
        self.config.max_iterations = n;
        self
    }

    /// Sets the fault-mutation mode, eligible fault classes, and per-run limit.
    #[must_use]
    pub const fn faults(mut self, faults: coverage::FuzzFaults) -> Self {
        self.config.fault.faults = faults;
        self
    }

    /// Overrides the isolation gating policy applied when mutating fault plans.
    #[must_use]
    pub const fn fault_policy(mut self, fault_policy: fault::FaultPolicy) -> Self {
        self.config.fault.fault_policy = fault_policy;
        self
    }

    /// Sets the number of initial clean (zero-fault) seed iterations before mutations begin.
    #[must_use]
    pub const fn initial_seeds(mut self, initial_seeds: usize) -> Self {
        self.config.initial_seeds = initial_seeds;
        self
    }

    /// Sets PCT schedule-mutation bounds used during fuzzing.
    #[must_use]
    pub const fn schedule(mut self, schedule: coverage::ScheduleMutationConfig) -> Self {
        self.config.schedule = schedule;
        self
    }

    /// Automatically runs delta-debugging shrinking if fuzzing discovers a failing run.
    #[must_use]
    pub const fn auto_shrink(mut self) -> Self {
        self.run.auto_shrink = super::AutoShrink::Enabled;
        self
    }

    /// Saves the failing `.trace` v1 JSON file atomically to `path` when fuzzing fails.
    ///
    /// If [`Self::auto_shrink`] also captures a strictly smaller reproducing trace, `path` is
    /// atomically overwritten with that minimized trace once shrinking completes.
    #[must_use]
    pub fn save_trace(mut self, path: impl Into<PathBuf>) -> Self {
        self.run.trace_path = Some(path.into());
        self
    }

    /// Configures how [`Self::check`] handles worker errors (defaults to
    /// [`check::WorkerErrors::Fail`]).
    #[must_use]
    pub const fn worker_errors(mut self, handling: check::WorkerErrors) -> Self {
        self.run.worker_errors = handling;
        self
    }

    /// Allows worker errors to reach the [`Self::check`] closure instead of failing immediately.
    #[must_use]
    pub const fn allow_worker_errors(mut self) -> Self {
        self.run.worker_errors = check::WorkerErrors::Allow;
        self
    }

    /// Runs wire-coverage-guided evolutionary search against `invariant`.
    ///
    /// # Errors
    ///
    /// Propagates setup, proxy, scheduler, check-closure, or trace file I/O errors.
    pub async fn check<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<fuzz::FuzzOutcome, error::SimError>
    where
        Inv: Fn(check::CheckContext) -> InvFut + Send + Sync,
        InvFut: Future<Output = check::CheckResult> + Send,
    {
        self.scenario.run_setup_sql_once().await?;

        let upstream = self.scenario.config.proxy.upstream.clone();
        let worker_errors = self.run.worker_errors;
        let invariant = Arc::new(invariant);
        let eval_fallible = move |outcome: sim::SimOutcome| {
            let upstream = upstream.clone();
            let invariant = Arc::clone(&invariant);
            async move { check::evaluate_check(outcome, upstream, worker_errors, &*invariant).await }
        };

        let fault_policy = self.config.fault.fault_policy;
        let estimated_steps = self.config.schedule.estimated_steps;
        let default_yield_budget = self.config.schedule.max_yield_budget;
        let lock_observation = self.scenario.config.proxy.lock_observation;

        let runner = fuzz::CoverageGuidedRunner::new(self.config);
        let mut outcome = runner
            .try_run_async(
                |plan| {
                    let (input, sched_policy, fault_plan, choice_tape) = plan.into_parts();
                    let builder = self
                        .scenario
                        .builder(input.seed, lock_observation)
                        .policy(input.seed, sched_policy)
                        .fault_injector(fault_plan)
                        .choice_oracle(choice_tape);

                    async move { builder.run_with_policy().await.into_fuzz_outcome() }
                },
                |outcome| eval_fallible(outcome.clone()),
            )
            .await?;

        let yield_budget = match &outcome {
            fuzz::FuzzOutcome::FailureFound { input, .. } => input.yield_budget,
            _ => default_yield_budget,
        };
        let shrink_ctx = super::ShrinkContext {
            lock_observation,
            fault_policy,
            pct_options: pct::PctOptions::new()
                .max_preemptions(self.scenario.pct.max_preemptions)
                .yield_budget(yield_budget),
            estimated_steps,
        };

        let (shrunk, saved_path) = super::finalize_failing_run(
            self.scenario,
            shrink_ctx,
            &self.run,
            outcome.failing_trace(),
            &eval_fallible,
        )
        .await?;

        outcome.attach_failure_artifacts(shrunk, saved_path);

        Ok(outcome)
    }
}
