//! Coverage-guided fuzzing builder and outcome types for [`super::Scenario`].

use std::{future::Future, path::PathBuf, sync::Arc};

use pgsim_core::{fault, ids, policy::coverage, trace};

use super::{AutoShrink, PositiveBound, RunOptions, Scenario, ScenarioShrinkOutcome};
use crate::{check, error, fuzz, sim, sweep};

/// Outcome returned by [`ScenarioFuzz::run`] and [`ScenarioFuzz::check`], pairing the fuzzing
/// verdict with an optional delta-debugged outcome when auto-shrinking is enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScenarioFuzzOutcome {
    /// Result of the coverage-guided fuzzing run.
    pub fuzz: fuzz::CoverageGuidedOutcome,
    /// Minimized candidate report and trace when `auto_shrink()` ran after a failure.
    pub shrunk: Option<ScenarioShrinkOutcome>,
}

impl ScenarioFuzzOutcome {
    /// Returns `true` when all executed fuzz iterations passed.
    #[must_use]
    pub const fn is_passed(&self) -> bool {
        self.fuzz.is_passed()
    }

    /// Returns `true` when fuzzing stopped on an invariant violation.
    #[must_use]
    pub const fn is_failed(&self) -> bool {
        self.fuzz.is_failed()
    }

    /// Returns the invariant violation message when fuzzing failed.
    #[must_use]
    pub fn failure_reason(&self) -> Option<&str> {
        self.fuzz.failure_reason()
    }

    /// Returns the minimized trace when `auto_shrink()` produced one, or the initial failing
    /// trace otherwise.
    #[must_use]
    pub fn failing_trace(&self) -> Option<&trace::Trace> {
        self.shrunk
            .as_ref()
            .and_then(ScenarioShrinkOutcome::trace)
            .or_else(|| self.fuzz.failing_trace())
    }
}

/// Builder configuring coverage-guided fuzzing for a [`Scenario`].
pub struct ScenarioFuzz<'a> {
    scenario: &'a Scenario,
    pub(super) config: coverage::CoverageGuidedConfig,
    pub(super) max_iterations: PositiveBound,
    run: RunOptions,
}

impl<'a> ScenarioFuzz<'a> {
    pub(super) fn new(scenario: &'a Scenario) -> Self {
        let config = coverage::CoverageGuidedConfig::new(scenario.config.seed);

        Self {
            scenario,
            max_iterations: PositiveBound::Valid(config.max_iterations),
            config,
            run: RunOptions::default(),
        }
    }

    /// Replaces the full [`coverage::CoverageGuidedConfig`], resetting `max_iterations` to the
    /// value carried by `config`.
    #[must_use]
    pub fn config(mut self, config: coverage::CoverageGuidedConfig) -> Self {
        self.max_iterations = PositiveBound::Valid(config.max_iterations);
        self.config = config;
        self
    }

    /// Sets the maximum number of fuzzing iterations.
    ///
    /// Passing `0` records an invalid bound and returns [`error::SimError::InvalidConfig`] when
    /// [`Self::check`] or [`Self::run`] is invoked.
    #[must_use]
    pub const fn max_iterations(mut self, n: usize) -> Self {
        self.max_iterations = PositiveBound::from_usize("max_iterations", n);
        self
    }

    /// Replaces the set of eligible fault classes used during mutation.
    #[must_use]
    pub fn faults(mut self, fault_kinds: impl IntoIterator<Item = fault::FaultKind>) -> Self {
        self.config.fault = self.config.fault.with_fault_kinds(fault_kinds);
        self
    }

    /// Sets the isolation gating policy applied when mutating fault plans.
    #[must_use]
    pub const fn fault_policy(mut self, fault_policy: fault::FaultPolicy) -> Self {
        self.config.fault.fault_policy = fault_policy;
        self
    }

    /// Sets the maximum number of scheduled faults allowed in one mutated run.
    #[must_use]
    pub const fn max_faults(mut self, max_faults: usize) -> Self {
        self.config.fault.max_faults_per_run = max_faults;
        self
    }

    /// Sets the number of initial clean (zero-fault) seed iterations before mutations begin.
    #[must_use]
    pub const fn initial_seeds(mut self, initial_seeds: usize) -> Self {
        self.config.initial_seeds = initial_seeds;
        self
    }

    /// Sets the upper bound on mutated PCT priority-change point counts.
    #[must_use]
    pub const fn max_preemptions(mut self, n: u32) -> Self {
        self.config.schedule.max_preemption_bound = ids::PreemptionBound(n);
        self
    }

    /// Sets the upper bound on mutated PCT spin-poller yield budgets.
    #[must_use]
    pub const fn yield_budget(mut self, budget: ids::YieldBudget) -> Self {
        self.config.schedule.max_yield_budget = budget;
        self
    }

    /// Automatically runs delta-debugging shrinking if fuzzing discovers a failing run.
    #[must_use]
    pub const fn auto_shrink(mut self) -> Self {
        self.run.auto_shrink = AutoShrink::Enabled;
        self
    }

    /// Saves the failing `.trace` v1 JSON file atomically to `path` when fuzzing stops on a
    /// failure.
    ///
    /// The initial failing trace is written immediately after fuzzing fails. If
    /// [`Self::auto_shrink`] is also enabled and captures a minimized reproducing trace, `path`
    /// is atomically overwritten with that minimized trace once shrinking completes.
    #[must_use]
    pub fn save_trace(mut self, path: impl Into<PathBuf>) -> Self {
        self.run.trace_path = Some(path.into());
        self
    }

    /// Configures how [`Self::check`] and [`Self::run`] handle worker errors.
    ///
    /// [`Self::check`] defaults to [`check::WorkerErrorHandling::Fail`], while [`Self::run`]
    /// defaults to [`check::WorkerErrorHandling::Ignore`] so callers can inspect
    /// [`sim::SimOutcome::failed_workers`] unless overridden here.
    #[must_use]
    pub const fn worker_errors(mut self, handling: check::WorkerErrorHandling) -> Self {
        self.run.worker_errors = Some(handling);
        self
    }

    /// Allows worker errors to reach the [`Self::check`] or [`Self::run`] closure instead of
    /// failing immediately.
    #[must_use]
    pub const fn allow_worker_errors(mut self) -> Self {
        self.run.worker_errors = Some(check::WorkerErrorHandling::Ignore);
        self
    }

    /// Runs wire-coverage-guided evolutionary search against a high-level [`check::CheckContext`]
    /// invariant returning any [`check::IntoInvariant`].
    ///
    /// By default, worker errors fail the run immediately without invoking `invariant`; call
    /// [`Self::allow_worker_errors`] to inspect worker errors inside the closure.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::InvalidConfig`] if `max_iterations` was set to `0`, or
    /// propagates proxy, scheduler, check-closure, or trace file I/O errors.
    pub async fn check<Inv, InvFut, Ret>(
        self,
        invariant: Inv,
    ) -> Result<ScenarioFuzzOutcome, error::SimError>
    where
        Inv: Fn(check::CheckContext) -> InvFut + Send + Sync,
        InvFut: Future<Output = Ret> + Send,
        Ret: check::IntoInvariant,
    {
        let upstream = self.scenario.config.proxy.upstream.clone();
        let worker_errors = self
            .run
            .worker_errors
            .unwrap_or(check::WorkerErrorHandling::Fail);
        let invariant = Arc::new(invariant);

        self.run_inner(move |outcome| {
            let upstream = upstream.clone();
            let invariant = Arc::clone(&invariant);
            async move { check::evaluate_check(outcome, upstream, worker_errors, &*invariant).await }
        })
        .await
    }

    /// Runs wire-coverage-guided evolutionary search against `invariant`.
    ///
    /// By default, worker outcomes are passed to `invariant` via [`sim::SimOutcome`]. Call
    /// [`Self::worker_errors`]`(`[`check::WorkerErrorHandling::Fail`]`)` to short-circuit on
    /// worker errors without invoking `invariant`.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::InvalidConfig`] if `max_iterations` was set to `0`, or
    /// propagates proxy, scheduler, or trace file I/O errors.
    pub async fn run<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<ScenarioFuzzOutcome, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = sweep::InvariantStatus> + Send,
    {
        let worker_errors = self
            .run
            .worker_errors
            .unwrap_or(check::WorkerErrorHandling::Ignore);
        let invariant = Arc::new(invariant);

        self.run_inner(move |outcome| {
            let invariant = Arc::clone(&invariant);
            async move { Ok(super::eval_run_invariant(&*invariant, worker_errors, outcome).await) }
        })
        .await
    }

    async fn run_inner<Inv, InvFut>(
        mut self,
        eval_fallible: Inv,
    ) -> Result<ScenarioFuzzOutcome, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = Result<sweep::InvariantStatus, error::SimError>> + Send,
    {
        self.config.max_iterations = self.max_iterations.resolve()?;

        let runner = fuzz::CoverageGuidedRunner::new(self.config);
        let outcome = runner
            .try_run_async(
                |plan| {
                    let (input, sched_policy, fault_plan, choice_tape) = plan.into_parts();
                    let builder = self
                        .scenario
                        .builder(input.seed, self.scenario.config.proxy.lock_observation)
                        .policy(input.seed, sched_policy)
                        .fault_injector(fault_plan)
                        .choice_oracle(choice_tape);

                    async move { builder.run_with_policy().await.into_fuzz_outcome() }
                },
                |outcome| eval_fallible(outcome.clone()),
            )
            .await?;

        let shrunk = super::finalize_failing_run(
            self.scenario,
            self.scenario.config.proxy.lock_observation,
            &self.run,
            outcome.failing_trace(),
            &eval_fallible,
        )
        .await?;

        Ok(ScenarioFuzzOutcome {
            fuzz: outcome,
            shrunk,
        })
    }
}
