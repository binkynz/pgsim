//! Bounded exhaustive exploration builder and outcome types for [`super::Scenario`].

use std::{future::Future, path::PathBuf, sync::Arc};

use pgsim_core::{ids, trace};
use pgsim_proxy::config as proxy_config;

use super::{AutoShrink, PositiveBound, RunOptions, Scenario, ScenarioShrinkOutcome};
use crate::{check, error, explore, sim, sweep};

/// Outcome returned by [`ScenarioExplore::run`] and [`ScenarioExplore::check`], pairing the
/// exploration verdict with an optional delta-debugged outcome when auto-shrinking is enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScenarioExploreOutcome {
    /// Result of the bounded choice-tree and DPOR exploration.
    pub explore: explore::BoundedExhaustiveOutcome,
    /// Minimized candidate report and trace when `auto_shrink()` ran after a failure.
    pub shrunk: Option<ScenarioShrinkOutcome>,
}

impl ScenarioExploreOutcome {
    /// Returns `true` when every explored choice tape and DPOR schedule passed.
    #[must_use]
    pub const fn is_passed(&self) -> bool {
        self.explore.is_passed()
    }

    /// Returns `true` when exploration stopped on an invariant violation.
    #[must_use]
    pub const fn is_failed(&self) -> bool {
        self.explore.is_failed()
    }

    /// Returns the invariant violation message when exploration failed.
    #[must_use]
    pub fn failure_reason(&self) -> Option<&str> {
        self.explore.failure_reason()
    }

    /// Returns the minimized trace when `auto_shrink()` produced one, or the initial failing
    /// trace otherwise.
    #[must_use]
    pub fn failing_trace(&self) -> Option<&trace::Trace> {
        self.shrunk
            .as_ref()
            .and_then(ScenarioShrinkOutcome::trace)
            .or_else(|| self.explore.failing_trace())
    }
}

/// Proof-carrying positive bounds for [`ScenarioExplore`], eliminating parallel valid/zero state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ExploreBounds {
    max_runs: PositiveBound,
    max_steps: PositiveBound,
    max_choice_runs: PositiveBound,
}

impl ExploreBounds {
    const fn from_config(config: &explore::BoundedExhaustiveConfig) -> Self {
        Self {
            max_runs: PositiveBound::Valid(config.dpor.max_runs),
            max_steps: PositiveBound::Valid(config.dpor.max_steps),
            max_choice_runs: PositiveBound::Valid(config.choice_bounds.max_runs),
        }
    }

    pub(super) fn resolve(
        self,
        mut config: explore::BoundedExhaustiveConfig,
    ) -> Result<explore::BoundedExhaustiveConfig, error::SimError> {
        config.dpor.max_runs = self.max_runs.resolve()?;
        config.dpor.max_steps = self.max_steps.resolve()?;
        config.choice_bounds.max_runs = self.max_choice_runs.resolve()?;

        Ok(config)
    }
}

/// Builder configuring bounded exhaustive exploration for a [`Scenario`].
///
/// Automatically enables [`proxy_config::LockObservationMode::WaitAndRelationLocks`].
pub struct ScenarioExplore<'a> {
    scenario: &'a Scenario,
    pub(super) config: explore::BoundedExhaustiveConfig,
    pub(super) bounds: ExploreBounds,
    run: RunOptions,
}

impl<'a> ScenarioExplore<'a> {
    pub(super) fn new(scenario: &'a Scenario) -> Self {
        let config = explore::BoundedExhaustiveConfig::default();

        Self {
            scenario,
            bounds: ExploreBounds::from_config(&config),
            config,
            run: RunOptions::default(),
        }
    }

    /// Replaces the full [`explore::BoundedExhaustiveConfig`], resetting all positive bounds to
    /// the values carried by `config`.
    #[must_use]
    pub const fn config(mut self, config: explore::BoundedExhaustiveConfig) -> Self {
        self.bounds = ExploreBounds::from_config(&config);
        self.config = config;
        self
    }

    /// Sets the maximum number of DPOR runs per choice tape.
    ///
    /// Passing `0` records an invalid bound and returns [`error::SimError::InvalidConfig`] when
    /// [`Self::check`] or [`Self::run`] is invoked.
    #[must_use]
    pub const fn max_runs(mut self, n: usize) -> Self {
        self.bounds.max_runs = PositiveBound::from_usize("max_runs", n);
        self
    }

    /// Sets the maximum number of steps allowed per run.
    ///
    /// Passing `0` records an invalid bound and returns [`error::SimError::InvalidConfig`] when
    /// [`Self::check`] or [`Self::run`] is invoked.
    #[must_use]
    pub const fn max_steps(mut self, n: usize) -> Self {
        self.bounds.max_steps = PositiveBound::from_usize("max_steps", n);
        self
    }

    /// Sets the maximum decision depth expanded in the outer `any()` choice tree.
    #[must_use]
    pub const fn max_choice_depth(mut self, depth: usize) -> Self {
        self.config.choice_bounds.max_depth = depth;
        self
    }

    /// Sets the maximum number of outer `any()` choice-tree runs.
    ///
    /// Passing `0` records an invalid bound and returns [`error::SimError::InvalidConfig`] when
    /// [`Self::check`] or [`Self::run`] is invoked.
    #[must_use]
    pub const fn max_choice_runs(mut self, n: usize) -> Self {
        self.bounds.max_choice_runs = PositiveBound::from_usize("max_choice_runs", n);
        self
    }

    /// Sets an explicit preemption bound on DPOR backtracking.
    #[must_use]
    pub const fn max_preemptions(mut self, n: u32) -> Self {
        self.config.dpor.max_preemptions = Some(ids::PreemptionBound(n));
        self
    }

    /// Configures how exploration reacts when a DPOR branch diverges from its forced prefix.
    #[must_use]
    pub const fn divergence_policy(mut self, policy: explore::DivergencePolicy) -> Self {
        self.config.divergence_policy = policy;
        self
    }

    /// Automatically runs delta-debugging shrinking if exploration discovers a failing run.
    #[must_use]
    pub const fn auto_shrink(mut self) -> Self {
        self.run.auto_shrink = AutoShrink::Enabled;
        self
    }

    /// Saves the failing `.trace` v1 JSON file atomically to `path` when exploration stops on a
    /// failure.
    ///
    /// The initial failing trace is written immediately after exploration fails. If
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

    /// Runs bounded choice-tree + lock-driven DPOR exploration against a high-level
    /// [`check::CheckContext`] invariant returning any [`check::IntoInvariant`].
    ///
    /// By default, worker errors fail the run immediately without invoking `invariant`; call
    /// [`Self::allow_worker_errors`] to inspect worker errors inside the closure.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::InvalidConfig`] if a `max_*` bound was set to `0`, or
    /// propagates exploration, proxy, scheduler, check-closure, or trace file I/O errors.
    pub async fn check<Inv, InvFut, Ret>(
        self,
        invariant: Inv,
    ) -> Result<ScenarioExploreOutcome, error::SimError>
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

    /// Runs bounded choice-tree + lock-driven DPOR exploration against `invariant`.
    ///
    /// By default, worker outcomes are passed to `invariant` via [`sim::SimOutcome`]. Call
    /// [`Self::worker_errors`]`(`[`check::WorkerErrorHandling::Fail`]`)` to short-circuit on
    /// worker errors without invoking `invariant`.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::InvalidConfig`] if a `max_*` bound was set to `0`, or
    /// propagates exploration, proxy, scheduler, or trace file I/O errors.
    pub async fn run<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<ScenarioExploreOutcome, error::SimError>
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
        self,
        eval_fallible: Inv,
    ) -> Result<ScenarioExploreOutcome, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = Result<sweep::InvariantStatus, error::SimError>> + Send,
    {
        let config = self.bounds.resolve(self.config)?;
        let runner = explore::BoundedExhaustiveRunner::new(config);
        let outcome = runner
            .try_run_async(
                |plan| {
                    let (choice_tape, dpor_policy) = plan.into_parts();
                    let builder = self
                        .scenario
                        .builder(
                            self.scenario.config.seed,
                            proxy_config::LockObservationMode::WaitAndRelationLocks,
                        )
                        .policy(self.scenario.config.seed, dpor_policy)
                        .choice_oracle(choice_tape);

                    async move { builder.run_with_policy().await.into_dpor_outcome() }
                },
                |outcome| eval_fallible(outcome.clone()),
            )
            .await?;

        let shrunk = super::finalize_failing_run(
            self.scenario,
            proxy_config::LockObservationMode::WaitAndRelationLocks,
            &self.run,
            outcome.failing_trace(),
            &eval_fallible,
        )
        .await?;

        Ok(ScenarioExploreOutcome {
            explore: outcome,
            shrunk,
        })
    }
}
