//! Bounded exhaustive exploration builder for [`super::Scenario`].

use std::{future::Future, num::NonZeroUsize, path::PathBuf, sync::Arc};

use pgsim_core::{choice, ids};
use pgsim_proxy::config as proxy_config;

use crate::{check, error, explore, sim};

/// Builder configuring bounded exhaustive exploration for a [`super::Scenario`].
///
/// Automatically enables [`proxy_config::LockObservationMode::WaitAndRelationLocks`].
pub struct ScenarioExplore<'a> {
    scenario: &'a super::Scenario<super::Ready>,
    pub(super) config: explore::BoundedExhaustiveConfig,
    run: super::RunOptions,
}

impl<'a> ScenarioExplore<'a> {
    pub(super) fn new(
        scenario: &'a super::Scenario<super::Ready>,
        config: explore::BoundedExhaustiveConfig,
    ) -> Self {
        Self {
            scenario,
            config,
            run: super::RunOptions::default(),
        }
    }

    /// Sets the maximum number of DPOR runs per choice tape.
    #[must_use]
    pub const fn max_dpor_runs(mut self, n: NonZeroUsize) -> Self {
        self.config.dpor.max_runs = n;
        self
    }

    /// Sets the maximum number of steps allowed per run.
    #[must_use]
    pub const fn max_steps(mut self, n: NonZeroUsize) -> Self {
        self.config.dpor.max_steps = n;
        self
    }

    /// Sets an explicit preemption bound on DPOR backtracking.
    #[must_use]
    pub fn max_preemptions(mut self, n: impl Into<ids::PreemptionBound>) -> Self {
        self.config.dpor.max_preemptions = Some(n.into());
        self
    }

    /// Clears any preemption bound so DPOR backtracking is bounded only by run and step limits.
    #[must_use]
    pub const fn unbounded_preemptions(mut self) -> Self {
        self.config.dpor.max_preemptions = None;
        self
    }

    /// Configures outer `any()` choice-tree depth and run-count bounds.
    #[must_use]
    pub const fn choices(mut self, bounds: choice::ChoiceBounds) -> Self {
        self.config.choice_bounds = bounds;
        self
    }

    /// Configures how exploration reacts when a DPOR branch diverges from its forced prefix.
    #[must_use]
    pub const fn divergence(mut self, policy: explore::ExploreDivergence) -> Self {
        self.config.divergence_policy = policy;
        self
    }

    /// Automatically runs delta-debugging shrinking if exploration discovers a failing run.
    #[must_use]
    pub const fn auto_shrink(mut self) -> Self {
        self.run.auto_shrink = super::AutoShrink::Enabled;
        self
    }

    /// Saves the failing `.trace` v1 JSON file atomically to `path` when exploration fails.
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

    /// Runs bounded choice-tree + lock-driven DPOR exploration against `invariant`.
    ///
    /// # Errors
    ///
    /// Propagates setup, exploration, proxy, scheduler, check-closure, or trace file I/O errors.
    pub async fn check<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<explore::ExploreOutcome, error::SimError>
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

        let runner = explore::BoundedExhaustiveRunner::new(self.config);
        let mut outcome = runner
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

        let shrink_ctx = super::ShrinkContext {
            lock_observation: proxy_config::LockObservationMode::WaitAndRelationLocks,
            fault_policy: self.scenario.fault_policy,
            pct_options: self.scenario.pct,
            estimated_steps: ids::EstimatedSteps::DEFAULT,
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
