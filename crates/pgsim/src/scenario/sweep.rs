//! Single-fault sweep configuration and builder for [`super::Scenario`].

use std::{future::Future, path::PathBuf, sync::Arc};

use pgsim_core::{fault, ids, policy::pct};

use crate::{check, error, sim, sweep};

/// Reusable configuration for [`super::Scenario::sweep_with`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SweepConfig {
    /// Non-empty set of fault classes injected during the sweep.
    pub faults: fault::FaultSet,
    /// Isolation gating policy applied to generated fault plans.
    pub fault_policy: fault::FaultPolicy,
    /// Candidate site filter and run limit applied after the baseline run.
    pub filter: fault::SweepFilter,
    /// Optional PCT scheduler override for baseline and faulted runs.
    pub pct: Option<pct::PctOptions>,
}

impl SweepConfig {
    /// Creates default sweep configuration testing all fault kinds exhaustively under
    /// [`fault::FaultPolicy::strict`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            faults: fault::FaultSet::ALL,
            fault_policy: fault::FaultPolicy::strict(),
            filter: fault::SweepFilter::new(),
            pct: None,
        }
    }

    /// Replaces the non-empty set of fault classes tested by the sweep.
    #[must_use]
    pub fn faults(mut self, faults: impl Into<fault::FaultSet>) -> Self {
        self.faults = faults.into();
        self
    }

    /// Sets the isolation gating policy applied to generated fault plans.
    #[must_use]
    pub const fn fault_policy(mut self, fault_policy: fault::FaultPolicy) -> Self {
        self.fault_policy = fault_policy;
        self
    }

    /// Replaces the candidate site filter component.
    #[must_use]
    pub fn target(mut self, site: fault::SiteFilter) -> Self {
        self.filter = self.filter.with_site(site);
        self
    }

    /// Replaces the run-limit and downsampling component.
    #[must_use]
    pub const fn limit(mut self, limit: fault::SweepLimit) -> Self {
        self.filter.limit = limit;
        self
    }

    /// Overrides the PCT scheduler options for baseline and faulted runs.
    #[must_use]
    pub const fn pct(mut self, options: pct::PctOptions) -> Self {
        self.pct = Some(options);
        self
    }
}

impl Default for SweepConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Builder configuring a single-fault sweep for a [`super::Scenario`].
pub struct ScenarioSweep<'a> {
    scenario: &'a super::Scenario<super::Ready>,
    pub(super) config: SweepConfig,
    run: super::RunOptions,
}

impl<'a> ScenarioSweep<'a> {
    pub(super) const fn new(
        scenario: &'a super::Scenario<super::Ready>,
        config: SweepConfig,
    ) -> Self {
        Self {
            scenario,
            config,
            run: super::RunOptions::new(),
        }
    }

    /// Restricts generated single-fault runs to the non-empty `faults` set.
    #[must_use]
    pub fn faults(mut self, faults: impl Into<fault::FaultSet>) -> Self {
        self.config.faults = faults.into();
        self
    }

    /// Restricts candidate baseline sites using `site`.
    #[must_use]
    pub fn target(mut self, site: fault::SiteFilter) -> Self {
        self.config.filter = self.config.filter.with_site(site);
        self
    }

    /// Caps and optionally downsamples the expanded single-fault list.
    #[must_use]
    pub const fn limit(mut self, limit: fault::SweepLimit) -> Self {
        self.config.filter.limit = limit;
        self
    }

    /// Overrides the PCT preemption bound and yield budget for baseline and faulted runs.
    #[must_use]
    pub const fn pct(mut self, options: pct::PctOptions) -> Self {
        self.config.pct = Some(options);
        self
    }

    /// Overrides the [`fault::FaultPolicy`] used for this sweep.
    #[must_use]
    pub const fn fault_policy(mut self, fault_policy: fault::FaultPolicy) -> Self {
        self.config.fault_policy = fault_policy;
        self
    }

    /// Automatically runs delta-debugging shrinking if the sweep discovers a failing run.
    #[must_use]
    pub const fn auto_shrink(mut self) -> Self {
        self.run.auto_shrink = super::AutoShrink::Enabled;
        self
    }

    /// Saves the failing `.trace` v1 JSON file atomically to `path` when the sweep fails.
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

    /// Executes the sweep against `invariant`.
    ///
    /// # Errors
    ///
    /// Propagates setup, proxy, scheduler, check-closure, or trace file I/O errors.
    pub async fn check<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<sweep::SweepOutcome, error::SimError>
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

        let pct_options = self.config.pct.unwrap_or(self.scenario.pct);
        let fault_policy = self.config.fault_policy;
        let lock_observation = self.scenario.config.proxy.lock_observation;
        let runner = sweep::SweepRunner::new(self.config.faults, fault_policy)
            .with_filter(self.config.filter);
        let mut sweep_outcome = runner
            .try_run_async(
                |maybe_plan| {
                    let fault_plan = maybe_plan
                        .unwrap_or_else(|| fault::FaultPlan::new(Vec::new(), fault_policy));
                    let seed = self.scenario.config.seed;
                    let builder = self
                        .scenario
                        .builder_with_pct(seed, lock_observation, pct_options)
                        .fault_injector(fault_plan);

                    async move { builder.run().await }
                },
                |outcome| eval_fallible(outcome.clone()),
            )
            .await?;

        let shrink_ctx = super::ShrinkContext {
            lock_observation,
            fault_policy,
            pct_options,
            estimated_steps: ids::EstimatedSteps::DEFAULT,
        };
        let (shrunk, saved_path) = super::finalize_failing_run(
            self.scenario,
            shrink_ctx,
            &self.run,
            sweep_outcome.failing_trace(),
            &eval_fallible,
        )
        .await?;

        sweep_outcome.attach_failure_artifacts(shrunk, saved_path);

        Ok(sweep_outcome)
    }
}
