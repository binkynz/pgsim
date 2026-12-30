//! Single-fault sweep builder and outcome types for [`super::Scenario`].

use std::{future::Future, path::PathBuf, sync::Arc};

use pgsim_core::{fault, ids, trace};

use super::{AutoShrink, RunOptions, Scenario, ScenarioShrinkOutcome};
use crate::{check, error, sim, sweep};

/// Outcome returned by [`ScenarioSweep::run`] and [`ScenarioSweep::check`], pairing the sweep
/// verdict with an optional delta-debugged outcome when auto-shrinking is enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScenarioSweepOutcome {
    /// Result of the baseline and single-fault sweep.
    pub sweep: sweep::SweepOutcome,
    /// Minimized candidate report and trace when `auto_shrink()` ran after a failure.
    pub shrunk: Option<ScenarioShrinkOutcome>,
}

impl ScenarioSweepOutcome {
    /// Returns `true` when the baseline and every single-fault run passed.
    #[must_use]
    pub const fn is_passed(&self) -> bool {
        self.sweep.is_passed()
    }

    /// Returns `true` when either the baseline or a single-fault run failed.
    #[must_use]
    pub const fn is_failed(&self) -> bool {
        self.sweep.is_failed()
    }

    /// Returns the invariant violation message when the sweep failed.
    #[must_use]
    pub fn failure_reason(&self) -> Option<&str> {
        self.sweep.failure_reason()
    }

    /// Returns the minimized trace when `auto_shrink()` produced one, or the initial failing
    /// trace otherwise.
    #[must_use]
    pub fn failing_trace(&self) -> Option<&trace::Trace> {
        self.shrunk
            .as_ref()
            .and_then(ScenarioShrinkOutcome::trace)
            .or_else(|| self.sweep.failing_trace())
    }
}

/// Builder configuring a single-fault sweep for a [`Scenario`].
pub struct ScenarioSweep<'a> {
    scenario: &'a Scenario,
    fault_kinds: Vec<fault::FaultKind>,
    fault_policy: fault::FaultPolicy,
    pub(super) filter: fault::SweepFilter,
    run: RunOptions,
}

impl<'a> ScenarioSweep<'a> {
    pub(super) fn new(scenario: &'a Scenario) -> Self {
        Self {
            scenario,
            fault_kinds: fault::FaultKind::ALL.to_vec(),
            fault_policy: scenario.fault_policy,
            filter: fault::SweepFilter::new(),
            run: RunOptions::default(),
        }
    }

    /// Restricts generated single-fault runs to `fault_kinds`.
    #[must_use]
    pub fn faults(mut self, fault_kinds: impl IntoIterator<Item = fault::FaultKind>) -> Self {
        self.fault_kinds = fault_kinds.into_iter().collect();
        self
    }

    /// Restricts generated single-fault runs to the specified `workers`.
    #[must_use]
    pub fn workers(mut self, workers: impl IntoIterator<Item = ids::WorkerId>) -> Self {
        self.filter = self.filter.with_workers(workers);
        self
    }

    /// Restricts generated single-fault runs to the specified wire boundary `site_kinds`.
    #[must_use]
    pub fn site_kinds(mut self, site_kinds: impl IntoIterator<Item = fault::SiteKind>) -> Self {
        self.filter = self.filter.with_site_kinds(site_kinds);
        self
    }

    /// Overrides the [`fault::FaultPolicy`] used for this sweep.
    #[must_use]
    pub const fn policy(mut self, fault_policy: fault::FaultPolicy) -> Self {
        self.fault_policy = fault_policy;
        self
    }

    /// Sets the [`fault::SweepFilter`] restricting candidate sites and fault budget.
    #[must_use]
    pub fn filter(mut self, filter: fault::SweepFilter) -> Self {
        self.filter = filter;
        self
    }

    /// Adds the redacted fingerprint of `sql` to the sweep filter.
    #[must_use]
    pub fn sql(mut self, sql: &str) -> Self {
        self.filter = self.filter.with_sql(sql);
        self
    }

    /// Adds redacted fingerprints for all SQL strings in `queries` to the sweep filter.
    #[must_use]
    pub fn sql_list<'q>(mut self, queries: impl IntoIterator<Item = &'q str>) -> Self {
        self.filter = self.filter.with_sql_list(queries);
        self
    }

    /// Caps the number of generated single-fault runs after filtering and expansion.
    #[must_use]
    pub const fn max_faults(mut self, max_faults: usize) -> Self {
        self.filter.max_faults = Some(max_faults);
        self
    }

    /// Selects the downsampling strategy used when `max_faults` trims the expanded fault list.
    #[must_use]
    pub const fn sampling(mut self, sampling: fault::SamplingStrategy) -> Self {
        self.filter.sampling = sampling;
        self
    }

    /// Excludes pure transaction-control executable queries from this sweep (default).
    #[must_use]
    pub fn skip_tx_control(mut self) -> Self {
        self.filter = self.filter.skip_tx_control();
        self
    }

    /// Includes pure transaction-control executable queries in this sweep.
    #[must_use]
    pub fn include_tx_control(mut self) -> Self {
        self.filter = self.filter.include_tx_control();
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

    /// Automatically runs delta-debugging shrinking if the sweep discovers a failing run.
    #[must_use]
    pub const fn auto_shrink(mut self) -> Self {
        self.run.auto_shrink = AutoShrink::Enabled;
        self
    }

    /// Saves the failing `.trace` v1 JSON file atomically to `path` when the sweep stops on a
    /// failure.
    ///
    /// The initial failing trace is written immediately after the sweep fails. If
    /// [`Self::auto_shrink`] is also enabled and captures a minimized reproducing trace, `path`
    /// is atomically overwritten with that minimized trace once shrinking completes.
    #[must_use]
    pub fn save_trace(mut self, path: impl Into<PathBuf>) -> Self {
        self.run.trace_path = Some(path.into());
        self
    }

    /// Executes the sweep against a high-level [`check::CheckContext`] invariant returning any
    /// [`check::IntoInvariant`].
    ///
    /// By default, worker errors fail the run immediately without invoking `invariant`; call
    /// [`Self::allow_worker_errors`] to inspect worker errors inside the closure.
    ///
    /// # Errors
    ///
    /// Propagates proxy, scheduler, check-closure, or trace file I/O errors.
    pub async fn check<Inv, InvFut, Ret>(
        self,
        invariant: Inv,
    ) -> Result<ScenarioSweepOutcome, error::SimError>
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

    /// Executes the sweep against `invariant`.
    ///
    /// By default, worker outcomes are passed to `invariant` via [`sim::SimOutcome`]
    /// (`all_workers_ok()` / `failed_workers()`) so callers decide whether a worker error under
    /// fault injection violates the invariant. Call
    /// [`Self::worker_errors`]`(`[`check::WorkerErrorHandling::Fail`]`)` to short-circuit on
    /// worker errors without invoking `invariant`.
    ///
    /// # Errors
    ///
    /// Propagates proxy, scheduler, or trace file I/O errors.
    pub async fn run<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<ScenarioSweepOutcome, error::SimError>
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
    ) -> Result<ScenarioSweepOutcome, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = Result<sweep::InvariantStatus, error::SimError>> + Send,
    {
        let runner =
            sweep::SweepRunner::new(self.fault_kinds, self.fault_policy).with_filter(self.filter);
        let sweep_outcome = runner
            .try_run_async(
                |maybe_plan| {
                    let fault_plan = maybe_plan
                        .unwrap_or_else(|| fault::FaultPlan::new(Vec::new(), self.fault_policy));
                    let seed = self.scenario.config.seed;
                    let lock_obs = self.scenario.config.proxy.lock_observation;
                    let builder = self
                        .scenario
                        .builder(seed, lock_obs)
                        .fault_injector(fault_plan);

                    async move { builder.run().await }
                },
                |outcome| eval_fallible(outcome.clone()),
            )
            .await?;

        let shrunk = super::finalize_failing_run(
            self.scenario,
            self.scenario.config.proxy.lock_observation,
            &self.run,
            sweep_outcome.failing_trace(),
            &eval_fallible,
        )
        .await?;

        Ok(ScenarioSweepOutcome {
            sweep: sweep_outcome,
            shrunk,
        })
    }
}
