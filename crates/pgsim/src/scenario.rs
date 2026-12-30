//! High-level reusable [`Scenario`] facade driving runs, rule-based faults, sweeps, exploration,
//! fuzzing, shrinking, and trace replay from one worker definition.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    future::Future,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use pgsim_core::{
    choice, fault, ids,
    policy::{coverage, pct, scripted},
    shrink as core_shrink, trace,
};
use pgsim_proxy::config as proxy_config;

use crate::{check, config, error, explore, fuzz, shrink, sim, sweep, worker};

/// Boxed future returned by a repeatable [`Scenario`] worker factory.
type WorkerFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>>;

/// Repeatable worker factory cloned into each fresh [`sim::SimBuilder`] run.
type SharedWorkerFactory = Arc<dyn Fn(worker::WorkerHandle) -> WorkerFuture + Send + Sync>;

/// Reusable multi-worker simulation scenario supporting one-shot runs, declarative fault rules,
/// single-fault sweeps, bounded DPOR exploration, coverage-guided fuzzing, shrinking, and replay.
#[derive(Clone)]
pub struct Scenario {
    config: config::SimConfig,
    fault_policy: fault::FaultPolicy,
    workers: Vec<(ids::WorkerId, SharedWorkerFactory)>,
}

impl fmt::Debug for Scenario {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let worker_ids: Vec<ids::WorkerId> = self.workers.iter().map(|(id, _)| *id).collect();
        f.debug_struct("Scenario")
            .field("config", &self.config)
            .field("fault_policy", &self.fault_policy)
            .field("workers", &worker_ids)
            .finish()
    }
}

impl Scenario {
    /// Creates a reusable scenario targeting a parsed upstream PostgreSQL endpoint.
    #[must_use]
    pub fn new(upstream: proxy_config::UpstreamEndpoint) -> Self {
        Self {
            config: config::SimConfig::new(upstream),
            fault_policy: fault::FaultPolicy::strict(),
            workers: Vec::new(),
        }
    }

    /// Parses `upstream_url` and creates a reusable scenario.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if `upstream_url` is not a valid PostgreSQL URL.
    pub fn try_new(upstream_url: &str) -> Result<Self, error::SimError> {
        let cfg = config::SimConfig::try_new(upstream_url)?;

        Ok(Self {
            config: cfg,
            fault_policy: fault::FaultPolicy::strict(),
            workers: Vec::new(),
        })
    }

    /// Sets the deterministic seed used for scheduling and trace recording.
    #[must_use]
    pub const fn seed(mut self, seed: ids::Seed) -> Self {
        self.config.seed = seed;
        self
    }

    /// Sets SQL statements executed on the control connection before each run starts.
    #[must_use]
    pub fn reset_sql(mut self, sql: impl Into<String>) -> Self {
        self.config.reset_sql = Some(sql.into());
        self
    }

    /// Overrides the isolation level reported to fault-gating policies.
    #[must_use]
    pub const fn isolation_level(mut self, level: fault::IsolationLevel) -> Self {
        self.config.isolation_override = Some(level);
        self
    }

    /// Configures lock observation mode (`WaitOnly` or `WaitAndRelationLocks`).
    #[must_use]
    pub const fn lock_observation(mut self, mode: proxy_config::LockObservationMode) -> Self {
        self.config.proxy.lock_observation = mode;
        self
    }

    /// Configures the grace period waiting for other registered, non-parked workers to arrive
    /// before dispatching a non-strict step in `WaitAndRelationLocks` mode.
    #[must_use]
    pub const fn step_arrival_timeout(mut self, timeout: Duration) -> Self {
        self.config.proxy.step_arrival_timeout = timeout;
        self
    }

    /// Sets the default [`fault::FaultPolicy`] applied by rule injection and sweeps.
    #[must_use]
    pub const fn fault_policy(mut self, policy: fault::FaultPolicy) -> Self {
        self.fault_policy = policy;
        self
    }

    /// Registers a repeatable async worker task under `id`.
    #[must_use]
    pub fn worker<Fun, Fut, Err>(mut self, id: ids::WorkerId, func: Fun) -> Self
    where
        Fun: Fn(worker::WorkerHandle) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
        Err: fmt::Display + Send + 'static,
    {
        let factory: SharedWorkerFactory = Arc::new(move |handle| {
            let fut = func(handle);
            Box::pin(async move { fut.await.map_err(|err| err.to_string()) })
        });
        self.workers.push((id, factory));
        self
    }

    /// Registers a repeatable async worker task under the next unused [`ids::WorkerId`] starting
    /// from `1`.
    #[must_use]
    pub fn add_worker<Fun, Fut, Err>(self, func: Fun) -> Self
    where
        Fun: Fn(worker::WorkerHandle) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
        Err: fmt::Display + Send + 'static,
    {
        let id = self.next_worker_id();

        self.worker(id, func)
    }

    /// Registers `count` symmetric repeatable async worker tasks under sequential unused
    /// [`ids::WorkerId`]s starting from the next unused ID (or `1` when none are registered).
    #[must_use]
    pub fn workers<Fun, Fut, Err>(mut self, count: usize, func: Fun) -> Self
    where
        Fun: Fn(worker::WorkerHandle) -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
        Err: fmt::Display + Send + 'static,
    {
        for _ in 0..count {
            let id = self.next_worker_id();
            self = self.worker(id, func.clone());
        }

        self
    }

    /// Runs the scenario once with default `Pct` scheduling and returns an error if any worker
    /// fails.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::WorkerFailed`] if a worker returns `Err`, or propagates proxy
    /// and scheduler errors.
    pub async fn run(&self) -> Result<sim::SimOutcome, error::SimError> {
        let outcome = self.run_unchecked().await?;

        Self::check_workers(outcome)
    }

    /// Runs the scenario once with default `Pct` scheduling without failing on worker errors.
    ///
    /// # Errors
    ///
    /// Propagates proxy, doctor, or scheduler errors.
    pub async fn run_unchecked(&self) -> Result<sim::SimOutcome, error::SimError> {
        self.builder(self.config.seed, self.config.proxy.lock_observation)
            .run()
            .await
    }

    /// Runs the scenario with declarative [`fault::FaultRule`]s and returns an error if any
    /// worker fails.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::WorkerFailed`] if a worker returns `Err`, or propagates proxy
    /// and scheduler errors.
    pub async fn run_with_rules(
        &self,
        rules: Vec<fault::FaultRule>,
    ) -> Result<sim::SimOutcome, error::SimError> {
        let outcome = self.run_with_rules_unchecked(rules).await?;

        Self::check_workers(outcome)
    }

    /// Runs the scenario with declarative [`fault::FaultRule`]s without failing on worker errors.
    ///
    /// # Errors
    ///
    /// Propagates proxy, doctor, or scheduler errors.
    pub async fn run_with_rules_unchecked(
        &self,
        rules: Vec<fault::FaultRule>,
    ) -> Result<sim::SimOutcome, error::SimError> {
        let injector = fault::RuleFaultInjector::new(rules, self.fault_policy);

        self.builder(self.config.seed, self.config.proxy.lock_observation)
            .fault_injector(injector)
            .run()
            .await
    }

    /// Creates a configurable single-fault sweep builder bound to this scenario.
    #[must_use]
    pub fn sweep(&self) -> ScenarioSweep<'_> {
        ScenarioSweep {
            scenario: self,
            fault_kinds: fault::FaultKind::ALL.to_vec(),
            fault_policy: self.fault_policy,
            filter: fault::SweepFilter::new(),
            auto_shrink: AutoShrink::Disabled,
            trace_path: None,
            worker_errors: None,
        }
    }

    /// Creates a bounded exhaustive exploration builder initialized with
    /// [`explore::BoundedExhaustiveConfig::default`] that automatically enables
    /// [`proxy_config::LockObservationMode::WaitAndRelationLocks`].
    #[must_use]
    pub fn explore(&self) -> ScenarioExplore<'_> {
        ScenarioExplore {
            scenario: self,
            config: explore::BoundedExhaustiveConfig::default(),
            zero_bounds: ExploreZeroBounds::default(),
            auto_shrink: AutoShrink::Disabled,
            trace_path: None,
            worker_errors: None,
        }
    }

    /// Creates a coverage-guided fuzzing builder initialized with
    /// [`coverage::CoverageGuidedConfig::new`] using this scenario's seed.
    #[must_use]
    pub fn fuzz(&self) -> ScenarioFuzz<'_> {
        ScenarioFuzz {
            scenario: self,
            config: coverage::CoverageGuidedConfig::new(self.config.seed),
            max_iterations_zero: false,
            auto_shrink: AutoShrink::Disabled,
            trace_path: None,
            worker_errors: None,
        }
    }

    /// Minimizes a failing trace against `invariant` using 4-stage delta debugging.
    ///
    /// # Errors
    ///
    /// Propagates proxy, scheduler, or shrinking errors.
    pub async fn shrink<Inv, InvFut>(
        &self,
        recorded: &trace::Trace,
        invariant: Inv,
    ) -> Result<core_shrink::ShrinkReport, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = sweep::InvariantStatus> + Send,
    {
        self.shrink_with_lock_observation(recorded, self.config.proxy.lock_observation, invariant)
            .await
    }

    /// Minimizes a failing trace using an explicit [`proxy_config::LockObservationMode`] so
    /// runs discovered under `WaitAndRelationLocks` (such as [`ScenarioExplore`]) shrink under
    /// the same observation and `step_arrival_timeout` quiescence semantics.
    async fn shrink_with_lock_observation<Inv, InvFut>(
        &self,
        recorded: &trace::Trace,
        lock_observation: proxy_config::LockObservationMode,
        invariant: Inv,
    ) -> Result<core_shrink::ShrinkReport, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = sweep::InvariantStatus> + Send,
    {
        let initial = core_shrink::ShrinkCandidate::from_trace(recorded);
        let seed = recorded.seed();
        let fault_policy = self.fault_policy;

        shrink::run(initial, |candidate| {
            let invariant = &invariant;
            async move {
                if candidate.workers().is_empty() {
                    return Ok(core_shrink::TestOutcome::PassedOrIrrelevant);
                }

                let preemption_overrides: BTreeMap<ids::StepIndex, ids::WorkerId> = candidate
                    .preemptions()
                    .iter()
                    .map(|pt| (pt.step, pt.next_worker))
                    .collect();
                let max_preemptions = ids::PreemptionBound(
                    u32::try_from(candidate.preemptions().len()).unwrap_or(u32::MAX),
                );
                let choice_prefix: Vec<choice::ChoiceValue> =
                    candidate.choices().iter().map(|c| c.value()).collect();
                let input = coverage::EvolutionInput::new(
                    seed,
                    max_preemptions,
                    ids::YieldBudget::DEFAULT,
                    candidate.faults().to_vec(),
                    choice_prefix,
                    preemption_overrides,
                );
                let sched_policy =
                    coverage::CoveragePolicy::new(&input, ids::EstimatedSteps::DEFAULT);
                let fault_plan = fault::FaultPlan::new(candidate.faults().to_vec(), fault_policy);
                let oracle = choice::SparseChoices::new(candidate.choices());
                let workers: Vec<ids::WorkerId> = candidate.workers().iter().copied().collect();

                let outcome = match self
                    .builder_for_workers(seed, lock_observation, Some(&workers))
                    .policy(seed, sched_policy)
                    .fault_injector(fault_plan)
                    .choice_oracle(oracle)
                    .run()
                    .await
                {
                    Ok(out) => out,
                    Err(err) if err.is_choice_diverged() || err.is_schedule_diverged() => {
                        return Ok(core_shrink::TestOutcome::PassedOrIrrelevant);
                    }
                    Err(err) => return Err(err),
                };

                let status = invariant(outcome).await;
                if status.is_held() {
                    Ok(core_shrink::TestOutcome::PassedOrIrrelevant)
                } else {
                    Ok(core_shrink::TestOutcome::ReproducesFailure)
                }
            }
        })
        .await
        .map_err(|err| match err {
            error::ShrinkError::Eval(sim_err) => sim_err,
            error::ShrinkError::UnexpectedShrinkStep => error::SimError::Core(
                pgsim_core::error::CoreError::TraceCodec("unexpected shrink step".to_owned()),
            ),
        })
    }

    /// Replays a validated `.trace` v1 record using `Scripted` scheduling, `SparseChoices`, and
    /// the trace's `FaultPlan`.
    ///
    /// # Errors
    ///
    /// Propagates proxy, schedule-divergence, choice-divergence, or worker errors.
    pub async fn replay_trace(
        &self,
        recorded: &trace::Trace,
    ) -> Result<sim::SimOutcome, error::SimError> {
        let sched = scripted::Scripted::new(recorded.to_scripted_steps());
        let oracle = choice::SparseChoices::new(&recorded.to_choice_decisions());
        let fault_plan = recorded.to_fault_plan(self.fault_policy);
        let workers = recorded.workers().to_vec();

        self.builder_for_workers(
            recorded.seed(),
            self.config.proxy.lock_observation,
            Some(&workers),
        )
        .policy(recorded.seed(), sched)
        .fault_injector(fault_plan)
        .choice_oracle(oracle)
        .run()
        .await
    }

    /// Loads a `.trace` v1 file from `path` and replays it via [`Self::replay_trace`].
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Io`], [`error::SimError::Core`], or replay errors.
    pub async fn replay_file(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<sim::SimOutcome, error::SimError> {
        let path = path.as_ref().to_path_buf();
        let raw = tokio::task::spawn_blocking(move || std::fs::read_to_string(path))
            .await
            .map_err(|err| error::SimError::Io(std::io::Error::other(err)))??;
        let recorded = trace::Trace::from_json(&raw)?;

        self.replay_trace(&recorded).await
    }

    fn next_worker_id(&self) -> ids::WorkerId {
        let used: BTreeSet<u32> = self.workers.iter().map(|(id, _)| id.0).collect();
        let next = match used.last().copied() {
            None => 1,
            Some(max_id) if max_id < u32::MAX => max_id + 1,
            Some(_) => (1..=u32::MAX)
                .find(|candidate| !used.contains(candidate))
                .unwrap_or(u32::MAX),
        };

        ids::WorkerId(next)
    }

    fn builder(
        &self,
        seed: ids::Seed,
        lock_observation: proxy_config::LockObservationMode,
    ) -> sim::SimBuilder<pct::Pct, fault::NoFaults> {
        self.builder_for_workers(seed, lock_observation, None)
    }

    fn builder_for_workers(
        &self,
        seed: ids::Seed,
        lock_observation: proxy_config::LockObservationMode,
        only_workers: Option<&[ids::WorkerId]>,
    ) -> sim::SimBuilder<pct::Pct, fault::NoFaults> {
        let mut cfg = self.config.clone();
        cfg.seed = seed;
        cfg.proxy.lock_observation = lock_observation;

        let mut builder = sim::SimBuilder::from_config(cfg);

        for (id, factory) in &self.workers {
            if let Some(allowed) = only_workers
                && !allowed.contains(id)
            {
                continue;
            }

            let cloned = Arc::clone(factory);
            builder = builder.worker(*id, move |handle| cloned(handle));
        }

        builder
    }

    fn check_workers(outcome: sim::SimOutcome) -> Result<sim::SimOutcome, error::SimError> {
        if let Some((worker, message)) = outcome.failed_workers().next() {
            return Err(error::SimError::WorkerFailed {
                worker,
                message: message.to_owned(),
            });
        }

        Ok(outcome)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AutoShrink {
    Disabled,
    Enabled,
}

/// Outcome returned by [`ScenarioSweep::run`] and [`ScenarioSweep::check`], pairing the sweep
/// verdict with an optional delta-debugged report when auto-shrinking is enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScenarioSweepOutcome {
    /// Result of the baseline and single-fault sweep.
    pub sweep: sweep::SweepOutcome,
    /// Minimized candidate report when `auto_shrink()` ran after a failure.
    pub shrunk: Option<core_shrink::ShrinkReport>,
}

/// Builder configuring a single-fault sweep for a [`Scenario`].
pub struct ScenarioSweep<'a> {
    scenario: &'a Scenario,
    fault_kinds: Vec<fault::FaultKind>,
    fault_policy: fault::FaultPolicy,
    filter: fault::SweepFilter,
    auto_shrink: AutoShrink,
    trace_path: Option<PathBuf>,
    worker_errors: Option<check::WorkerErrorHandling>,
}

impl ScenarioSweep<'_> {
    /// Restricts generated single-fault runs to `fault_kinds`.
    #[must_use]
    pub fn faults(mut self, fault_kinds: impl IntoIterator<Item = fault::FaultKind>) -> Self {
        self.fault_kinds = fault_kinds.into_iter().collect();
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
        self.worker_errors = Some(handling);
        self
    }

    /// Allows worker errors to reach the [`Self::check`] or [`Self::run`] closure instead of
    /// failing immediately.
    #[must_use]
    pub const fn allow_worker_errors(mut self) -> Self {
        self.worker_errors = Some(check::WorkerErrorHandling::Ignore);
        self
    }

    /// Automatically runs [`Scenario::shrink`] if the sweep discovers a failing run.
    #[must_use]
    pub const fn auto_shrink(mut self) -> Self {
        self.auto_shrink = AutoShrink::Enabled;
        self
    }

    /// Saves the initial failing `.trace` v1 JSON file to `path` when the sweep stops on a
    /// failure (before any `auto_shrink()` pass runs).
    #[must_use]
    pub fn save_trace(mut self, path: impl Into<PathBuf>) -> Self {
        self.trace_path = Some(path.into());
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
    /// Propagates proxy, scheduler, or trace file I/O errors.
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
            .worker_errors
            .unwrap_or(check::WorkerErrorHandling::Fail);
        let invariant = Arc::new(invariant);
        let check_err: Arc<Mutex<Option<error::SimError>>> = Arc::new(Mutex::new(None));
        let check_err_slot = Arc::clone(&check_err);

        let res = self
            .run_inner(
                move |outcome| {
                    let upstream = upstream.clone();
                    let invariant = Arc::clone(&invariant);
                    let check_err_slot = Arc::clone(&check_err_slot);
                    async move {
                        match check::evaluate_check(outcome, upstream, worker_errors, &*invariant)
                            .await
                        {
                            Ok(status) => status,
                            Err(err) => {
                                let mut guard = check_err_slot
                                    .lock()
                                    .unwrap_or_else(PoisonError::into_inner);
                                if guard.is_none() {
                                    *guard = Some(err);
                                }
                                sweep::InvariantStatus::Violated(String::new())
                            }
                        }
                    }
                },
                check::WorkerErrorHandling::Ignore,
                Some(check_err),
            )
            .await?;

        Ok(res)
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
            .worker_errors
            .unwrap_or(check::WorkerErrorHandling::Ignore);

        self.run_inner(invariant, worker_errors, None).await
    }

    async fn run_inner<Inv, InvFut>(
        self,
        invariant: Inv,
        worker_errors: check::WorkerErrorHandling,
        check_err: Option<Arc<Mutex<Option<error::SimError>>>>,
    ) -> Result<ScenarioSweepOutcome, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = sweep::InvariantStatus> + Send,
    {
        let runner =
            sweep::SweepRunner::new(self.fault_kinds, self.fault_policy).with_filter(self.filter);
        let eval_inv =
            |outcome: sim::SimOutcome| eval_run_invariant(&invariant, worker_errors, outcome);
        let sweep_outcome = runner
            .run_async(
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
                |outcome| eval_inv(outcome.clone()),
            )
            .await?;

        if let Some(err) = take_check_error(check_err.as_ref()) {
            return Err(err);
        }

        let failing_trace = match &sweep_outcome {
            sweep::SweepOutcome::BaselineFailed { outcome, .. }
            | sweep::SweepOutcome::FailureFound { outcome, .. } => {
                Some(outcome.broker.trace.clone())
            }
            sweep::SweepOutcome::AllPassed { .. } => None,
        };

        save_trace_if_set(self.trace_path.as_deref(), failing_trace.as_ref()).await?;

        let shrunk = match (&self.auto_shrink, &failing_trace) {
            (AutoShrink::Enabled, Some(recorded)) => {
                Some(self.scenario.shrink(recorded, eval_inv).await?)
            }
            _ => None,
        };

        Ok(ScenarioSweepOutcome {
            sweep: sweep_outcome,
            shrunk,
        })
    }
}

/// Outcome returned by [`ScenarioExplore::run`] and [`ScenarioExplore::check`], pairing the
/// exploration verdict with an optional delta-debugged report when auto-shrinking is enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScenarioExploreOutcome {
    /// Result of the bounded choice-tree and DPOR exploration.
    pub explore: explore::BoundedExhaustiveOutcome,
    /// Minimized candidate report when `auto_shrink()` ran after a failure.
    pub shrunk: Option<core_shrink::ShrinkReport>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct ExploreZeroBounds {
    max_runs: bool,
    max_steps: bool,
    max_choice_runs: bool,
}

impl ExploreZeroBounds {
    const fn validate(self) -> Result<(), error::SimError> {
        if self.max_runs {
            return Err(error::SimError::InvalidConfig {
                parameter: "max_runs",
                detail: "must be >= 1",
            });
        }

        if self.max_steps {
            return Err(error::SimError::InvalidConfig {
                parameter: "max_steps",
                detail: "must be >= 1",
            });
        }

        if self.max_choice_runs {
            return Err(error::SimError::InvalidConfig {
                parameter: "max_choice_runs",
                detail: "must be >= 1",
            });
        }

        Ok(())
    }
}

/// Builder configuring bounded exhaustive exploration for a [`Scenario`].
///
/// Automatically enables [`proxy_config::LockObservationMode::WaitAndRelationLocks`].
pub struct ScenarioExplore<'a> {
    scenario: &'a Scenario,
    config: explore::BoundedExhaustiveConfig,
    zero_bounds: ExploreZeroBounds,
    auto_shrink: AutoShrink,
    trace_path: Option<PathBuf>,
    worker_errors: Option<check::WorkerErrorHandling>,
}

impl ScenarioExplore<'_> {
    /// Replaces the full [`explore::BoundedExhaustiveConfig`], clearing any prior invalid bound
    /// recorded by `max_*` setters.
    #[must_use]
    pub const fn config(mut self, config: explore::BoundedExhaustiveConfig) -> Self {
        self.config = config;
        self.zero_bounds = ExploreZeroBounds {
            max_runs: false,
            max_steps: false,
            max_choice_runs: false,
        };
        self
    }

    /// Sets the maximum number of DPOR runs per choice tape.
    ///
    /// Passing `0` records an invalid configuration and returns [`error::SimError::InvalidConfig`]
    /// when [`Self::check`] or [`Self::run`] is invoked.
    #[must_use]
    pub const fn max_runs(mut self, n: usize) -> Self {
        match NonZeroUsize::new(n) {
            Some(nz) => {
                self.config.dpor.max_runs = nz;
                self.zero_bounds.max_runs = false;
            }
            None => self.zero_bounds.max_runs = true,
        }
        self
    }

    /// Sets the maximum number of steps allowed per run.
    ///
    /// Passing `0` records an invalid configuration and returns [`error::SimError::InvalidConfig`]
    /// when [`Self::check`] or [`Self::run`] is invoked.
    #[must_use]
    pub const fn max_steps(mut self, n: usize) -> Self {
        match NonZeroUsize::new(n) {
            Some(nz) => {
                self.config.dpor.max_steps = nz;
                self.zero_bounds.max_steps = false;
            }
            None => self.zero_bounds.max_steps = true,
        }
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
    /// Passing `0` records an invalid configuration and returns [`error::SimError::InvalidConfig`]
    /// when [`Self::check`] or [`Self::run`] is invoked.
    #[must_use]
    pub const fn max_choice_runs(mut self, n: usize) -> Self {
        match NonZeroUsize::new(n) {
            Some(nz) => {
                self.config.choice_bounds.max_runs = nz;
                self.zero_bounds.max_choice_runs = false;
            }
            None => self.zero_bounds.max_choice_runs = true,
        }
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

    /// Automatically runs [`Scenario::shrink`] if exploration discovers a failing run.
    #[must_use]
    pub const fn auto_shrink(mut self) -> Self {
        self.auto_shrink = AutoShrink::Enabled;
        self
    }

    /// Saves the initial failing `.trace` v1 JSON file to `path` when exploration stops on a
    /// failure (before any `auto_shrink()` pass runs).
    #[must_use]
    pub fn save_trace(mut self, path: impl Into<PathBuf>) -> Self {
        self.trace_path = Some(path.into());
        self
    }

    /// Configures how [`Self::check`] and [`Self::run`] handle worker errors.
    ///
    /// [`Self::check`] defaults to [`check::WorkerErrorHandling::Fail`], while [`Self::run`]
    /// defaults to [`check::WorkerErrorHandling::Ignore`] so callers can inspect
    /// [`sim::SimOutcome::failed_workers`] unless overridden here.
    #[must_use]
    pub const fn worker_errors(mut self, handling: check::WorkerErrorHandling) -> Self {
        self.worker_errors = Some(handling);
        self
    }

    /// Allows worker errors to reach the [`Self::check`] or [`Self::run`] closure instead of
    /// failing immediately.
    #[must_use]
    pub const fn allow_worker_errors(mut self) -> Self {
        self.worker_errors = Some(check::WorkerErrorHandling::Ignore);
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
            .worker_errors
            .unwrap_or(check::WorkerErrorHandling::Fail);
        let invariant = Arc::new(invariant);
        let check_err: Arc<Mutex<Option<error::SimError>>> = Arc::new(Mutex::new(None));
        let check_err_slot = Arc::clone(&check_err);

        self.run_inner(
            move |outcome| {
                let upstream = upstream.clone();
                let invariant = Arc::clone(&invariant);
                let check_err_slot = Arc::clone(&check_err_slot);
                async move {
                    match check::evaluate_check(outcome, upstream, worker_errors, &*invariant).await
                    {
                        Ok(status) => status,
                        Err(err) => {
                            let mut guard = check_err_slot
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner);
                            if guard.is_none() {
                                *guard = Some(err);
                            }
                            sweep::InvariantStatus::Violated(String::new())
                        }
                    }
                }
            },
            check::WorkerErrorHandling::Ignore,
            Some(check_err),
        )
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
            .worker_errors
            .unwrap_or(check::WorkerErrorHandling::Ignore);

        self.run_inner(invariant, worker_errors, None).await
    }

    async fn run_inner<Inv, InvFut>(
        self,
        invariant: Inv,
        worker_errors: check::WorkerErrorHandling,
        check_err: Option<Arc<Mutex<Option<error::SimError>>>>,
    ) -> Result<ScenarioExploreOutcome, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = sweep::InvariantStatus> + Send,
    {
        self.zero_bounds.validate()?;

        let runner = explore::BoundedExhaustiveRunner::new(self.config);
        let eval_inv =
            |outcome: sim::SimOutcome| eval_run_invariant(&invariant, worker_errors, outcome);
        let outcome = runner
            .run_async(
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
                |outcome| eval_inv(outcome.clone()),
            )
            .await?;

        if let Some(err) = take_check_error(check_err.as_ref()) {
            return Err(err);
        }

        let failing_trace = match &outcome {
            explore::BoundedExhaustiveOutcome::FailureFound { outcome, .. } => {
                Some(&outcome.broker.trace)
            }
            explore::BoundedExhaustiveOutcome::AllPassed { .. } => None,
        };

        save_trace_if_set(self.trace_path.as_deref(), failing_trace).await?;

        let shrunk = match (&self.auto_shrink, failing_trace) {
            (AutoShrink::Enabled, Some(recorded)) => Some(
                self.scenario
                    .shrink_with_lock_observation(
                        recorded,
                        proxy_config::LockObservationMode::WaitAndRelationLocks,
                        eval_inv,
                    )
                    .await?,
            ),
            _ => None,
        };

        Ok(ScenarioExploreOutcome {
            explore: outcome,
            shrunk,
        })
    }
}

/// Outcome returned by [`ScenarioFuzz::run`] and [`ScenarioFuzz::check`], pairing the fuzzing
/// verdict with an optional delta-debugged report when auto-shrinking is enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScenarioFuzzOutcome {
    /// Result of the coverage-guided fuzzing run.
    pub fuzz: fuzz::CoverageGuidedOutcome,
    /// Minimized candidate report when `auto_shrink()` ran after a failure.
    pub shrunk: Option<core_shrink::ShrinkReport>,
}

/// Builder configuring coverage-guided fuzzing for a [`Scenario`].
pub struct ScenarioFuzz<'a> {
    scenario: &'a Scenario,
    config: coverage::CoverageGuidedConfig,
    max_iterations_zero: bool,
    auto_shrink: AutoShrink,
    trace_path: Option<PathBuf>,
    worker_errors: Option<check::WorkerErrorHandling>,
}

impl ScenarioFuzz<'_> {
    /// Replaces the full [`coverage::CoverageGuidedConfig`], clearing any prior invalid
    /// `max_iterations(0)` marker.
    #[must_use]
    pub fn config(mut self, config: coverage::CoverageGuidedConfig) -> Self {
        self.config = config;
        self.max_iterations_zero = false;
        self
    }

    /// Sets the maximum number of fuzzing iterations.
    ///
    /// Passing `0` records an invalid configuration and returns [`error::SimError::InvalidConfig`]
    /// when [`Self::check`] or [`Self::run`] is invoked.
    #[must_use]
    pub const fn max_iterations(mut self, n: usize) -> Self {
        match NonZeroUsize::new(n) {
            Some(nz) => {
                self.config.max_iterations = nz;
                self.max_iterations_zero = false;
            }
            None => self.max_iterations_zero = true,
        }
        self
    }

    /// Automatically runs [`Scenario::shrink`] if fuzzing discovers a failing run.
    #[must_use]
    pub const fn auto_shrink(mut self) -> Self {
        self.auto_shrink = AutoShrink::Enabled;
        self
    }

    /// Saves the failing `.trace` v1 JSON file to `path` when fuzzing stops on a failure (before
    /// any `auto_shrink()` pass runs).
    #[must_use]
    pub fn save_trace(mut self, path: impl Into<PathBuf>) -> Self {
        self.trace_path = Some(path.into());
        self
    }

    /// Configures how [`Self::check`] and [`Self::run`] handle worker errors.
    ///
    /// [`Self::check`] defaults to [`check::WorkerErrorHandling::Fail`], while [`Self::run`]
    /// defaults to [`check::WorkerErrorHandling::Ignore`] so callers can inspect
    /// [`sim::SimOutcome::failed_workers`] unless overridden here.
    #[must_use]
    pub const fn worker_errors(mut self, handling: check::WorkerErrorHandling) -> Self {
        self.worker_errors = Some(handling);
        self
    }

    /// Allows worker errors to reach the [`Self::check`] or [`Self::run`] closure instead of
    /// failing immediately.
    #[must_use]
    pub const fn allow_worker_errors(mut self) -> Self {
        self.worker_errors = Some(check::WorkerErrorHandling::Ignore);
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
            .worker_errors
            .unwrap_or(check::WorkerErrorHandling::Fail);
        let invariant = Arc::new(invariant);
        let check_err: Arc<Mutex<Option<error::SimError>>> = Arc::new(Mutex::new(None));
        let check_err_slot = Arc::clone(&check_err);

        self.run_inner(
            move |outcome| {
                let upstream = upstream.clone();
                let invariant = Arc::clone(&invariant);
                let check_err_slot = Arc::clone(&check_err_slot);
                async move {
                    match check::evaluate_check(outcome, upstream, worker_errors, &*invariant).await
                    {
                        Ok(status) => status,
                        Err(err) => {
                            let mut guard = check_err_slot
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner);
                            if guard.is_none() {
                                *guard = Some(err);
                            }
                            sweep::InvariantStatus::Violated(String::new())
                        }
                    }
                }
            },
            check::WorkerErrorHandling::Ignore,
            Some(check_err),
        )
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
            .worker_errors
            .unwrap_or(check::WorkerErrorHandling::Ignore);

        self.run_inner(invariant, worker_errors, None).await
    }

    async fn run_inner<Inv, InvFut>(
        self,
        invariant: Inv,
        worker_errors: check::WorkerErrorHandling,
        check_err: Option<Arc<Mutex<Option<error::SimError>>>>,
    ) -> Result<ScenarioFuzzOutcome, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = sweep::InvariantStatus> + Send,
    {
        if self.max_iterations_zero {
            return Err(error::SimError::InvalidConfig {
                parameter: "max_iterations",
                detail: "must be >= 1",
            });
        }

        let runner = fuzz::CoverageGuidedRunner::new(self.config);
        let eval_inv =
            |outcome: sim::SimOutcome| eval_run_invariant(&invariant, worker_errors, outcome);
        let outcome = runner
            .run_async(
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
                |outcome| eval_inv(outcome.clone()),
            )
            .await?;

        if let Some(err) = take_check_error(check_err.as_ref()) {
            return Err(err);
        }

        let failing_trace = match &outcome {
            fuzz::CoverageGuidedOutcome::FailureFound { outcome, .. } => {
                Some(&outcome.broker.trace)
            }
            fuzz::CoverageGuidedOutcome::AllPassed { .. } => None,
        };

        save_trace_if_set(self.trace_path.as_deref(), failing_trace).await?;

        let shrunk = match (&self.auto_shrink, failing_trace) {
            (AutoShrink::Enabled, Some(recorded)) => {
                Some(self.scenario.shrink(recorded, eval_inv).await?)
            }
            _ => None,
        };

        Ok(ScenarioFuzzOutcome {
            fuzz: outcome,
            shrunk,
        })
    }
}

async fn eval_run_invariant<Inv, InvFut>(
    invariant: &Inv,
    worker_errors: check::WorkerErrorHandling,
    outcome: sim::SimOutcome,
) -> sweep::InvariantStatus
where
    Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
    InvFut: Future<Output = sweep::InvariantStatus> + Send,
{
    if worker_errors == check::WorkerErrorHandling::Fail
        && let Some((worker, err)) = outcome.failed_workers().next()
    {
        return sweep::InvariantStatus::Violated(format!("{worker} failed: {err}"));
    }

    invariant(outcome).await
}

fn take_check_error(slot: Option<&Arc<Mutex<Option<error::SimError>>>>) -> Option<error::SimError> {
    slot?.lock().unwrap_or_else(PoisonError::into_inner).take()
}

async fn save_trace_if_set(
    trace_path: Option<&Path>,
    failing_trace: Option<&trace::Trace>,
) -> Result<(), error::SimError> {
    if let (Some(path), Some(recorded)) = (trace_path, failing_trace) {
        let json = recorded.to_json()?;
        let dest = path.to_path_buf();

        tokio::task::spawn_blocking(move || write_trace_atomic(&dest, json.as_bytes()))
            .await
            .map_err(|err| error::SimError::Io(std::io::Error::other(err)))??;
    }

    Ok(())
}

static TRACE_WRITE_SEQ: AtomicU64 = AtomicU64::new(0);

fn write_trace_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    let parent = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("trace");
    let seq = TRACE_WRITE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{name}.{}.{seq}.tmp", std::process::id()));

    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)?;

    let write_res = file.write_all(bytes).and_then(|()| file.sync_all());
    drop(file);

    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }

    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use pgsim_core::{fault, ids, policy};

    use super::*;
    use crate::test_support;

    fn scenario() -> Scenario {
        Scenario::try_new("postgres://postgres@127.0.0.1:5432/postgres").unwrap()
    }

    #[tokio::test]
    async fn explore_zero_bounds_return_invalid_config_and_can_be_overridden() {
        let s = scenario();

        for (builder, expected_param) in [
            (s.explore().max_runs(0), "max_runs"),
            (s.explore().max_steps(0), "max_steps"),
            (s.explore().max_choice_runs(0), "max_choice_runs"),
        ] {
            let err = builder
                .run(|_| async { sweep::InvariantStatus::Held })
                .await
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    error::SimError::InvalidConfig { parameter, .. } if parameter == expected_param
                ),
                "expected InvalidConfig for {expected_param}, got {err:?}"
            );
        }

        // check() also rejects zero bounds.
        let err = s
            .explore()
            .max_runs(0)
            .check(|_| async { Ok::<_, error::SimError>(()) })
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            error::SimError::InvalidConfig {
                parameter: "max_runs",
                ..
            }
        ));

        // Subsequent non-zero setters and config() clear zero markers.
        let fixed_setter = s.explore().max_runs(0).max_runs(4);
        assert!(fixed_setter.zero_bounds.validate().is_ok());

        let fixed_cfg = s
            .explore()
            .max_runs(0)
            .max_steps(0)
            .max_choice_runs(0)
            .config(explore::BoundedExhaustiveConfig::default());
        assert!(fixed_cfg.zero_bounds.validate().is_ok());
    }

    #[tokio::test]
    async fn fuzz_zero_max_iterations_returns_invalid_config_and_can_be_overridden() {
        let s = scenario();

        let err = s
            .fuzz()
            .max_iterations(0)
            .run(|_| async { sweep::InvariantStatus::Held })
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            error::SimError::InvalidConfig {
                parameter: "max_iterations",
                ..
            }
        ));

        let err = s
            .fuzz()
            .max_iterations(0)
            .check(|_| async { Ok::<_, error::SimError>(()) })
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            error::SimError::InvalidConfig {
                parameter: "max_iterations",
                ..
            }
        ));

        let fixed_setter = s.fuzz().max_iterations(0).max_iterations(3);
        assert!(!fixed_setter.max_iterations_zero);

        let fixed_cfg = s
            .fuzz()
            .max_iterations(0)
            .config(coverage::CoverageGuidedConfig::new(ids::Seed(1)));
        assert!(!fixed_cfg.max_iterations_zero);
    }

    #[tokio::test]
    async fn eval_run_invariant_honors_worker_error_handling() {
        let mut outcome = test_support::stub_outcome(
            policy::ExplorationMode::ExhaustiveFaults,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        outcome.worker_results.insert(
            ids::WorkerId(1),
            sim::WorkerResult::Failed("boom".to_owned()),
        );

        let fail_inv = |_out: sim::SimOutcome| async {
            panic!("invariant closure must not run when WorkerErrorHandling::Fail");
            #[allow(unreachable_code)]
            sweep::InvariantStatus::Held
        };
        assert_eq!(
            eval_run_invariant(&fail_inv, check::WorkerErrorHandling::Fail, outcome.clone()).await,
            sweep::InvariantStatus::Violated("w1 failed: boom".to_owned())
        );

        let ignore_inv = |out: sim::SimOutcome| async move {
            assert!(!out.all_workers_ok());
            sweep::InvariantStatus::Held
        };
        assert_eq!(
            eval_run_invariant(&ignore_inv, check::WorkerErrorHandling::Ignore, outcome).await,
            sweep::InvariantStatus::Held
        );
    }
}
