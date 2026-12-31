//! High-level typestate [`Scenario`] facade driving runs, sweeps, exploration, fuzzing,
//! shrinking, and trace replay from one worker definition.

use std::{
    collections::BTreeSet,
    fmt,
    future::Future,
    marker::PhantomData,
    net::SocketAddr,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use pgsim_core::{clock, effect, error as core_error, fault, ids, policy::pct, trace};
use pgsim_proxy::{
    config as proxy_config,
    pg_control::{self, ControlBackend as _},
    tls,
};
use pgwire_core::limits;

use crate::{
    check, config, error, explore as crate_explore, shrink as crate_shrink, sim, suite, trace_io,
    worker,
};

mod explore;
mod fuzz;
mod replay;
mod replay_suite;
mod run;
mod shrink;
mod sweep;

pub use self::{
    explore::ScenarioExplore,
    fuzz::ScenarioFuzz,
    replay::{ReplayDivergence, ScenarioReplay},
    replay_suite::{ScenarioReplaySuite, SuiteStopPolicy},
    run::ScenarioRun,
    shrink::ScenarioShrink,
    sweep::{ScenarioSweep, SweepConfig},
};

/// Typestate marker for a [`Scenario`] with no workers registered yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Empty;

/// Typestate marker for a [`Scenario`] with at least one worker registered.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Ready;

/// Boxed future returned by a repeatable [`Scenario`] worker factory.
type WorkerFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>>;

/// Repeatable worker factory cloned into each fresh [`sim::SimBuilder`] run.
type SharedWorkerFactory = Arc<dyn Fn(worker::WorkerHandle) -> WorkerFuture + Send + Sync>;

/// Reusable multi-worker simulation scenario supporting one-shot runs, declarative fault rules,
/// single-fault sweeps, bounded DPOR exploration, coverage-guided fuzzing, shrinking, and replay.
///
/// Registering at least one worker transitions `Scenario<Empty>` to `Scenario<Ready>`, making
/// zero-worker scenarios unrepresentable at compile time on execution methods.
pub struct Scenario<S = Ready> {
    config: config::SimConfig,
    setup_sql: Option<String>,
    fault_policy: fault::FaultPolicy,
    pct: pct::PctOptions,
    workers: Vec<(ids::WorkerId, SharedWorkerFactory)>,
    _state: PhantomData<S>,
}

impl<S> Clone for Scenario<S> {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            setup_sql: self.setup_sql.clone(),
            fault_policy: self.fault_policy,
            pct: self.pct,
            workers: self.workers.clone(),
            _state: PhantomData,
        }
    }
}

impl<S> fmt::Debug for Scenario<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let worker_ids: Vec<ids::WorkerId> = self.workers.iter().map(|(id, _)| *id).collect();
        f.debug_struct("Scenario")
            .field("config", &self.config)
            .field("has_setup_sql", &self.setup_sql.is_some())
            .field("fault_policy", &self.fault_policy)
            .field("pct", &self.pct)
            .field("workers", &worker_ids)
            .finish()
    }
}

impl Scenario<Empty> {
    /// Creates an empty scenario targeting a parsed upstream PostgreSQL endpoint.
    #[must_use]
    pub fn new(upstream: proxy_config::UpstreamEndpoint) -> Self {
        Self::from_config(config::SimConfig::new(upstream))
    }

    /// Parses `url` and creates an empty scenario.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if `url` is not a valid PostgreSQL URL.
    pub fn connect(url: &str) -> Result<Self, error::SimError> {
        let cfg = config::SimConfig::try_new(url)?;

        Ok(Self::from_config(cfg))
    }

    /// Creates an empty scenario initialized from an explicit [`config::SimConfig`].
    #[must_use]
    pub fn from_config(config: config::SimConfig) -> Self {
        Self {
            config,
            setup_sql: None,
            fault_policy: fault::FaultPolicy::strict(),
            pct: pct::PctOptions::default(),
            workers: Vec::new(),
            _state: PhantomData,
        }
    }
}

impl<S> Scenario<S> {
    /// Sets the deterministic seed used for scheduling and trace recording.
    #[must_use]
    pub fn seed(mut self, seed: impl Into<ids::Seed>) -> Self {
        self.config.seed = seed.into();
        self
    }

    /// Sets SQL statements executed once on a direct control connection at the start of each
    /// invocation of `run`, `explore`, `sweep`, `fuzz`, `replay`, or `shrink`.
    ///
    /// Statements are not cached across separate mode calls on the same [`Scenario`].
    #[must_use]
    pub fn setup_sql(mut self, sql: impl Into<String>) -> Self {
        self.setup_sql = Some(sql.into());
        self
    }

    /// Sets SQL statements executed on the control connection before each run starts.
    #[must_use]
    pub fn reset_sql(mut self, sql: impl Into<String>) -> Self {
        self.config.reset_sql = Some(sql.into());
        self
    }

    /// Overrides the local address on which the proxy binds.
    #[must_use]
    pub const fn listen_addr(mut self, addr: SocketAddr) -> Self {
        self.config.proxy.listen_addr = addr;
        self
    }

    /// Configures wire framing limits enforced on every proxied connection.
    #[must_use]
    pub const fn frame_limits(mut self, limits: limits::FrameLimits) -> Self {
        self.config.proxy.frame_limits = limits;
        self
    }

    /// Configures a [`config::SimConfig`] mutation via closure while preserving proxy, seed,
    /// clock, attribution, TLS, reset SQL, isolation, and external-fault settings.
    ///
    /// Note: execution builders (`run`, `explore`, `sweep`, `fuzz`, `replay`, `shrink`) select
    /// `config.mode` automatically for each mode rather than using `config.mode` set here.
    #[must_use]
    pub fn with_config(mut self, f: impl FnOnce(config::SimConfig) -> config::SimConfig) -> Self {
        self.config = f(self.config);
        self
    }

    /// Overrides the isolation level reported to fault-gating policies.
    #[must_use]
    pub const fn isolation(mut self, level: fault::IsolationLevel) -> Self {
        self.config.isolation_override = Some(level);
        self
    }

    /// Sets the default [`fault::FaultPolicy`] inherited by `run`, `sweep`, `fuzz`, `replay`, and
    /// `shrink`.
    #[must_use]
    pub const fn fault_policy(mut self, policy: fault::FaultPolicy) -> Self {
        self.fault_policy = policy;
        self
    }

    /// Appends a scheduled external side-effect fault inherited by `run`, `explore`, `sweep`, and
    /// `fuzz`.
    ///
    /// `replay` and `shrink` replace this plan with the recorded trace's external-fault plan.
    #[must_use]
    pub fn external_fault(mut self, fault: effect::ScheduledExternalFault) -> Self {
        self.config.external_faults.push(fault);
        self
    }

    /// Replaces the scheduled external side-effect fault plan for this scenario.
    #[must_use]
    pub fn external_faults(mut self, plan: effect::ExternalFaultPlan) -> Self {
        self.config.external_faults = plan;
        self
    }

    /// Configures default PCT scheduler bounds inherited by `run`, `sweep`, `replay` (fallback),
    /// and `shrink`.
    #[must_use]
    pub const fn pct(mut self, options: pct::PctOptions) -> Self {
        self.pct = options;
        self
    }

    /// Configures lock observation mode (`WaitOnly` or `WaitAndRelationLocks`).
    #[must_use]
    pub const fn lock_observation(mut self, mode: proxy_config::LockObservationMode) -> Self {
        self.config.proxy.lock_observation = mode;
        self
    }

    /// Configures how `pgsim-proxy` attributes accepted client connections to logical workers.
    #[must_use]
    pub const fn attribution(mut self, mode: proxy_config::AttributionMode) -> Self {
        self.config.proxy.attribution = mode;
        self
    }

    /// Configures whether SQL time functions use wall-clock time or a deterministic virtual clock.
    #[must_use]
    pub const fn clock(mut self, policy: clock::ClockPolicy) -> Self {
        self.config.proxy.clock = policy;
        self
    }

    /// Enables a deterministic virtual SQL clock configured by `config`.
    #[must_use]
    pub const fn virtual_clock(mut self, config: clock::VirtualClockConfig) -> Self {
        self.config.proxy.clock = clock::ClockPolicy::Virtual(config);
        self
    }

    /// Configures upstream and client TLS policies for proxied and control connections.
    #[must_use]
    pub fn tls(mut self, policy: tls::TlsPolicy) -> Self {
        self.config.proxy.tls = policy;
        self
    }

    /// Configures the maximum wait for terminated backends to leave `pg_stat_activity`.
    #[must_use]
    pub const fn teardown_timeout(mut self, timeout: Duration) -> Self {
        self.config.proxy.timings.teardown_timeout = timeout;
        self
    }

    /// Configures the delay before querying `pg_blocking_pids()` for an active unit.
    #[must_use]
    pub const fn wait_observation_delay(mut self, delay: Duration) -> Self {
        self.config.proxy.timings.wait_observation_delay = delay;
        self
    }

    /// Configures the grace period waiting for an expected forced-prefix or strict scripted
    /// worker to arrive before emitting `ScheduleDiverged`.
    #[must_use]
    pub const fn prefix_arrival_timeout(mut self, timeout: Duration) -> Self {
        self.config.proxy.timings.prefix_arrival_timeout = timeout;
        self
    }

    /// Configures the grace period waiting for other registered, non-parked workers to arrive
    /// before dispatching a non-strict step in `WaitAndRelationLocks` mode.
    #[must_use]
    pub const fn step_arrival_timeout(mut self, timeout: Duration) -> Self {
        self.config.proxy.timings.step_arrival_timeout = timeout;
        self
    }

    /// Registers a repeatable async worker under the next unused [`ids::WorkerId`] starting from
    /// `1`, transitioning the scenario to [`Ready`].
    #[must_use]
    pub fn worker<Fun, Fut>(mut self, func: Fun) -> Scenario<Ready>
    where
        Fun: Fn(worker::WorkerHandle) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), error::WorkerError>> + Send + 'static,
    {
        let id = self.next_worker_id();
        self.push_worker(id, func);

        self.into_ready()
    }

    /// Registers `count` symmetric repeatable async workers under sequential unused
    /// [`ids::WorkerId`]s starting from the next unused ID (or `1` when none are registered).
    #[must_use]
    pub fn workers<Fun, Fut>(mut self, count: NonZeroUsize, func: Fun) -> Scenario<Ready>
    where
        Fun: Fn(worker::WorkerHandle) -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = Result<(), error::WorkerError>> + Send + 'static,
    {
        for _ in 0..count.get() {
            let id = self.next_worker_id();
            self.push_worker(id, func.clone());
        }

        self.into_ready()
    }

    /// Registers a repeatable async worker under an explicit [`ids::WorkerId`].
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::DuplicateWorker`] immediately if `id` is already registered.
    pub fn worker_at<Fun, Fut>(
        mut self,
        id: impl Into<ids::WorkerId>,
        func: Fun,
    ) -> Result<Scenario<Ready>, error::SimError>
    where
        Fun: Fn(worker::WorkerHandle) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), error::WorkerError>> + Send + 'static,
    {
        let worker_id = id.into();

        if self
            .workers
            .iter()
            .any(|(existing, _)| *existing == worker_id)
        {
            return Err(error::SimError::DuplicateWorker(worker_id));
        }

        self.push_worker(worker_id, func);

        Ok(self.into_ready())
    }

    fn push_worker<Fun, Fut>(&mut self, id: ids::WorkerId, func: Fun)
    where
        Fun: Fn(worker::WorkerHandle) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), error::WorkerError>> + Send + 'static,
    {
        let factory: SharedWorkerFactory = Arc::new(move |handle| {
            let fut = func(handle);
            Box::pin(async move { fut.await.map_err(|err| err.to_string()) })
        });
        self.workers.push((id, factory));
    }

    fn into_ready(self) -> Scenario<Ready> {
        Scenario {
            config: self.config,
            setup_sql: self.setup_sql,
            fault_policy: self.fault_policy,
            pct: self.pct,
            workers: self.workers,
            _state: PhantomData,
        }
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
}

impl Scenario<Ready> {
    /// Creates a configurable single-run builder implementing [`std::future::IntoFuture`].
    #[must_use]
    pub fn run(&self) -> ScenarioRun<'_> {
        ScenarioRun::new(self)
    }

    /// Creates a bounded exhaustive exploration builder initialized with default bounds that
    /// automatically enables [`proxy_config::LockObservationMode::WaitAndRelationLocks`].
    #[must_use]
    pub fn explore(&self) -> ScenarioExplore<'_> {
        ScenarioExplore::new(self, crate_explore::BoundedExhaustiveConfig::default())
    }

    /// Creates a bounded exhaustive exploration builder initialized from a pre-built `config`.
    ///
    /// Always enables [`proxy_config::LockObservationMode::WaitAndRelationLocks`], overriding the
    /// scenario's lock observation mode. Choice, DPOR, and divergence bounds are taken from
    /// `config`.
    #[must_use]
    pub fn explore_with(
        &self,
        config: crate_explore::BoundedExhaustiveConfig,
    ) -> ScenarioExplore<'_> {
        ScenarioExplore::new(self, config)
    }

    /// Creates a single-fault sweep builder inheriting this scenario's seed, fault policy, and
    /// PCT options.
    #[must_use]
    pub fn sweep(&self) -> ScenarioSweep<'_> {
        ScenarioSweep::new(self, SweepConfig::default().fault_policy(self.fault_policy))
    }

    /// Creates a single-fault sweep builder initialized from a pre-built [`SweepConfig`].
    ///
    /// Overrides the scenario's [`Self::fault_policy`] with `config.fault_policy`, and overrides
    /// [`Self::pct`] when `config.pct` is `Some`.
    #[must_use]
    pub fn sweep_with(&self, config: SweepConfig) -> ScenarioSweep<'_> {
        ScenarioSweep::new(self, config)
    }

    /// Creates a coverage-guided fuzzing builder inheriting this scenario's seed and fault policy.
    #[must_use]
    pub fn fuzz(&self) -> ScenarioFuzz<'_> {
        ScenarioFuzz::new_default(self)
    }

    /// Creates a coverage-guided fuzzing builder initialized from a pre-built `config`.
    ///
    /// Overrides the scenario's [`Self::seed`] with `config.seed`, [`Self::fault_policy`] with
    /// `config.fault.fault_policy`, and schedule mutation bounds (including yield budget and
    /// estimated steps) with `config.schedule`.
    #[must_use]
    pub fn fuzz_with(
        &self,
        config: pgsim_core::policy::coverage::CoverageGuidedConfig,
    ) -> ScenarioFuzz<'_> {
        ScenarioFuzz::from_config(self, config)
    }

    /// Creates a trace-replay builder implementing [`std::future::IntoFuture`].
    #[must_use]
    pub fn replay<'a>(&'a self, recorded: &'a trace::Trace) -> ScenarioReplay<'a> {
        ScenarioReplay::new(self, recorded)
    }

    /// Creates a deterministic trace-suite replay builder for an already-parsed
    /// [`suite::TraceSuite`].
    #[must_use]
    pub fn replay_suite<'a>(&'a self, loaded: &'a suite::TraceSuite) -> ScenarioReplaySuite<'a> {
        ScenarioReplaySuite::from_suite(self, loaded)
    }

    /// Creates a deterministic trace-suite replay builder that loads and validates all `*.trace`
    /// files in `dir` up front before connecting to PostgreSQL or executing `setup_sql`.
    #[must_use]
    pub fn replay_dir<'a>(&'a self, dir: impl AsRef<Path>) -> ScenarioReplaySuite<'a> {
        ScenarioReplaySuite::from_dir(self, dir.as_ref().to_path_buf())
    }

    /// Creates a 4-stage delta-debugging shrink builder for `recorded`.
    #[must_use]
    pub fn shrink<'a>(&'a self, recorded: &'a trace::Trace) -> ScenarioShrink<'a> {
        ScenarioShrink::new(self, recorded)
    }

    pub(super) async fn run_setup_sql_once(&self) -> Result<(), error::SimError> {
        let Some(sql) = self.setup_sql.as_deref() else {
            return Ok(());
        };

        let control = pg_control::ControlPg::connect_with_tls(
            &self.config.proxy.upstream,
            &self.config.proxy.tls.upstream,
        )
        .await?;
        control.reset_sql(sql).await?;

        Ok(())
    }

    pub(super) fn builder(
        &self,
        seed: ids::Seed,
        lock_observation: proxy_config::LockObservationMode,
    ) -> sim::SimBuilder<pct::Pct, fault::NoFaults> {
        self.builder_for_workers(seed, lock_observation, None, self.pct)
    }

    pub(super) fn builder_with_pct(
        &self,
        seed: ids::Seed,
        lock_observation: proxy_config::LockObservationMode,
        pct_options: pct::PctOptions,
    ) -> sim::SimBuilder<pct::Pct, fault::NoFaults> {
        self.builder_for_workers(seed, lock_observation, None, pct_options)
    }

    pub(super) fn builder_for_workers(
        &self,
        seed: ids::Seed,
        lock_observation: proxy_config::LockObservationMode,
        only_workers: Option<&[ids::WorkerId]>,
        pct_options: pct::PctOptions,
    ) -> sim::SimBuilder<pct::Pct, fault::NoFaults> {
        self.builder_for_workers_with_clock(
            seed,
            lock_observation,
            only_workers,
            pct_options,
            self.config.proxy.clock,
        )
    }

    fn base_builder(
        &self,
        seed: ids::Seed,
        lock_observation: proxy_config::LockObservationMode,
        pct_options: pct::PctOptions,
        clock_policy: clock::ClockPolicy,
    ) -> sim::SimBuilder<pct::Pct, fault::NoFaults> {
        let mut cfg = self.config.clone();
        cfg.seed = seed;
        cfg.proxy.lock_observation = lock_observation;
        cfg.proxy.clock = clock_policy;

        let mut builder = sim::SimBuilder::from_config(cfg);

        if pct_options != pct::PctOptions::default() {
            builder = builder.policy(seed, pct::Pct::new(pct_options.to_pct_config(seed)));
        }

        builder
    }

    pub(super) fn builder_for_workers_with_clock(
        &self,
        seed: ids::Seed,
        lock_observation: proxy_config::LockObservationMode,
        only_workers: Option<&[ids::WorkerId]>,
        pct_options: pct::PctOptions,
        clock_policy: clock::ClockPolicy,
    ) -> sim::SimBuilder<pct::Pct, fault::NoFaults> {
        let mut builder = self.base_builder(seed, lock_observation, pct_options, clock_policy);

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

    pub(super) fn builder_for_selected_workers_with_clock(
        &self,
        seed: ids::Seed,
        lock_observation: proxy_config::LockObservationMode,
        selected_workers: SelectedReplayWorkers,
        pct_options: pct::PctOptions,
        clock_policy: clock::ClockPolicy,
    ) -> sim::SimBuilder<pct::Pct, fault::NoFaults> {
        let mut builder = self.base_builder(seed, lock_observation, pct_options, clock_policy);

        for (id, factory) in selected_workers.into_vec() {
            builder = builder.worker(id, move |handle| factory(handle));
        }

        builder
    }

    pub(super) fn check_workers(
        outcome: sim::SimOutcome,
        worker_errors: check::WorkerErrors,
    ) -> Result<sim::SimOutcome, error::SimError> {
        if worker_errors == check::WorkerErrors::Fail
            && let Some((worker, message)) = outcome.failed_workers().next()
        {
            return Err(error::SimError::WorkerFailed {
                worker,
                message: message.to_owned(),
            });
        }

        Ok(outcome)
    }
}

/// Proof-carrying replay worker subset in exact registered scenario order.
pub(super) struct SelectedReplayWorkers(Vec<(ids::WorkerId, SharedWorkerFactory)>);

impl SelectedReplayWorkers {
    /// Validates that every worker ID recorded in a trace is registered on a [`Scenario`] and
    /// selects the matching worker factories in registered order.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Core`] with [`core_error::CoreError::UnknownWorker`] for the
    /// first missing worker ID.
    pub(super) fn parse(
        recorded: &[ids::WorkerId],
        registered: &[(ids::WorkerId, SharedWorkerFactory)],
    ) -> Result<Self, error::SimError> {
        let available: BTreeSet<ids::WorkerId> = registered.iter().map(|(id, _)| *id).collect();

        if let Some(&missing) = recorded.iter().find(|id| !available.contains(id)) {
            return Err(error::SimError::Core(core_error::CoreError::UnknownWorker(
                missing,
            )));
        }

        let wanted: BTreeSet<ids::WorkerId> = recorded.iter().copied().collect();
        let selected = registered
            .iter()
            .filter(|(id, _)| wanted.contains(id))
            .map(|(id, factory)| (*id, Arc::clone(factory)))
            .collect();

        Ok(Self(selected))
    }

    #[cfg(test)]
    pub(super) fn ids(&self) -> Vec<ids::WorkerId> {
        self.0.iter().map(|(id, _)| *id).collect()
    }

    fn into_vec(self) -> Vec<(ids::WorkerId, SharedWorkerFactory)> {
        self.0
    }
}

/// Whether automatic delta-debugging shrinking runs after a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AutoShrink {
    Disabled,
    Enabled,
}

/// Shared execution options for `explore`, `sweep`, and `fuzz` builders.
#[derive(Debug, Clone)]
pub(super) struct RunOptions {
    pub(super) auto_shrink: AutoShrink,
    pub(super) trace_path: Option<PathBuf>,
    pub(super) worker_errors: check::WorkerErrors,
}

impl RunOptions {
    pub(super) const fn new() -> Self {
        Self {
            auto_shrink: AutoShrink::Disabled,
            trace_path: None,
            worker_errors: check::WorkerErrors::Fail,
        }
    }
}

impl Default for RunOptions {
    fn default() -> Self {
        Self::new()
    }
}

/// Effective runtime overrides preserved while running delta-debugging auto-shrink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ShrinkContext {
    pub(super) lock_observation: proxy_config::LockObservationMode,
    pub(super) fault_policy: fault::FaultPolicy,
    pub(super) pct_options: pct::PctOptions,
    pub(super) estimated_steps: ids::EstimatedSteps,
    pub(super) clock: clock::ClockPolicy,
}

/// Shared invariant evaluator avoiding `SimOutcome` cloning when worker-error checking
/// short-circuits.
pub(super) struct CheckEvaluator<Inv> {
    upstream: proxy_config::UpstreamEndpoint,
    upstream_tls: tls::UpstreamTls,
    worker_errors: check::WorkerErrors,
    invariant: std::sync::Arc<Inv>,
}

impl<Inv, InvFut> CheckEvaluator<Inv>
where
    Inv: Fn(check::CheckContext) -> InvFut + Send + Sync,
    InvFut: Future<Output = check::CheckResult> + Send,
{
    pub(super) async fn eval_owned(
        &self,
        outcome: sim::SimOutcome,
    ) -> Result<crate::sweep::InvariantStatus, error::SimError> {
        check::evaluate_check(
            outcome,
            self.upstream.clone(),
            self.upstream_tls.clone(),
            self.worker_errors,
            &*self.invariant,
        )
        .await
    }

    pub(super) fn eval_ref(
        &self,
        outcome: &sim::SimOutcome,
    ) -> impl Future<Output = Result<crate::sweep::InvariantStatus, error::SimError>>
    + Send
    + use<Inv, InvFut> {
        let short_circuit = check::check_worker_errors(outcome, self.worker_errors);
        let owned = short_circuit.is_none().then(|| outcome.clone());
        let upstream = self.upstream.clone();
        let upstream_tls = self.upstream_tls.clone();
        let invariant = std::sync::Arc::clone(&self.invariant);

        async move {
            if let Some(status) = short_circuit {
                return Ok(status);
            }

            let Some(outcome) = owned else {
                return Ok(crate::sweep::InvariantStatus::Held);
            };

            check::invoke_check(outcome, upstream, upstream_tls, &*invariant).await
        }
    }
}

impl Scenario<Ready> {
    /// Builds a shared invariant evaluator reusing one `Arc`-wrapped closure across exploration,
    /// fuzz, sweep, and shrink builders.
    pub(super) fn check_evaluator<Inv>(
        &self,
        worker_errors: check::WorkerErrors,
        invariant: Inv,
    ) -> CheckEvaluator<Inv> {
        CheckEvaluator {
            upstream: self.config.proxy.upstream.clone(),
            upstream_tls: self.config.proxy.tls.upstream.clone(),
            worker_errors,
            invariant: std::sync::Arc::new(invariant),
        }
    }
}

/// Saves the failing trace (if configured) and runs optional delta-debugging auto-shrink,
/// overwriting `trace_path` with the minimized trace only when a strictly smaller reproducing trace
/// is captured.
pub(super) async fn finalize_failing_run<Inv, InvFut>(
    scenario: &Scenario<Ready>,
    shrink_ctx: ShrinkContext,
    options: &RunOptions,
    failing_trace: Option<&trace::Trace>,
    evaluator: &CheckEvaluator<Inv>,
) -> Result<(Option<crate_shrink::ShrinkOutcome>, Option<PathBuf>), error::SimError>
where
    Inv: Fn(check::CheckContext) -> InvFut + Send + Sync,
    InvFut: Future<Output = check::CheckResult> + Send,
{
    let trace_path = options.trace_path.as_deref();
    let mut saved_path = trace_io::save_trace_if_set(trace_path, failing_trace).await?;

    let shrunk = match (options.auto_shrink, failing_trace) {
        (AutoShrink::Enabled, Some(recorded)) => {
            let outcome =
                shrink::shrink_with_lock_observation(scenario, recorded, shrink_ctx, |outcome| {
                    evaluator.eval_owned(outcome)
                })
                .await?;

            if let Some(minimized) = outcome.minimized_trace()
                && let Some(updated_path) =
                    trace_io::save_trace_if_set(trace_path, Some(minimized)).await?
            {
                saved_path = Some(updated_path);
            }

            Some(outcome)
        }
        _ => None,
    };

    Ok((shrunk, saved_path))
}

#[cfg(test)]
mod tests {
    use pgsim_core::{
        fault, ids,
        policy::{self, coverage},
        shrink as core_shrink,
    };

    use super::*;
    use crate::{explore as crate_explore, fuzz as crate_fuzz, sweep as crate_sweep, test_support};

    fn ready_scenario() -> Scenario<Ready> {
        Scenario::connect("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
            .worker(|_| async { Ok(()) })
    }

    #[test]
    fn worker_at_rejects_duplicate_ids_immediately() {
        let s = Scenario::connect("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
            .worker_at(1u32, |_| async { Ok(()) })
            .unwrap();

        let err = s.worker_at(1u32, |_| async { Ok(()) }).unwrap_err();
        assert!(matches!(
            err,
            error::SimError::DuplicateWorker(ids::WorkerId(1))
        ));
    }

    #[test]
    fn scenario_and_builder_setters_update_configs_and_inherit_fault_policy() {
        let cfg = config::SimConfig::try_new("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
            .with_seed(ids::Seed(55));
        let budget = ids::YieldBudget::new(3).unwrap();
        let teardown = Duration::from_secs(7);
        let wait_delay = Duration::from_millis(25);
        let prefix_timeout = Duration::from_millis(90);

        let s = Scenario::from_config(cfg)
            .setup_sql("CREATE TABLE t (id int);")
            .fault_policy(fault::FaultPolicy::permissive())
            .pct(
                pct::PctOptions::new()
                    .max_preemptions(5u32)
                    .yield_budget(budget),
            )
            .teardown_timeout(teardown)
            .wait_observation_delay(wait_delay)
            .prefix_arrival_timeout(prefix_timeout)
            .worker(|_| async { Ok(()) });

        assert_eq!(s.config.seed, ids::Seed(55));
        assert_eq!(s.setup_sql.as_deref(), Some("CREATE TABLE t (id int);"));
        assert_eq!(s.fault_policy, fault::FaultPolicy::permissive());
        assert_eq!(s.pct.max_preemptions, ids::PreemptionBound(5));
        assert_eq!(s.pct.yield_budget, budget);
        assert_eq!(s.config.proxy.timings.teardown_timeout, teardown);
        assert_eq!(s.config.proxy.timings.wait_observation_delay, wait_delay);
        assert_eq!(
            s.config.proxy.timings.prefix_arrival_timeout,
            prefix_timeout
        );

        let sweep_builder = s
            .sweep()
            .fault_policy(fault::FaultPolicy::strict())
            .target(
                fault::SiteFilter::all()
                    .workers([2u32])
                    .site_kinds([fault::SiteKind::CommitBoundary])
                    .sql_list(["SELECT 1", "UPDATE t SET x = 1"]),
            )
            .limit(fault::SweepLimit::prefix(crate::nz!(4)));
        assert_eq!(
            sweep_builder.config.fault_policy,
            fault::FaultPolicy::strict()
        );
        assert_eq!(
            s.sweep().config.fault_policy,
            fault::FaultPolicy::permissive()
        );

        let explore_builder = s.explore().max_preemptions(5u32).unbounded_preemptions();
        assert_eq!(explore_builder.config.dpor.max_preemptions, None);

        let _run_builder = s
            .run()
            .faults([fault::FaultRule::new(fault::FaultKind::DeadlockDetected).with_worker(1u32)]);
        assert!(
            sweep_builder
                .config
                .filter
                .site
                .workers
                .contains(&ids::WorkerId(2))
        );
        assert!(
            sweep_builder
                .config
                .filter
                .site
                .site_kinds
                .contains(&fault::SiteKind::CommitBoundary)
        );
        assert_eq!(sweep_builder.config.filter.site.sql_fingerprints.len(), 2);
        assert_eq!(
            sweep_builder.config.filter.limit,
            fault::SweepLimit::prefix(crate::nz!(4))
        );

        let fuzz_builder = s
            .fuzz()
            .faults(coverage::FuzzFaults::up_to_per_run(
                crate::nz!(3),
                fault::FaultKind::DeadlockDetected,
            ))
            .initial_seeds(2)
            .schedule(
                coverage::ScheduleMutationConfig::new()
                    .with_max_preemption_bound(ids::PreemptionBound(6))
                    .with_max_yield_budget(budget),
            );
        assert_eq!(
            fuzz_builder.config.fault.fault_policy,
            fault::FaultPolicy::permissive(),
            "Scenario::fuzz must inherit scenario.fault_policy"
        );
        assert_eq!(fuzz_builder.config.fault.faults.max_per_run(), 3);
        assert_eq!(
            fuzz_builder.config.fault.faults.kinds(),
            Some(fault::FaultSet::only(fault::FaultKind::DeadlockDetected))
        );
        assert_eq!(fuzz_builder.config.initial_seeds, 2);
        assert_eq!(
            fuzz_builder.config.schedule.max_preemption_bound,
            ids::PreemptionBound(6)
        );
        assert_eq!(fuzz_builder.config.schedule.max_yield_budget, budget);
    }

    #[test]
    fn unified_outcomes_and_assertions_report_expected_state() {
        let _ = ready_scenario();
        let initial_outcome = test_support::stub_outcome(
            policy::ExplorationMode::ExhaustiveFaults,
            vec![ids::WorkerId(1), ids::WorkerId(2)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        let min_outcome = test_support::stub_outcome(
            policy::ExplorationMode::ExhaustiveFaults,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        let min_trace = min_outcome.trace().clone();
        let mut shrinker = core_shrink::ScenarioShrinker::new(
            core_shrink::ShrinkCandidate::from_trace(&min_trace),
        );
        let report = loop {
            match shrinker.next_step() {
                core_shrink::ShrinkStep::Evaluate(_) => {
                    shrinker.record_outcome(core_shrink::TestOutcome::ReproducesFailure);
                }
                core_shrink::ShrinkStep::Done(report) => break report,
                other => panic!("unexpected shrink step: {other:?}"),
            }
        };
        let expected_initial = report.initial_size;
        let expected_final = report.final_size;
        let expected_evals = report.evaluations;
        let shrink_outcome =
            crate_shrink::ShrinkOutcome::reproduced_outcome(report, Some(min_trace.clone()));

        assert!(shrink_outcome.reproduced());
        assert_eq!(
            shrink_outcome.reproduction(),
            crate_shrink::ReproductionStatus::Reproduced
        );

        assert_eq!(shrink_outcome.initial_size(), expected_initial);
        assert_eq!(shrink_outcome.final_size(), expected_final);
        assert_eq!(shrink_outcome.evaluations(), expected_evals);
        assert_eq!(shrink_outcome.minimal(), &shrink_outcome.report().minimal);
        assert_eq!(shrink_outcome.trace(), Some(&min_trace));

        let saved_path = PathBuf::from("out.trace");
        let sweep_fail = crate_sweep::SweepOutcome::FailureFound {
            fault: fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::AmbiguousCommit,
            },
            outcome: Box::new(initial_outcome.clone()),
            reason: "dup".to_owned(),
            faults_tested: 1,
            shrunk: Some(Box::new(shrink_outcome.clone())),
            trace_path: Some(saved_path.clone()),
        };
        sweep_fail.assert_failed();
        assert!(!sweep_fail.is_passed());
        assert_eq!(sweep_fail.failure_reason(), Some("dup"));
        assert_eq!(sweep_fail.failing_trace(), Some(&min_trace));
        assert_eq!(sweep_fail.trace_path(), Some(saved_path.as_path()));
        assert_eq!(sweep_fail.shrunk(), Some(&shrink_outcome));

        let sweep_pass = crate_sweep::SweepOutcome::AllPassed {
            baseline: Box::new(initial_outcome.clone()),
            faults_tested: 2,
        };
        sweep_pass.assert_passed();
        assert!(sweep_pass.is_passed());
        assert_eq!(sweep_pass.failure_reason(), None);
        assert_eq!(sweep_pass.failing_trace(), None);
        assert_eq!(sweep_pass.trace_path(), None);

        let explore_fail = crate_explore::ExploreOutcome::FailureFound {
            run_index: 0,
            choices: Vec::new(),
            outcome: Box::new(initial_outcome.clone()),
            reason: "skew".to_owned(),
            shrunk: Some(Box::new(shrink_outcome.clone())),
            trace_path: Some(saved_path.clone()),
        };
        explore_fail.assert_failed();
        assert_eq!(explore_fail.failure_reason(), Some("skew"));
        assert_eq!(explore_fail.failing_trace(), Some(&min_trace));
        assert_eq!(explore_fail.trace_path(), Some(saved_path.as_path()));

        let fuzz_fail = crate_fuzz::FuzzOutcome::FailureFound {
            run_index: 1,
            input: coverage::EvolutionInput::new(
                ids::Seed(1),
                ids::PreemptionBound(1),
                ids::YieldBudget::DEFAULT,
                Vec::new(),
                Vec::new(),
                std::collections::BTreeMap::new(),
            ),
            outcome: Box::new(initial_outcome),
            reason: "fuzz".to_owned(),
            coverage_features: 5,
            shrunk: Some(Box::new(shrink_outcome)),
            trace_path: Some(saved_path.clone()),
        };
        fuzz_fail.assert_failed();
        assert_eq!(fuzz_fail.failure_reason(), Some("fuzz"));
        assert_eq!(fuzz_fail.failing_trace(), Some(&min_trace));
        assert_eq!(fuzz_fail.trace_path(), Some(saved_path.as_path()));
    }
}
