//! High-level reusable [`Scenario`] facade driving runs, rule-based faults, sweeps, exploration,
//! fuzzing, shrinking, and trace replay from one worker definition.

use std::{
    collections::BTreeSet,
    fmt,
    future::Future,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use pgsim_core::{
    choice, fault, ids,
    policy::{pct, scripted},
    trace,
};
use pgsim_proxy::config as proxy_config;

use crate::{check, config, error, sim, worker};

mod explore;
mod fuzz;
mod shrink;
mod sweep;
mod trace_io;

pub use self::{
    explore::{ScenarioExplore, ScenarioExploreOutcome},
    fuzz::{ScenarioFuzz, ScenarioFuzzOutcome},
    shrink::ScenarioShrinkOutcome,
    sweep::{ScenarioSweep, ScenarioSweepOutcome},
};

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
    max_preemptions: Option<ids::PreemptionBound>,
    yield_budget: Option<ids::YieldBudget>,
    workers: Vec<(ids::WorkerId, SharedWorkerFactory)>,
}

impl fmt::Debug for Scenario {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let worker_ids: Vec<ids::WorkerId> = self.workers.iter().map(|(id, _)| *id).collect();
        f.debug_struct("Scenario")
            .field("config", &self.config)
            .field("fault_policy", &self.fault_policy)
            .field("max_preemptions", &self.max_preemptions)
            .field("yield_budget", &self.yield_budget)
            .field("workers", &worker_ids)
            .finish()
    }
}

impl Scenario {
    /// Creates a reusable scenario targeting a parsed upstream PostgreSQL endpoint.
    #[must_use]
    pub fn new(upstream: proxy_config::UpstreamEndpoint) -> Self {
        Self::from_config(config::SimConfig::new(upstream))
    }

    /// Creates a reusable scenario initialized from an explicit [`config::SimConfig`].
    #[must_use]
    pub fn from_config(config: config::SimConfig) -> Self {
        Self {
            config,
            fault_policy: fault::FaultPolicy::strict(),
            max_preemptions: None,
            yield_budget: None,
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

        Ok(Self::from_config(cfg))
    }

    /// Sets the deterministic seed used for scheduling and trace recording.
    #[must_use]
    pub const fn seed(mut self, seed: ids::Seed) -> Self {
        self.config.seed = seed;
        self
    }

    /// Sets the PCT preemption bound applied by [`Self::run`], [`Self::run_unchecked`],
    /// [`Self::run_with_rules`], [`Self::run_with_rules_unchecked`], and [`Self::sweep`].
    #[must_use]
    pub const fn max_preemptions(mut self, n: u32) -> Self {
        self.max_preemptions = Some(ids::PreemptionBound(n));
        self
    }

    /// Sets the PCT spin-poller yield budget applied by [`Self::run`], [`Self::run_unchecked`],
    /// [`Self::run_with_rules`], [`Self::run_with_rules_unchecked`], and [`Self::sweep`].
    #[must_use]
    pub const fn yield_budget(mut self, budget: ids::YieldBudget) -> Self {
        self.yield_budget = Some(budget);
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

    /// Configures the maximum wait for terminated backends to leave `pg_stat_activity`.
    #[must_use]
    pub const fn teardown_timeout(mut self, timeout: Duration) -> Self {
        self.config.proxy.teardown_timeout = timeout;
        self
    }

    /// Configures the delay before querying `pg_blocking_pids()` for an active unit.
    #[must_use]
    pub const fn wait_observation_delay(mut self, delay: Duration) -> Self {
        self.config.proxy.wait_observation_delay = delay;
        self
    }

    /// Configures the grace period waiting for an expected forced-prefix or strict scripted
    /// worker to arrive before emitting `ScheduleDiverged`.
    #[must_use]
    pub const fn prefix_arrival_timeout(mut self, timeout: Duration) -> Self {
        self.config.proxy.prefix_arrival_timeout = timeout;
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
        ScenarioSweep::new(self)
    }

    /// Creates a bounded exhaustive exploration builder initialized with
    /// [`crate::explore::BoundedExhaustiveConfig::default`] that automatically enables
    /// [`proxy_config::LockObservationMode::WaitAndRelationLocks`].
    #[must_use]
    pub fn explore(&self) -> ScenarioExplore<'_> {
        ScenarioExplore::new(self)
    }

    /// Creates a coverage-guided fuzzing builder initialized with
    /// [`pgsim_core::policy::coverage::CoverageGuidedConfig::new`] using this scenario's seed.
    #[must_use]
    pub fn fuzz(&self) -> ScenarioFuzz<'_> {
        ScenarioFuzz::new(self)
    }

    /// Minimizes a failing trace against an infallible `invariant` using 4-stage delta debugging.
    ///
    /// # Errors
    ///
    /// Propagates proxy, scheduler, or shrinking errors.
    pub async fn shrink<Inv, InvFut>(
        &self,
        recorded: &trace::Trace,
        invariant: Inv,
    ) -> Result<ScenarioShrinkOutcome, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = crate::sweep::InvariantStatus> + Send,
    {
        let fallible = move |outcome: sim::SimOutcome| {
            let fut = invariant(outcome);
            async move { Ok(fut.await) }
        };

        shrink::shrink_with_lock_observation(
            self,
            recorded,
            self.config.proxy.lock_observation,
            fallible,
        )
        .await
    }

    /// Minimizes a failing trace against a high-level [`check::CheckContext`] invariant using
    /// 4-stage delta debugging.
    ///
    /// Worker errors default to [`check::WorkerErrorHandling::Fail`]. Infrastructure, SQL, or
    /// decoding errors returned from `invariant` abort shrinking immediately with
    /// [`error::SimError`] instead of being treated as reproducing failures.
    ///
    /// # Errors
    ///
    /// Propagates proxy, scheduler, check-closure, or shrinking errors.
    pub async fn shrink_check<Inv, InvFut, Ret>(
        &self,
        recorded: &trace::Trace,
        invariant: Inv,
    ) -> Result<ScenarioShrinkOutcome, error::SimError>
    where
        Inv: Fn(check::CheckContext) -> InvFut + Send + Sync,
        InvFut: Future<Output = Ret> + Send,
        Ret: check::IntoInvariant,
    {
        let upstream = self.config.proxy.upstream.clone();
        let invariant = Arc::new(invariant);
        let fallible = move |outcome: sim::SimOutcome| {
            let upstream = upstream.clone();
            let invariant = Arc::clone(&invariant);
            async move {
                check::evaluate_check(
                    outcome,
                    upstream,
                    check::WorkerErrorHandling::Fail,
                    &*invariant,
                )
                .await
            }
        };

        shrink::shrink_with_lock_observation(
            self,
            recorded,
            self.config.proxy.lock_observation,
            fallible,
        )
        .await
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

    /// Replays a validated `.trace` v1 record and returns [`error::SimError::WorkerFailed`] if
    /// any worker returned an application error.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::WorkerFailed`] if a worker failed, or propagates proxy,
    /// schedule-divergence, or choice-divergence errors.
    pub async fn replay_trace_checked(
        &self,
        recorded: &trace::Trace,
    ) -> Result<sim::SimOutcome, error::SimError> {
        let outcome = self.replay_trace(recorded).await?;

        Self::check_workers(outcome)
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

    /// Loads a `.trace` v1 file from `path` and replays it via [`Self::replay_trace_checked`].
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Io`], [`error::SimError::Core`],
    /// [`error::SimError::WorkerFailed`], or replay errors.
    pub async fn replay_file_checked(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<sim::SimOutcome, error::SimError> {
        let outcome = self.replay_file(path).await?;

        Self::check_workers(outcome)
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

        if self.max_preemptions.is_some() || self.yield_budget.is_some() {
            let mut pct_cfg = pct::PctConfig::new(seed);
            if let Some(bound) = self.max_preemptions {
                pct_cfg.max_preemptions = bound;
            }
            if let Some(budget) = self.yield_budget {
                pct_cfg.yield_budget = budget;
            }
            builder = builder.policy(seed, pct::Pct::new(pct_cfg));
        }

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

/// Proof-carrying positive bound ensuring valid `NonZeroUsize` and zero-bound error states cannot
/// coexist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PositiveBound {
    Valid(NonZeroUsize),
    InvalidZero { parameter: &'static str },
}

impl PositiveBound {
    const fn from_usize(parameter: &'static str, value: usize) -> Self {
        match NonZeroUsize::new(value) {
            Some(nz) => Self::Valid(nz),
            None => Self::InvalidZero { parameter },
        }
    }

    const fn resolve(self) -> Result<NonZeroUsize, error::SimError> {
        match self {
            Self::Valid(nz) => Ok(nz),
            Self::InvalidZero { parameter } => Err(error::SimError::InvalidConfig {
                parameter,
                detail: "must be >= 1",
            }),
        }
    }

    #[cfg(test)]
    const fn is_valid(self) -> bool {
        matches!(self, Self::Valid(_))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AutoShrink {
    Disabled,
    Enabled,
}

#[derive(Debug, Clone)]
struct RunOptions {
    auto_shrink: AutoShrink,
    trace_path: Option<PathBuf>,
    worker_errors: Option<check::WorkerErrorHandling>,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            auto_shrink: AutoShrink::Disabled,
            trace_path: None,
            worker_errors: None,
        }
    }
}

async fn finalize_failing_run<Inv, InvFut>(
    scenario: &Scenario,
    lock_observation: proxy_config::LockObservationMode,
    options: &RunOptions,
    failing_trace: Option<&trace::Trace>,
    eval_fallible: &Inv,
) -> Result<Option<ScenarioShrinkOutcome>, error::SimError>
where
    Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
    InvFut: Future<Output = Result<crate::sweep::InvariantStatus, error::SimError>> + Send,
{
    let trace_path = options.trace_path.as_deref();
    trace_io::save_trace_if_set(trace_path, failing_trace).await?;

    let shrunk = match (options.auto_shrink, failing_trace) {
        (AutoShrink::Enabled, Some(recorded)) => {
            let outcome = shrink::shrink_with_lock_observation(
                scenario,
                recorded,
                lock_observation,
                eval_fallible,
            )
            .await?;
            trace_io::save_trace_if_set(trace_path, outcome.trace.as_ref()).await?;
            Some(outcome)
        }
        _ => None,
    };

    Ok(shrunk)
}

async fn eval_run_invariant<Inv, InvFut>(
    invariant: &Inv,
    worker_errors: check::WorkerErrorHandling,
    outcome: sim::SimOutcome,
) -> crate::sweep::InvariantStatus
where
    Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
    InvFut: Future<Output = crate::sweep::InvariantStatus> + Send,
{
    if worker_errors == check::WorkerErrorHandling::Fail
        && let Some((worker, err)) = outcome.failed_workers().next()
    {
        return crate::sweep::InvariantStatus::Violated(format!("{worker} failed: {err}"));
    }

    invariant(outcome).await
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use pgsim_core::{
        fault, ids,
        policy::{self, coverage},
        shrink as core_shrink,
    };

    use super::*;
    use crate::{explore as crate_explore, fuzz as crate_fuzz, sweep as crate_sweep, test_support};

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
                .run(|_| async { crate_sweep::InvariantStatus::Held })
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

        let fixed_setter = s.explore().max_runs(0).max_runs(4);
        assert!(fixed_setter.bounds.resolve(fixed_setter.config).is_ok());

        let fixed_cfg = s
            .explore()
            .max_runs(0)
            .max_steps(0)
            .max_choice_runs(0)
            .config(crate_explore::BoundedExhaustiveConfig::default());
        assert!(fixed_cfg.bounds.resolve(fixed_cfg.config).is_ok());
    }

    #[tokio::test]
    async fn fuzz_zero_max_iterations_returns_invalid_config_and_can_be_overridden() {
        let s = scenario();

        let err = s
            .fuzz()
            .max_iterations(0)
            .run(|_| async { crate_sweep::InvariantStatus::Held })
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
        assert!(fixed_setter.max_iterations.is_valid());

        let fixed_cfg = s
            .fuzz()
            .max_iterations(0)
            .config(coverage::CoverageGuidedConfig::new(ids::Seed(1)));
        assert!(fixed_cfg.max_iterations.is_valid());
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
            crate_sweep::InvariantStatus::Held
        };
        assert_eq!(
            eval_run_invariant(&fail_inv, check::WorkerErrorHandling::Fail, outcome.clone()).await,
            crate_sweep::InvariantStatus::Violated("w1 failed: boom".to_owned())
        );

        let ignore_inv = |out: sim::SimOutcome| async move {
            assert!(!out.all_workers_ok());
            crate_sweep::InvariantStatus::Held
        };
        assert_eq!(
            eval_run_invariant(&ignore_inv, check::WorkerErrorHandling::Ignore, outcome).await,
            crate_sweep::InvariantStatus::Held
        );
    }

    #[test]
    fn scenario_and_builder_parity_setters_update_configs() {
        let cfg = config::SimConfig::try_new("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
            .with_seed(ids::Seed(55));
        let budget = ids::YieldBudget::new(3).unwrap();
        let teardown = Duration::from_secs(7);
        let wait_delay = Duration::from_millis(25);
        let prefix_timeout = Duration::from_millis(90);

        let s = Scenario::from_config(cfg)
            .max_preemptions(5)
            .yield_budget(budget)
            .teardown_timeout(teardown)
            .wait_observation_delay(wait_delay)
            .prefix_arrival_timeout(prefix_timeout);

        assert_eq!(s.config.seed, ids::Seed(55));
        assert_eq!(s.max_preemptions, Some(ids::PreemptionBound(5)));
        assert_eq!(s.yield_budget, Some(budget));
        assert_eq!(s.config.proxy.teardown_timeout, teardown);
        assert_eq!(s.config.proxy.wait_observation_delay, wait_delay);
        assert_eq!(s.config.proxy.prefix_arrival_timeout, prefix_timeout);

        let sweep_builder = s
            .sweep()
            .workers([ids::WorkerId(2)])
            .site_kinds([fault::SiteKind::CommitBoundary])
            .sql_list(["SELECT 1", "UPDATE t SET x = 1"])
            .max_faults(4)
            .sampling(fault::SamplingStrategy::Prefix);
        assert!(sweep_builder.filter.workers.contains(&ids::WorkerId(2)));
        assert!(
            sweep_builder
                .filter
                .site_kinds
                .contains(&fault::SiteKind::CommitBoundary)
        );
        assert_eq!(sweep_builder.filter.sql_fingerprints.len(), 2);
        assert_eq!(sweep_builder.filter.max_faults, Some(4));
        assert_eq!(
            sweep_builder.filter.sampling,
            fault::SamplingStrategy::Prefix
        );

        let fuzz_builder = s
            .fuzz()
            .faults([fault::FaultKind::DeadlockDetected])
            .fault_policy(fault::FaultPolicy::permissive())
            .max_faults(3)
            .initial_seeds(2)
            .max_preemptions(6)
            .yield_budget(budget);
        assert_eq!(fuzz_builder.config.fault.fault_kinds.len(), 1);
        assert!(
            fuzz_builder
                .config
                .fault
                .fault_kinds
                .contains(&fault::FaultKind::DeadlockDetected)
        );
        assert_eq!(
            fuzz_builder.config.fault.fault_policy,
            fault::FaultPolicy::permissive()
        );
        assert_eq!(fuzz_builder.config.fault.max_faults_per_run, 3);
        assert_eq!(fuzz_builder.config.initial_seeds, 2);
        assert_eq!(
            fuzz_builder.config.schedule.max_preemption_bound,
            ids::PreemptionBound(6)
        );
        assert_eq!(fuzz_builder.config.schedule.max_yield_budget, budget);
    }

    #[test]
    fn outcome_helpers_and_shrink_accessors_report_expected_state() {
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
        let shrink_outcome = ScenarioShrinkOutcome {
            report,
            trace: Some(min_trace.clone()),
        };

        assert_eq!(shrink_outcome.initial_size(), expected_initial);
        assert_eq!(shrink_outcome.final_size(), expected_final);
        assert_eq!(shrink_outcome.evaluations(), expected_evals);
        assert_eq!(shrink_outcome.minimal(), &shrink_outcome.report.minimal);
        assert_eq!(shrink_outcome.trace(), Some(&min_trace));

        let sweep_fail = ScenarioSweepOutcome {
            sweep: crate_sweep::SweepOutcome::FailureFound {
                fault: fault::ScheduledFault {
                    worker: ids::WorkerId(1),
                    site_index: ids::SiteIndex(0),
                    kind: fault::FaultKind::AmbiguousCommit,
                },
                outcome: Box::new(initial_outcome.clone()),
                reason: "dup".to_owned(),
                faults_tested: 1,
            },
            shrunk: Some(shrink_outcome.clone()),
        };
        assert!(!sweep_fail.is_passed());
        assert!(sweep_fail.is_failed());
        assert_eq!(sweep_fail.failure_reason(), Some("dup"));
        assert_eq!(sweep_fail.failing_trace(), Some(&min_trace));

        let sweep_pass = ScenarioSweepOutcome {
            sweep: crate_sweep::SweepOutcome::AllPassed {
                baseline: Box::new(initial_outcome.clone()),
                faults_tested: 2,
            },
            shrunk: None,
        };
        assert!(sweep_pass.is_passed());
        assert!(!sweep_pass.is_failed());
        assert_eq!(sweep_pass.failure_reason(), None);
        assert_eq!(sweep_pass.failing_trace(), None);

        let explore_fail = ScenarioExploreOutcome {
            explore: crate_explore::BoundedExhaustiveOutcome::FailureFound {
                run_index: 0,
                choices: Vec::new(),
                outcome: Box::new(initial_outcome.clone()),
                reason: "skew".to_owned(),
            },
            shrunk: Some(shrink_outcome.clone()),
        };
        assert!(explore_fail.is_failed());
        assert_eq!(explore_fail.failure_reason(), Some("skew"));
        assert_eq!(explore_fail.failing_trace(), Some(&min_trace));

        let fuzz_fail = ScenarioFuzzOutcome {
            fuzz: crate_fuzz::CoverageGuidedOutcome::FailureFound {
                run_index: 1,
                input: coverage::EvolutionInput::new(
                    ids::Seed(1),
                    ids::PreemptionBound(1),
                    ids::YieldBudget::DEFAULT,
                    Vec::new(),
                    Vec::new(),
                    BTreeMap::new(),
                ),
                outcome: Box::new(initial_outcome),
                reason: "fuzz".to_owned(),
                total_features: 5,
            },
            shrunk: Some(shrink_outcome),
        };
        assert!(fuzz_fail.is_failed());
        assert_eq!(fuzz_fail.failure_reason(), Some("fuzz"));
        assert_eq!(fuzz_fail.failing_trace(), Some(&min_trace));
    }
}
