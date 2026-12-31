//! High-level simulation builder launching the proxy, control connection, broker, and workers.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    time::Duration,
};

use pgsim_core::{
    choice, clock, coordinator, effect, fault, ids, observer,
    policy::{self, pct},
    trace,
};
use pgsim_proxy::{broker, config as proxy_config, pg_control, runtime};
use pgwire_core::limits;
use tokio::task::JoinSet;

use crate::{config, error, worker};

/// Boxed future produced by a registered worker closure.
type WorkerFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>>;

/// Boxed worker factory invoked once the proxy listener is bound.
type WorkerFactory = Box<dyn FnOnce(worker::WorkerHandle) -> WorkerFuture + Send + 'static>;

/// Per-worker join task output returned when a worker future finishes without panicking.
type WorkerTaskOutput = (ids::WorkerId, Result<(), String>);

/// Proof-carrying non-empty worker list with unique [`ids::WorkerId`]s.
struct ValidatedWorkers(Vec<(ids::WorkerId, WorkerFactory)>);

impl ValidatedWorkers {
    fn parse(workers: Vec<(ids::WorkerId, WorkerFactory)>) -> Result<Self, error::SimError> {
        if workers.is_empty() {
            return Err(error::SimError::NoWorkersRegistered);
        }

        let mut seen = BTreeSet::new();

        for (id, _) in &workers {
            if !seen.insert(*id) {
                return Err(error::SimError::DuplicateWorker(*id));
            }
        }

        Ok(Self(workers))
    }

    fn ids(&self) -> Vec<ids::WorkerId> {
        self.0.iter().map(|(id, _)| *id).collect()
    }

    fn into_inner(self) -> Vec<(ids::WorkerId, WorkerFactory)> {
        self.0
    }
}

/// Per-worker completion outcome captured at the end of a simulation run.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum WorkerResult {
    /// Worker returned `Ok(())`.
    Ok,
    /// Worker returned an application error message.
    Failed(String),
}

impl WorkerResult {
    /// Returns `true` if the worker finished with `Ok(())`.
    #[must_use]
    pub const fn is_ok(&self) -> bool {
        matches!(self, Self::Ok)
    }

    /// Returns the application error message if the worker failed.
    #[must_use]
    pub fn error(&self) -> Option<&str> {
        match self {
            Self::Ok => None,
            Self::Failed(msg) => Some(msg.as_str()),
        }
    }
}

/// Aggregated result of running a simulation via [`SimBuilder::run`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SimOutcome {
    /// Underlying broker outcome containing trace, sites, faults, deadlocks, choices, step
    /// accesses, coverage snapshot, and final step counter.
    pub broker: broker::BrokerOutcome,
    /// Preflight report returned by the control connection before workers started.
    pub doctor: pg_control::DoctorReport,
    /// Effective isolation level supplied to fault-gating policies (override or detected).
    pub effective_isolation: fault::IsolationLevel,
    /// Per-worker completion outcomes keyed by [`ids::WorkerId`].
    pub worker_results: BTreeMap<ids::WorkerId, WorkerResult>,
}

impl SimOutcome {
    /// Constructs a [`SimOutcome`] from a completed [`broker::BrokerOutcome`], preflight
    /// [`pg_control::DoctorReport`], and effective [`fault::IsolationLevel`], with an empty
    /// `worker_results` map.
    #[must_use]
    pub fn from_broker(
        broker: broker::BrokerOutcome,
        doctor: pg_control::DoctorReport,
        effective_isolation: fault::IsolationLevel,
    ) -> Self {
        Self {
            broker,
            doctor,
            effective_isolation,
            worker_results: BTreeMap::new(),
        }
    }

    /// Returns `true` when every recorded worker completed with [`WorkerResult::Ok`].
    #[must_use]
    pub fn all_workers_ok(&self) -> bool {
        self.worker_results.values().all(WorkerResult::is_ok)
    }

    /// Yields `(worker_id, error_message)` for every worker that returned an application error.
    pub fn failed_workers(&self) -> impl Iterator<Item = (ids::WorkerId, &str)> {
        self.worker_results
            .iter()
            .filter_map(|(&id, res)| res.error().map(|msg| (id, msg)))
    }

    /// Returns the validated redacted trace captured during the simulation run.
    #[must_use]
    pub const fn trace(&self) -> &trace::Trace {
        &self.broker.trace
    }
}

/// Validated state projection of [`SimRunOutput`] making `(Ok(_), None)` unrepresentable.
#[derive(Debug)]
#[non_exhaustive]
pub enum SimRunState<P> {
    /// Simulation completed successfully and returned the owned scheduling policy.
    Completed {
        /// Completed simulation outcome.
        outcome: Box<SimOutcome>,
        /// Owned scheduling policy recovered from the runtime.
        policy: P,
    },
    /// Simulation stopped with an error after the runtime started, preserving the policy.
    FailedWithPolicy {
        /// Fatal or early-stop error returned by the run.
        error: error::SimError,
        /// Owned scheduling policy recovered from the runtime.
        policy: P,
    },
    /// Simulation failed before the runtime started or without recovering the policy.
    FailedBeforeStart {
        /// Fatal error returned before policy recovery.
        error: error::SimError,
    },
}

/// Result returned by [`SimBuilder::run_with_policy`], preserving the owned scheduling policy `P`
/// even when the broker stopped early (such as `SleepSetPruned` or `ScheduleDiverged`).
///
/// Wraps [`SimRunState<P>`] so `(Ok(_), None)` is unrepresentable in the public API.
#[derive(Debug)]
pub struct SimRunOutput<P> {
    state: SimRunState<P>,
}

impl<P> SimRunOutput<P> {
    pub(crate) fn completed(outcome: SimOutcome, policy: P) -> Self {
        Self {
            state: SimRunState::Completed {
                outcome: Box::new(outcome),
                policy,
            },
        }
    }

    pub(crate) const fn failed_with_policy(error: error::SimError, policy: P) -> Self {
        Self {
            state: SimRunState::FailedWithPolicy { error, policy },
        }
    }

    pub(crate) const fn failed_before_start(error: error::SimError) -> Self {
        Self {
            state: SimRunState::FailedBeforeStart { error },
        }
    }

    /// Consumes this output into its validated [`SimRunState<P>`].
    pub fn into_state(self) -> SimRunState<P> {
        self.state
    }

    /// Consumes this output and discards the recovered scheduling policy, returning only the
    /// simulation outcome or error.
    ///
    /// # Errors
    ///
    /// Returns the underlying [`error::SimError`] if the simulation failed or stopped early.
    pub fn into_outcome(self) -> Result<SimOutcome, error::SimError> {
        match self.state {
            SimRunState::Completed { outcome, .. } => Ok(*outcome),
            SimRunState::FailedWithPolicy { error, .. }
            | SimRunState::FailedBeforeStart { error } => Err(error),
        }
    }
}

impl SimRunOutput<policy::dpor::DporPolicy> {
    /// Converts a run driven by [`policy::dpor::DporPolicy`] into an
    /// [`crate::explore::DporRunOutcome`], preserving the owned policy on `SleepSetPruned`.
    ///
    /// # Errors
    ///
    /// Propagates any [`error::SimError`] other than `SleepSetPruned` or `ScheduleDiverged`.
    pub fn into_dpor_outcome(self) -> Result<crate::explore::DporRunOutcome, error::SimError> {
        match self.state {
            SimRunState::Completed { outcome, policy } => {
                Ok(crate::explore::DporRunOutcome::Completed { outcome, policy })
            }
            SimRunState::FailedWithPolicy { error, policy } if error.is_sleep_set_pruned() => {
                Ok(crate::explore::DporRunOutcome::SleepSetPruned { policy })
            }
            SimRunState::FailedWithPolicy { error, .. }
            | SimRunState::FailedBeforeStart { error } => {
                match error.schedule_diverged_expected() {
                    Some(div) => Ok(crate::explore::DporRunOutcome::ScheduleDiverged {
                        expected: div.expected,
                    }),
                    None => Err(error),
                }
            }
        }
    }
}

impl SimRunOutput<policy::coverage::CoveragePolicy> {
    /// Converts a run driven by [`policy::coverage::CoveragePolicy`] into a
    /// [`crate::fuzz::FuzzRunOutcome`], mapping `ChoiceDiverged` to
    /// [`crate::fuzz::FuzzRunOutcome::ChoiceDiverged`].
    ///
    /// # Errors
    ///
    /// Propagates any [`error::SimError`] other than `ChoiceDiverged`.
    pub fn into_fuzz_outcome(self) -> Result<crate::fuzz::FuzzRunOutcome, error::SimError> {
        match self.state {
            SimRunState::Completed { outcome, .. } => {
                Ok(crate::fuzz::FuzzRunOutcome::Completed(outcome))
            }
            SimRunState::FailedWithPolicy { error, .. }
            | SimRunState::FailedBeforeStart { error } => {
                if error.choice_diverged_index().is_some() {
                    Ok(crate::fuzz::FuzzRunOutcome::ChoiceDiverged)
                } else {
                    Err(error)
                }
            }
        }
    }
}

/// Builder configuring and running a multi-worker deterministic simulation against real PostgreSQL.
pub struct SimBuilder<P = pct::Pct, F = fault::NoFaults> {
    config: config::SimConfig,
    policy: P,
    fault_injector: F,
    choice_oracle: Option<Box<dyn choice::ChoiceOracle + Send>>,
    workers: Vec<(ids::WorkerId, WorkerFactory)>,
}

impl<P: fmt::Debug, F: fmt::Debug> fmt::Debug for SimBuilder<P, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let worker_ids: Vec<ids::WorkerId> = self.workers.iter().map(|(id, _)| *id).collect();
        f.debug_struct("SimBuilder")
            .field("config", &self.config)
            .field("policy", &self.policy)
            .field("fault_injector", &self.fault_injector)
            .field("has_choice_oracle", &self.choice_oracle.is_some())
            .field("workers", &worker_ids)
            .finish()
    }
}

impl SimBuilder<pct::Pct, fault::NoFaults> {
    /// Creates a simulation builder targeting a parsed `upstream` endpoint with default `Pct`
    /// scheduling and [`fault::NoFaults`].
    #[must_use]
    pub fn new(upstream: proxy_config::UpstreamEndpoint) -> Self {
        Self::from_config(config::SimConfig::new(upstream))
    }

    /// Parses `upstream_url` and creates a simulation builder with default `Pct` scheduling and
    /// [`fault::NoFaults`].
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if `upstream_url` is not a valid PostgreSQL URL.
    pub fn try_new(upstream_url: &str) -> Result<Self, error::SimError> {
        let config = config::SimConfig::try_new(upstream_url)?;

        Ok(Self::from_config(config))
    }

    /// Creates a simulation builder initialized from an explicit [`config::SimConfig`],
    /// deriving the default [`pct::Pct`] policy from `config.seed` and aligning `config.mode`
    /// with that policy.
    #[must_use]
    pub fn from_config(mut config: config::SimConfig) -> Self {
        use pgsim_core::policy::Policy as _;

        let default_policy = pct::Pct::new(pct::PctConfig::new(config.seed));
        config.mode = default_policy.exploration_mode();

        Self {
            config,
            policy: default_policy,
            fault_injector: fault::NoFaults,
            choice_oracle: None,
            workers: Vec::new(),
        }
    }
}

impl<F> SimBuilder<pct::Pct, F> {
    /// Sets the deterministic seed for both the recorded trace and the default [`pct::Pct`]
    /// scheduling policy.
    #[must_use]
    pub fn seed(mut self, seed: ids::Seed) -> Self {
        self.config.seed = seed;
        self.policy = pct::Pct::new(pct::PctConfig::new(seed));
        self
    }

    /// Configures a [`config::SimConfig`] mutation via closure, rebuilding the default [`pct::Pct`]
    /// policy from `config.seed` and aligning `config.mode` to match [`SimBuilder::from_config`].
    #[must_use]
    pub fn with_config(mut self, f: impl FnOnce(config::SimConfig) -> config::SimConfig) -> Self {
        use pgsim_core::policy::Policy as _;

        self.config = f(self.config);
        self.policy = pct::Pct::new(pct::PctConfig::new(self.config.seed));
        self.config.mode = self.policy.exploration_mode();
        self
    }
}

impl<P, F> SimBuilder<P, F> {
    /// Replaces the scheduling policy and trace seed, deriving the matching exploration mode
    /// from [`policy::Policy::exploration_mode`].
    #[must_use]
    pub fn policy<P2>(mut self, seed: ids::Seed, policy: P2) -> SimBuilder<P2, F>
    where
        P2: policy::Policy + Send + 'static,
    {
        self.config.mode = policy.exploration_mode();
        self.config.seed = seed;

        SimBuilder {
            config: self.config,
            policy,
            fault_injector: self.fault_injector,
            choice_oracle: self.choice_oracle,
            workers: self.workers,
        }
    }

    /// Overrides the [`policy::ExplorationMode`] recorded in the trace without replacing the
    /// scheduling policy.
    #[must_use]
    pub const fn trace_mode(mut self, mode: policy::ExplorationMode) -> Self {
        self.config.mode = mode;
        self
    }

    /// Overrides the local address on which the proxy binds (defaults to `127.0.0.1:0`).
    #[must_use]
    pub const fn listen_addr(mut self, addr: SocketAddr) -> Self {
        self.config.proxy.listen_addr = addr;
        self
    }

    /// Replaces the fault injector.
    #[must_use]
    pub fn fault_injector<F2>(self, fault_injector: F2) -> SimBuilder<P, F2>
    where
        F2: fault::FaultInjector + Send + 'static,
    {
        SimBuilder {
            config: self.config,
            policy: self.policy,
            fault_injector,
            choice_oracle: self.choice_oracle,
            workers: self.workers,
        }
    }

    /// Appends a scheduled external side-effect fault to this run.
    #[must_use]
    pub fn external_fault(mut self, fault: effect::ScheduledExternalFault) -> Self {
        self.config.external_faults.push(fault);
        self
    }

    /// Replaces the scheduled external side-effect fault plan for this run.
    #[must_use]
    pub fn external_faults(mut self, plan: effect::ExternalFaultPlan) -> Self {
        self.config.external_faults = plan;
        self
    }

    /// Configures wire framing limits enforced on every proxied connection.
    #[must_use]
    pub const fn frame_limits(mut self, limits: limits::FrameLimits) -> Self {
        self.config.proxy.frame_limits = limits;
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

    /// Configures upstream and client TLS policies for proxied and control connections.
    #[must_use]
    pub fn tls(mut self, policy: pgsim_proxy::tls::TlsPolicy) -> Self {
        self.config = self.config.with_tls(policy);
        self
    }

    /// Explicitly sets the isolation level reported to fault-gating policies instead of using
    /// the server default detected by `doctor()`.
    #[must_use]
    pub const fn isolation_level(mut self, level: fault::IsolationLevel) -> Self {
        self.config.isolation_override = Some(level);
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

    /// Sets SQL statements executed on the control connection before workers begin running.
    #[must_use]
    pub fn reset_sql(mut self, sql: impl Into<String>) -> Self {
        self.config.reset_sql = Some(sql.into());
        self
    }

    /// Configures whether `pgsim-proxy` queries `pg_locks` for relation-lock DPOR footprints.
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

    /// Replaces the deterministic choice oracle used to answer `any()` draws.
    #[must_use]
    pub fn choice_oracle(mut self, oracle: impl choice::ChoiceOracle + Send + 'static) -> Self {
        self.choice_oracle = Some(Box::new(oracle));
        self
    }

    /// Registers an async worker task under `id`.
    #[must_use]
    pub fn worker<Fun, Fut, Err>(mut self, id: ids::WorkerId, func: Fun) -> Self
    where
        Fun: FnOnce(worker::WorkerHandle) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
        Err: fmt::Display + Send + 'static,
    {
        let factory: WorkerFactory = Box::new(move |handle| {
            Box::pin(async move { func(handle).await.map_err(|err| err.to_string()) })
        });
        self.workers.push((id, factory));

        self
    }
}

impl<P, F> SimBuilder<P, F>
where
    P: policy::Policy + Send + 'static,
    F: fault::FaultInjector + Send + 'static,
{
    /// Starts the runtime, executes all registered workers concurrently, and returns the
    /// [`SimOutcome`].
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError`] if no workers were registered, duplicate worker IDs were
    /// provided, doctor preflight failed, a proxy/control error occurred, or a worker panicked.
    pub async fn run(self) -> Result<SimOutcome, error::SimError> {
        self.run_with_policy().await.into_outcome()
    }

    /// Runs the simulation and returns [`SimRunOutput<P>`] so the owned scheduling policy `P` is
    /// recovered even when the run stops early with `SleepSetPruned` or `ScheduleDiverged`.
    pub async fn run_with_policy(self) -> SimRunOutput<P> {
        let workers = match ValidatedWorkers::parse(self.workers) {
            Ok(workers) => workers,
            Err(err) => {
                return SimRunOutput::failed_before_start(err);
            }
        };

        let proxy_cfg = self.config.to_proxy_config();
        let mut options = runtime::RuntimeOptions::new(self.config.seed, self.config.mode);

        if let Some(sql) = self.config.reset_sql.as_deref() {
            options = options.with_reset_sql(sql);
        }

        if let Some(level) = self.config.isolation_override {
            options = options.with_isolation_override(level);
        }

        if !self.config.external_faults.is_empty() {
            options = options.with_external_faults(&self.config.external_faults);
        }

        let coord = coordinator::Coordinator::with_observer(self.policy, observer::Noop);
        let running = match runtime::ProxyRuntime::start_with_oracle(
            proxy_cfg,
            options,
            coord,
            self.fault_injector,
            self.choice_oracle,
        )
        .await
        {
            Ok(rt) => rt,
            Err(err) => {
                return SimRunOutput::failed_before_start(err.into());
            }
        };

        Self::drive_running(
            running,
            workers,
            self.config.proxy.upstream,
            self.config.isolation_override,
            self.config.proxy.clock,
        )
        .await
    }

    async fn drive_running(
        running: runtime::ProxyRuntime<P>,
        workers: ValidatedWorkers,
        upstream: proxy_config::UpstreamEndpoint,
        isolation_override: Option<fault::IsolationLevel>,
        clock_policy: clock::ClockPolicy,
    ) -> SimRunOutput<P> {
        let proxy_addr = running.proxy_addr();
        let handle = running.handle().clone();
        let doctor = running.doctor().clone();
        let effective_isolation = isolation_override.unwrap_or(doctor.detected_isolation);

        let worker_ids = workers.ids();
        if let Err(err) = Self::register_workers(&handle, &worker_ids).await {
            return match running.abort_and_join_output().await {
                Some(out) => SimRunOutput::failed_with_policy(err, out.policy),
                None => SimRunOutput::failed_before_start(err),
            };
        }

        let (mut worker_tasks, task_workers) =
            Self::spawn_workers(workers, &upstream, proxy_addr, &handle, clock_policy);
        let worker_results = match Self::await_workers(&mut worker_tasks, &task_workers).await {
            Ok(results) => results,
            Err(err) => return Self::abort_and_select_error(worker_tasks, running, err).await,
        };

        match running.shutdown_with_policy().await {
            Ok(run_out) => match run_out.outcome {
                Ok(broker_out) => {
                    let mut sim_outcome =
                        SimOutcome::from_broker(broker_out, doctor, effective_isolation);
                    sim_outcome.worker_results = worker_results;

                    SimRunOutput::completed(sim_outcome, run_out.policy)
                }
                Err(err) => SimRunOutput::failed_with_policy(err.into(), run_out.policy),
            },
            Err(err) => SimRunOutput::failed_before_start(err.into()),
        }
    }

    async fn register_workers(
        handle: &pgsim_proxy::broker::BrokerHandle,
        worker_ids: &[ids::WorkerId],
    ) -> Result<(), error::SimError> {
        for &id in worker_ids {
            handle.register_worker(id).await?;
        }

        Ok(())
    }

    async fn abort_and_select_error(
        mut worker_tasks: JoinSet<WorkerTaskOutput>,
        running: runtime::ProxyRuntime<P>,
        worker_err: error::SimError,
    ) -> SimRunOutput<P> {
        worker_tasks.abort_all();
        while worker_tasks.join_next().await.is_some() {}

        let Some(out) = running.abort_and_join_output().await else {
            return SimRunOutput::failed_before_start(worker_err);
        };

        let selected_err = match out.outcome.err() {
            Some(broker_err) => {
                let sim_err = error::SimError::from(broker_err);
                if sim_err.is_early_stop() {
                    sim_err
                } else {
                    worker_err
                }
            }
            None => worker_err,
        };

        SimRunOutput::failed_with_policy(selected_err, out.policy)
    }

    fn spawn_workers(
        workers: ValidatedWorkers,
        upstream: &proxy_config::UpstreamEndpoint,
        proxy_addr: SocketAddr,
        handle: &broker::BrokerHandle,
        clock_policy: clock::ClockPolicy,
    ) -> (
        JoinSet<WorkerTaskOutput>,
        BTreeMap<tokio::task::Id, ids::WorkerId>,
    ) {
        let mut worker_tasks = JoinSet::new();
        let mut task_workers = BTreeMap::new();

        for (id, factory) in workers.into_inner() {
            let worker_handle = worker::WorkerHandle::new(
                id,
                upstream.clone(),
                proxy_addr,
                handle.clone(),
                clock_policy,
            );
            let done_broker = handle.clone();

            let abort_handle = worker_tasks.spawn(async move {
                let res = factory(worker_handle).await;
                let _ = done_broker.mark_done(id).await;

                (id, res)
            });
            task_workers.insert(abort_handle.id(), id);
        }

        (worker_tasks, task_workers)
    }

    async fn await_workers(
        worker_tasks: &mut JoinSet<WorkerTaskOutput>,
        task_workers: &BTreeMap<tokio::task::Id, ids::WorkerId>,
    ) -> Result<BTreeMap<ids::WorkerId, WorkerResult>, error::SimError> {
        let mut worker_results = BTreeMap::new();

        while let Some(joined) = worker_tasks.join_next().await {
            match joined {
                Ok((id, Ok(()))) => {
                    worker_results.insert(id, WorkerResult::Ok);
                }
                Ok((id, Err(msg))) => {
                    worker_results.insert(id, WorkerResult::Failed(msg));
                }
                Err(join_err) => {
                    return Err(match task_workers.get(&join_err.id()).copied() {
                        Some(worker) => error::SimError::WorkerPanicked {
                            worker,
                            detail: join_err.to_string(),
                        },
                        None => error::SimError::Io(std::io::Error::other(format!(
                            "worker task failed for unknown task id {}: {join_err}",
                            join_err.id()
                        ))),
                    });
                }
            }
        }

        Ok(worker_results)
    }
}

#[cfg(test)]
mod tests {
    use pgsim_core::error as core_error;

    use super::*;

    #[test]
    fn seed_updates_both_config_and_pct_policy() {
        let target = ids::Seed(42);
        let builder = SimBuilder::try_new("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
            .seed(target);
        let expected_pct = pct::Pct::new(pct::PctConfig::new(target));

        assert_eq!(builder.config.seed, target);
        assert_eq!(builder.policy.config().seed, target);
        assert_eq!(builder.policy.change_points(), expected_pct.change_points());
    }

    #[test]
    fn from_config_aligns_mode_with_default_pct_policy() {
        let cfg = config::SimConfig::try_new("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
            .with_mode(policy::ExplorationMode::Scripted);
        let builder = SimBuilder::from_config(cfg);

        assert_eq!(builder.config.mode, policy::ExplorationMode::Pct);
    }

    #[test]
    fn policy_updates_mode_and_seed() {
        let target = ids::Seed(99);
        let builder = SimBuilder::try_new("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
            .policy(target, policy::round_robin::RoundRobin::new());

        assert_eq!(
            builder.config.mode,
            policy::ExplorationMode::ExhaustiveFaults
        );
        assert_eq!(builder.config.seed, target);
    }

    #[test]
    fn trace_mode_overrides_mode_without_changing_seed() {
        let target = ids::Seed(77);
        let builder = SimBuilder::try_new("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
            .policy(target, policy::round_robin::RoundRobin::new())
            .trace_mode(policy::ExplorationMode::Scripted);

        assert_eq!(builder.config.mode, policy::ExplorationMode::Scripted);
        assert_eq!(builder.config.seed, target);
    }

    #[test]
    fn with_config_syncs_pct_policy_and_mode() {
        let target = ids::Seed(42);
        let builder = SimBuilder::try_new("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
            .with_config(|c| {
                c.with_seed(target)
                    .with_mode(policy::ExplorationMode::Scripted)
            });

        assert_eq!(builder.config.seed, target);
        assert_eq!(builder.policy.config().seed, target);
        assert_eq!(builder.config.mode, policy::ExplorationMode::Pct);
    }

    #[test]
    fn sim_run_output_maps_core_and_top_level_divergence_variants() {
        let dpor_div = SimRunOutput::<policy::dpor::DporPolicy>::failed_before_start(
            error::SimError::Core(pgsim_core::error::CoreError::ScheduleDiverged {
                expected: Some(ids::WorkerId(2)),
            }),
        );
        assert!(matches!(
            dpor_div.into_dpor_outcome(),
            Ok(crate::explore::DporRunOutcome::ScheduleDiverged {
                expected: Some(ids::WorkerId(2))
            })
        ));

        let dpor_core_div = SimRunOutput::<policy::dpor::DporPolicy>::failed_before_start(
            error::SimError::Core(core_error::CoreError::ScheduleDiverged { expected: None }),
        );
        assert!(matches!(
            dpor_core_div.into_dpor_outcome(),
            Ok(crate::explore::DporRunOutcome::ScheduleDiverged { expected: None })
        ));

        let dpor_pruned = SimRunOutput::<policy::dpor::DporPolicy>::failed_with_policy(
            error::SimError::Core(core_error::CoreError::SleepSetPruned),
            policy::dpor::DporPolicy::new(policy::dpor::DporConfig::new(crate::nz!(1))),
        );
        assert!(matches!(
            dpor_pruned.into_dpor_outcome(),
            Ok(crate::explore::DporRunOutcome::SleepSetPruned { .. })
        ));

        let fuzz_div = SimRunOutput::<policy::coverage::CoveragePolicy>::failed_before_start(
            error::SimError::Core(core_error::CoreError::ChoiceDiverged {
                index: choice::ChoiceIndex(1),
            }),
        );
        assert!(matches!(
            fuzz_div.into_fuzz_outcome(),
            Ok(crate::fuzz::FuzzRunOutcome::ChoiceDiverged)
        ));
    }
}
