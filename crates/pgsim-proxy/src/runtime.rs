//! Managed runtime owning the broker, proxy listener, optional Control RPC listener, and
//! bounded graceful shutdown / abort-on-drop cleanup.

use std::{fmt, future::pending, net::SocketAddr, sync::Arc, time::Duration};

use pgsim_core::{choice, clock, coordinator, effect, fault, ids, observer, policy};
use tokio::{task::JoinHandle, time::timeout};

use crate::{
    broker, config, error, listener,
    pg_control::{self, ControlBackend as _},
    rpc,
};

/// Bounded wait for background broker, proxy, and RPC tasks during panic/error abort cleanup.
pub const DEFAULT_SHUTDOWN_JOIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Bound listener address paired with its background accept loop task.
#[derive(Debug)]
struct ListenerSlot {
    addr: SocketAddr,
    task: TaskSlot<Result<(), error::ProxyError>>,
}

impl ListenerSlot {
    fn running(addr: SocketAddr, handle: JoinHandle<Result<(), error::ProxyError>>) -> Self {
        Self {
            addr,
            task: TaskSlot::Running(handle),
        }
    }

    fn abort(&self) {
        self.task.abort();
    }

    fn take_and_abort(&mut self) {
        self.task.take_and_abort();
    }

    async fn join_discard(&mut self) {
        self.task.join_discard().await;
    }

    async fn await_running(
        &mut self,
    ) -> Result<Result<(), error::ProxyError>, tokio::task::JoinError> {
        self.task.await_running().await
    }
}

/// Lifecycle slot for a spawned background task replacing parallel `JoinHandle`/`Result` options.
enum TaskSlot<T> {
    Running(JoinHandle<T>),
    Completed(T),
    Drained,
}

impl<T> fmt::Debug for TaskSlot<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Running(_) => f.write_str("Running"),
            Self::Completed(_) => f.write_str("Completed"),
            Self::Drained => f.write_str("Drained"),
        }
    }
}

impl<T> TaskSlot<T> {
    fn abort(&self) {
        if let Self::Running(handle) = self {
            handle.abort();
        }
    }

    fn take_and_abort(&mut self) {
        if let Self::Running(handle) = std::mem::replace(self, Self::Drained) {
            handle.abort();
        }
    }

    async fn join_discard(&mut self) {
        if let Self::Running(handle) = self {
            let _ = handle.await;
            *self = Self::Drained;
        }
    }

    async fn await_running(&mut self) -> Result<T, tokio::task::JoinError> {
        match self {
            Self::Running(handle) => {
                let res = handle.await;
                *self = Self::Drained;
                res
            }
            Self::Completed(_) | Self::Drained => pending().await,
        }
    }
}

/// Startup options shared between [`ProxyRuntime::start`] and [`ProxyRuntime::start_with_control`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct RuntimeOptions<'a> {
    /// Deterministic seed recorded in the output trace.
    pub seed: ids::Seed,
    /// Exploration mode recorded in the output trace.
    pub mode: policy::ExplorationMode,
    /// Optional local bind address for the NDJSON Control RPC server.
    pub rpc_listen: Option<SocketAddr>,
    /// Optional SQL executed on the control connection before listeners start.
    pub reset_sql: Option<&'a str>,
    /// Optional explicit isolation override replacing `doctor.detected_isolation`.
    pub isolation_override: Option<fault::IsolationLevel>,
    /// Optional scheduled external side-effect fault plan for this run.
    pub external_faults: Option<&'a effect::ExternalFaultPlan>,
}

impl<'a> RuntimeOptions<'a> {
    /// Constructs runtime options for `seed` and `mode` with no RPC server, reset SQL,
    /// isolation override, or external fault plan.
    #[must_use]
    pub const fn new(seed: ids::Seed, mode: policy::ExplorationMode) -> Self {
        Self {
            seed,
            mode,
            rpc_listen: None,
            reset_sql: None,
            isolation_override: None,
            external_faults: None,
        }
    }

    /// Enables the NDJSON Control RPC listener on `addr`.
    #[must_use]
    pub const fn with_rpc_listen(mut self, addr: SocketAddr) -> Self {
        self.rpc_listen = Some(addr);
        self
    }

    /// Runs `sql` on the control connection after preflight checks succeed.
    #[must_use]
    pub const fn with_reset_sql(mut self, sql: &'a str) -> Self {
        self.reset_sql = Some(sql);
        self
    }

    /// Overrides the isolation level reported to fault-gating policies.
    #[must_use]
    pub const fn with_isolation_override(mut self, level: fault::IsolationLevel) -> Self {
        self.isolation_override = Some(level);
        self
    }

    /// Configures the scheduled external side-effect fault plan for this run.
    #[must_use]
    pub const fn with_external_faults(mut self, plan: &'a effect::ExternalFaultPlan) -> Self {
        self.external_faults = Some(plan);
        self
    }
}

/// Pre-connected control backend, preflight report, and optional choice oracle passed to
/// [`ProxyRuntime::start_with_deps`].
#[non_exhaustive]
pub struct RuntimeDeps<C> {
    /// Control backend handling wait observation, lock queries, and backend teardown.
    pub control: Arc<C>,
    /// Preflight report produced by `control.doctor()`.
    pub doctor: pg_control::DoctorReport,
    /// Optional deterministic choice oracle overriding [`choice::SeededChoices`].
    pub choice_oracle: Option<Box<dyn choice::ChoiceOracle + Send>>,
}

impl<C> fmt::Debug for RuntimeDeps<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeDeps")
            .field("doctor", &self.doctor)
            .field("has_choice_oracle", &self.choice_oracle.is_some())
            .finish()
    }
}

impl<C> RuntimeDeps<C> {
    /// Bundles an already-connected control backend and its preflight doctor report.
    #[must_use]
    pub const fn new(control: Arc<C>, doctor: pg_control::DoctorReport) -> Self {
        Self {
            control,
            doctor,
            choice_oracle: None,
        }
    }

    /// Attaches a custom deterministic choice oracle overriding [`choice::SeededChoices`].
    #[must_use]
    pub fn with_choice_oracle(
        mut self,
        oracle: impl choice::ChoiceOracle + Send + 'static,
    ) -> Self {
        self.choice_oracle = Some(Box::new(oracle));
        self
    }
}

/// Active proxy, broker, and optional Control RPC server with guaranteed teardown on drop.
pub struct ProxyRuntime<P> {
    handle: broker::BrokerHandle,
    doctor: pg_control::DoctorReport,
    broker_task: Option<JoinHandle<broker::BrokerRunOutput<P>>>,
    proxy: ListenerSlot,
    rpc: Option<ListenerSlot>,
}

impl<P> fmt::Debug for ProxyRuntime<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyRuntime")
            .field("proxy", &self.proxy)
            .field("rpc", &self.rpc)
            .field("doctor", &self.doctor)
            .field("broker_running", &self.broker_task.is_some())
            .finish()
    }
}

impl<P> ProxyRuntime<P>
where
    P: policy::Policy + Send + 'static,
{
    /// Connects [`pg_control::ControlPg`], runs `doctor()` and verifies health, optionally runs
    /// `options.reset_sql`, binds the proxy and optional Control RPC listeners, and spawns all
    /// runtime tasks.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if connecting, preflight checks, reset SQL, or socket binding
    /// fails.
    pub async fn start<O, F>(
        proxy_cfg: config::ProxyConfig,
        options: RuntimeOptions<'_>,
        coord: coordinator::Coordinator<P, O>,
        fault_injector: F,
    ) -> Result<Self, error::ProxyError>
    where
        O: observer::Observer + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
    {
        Self::start_with_oracle(proxy_cfg, options, coord, fault_injector, None).await
    }

    /// Connects [`pg_control::ControlPg`], runs `doctor()` and verifies health, optionally runs
    /// `options.reset_sql`, configures an optional deterministic choice oracle, binds the proxy
    /// and optional Control RPC listeners, and spawns all runtime tasks.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if connecting, preflight checks, reset SQL, or socket binding
    /// fails.
    pub async fn start_with_oracle<O, F>(
        mut proxy_cfg: config::ProxyConfig,
        options: RuntimeOptions<'_>,
        coord: coordinator::Coordinator<P, O>,
        fault_injector: F,
        choice_oracle: Option<Box<dyn choice::ChoiceOracle + Send>>,
    ) -> Result<Self, error::ProxyError>
    where
        O: observer::Observer + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
    {
        let control = Arc::new(
            pg_control::ControlPg::connect_with_tls(&proxy_cfg.upstream, &proxy_cfg.tls.upstream)
                .await?,
        );
        let doctor = control.doctor().await?;

        if !doctor.is_healthy() {
            return Err(error::ProxyError::DoctorFailed(format!(
                "{:?}",
                doctor.checks
            )));
        }

        if let Some(sql) = options.reset_sql {
            control.reset_sql(sql).await?;
        }

        proxy_cfg.isolation_level = options
            .isolation_override
            .unwrap_or(doctor.detected_isolation);

        let mut deps = RuntimeDeps::new(control, doctor);
        deps.choice_oracle = choice_oracle;

        Self::start_with_deps(proxy_cfg, options, coord, fault_injector, deps).await
    }

    /// Binds the proxy and optional Control RPC listeners against an already-connected
    /// [`pg_control::ControlBackend`] and spawns the broker, proxy, and optional RPC tasks.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if binding the proxy or Control RPC listener fails.
    pub async fn start_with_control<O, F, C>(
        proxy_cfg: config::ProxyConfig,
        options: RuntimeOptions<'_>,
        coord: coordinator::Coordinator<P, O>,
        fault_injector: F,
        control: Arc<C>,
        doctor: pg_control::DoctorReport,
    ) -> Result<Self, error::ProxyError>
    where
        O: observer::Observer + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
        C: pg_control::ControlBackend + 'static,
    {
        let deps = RuntimeDeps::new(control, doctor);

        Self::start_with_deps(proxy_cfg, options, coord, fault_injector, deps).await
    }

    /// Binds the proxy and optional Control RPC listeners using explicit [`RuntimeDeps`] and
    /// spawns the broker, proxy, and optional RPC tasks.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if binding the proxy or Control RPC listener fails.
    pub async fn start_with_deps<O, F, C>(
        proxy_cfg: config::ProxyConfig,
        options: RuntimeOptions<'_>,
        coord: coordinator::Coordinator<P, O>,
        fault_injector: F,
        deps: RuntimeDeps<C>,
    ) -> Result<Self, error::ProxyError>
    where
        O: observer::Observer + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
        C: pg_control::ControlBackend + 'static,
    {
        if let clock::ClockPolicy::Virtual(cfg) = proxy_cfg.clock {
            deps.control.sync_virtual_clock(cfg.initial).await?;
        }

        let mut broker_cfg =
            broker::BrokerConfig::new(proxy_cfg.clone(), options.seed, options.mode);

        if let Some(plan) = options.external_faults {
            broker_cfg = broker_cfg.with_external_faults(plan.clone());
        }
        let (mut sim_broker, handle) =
            broker::SimBroker::new(broker_cfg, coord, fault_injector, deps.control);

        if let Some(oracle) = deps.choice_oracle {
            sim_broker = sim_broker.with_choice_oracle(oracle);
        }

        let doctor = deps.doctor;
        let proxy_server = listener::ProxyServer::bind(proxy_cfg, handle.clone()).await?;
        let proxy_addr = proxy_server.local_addr();

        let rpc = match options.rpc_listen {
            Some(listen) => {
                let server = rpc::ControlRpcServer::bind(listen, handle.clone()).await?;
                Some(ListenerSlot::running(
                    server.local_addr(),
                    tokio::spawn(server.serve()),
                ))
            }
            None => None,
        };

        let broker_task = Some(tokio::spawn(sim_broker.run()));
        let proxy = ListenerSlot::running(proxy_addr, tokio::spawn(proxy_server.serve()));

        Ok(Self {
            handle,
            doctor,
            broker_task,
            proxy,
            rpc,
        })
    }

    /// Returns the bound local socket address of the PostgreSQL proxy listener.
    #[must_use]
    pub const fn proxy_addr(&self) -> SocketAddr {
        self.proxy.addr
    }

    /// Returns the bound local socket address of the Control RPC listener, if enabled.
    #[must_use]
    pub const fn rpc_addr(&self) -> Option<SocketAddr> {
        match &self.rpc {
            Some(slot) => Some(slot.addr),
            None => None,
        }
    }

    /// Returns a shared reference to the broker command handle.
    #[must_use]
    pub const fn handle(&self) -> &broker::BrokerHandle {
        &self.handle
    }

    /// Returns the preflight doctor report captured when this runtime started.
    #[must_use]
    pub const fn doctor(&self) -> &pg_control::DoctorReport {
        &self.doctor
    }

    /// Waits until graceful or fatal shutdown is broadcast, or until either listener task exits.
    ///
    /// Early listener exit outcomes are stored and surfaced by [`Self::shutdown`].
    pub async fn wait_for_exit_or_shutdown(&mut self) {
        let mut shutdown_rx = self.handle.subscribe_shutdown();

        if *shutdown_rx.borrow() == broker::ShutdownSignal::Stopping {
            return;
        }

        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_ok() && *shutdown_rx.borrow() == broker::ShutdownSignal::Stopping {
                    tracing::info!("received RPC or fatal broker shutdown; stopping runtime");
                }
            }
            joined = self.proxy.await_running() => {
                let signal = *shutdown_rx.borrow();
                self.handle.signal_shutdown();
                self.proxy.task = TaskSlot::Completed(Self::map_listener_result(
                    error::ListenerKind::Proxy,
                    joined,
                    signal,
                ));
                tracing::warn!("proxy listener task exited; initiating runtime shutdown");
            }
            joined = async {
                match self.rpc.as_mut() {
                    Some(slot) => slot.await_running().await,
                    None => pending().await,
                }
            } => {
                let signal = *shutdown_rx.borrow();
                self.handle.signal_shutdown();
                if let Some(slot) = self.rpc.as_mut() {
                    slot.task = TaskSlot::Completed(Self::map_listener_result(
                        error::ListenerKind::Rpc,
                        joined,
                        signal,
                    ));
                }
                tracing::warn!("RPC listener task exited; initiating runtime shutdown");
            }
        }
    }

    /// Requests graceful shutdown, drains listeners while the broker remains alive for backend
    /// teardown barriers, then stops the broker and returns its outcome together with the owned
    /// policy `P`.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if the broker task panicked or was already drained.
    pub async fn shutdown_with_policy(
        mut self,
    ) -> Result<broker::BrokerRunOutput<P>, error::ProxyError> {
        self.shutdown_inner().await
    }

    /// Requests graceful shutdown, drains listeners, stops the broker, and returns its outcome.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if the broker, proxy listener, or RPC listener failed or
    /// panicked.
    pub async fn shutdown(self) -> Result<broker::BrokerOutcome, error::ProxyError> {
        self.shutdown_with_policy().await?.outcome
    }

    /// Runs [`Self::shutdown_with_policy`] bounded by `shutdown_timeout`, aborting and awaiting
    /// remaining tasks on timeout.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::ShutdownTimeout`] if the deadline expires, or a task join
    /// error if the broker panicked.
    pub async fn shutdown_with_timeout_and_policy(
        mut self,
        shutdown_timeout: Duration,
    ) -> Result<broker::BrokerRunOutput<P>, error::ProxyError> {
        if let Ok(result) = timeout(shutdown_timeout, self.shutdown_inner()).await {
            return result;
        }

        tracing::warn!(
            timeout = ?shutdown_timeout,
            "runtime graceful shutdown timed out; aborting and joining remaining tasks"
        );
        self.abort_and_await_remaining().await;

        Err(error::ProxyError::ShutdownTimeout {
            timeout: shutdown_timeout,
        })
    }

    /// Runs [`Self::shutdown`] bounded by `shutdown_timeout`. If the timeout expires, aborts and
    /// awaits all remaining runtime tasks before returning [`error::ProxyError::ShutdownTimeout`].
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if shutdown times out or if the broker, proxy listener, or
    /// RPC listener failed or panicked.
    pub async fn shutdown_with_timeout(
        self,
        shutdown_timeout: Duration,
    ) -> Result<broker::BrokerOutcome, error::ProxyError> {
        self.shutdown_with_timeout_and_policy(shutdown_timeout)
            .await?
            .outcome
    }

    /// Runs [`Self::shutdown`] bounded by `shutdown_timeout`, racing against `cancel`.
    ///
    /// If `cancel` completes before graceful shutdown finishes, aborts and joins all remaining
    /// runtime tasks (bounded by [`DEFAULT_SHUTDOWN_JOIN_TIMEOUT`]) before returning
    /// `Err(value)`.
    pub async fn shutdown_with_cancel<F, T>(
        mut self,
        shutdown_timeout: Duration,
        cancel: F,
    ) -> Result<Result<broker::BrokerRunOutput<P>, error::ProxyError>, T>
    where
        F: Future<Output = T>,
    {
        tokio::select! {
            biased;
            cancelled = cancel => {
                self.abort_and_join().await;
                Err(cancelled)
            }
            res = timeout(shutdown_timeout, self.shutdown_inner()) => {
                match res {
                    Ok(result) => Ok(result),
                    Err(_) => {
                        tracing::warn!(
                            timeout = ?shutdown_timeout,
                            "runtime graceful shutdown timed out; aborting and joining remaining tasks"
                        );
                        self.abort_and_await_remaining().await;
                        Ok(Err(error::ProxyError::ShutdownTimeout {
                            timeout: shutdown_timeout,
                        }))
                    }
                }
            }
        }
    }

    async fn shutdown_inner(&mut self) -> Result<broker::BrokerRunOutput<P>, error::ProxyError> {
        let pre_shutdown_signal = self.handle.shutdown_signal();
        let proxy_exited_early = Self::is_slot_finished(&self.proxy.task);
        let rpc_exited_early = self
            .rpc
            .as_ref()
            .is_some_and(|slot| Self::is_slot_finished(&slot.task));

        self.handle.signal_shutdown();

        let proxy_res = Self::finish_listener_slot(
            &mut self.proxy.task,
            error::ListenerKind::Proxy,
            if proxy_exited_early {
                pre_shutdown_signal
            } else {
                broker::ShutdownSignal::Stopping
            },
        )
        .await;
        let rpc_res = match self.rpc.as_mut() {
            Some(slot) => {
                Self::finish_listener_slot(
                    &mut slot.task,
                    error::ListenerKind::Rpc,
                    if rpc_exited_early {
                        pre_shutdown_signal
                    } else {
                        broker::ShutdownSignal::Stopping
                    },
                )
                .await
            }
            None => None,
        };

        let _ = self.handle.shutdown().await;
        let mut run_output = Self::finish_broker_slot(&mut self.broker_task).await?;

        if run_output.outcome.is_ok() {
            if let Some(Err(err)) = proxy_res {
                run_output.outcome = Err(err);
            } else if let Some(Err(err)) = rpc_res {
                run_output.outcome = Err(err);
            }
        }

        Ok(run_output)
    }

    /// Signals shutdown, aborts any tasks still running after
    /// [`DEFAULT_SHUTDOWN_JOIN_TIMEOUT`], and awaits their completion so cleanup cannot hang.
    pub async fn abort_and_join(self) {
        let _ = self.abort_and_join_output().await;
    }

    /// Signals shutdown, drains listeners and broker within [`DEFAULT_SHUTDOWN_JOIN_TIMEOUT`],
    /// aborts any remaining tasks if the timeout expires, and returns the broker's
    /// [`broker::BrokerRunOutput`] (preserving `P`) if it completed cleanly or with a fatal error.
    pub async fn abort_and_join_output(mut self) -> Option<broker::BrokerRunOutput<P>> {
        self.handle.signal_shutdown();

        let join_future = async {
            self.proxy.join_discard().await;
            if let Some(slot) = self.rpc.as_mut() {
                slot.join_discard().await;
            }
            let _ = self.handle.shutdown().await;
            Self::finish_broker_slot(&mut self.broker_task).await.ok()
        };

        if let Ok(output) = timeout(DEFAULT_SHUTDOWN_JOIN_TIMEOUT, join_future).await {
            return output;
        }

        tracing::warn!(
            timeout = ?DEFAULT_SHUTDOWN_JOIN_TIMEOUT,
            "runtime shutdown join timeout expired; aborting remaining tasks"
        );
        self.abort_and_await_remaining().await;

        None
    }

    /// Signals shutdown, drains listeners and broker within [`DEFAULT_SHUTDOWN_JOIN_TIMEOUT`],
    /// and returns the broker's fatal error if it finished with one.
    pub async fn abort_and_join_error(self) -> Option<error::ProxyError> {
        self.abort_and_join_output()
            .await
            .and_then(|out| out.outcome.err())
    }

    async fn abort_and_await_remaining(&mut self) {
        self.proxy.abort();
        if let Some(slot) = self.rpc.as_ref() {
            slot.abort();
        }
        if let Some(handle) = self.broker_task.as_ref() {
            handle.abort();
        }

        self.proxy.join_discard().await;
        if let Some(slot) = self.rpc.as_mut() {
            slot.join_discard().await;
        }
        if let Some(handle) = self.broker_task.take() {
            let _ = handle.await;
        }
    }

    fn is_slot_finished(slot: &TaskSlot<Result<(), error::ProxyError>>) -> bool {
        matches!(slot, TaskSlot::Running(handle) if handle.is_finished())
    }

    async fn finish_listener_slot(
        slot: &mut TaskSlot<Result<(), error::ProxyError>>,
        listener: error::ListenerKind,
        signal: broker::ShutdownSignal,
    ) -> Option<Result<(), error::ProxyError>> {
        match slot {
            TaskSlot::Running(handle) => {
                let joined = handle.await;
                *slot = TaskSlot::Drained;
                Some(Self::map_listener_result(listener, joined, signal))
            }
            TaskSlot::Completed(_) => match std::mem::replace(slot, TaskSlot::Drained) {
                TaskSlot::Completed(res) => Some(res),
                _ => None,
            },
            TaskSlot::Drained => None,
        }
    }

    async fn finish_broker_slot(
        slot: &mut Option<JoinHandle<broker::BrokerRunOutput<P>>>,
    ) -> Result<broker::BrokerRunOutput<P>, error::ProxyError> {
        let handle = slot.as_mut().ok_or(error::ProxyError::BrokerClosed)?;
        let joined = handle.await;
        *slot = None;

        joined.map_err(error::ProxyError::TaskJoin)
    }

    fn map_listener_result(
        listener: error::ListenerKind,
        joined: Result<Result<(), error::ProxyError>, tokio::task::JoinError>,
        signal: broker::ShutdownSignal,
    ) -> Result<(), error::ProxyError> {
        match joined {
            Ok(Ok(())) if matches!(signal, broker::ShutdownSignal::Stopping) => Ok(()),
            Ok(Ok(())) => Err(error::ProxyError::EarlyListenerExit { listener }),
            Ok(Err(err)) => Err(err),
            Err(join_err) => Err(error::ProxyError::TaskJoin(join_err)),
        }
    }
}

impl<P> Drop for ProxyRuntime<P> {
    fn drop(&mut self) {
        self.handle.signal_shutdown();
        self.proxy.take_and_abort();
        if let Some(slot) = self.rpc.as_mut() {
            slot.take_and_abort();
        }
        if let Some(handle) = self.broker_task.take() {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use pgsim_core::trace;
    use pgwire_core::cancel;
    use tokio::sync::Notify;

    use super::*;
    use crate::test_support;

    fn make_runtime(
        proxy_task: JoinHandle<Result<(), error::ProxyError>>,
        rpc_task: Option<JoinHandle<Result<(), error::ProxyError>>>,
    ) -> (
        ProxyRuntime<policy::round_robin::RoundRobin>,
        broker::BrokerHandle,
    ) {
        let (sim_broker, handle) =
            test_support::make_broker(Arc::new(test_support::StubControl::new()));
        let broker_task = Some(tokio::spawn(sim_broker.run()));
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();

        let runtime = ProxyRuntime {
            handle: handle.clone(),
            doctor: pg_control::DoctorReport {
                checks: Vec::new(),
                detected_isolation: fault::IsolationLevel::ReadCommitted,
            },
            broker_task,
            proxy: ListenerSlot::running(addr, proxy_task),
            rpc: rpc_task.map(|handle| ListenerSlot::running(addr, handle)),
        };

        (runtime, handle)
    }

    #[tokio::test]
    async fn shutdown_keeps_broker_alive_until_proxy_drains_teardown() {
        let worker = ids::WorkerId(1);
        let pid = cancel::BackendPid(42);
        let (tx_ready, rx_ready) = tokio::sync::oneshot::channel();
        let (mut runtime, handle) = make_runtime(tokio::spawn(async { Ok(()) }), None);
        let conn = handle.attach_connection(worker, Some(pid)).await.unwrap();

        let h = handle.clone();
        let mut shutdown_rx = handle.subscribe_shutdown();
        runtime.proxy.task = TaskSlot::Running(tokio::spawn(async move {
            let _ = tx_ready.send(());
            shutdown_rx.changed().await.unwrap();
            assert_eq!(*shutdown_rx.borrow(), broker::ShutdownSignal::Stopping);
            h.teardown_and_terminate(conn, worker, pid).await
        }));

        rx_ready.await.unwrap();
        let outcome = runtime.shutdown().await.unwrap();
        assert!(outcome.trace.events().iter().any(|e| matches!(
            e,
            trace::TraceEvent::TeardownCompleted { worker: w, .. } if *w == worker
        )));
    }

    #[tokio::test]
    async fn wait_for_exit_signals_shutdown_on_early_listener_exit() {
        let exited = Arc::new(Notify::new());
        let exited_sig = Arc::clone(&exited);
        let (mut runtime, handle) = make_runtime(
            tokio::spawn(async move {
                exited_sig.notified().await;
                Ok(())
            }),
            None,
        );

        exited.notify_one();
        runtime.wait_for_exit_or_shutdown().await;
        assert_eq!(
            *handle.subscribe_shutdown().borrow(),
            broker::ShutdownSignal::Stopping
        );
        assert!(matches!(
            runtime.shutdown().await.unwrap_err(),
            error::ProxyError::EarlyListenerExit { .. }
        ));
    }

    #[tokio::test]
    async fn abort_and_join_stops_broker_with_cloned_handle() {
        let (runtime, _cloned_handle) = make_runtime(tokio::spawn(async { Ok(()) }), None);
        timeout(Duration::from_secs(1), runtime.abort_and_join())
            .await
            .expect("abort_and_join should stop broker even when cloned handle is held");
    }

    #[tokio::test]
    async fn abort_and_join_aborts_stalled_listener_on_timeout() {
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = crate::test_support::DropFlag(Arc::clone(&dropped));
        let (runtime, _cloned_handle) = make_runtime(
            tokio::spawn(async move {
                let _guard = flag;
                pending::<()>().await;
                Ok(())
            }),
            None,
        );

        timeout(
            DEFAULT_SHUTDOWN_JOIN_TIMEOUT + Duration::from_secs(2),
            runtime.abort_and_join(),
        )
        .await
        .expect("abort_and_join should terminate stalled task after timeout");
        assert!(
            dropped.load(Ordering::SeqCst),
            "stalled listener future should have been aborted and dropped, not detached"
        );
    }

    #[tokio::test]
    async fn shutdown_with_timeout_aborts_and_joins_stalled_listener() {
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = crate::test_support::DropFlag(Arc::clone(&dropped));
        let (runtime, _cloned_handle) = make_runtime(
            tokio::spawn(async move {
                let _guard = flag;
                pending::<()>().await;
                Ok(())
            }),
            None,
        );

        let err = runtime
            .shutdown_with_timeout(Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(matches!(err, error::ProxyError::ShutdownTimeout { .. }));
        assert!(
            dropped.load(Ordering::SeqCst),
            "stalled listener future should have been aborted and joined on shutdown timeout"
        );
    }
}
