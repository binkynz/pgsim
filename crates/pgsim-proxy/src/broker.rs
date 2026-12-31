//! Central simulation broker bridging `Coordinator`, `FaultInjector`, `ControlBackend`,
//! per-connection tasks, and the local Control RPC server.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
};

use pgsim_core::{
    choice, coordinator, effect, fault, ids, lock_graph, observer, policy,
    policy::dpor::dependence, trace,
};
use pgwire_core::{backend, cancel, sqlstate};
use tokio::sync::{mpsc, watch};

use crate::{config, error, pg_control};

mod connections;
mod effects;
mod handle;
mod ledger;
mod state;

#[cfg(test)]
mod tests;

pub(crate) use connections::ConnectionBinding;
pub use handle::BrokerHandle;

/// Internal command channel bound between connections/RPC clients and the broker loop.
const BROKER_CHANNEL_CAPACITY: usize = 256;

/// Lifecycle signal broadcast to the proxy listener and Control RPC server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ShutdownSignal {
    /// Proxy and RPC server are actively accepting connections.
    Running,
    /// Graceful shutdown has been requested.
    Stopping,
}

/// Snapshot of registered worker states, queued step waiters, and completed-step counter.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BrokerStatus {
    /// Current lifecycle state for each registered worker.
    pub workers: BTreeMap<ids::WorkerId, coordinator::WorkerState>,
    /// Number of step requests currently queued per worker awaiting a broker grant.
    pub queued_waiters: BTreeMap<ids::WorkerId, usize>,
    /// Zero-based completed-step counter.
    pub step: ids::StepIndex,
}

/// Transaction-boundary activity observed during a single execution unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepTxTransition {
    /// No `COMMIT` or `ROLLBACK` completed in the unit.
    Normal,
    /// Unit ended cleanly with `COMMIT` or `ROLLBACK` and returned to `Idle`.
    TxEnded,
    /// Multi-statement commit/restart, post-commit statement/error, or savepoint rollback.
    Ambiguous,
}

/// Wire-level coverage signals collected across one execution unit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnitWireSignals {
    commands: BTreeSet<observer::CommandBucket>,
    sqlstates: BTreeSet<sqlstate::SqlState>,
    tx_from: backend::TransactionStatus,
    tx_to: backend::TransactionStatus,
}

impl UnitWireSignals {
    /// Creates an empty signal bundle initialized from the unit's starting transaction status.
    pub(crate) const fn new(tx_from: backend::TransactionStatus) -> Self {
        Self {
            commands: BTreeSet::new(),
            sqlstates: BTreeSet::new(),
            tx_from,
            tx_to: tx_from,
        }
    }

    /// Records a completed command bucket.
    pub(crate) fn record_command(&mut self, command: observer::CommandBucket) {
        self.commands.insert(command);
    }

    /// Records an observed SQLSTATE error code.
    pub(crate) fn record_sqlstate(&mut self, code: sqlstate::SqlState) {
        self.sqlstates.insert(code);
    }

    /// Updates the ending transaction status for this unit.
    pub(crate) const fn finish_at(&mut self, tx_to: backend::TransactionStatus) {
        self.tx_to = tx_to;
    }

    /// Resets the starting and ending transaction status to `status`.
    pub(crate) const fn reset_tx_status(&mut self, status: backend::TransactionStatus) {
        self.tx_from = status;
        self.tx_to = status;
    }

    /// Clears any recorded transaction status transition while preserving commands and SQLSTATEs.
    pub(crate) const fn clear_transition(&mut self) {
        self.tx_to = self.tx_from;
    }

    /// Returns the observed command buckets.
    pub(crate) const fn commands(&self) -> &BTreeSet<observer::CommandBucket> {
        &self.commands
    }

    /// Returns the observed SQLSTATE error codes.
    pub(crate) const fn sqlstates(&self) -> &BTreeSet<sqlstate::SqlState> {
        &self.sqlstates
    }

    /// Returns the starting transaction status.
    pub(crate) const fn tx_from(&self) -> backend::TransactionStatus {
        self.tx_from
    }

    /// Returns the ending transaction status.
    pub(crate) const fn tx_to(&self) -> backend::TransactionStatus {
        self.tx_to
    }

    /// Returns `true` when no commands, SQLSTATE errors, or status transitions were observed.
    pub(crate) fn is_empty(&self) -> bool {
        self.commands.is_empty() && self.sqlstates.is_empty() && self.tx_from == self.tx_to
    }
}

impl Default for UnitWireSignals {
    fn default() -> Self {
        Self::new(backend::TransactionStatus::Idle)
    }
}

/// Connection-level completion context passed when a broker-granted unit finishes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StepCompletion {
    pub(crate) pid: Option<cancel::BackendPid>,
    pub(crate) tx_status: backend::TransactionStatus,
    pub(crate) tx_transition: StepTxTransition,
    pub(crate) wire_signals: UnitWireSignals,
    pub(crate) sql_fingerprint: Option<trace::SqlFingerprint>,
}

/// Result of querying `pg_blocking_pids()` for an in-flight worker backend.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ObserveBlockedOutcome {
    /// No managed worker is currently blocking this backend.
    Unblocked,
    /// Backend is blocked on one or more managed workers.
    Blocked,
    /// A wait-for cycle was detected among managed workers.
    Deadlock(lock_graph::WaitCycle),
}

/// Non-trace simulation telemetry and artifacts bundled for [`BrokerOutcome::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunArtifacts {
    /// All candidate fault sites observed in monotonic per-worker order.
    pub observed_sites: Vec<fault::FaultSite>,
    /// All faults that actually fired during the run.
    pub faults_fired: Vec<fault::ScheduledFault>,
    /// Any wait-for cycles observed during the run.
    pub deadlocks: Vec<lock_graph::WaitCycle>,
    /// Deterministic `any()` choice decisions recorded during the run.
    pub choices: Vec<choice::ChoiceDecision>,
    /// Per-step relation-lock access footprints captured during the run.
    pub step_accesses: Vec<dependence::StepAccessRecord>,
    /// Wire- and trace-level coverage snapshot collected during the run.
    pub coverage: observer::CoverageSnapshot,
    /// Final completed-step counter.
    pub final_step: ids::StepIndex,
}

impl Default for RunArtifacts {
    fn default() -> Self {
        Self {
            observed_sites: Vec::new(),
            faults_fired: Vec::new(),
            deadlocks: Vec::new(),
            choices: Vec::new(),
            step_accesses: Vec::new(),
            coverage: observer::CoverageSnapshot::new(),
            final_step: ids::StepIndex::ZERO,
        }
    }
}

impl RunArtifacts {
    /// Creates an empty [`RunArtifacts`] bundle.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

/// Final outcome returned when [`SimBroker::run`] finishes cleanly after shutdown.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BrokerOutcome {
    /// Validated redacted simulation trace recorded during the run.
    pub trace: trace::Trace,
    /// All candidate fault sites observed in monotonic per-worker order.
    pub observed_sites: Vec<fault::FaultSite>,
    /// All faults that actually fired during the run.
    pub faults_fired: Vec<fault::ScheduledFault>,
    /// Any wait-for cycles observed during the run.
    pub deadlocks: Vec<lock_graph::WaitCycle>,
    /// Deterministic `any()` choice decisions recorded during the run.
    pub choices: Vec<choice::ChoiceDecision>,
    /// Per-step relation-lock access footprints captured during the run.
    pub step_accesses: Vec<dependence::StepAccessRecord>,
    /// Wire- and trace-level coverage snapshot collected during the run.
    pub coverage: observer::CoverageSnapshot,
    /// Final completed-step counter.
    pub final_step: ids::StepIndex,
}

impl BrokerOutcome {
    /// Constructs a [`BrokerOutcome`] from a validated trace and its collected [`RunArtifacts`].
    #[must_use]
    pub fn new(trace: trace::Trace, artifacts: RunArtifacts) -> Self {
        Self {
            trace,
            observed_sites: artifacts.observed_sites,
            faults_fired: artifacts.faults_fired,
            deadlocks: artifacts.deadlocks,
            choices: artifacts.choices,
            step_accesses: artifacts.step_accesses,
            coverage: artifacts.coverage,
            final_step: artifacts.final_step,
        }
    }
}

/// Result returned by [`SimBroker::run`], preserving the owned scheduling policy `P` even when
/// the run terminates early (such as `SleepSetPruned` or `ScheduleDiverged`).
#[derive(Debug)]
#[non_exhaustive]
pub struct BrokerRunOutput<P> {
    /// Completed broker outcome, or the fatal error that aborted the run.
    pub outcome: Result<BrokerOutcome, error::ProxyError>,
    /// Owned scheduling policy recovered from the coordinator.
    pub policy: P,
}

/// Configuration passed into [`SimBroker::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BrokerConfig {
    /// Proxy framing, isolation, and polling configuration.
    pub proxy: config::ProxyConfig,
    /// Deterministic seed recorded in the output trace.
    pub seed: ids::Seed,
    /// Exploration mode recorded in the output trace.
    pub mode: policy::ExplorationMode,
    /// Scheduled external side-effect faults evaluated at `external_step` boundaries.
    pub external_faults: effect::ExternalFaultPlan,
}

impl BrokerConfig {
    /// Constructs a [`BrokerConfig`] from proxy settings, trace seed, and exploration mode with
    /// no scheduled external faults.
    #[must_use]
    pub const fn new(
        proxy: config::ProxyConfig,
        seed: ids::Seed,
        mode: policy::ExplorationMode,
    ) -> Self {
        Self {
            proxy,
            seed,
            mode,
            external_faults: effect::ExternalFaultPlan::empty(),
        }
    }

    /// Configures the scheduled external side-effect fault plan for this broker run.
    #[must_use]
    pub fn with_external_faults(mut self, external_faults: effect::ExternalFaultPlan) -> Self {
        self.external_faults = external_faults;
        self
    }
}

/// Deterministic broker loop driving synchronous scheduling transitions and non-blocking
/// background control-plane queries.
pub struct SimBroker<P, O, F, C> {
    state: state::BrokerState<P, O, F>,
    executor: effects::ControlExecutor<C>,
    cmd_rx: mpsc::Receiver<handle::BrokerCmd>,
    shutdown_tx: watch::Sender<ShutdownSignal>,
}

impl<P, O, F, C> fmt::Debug for SimBroker<P, O, F, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimBroker")
            .field("state", &self.state)
            .field("shutdown", &*self.shutdown_tx.borrow())
            .finish()
    }
}

impl<P, O, F, C> SimBroker<P, O, F, C>
where
    P: policy::Policy + Send + 'static,
    O: observer::Observer + Send + 'static,
    F: fault::FaultInjector + Send + 'static,
    C: pg_control::ControlBackend + 'static,
{
    /// Constructs a new [`SimBroker`] and returns it together with its clonable
    /// [`BrokerHandle`].
    #[must_use]
    pub fn new(
        config: BrokerConfig,
        coordinator: coordinator::Coordinator<P, O>,
        fault_injector: F,
        control: Arc<C>,
    ) -> (Self, BrokerHandle) {
        let (cmd_tx, cmd_rx) = mpsc::channel(BROKER_CHANNEL_CAPACITY);
        let (shutdown_tx, shutdown_rx) = watch::channel(ShutdownSignal::Running);
        let handle = BrokerHandle::new(cmd_tx, shutdown_tx.clone(), shutdown_rx);
        let executor = effects::ControlExecutor::new(
            control,
            config.proxy.timings.teardown_timeout,
            config.proxy.timings.teardown_poll_interval,
        );
        let state =
            state::BrokerState::new(config, coordinator, fault_injector, shutdown_tx.clone());

        let broker = Self {
            state,
            executor,
            cmd_rx,
            shutdown_tx,
        };

        (broker, handle)
    }

    /// Replaces the deterministic choice oracle used to answer `any()` draws.
    #[must_use]
    pub fn with_choice_oracle(
        mut self,
        oracle: impl choice::ChoiceOracle + Send + 'static,
    ) -> Self {
        self.state.set_choice_oracle(Box::new(oracle));
        self
    }

    /// Runs the broker event loop until [`BrokerHandle::shutdown`] is invoked, a fatal teardown
    /// or drain error occurs, or all external handles drop.
    pub async fn run(mut self) -> BrokerRunOutput<P> {
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let mut stopping_observed = *shutdown_rx.borrow() == ShutdownSignal::Stopping;
        if stopping_observed {
            self.state.on_shutdown_signal();
        }

        loop {
            let arrival_deadline = (!stopping_observed)
                .then_some(self.state.arrival_deadline())
                .flatten();

            let has_effects = !self.executor.is_empty();

            tokio::select! {
                biased;

                changed = shutdown_rx.changed(), if !stopping_observed => {
                    if changed.is_err() || *shutdown_rx.borrow() == ShutdownSignal::Stopping {
                        stopping_observed = true;
                        self.state.on_shutdown_signal();
                    }
                }
                Some(event) = self.executor.next_event(), if has_effects => {
                    let emitted = self.state.handle_control_event(event);
                    if self.dispatch_effects(emitted) {
                        break;
                    }
                }
                maybe_cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        break;
                    };

                    let emitted = self.state.handle_cmd(cmd);
                    if self.dispatch_effects(emitted) {
                        break;
                    }
                }
                () = tokio::time::sleep_until(arrival_deadline.unwrap_or_else(tokio::time::Instant::now)), if arrival_deadline.is_some() => {
                    let emitted = self.state.on_arrival_timeout();
                    if self.dispatch_effects(emitted) {
                        break;
                    }
                }
            }
        }

        self.drain_in_flight_terminates().await;
        self.executor.abort_all().await;

        self.state.into_run_output()
    }

    async fn drain_in_flight_terminates(&mut self) {
        if !self.executor.has_in_flight_terminates() {
            return;
        }

        let deadline = tokio::time::Instant::now() + self.state.teardown_timeout();

        while self.executor.has_in_flight_terminates() {
            tokio::select! {
                biased;

                maybe_event = self.executor.next_event() => {
                    let Some(event) = maybe_event else {
                        break;
                    };
                    let emitted = self.state.handle_control_event(event);
                    for effect in emitted {
                        if matches!(effect, effects::BrokerEffect::TerminateBackend { .. }) {
                            self.executor.spawn(effect);
                        }
                    }
                }
                () = tokio::time::sleep_until(deadline) => {
                    tracing::warn!(
                        timeout = ?self.state.teardown_timeout(),
                        "timed out waiting for in-flight backend terminations to finish"
                    );
                    break;
                }
            }
        }
    }

    fn dispatch_effects(&mut self, emitted: Vec<effects::BrokerEffect>) -> bool {
        let mut stop = false;

        for effect in emitted {
            if matches!(effect, effects::BrokerEffect::Stop) {
                stop = true;
            } else {
                self.executor.spawn(effect);
            }
        }

        stop
    }
}
