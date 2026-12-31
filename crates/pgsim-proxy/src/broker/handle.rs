//! Async command channel and clonable [`BrokerHandle`] targeting [`super::SimBroker`].

use std::fmt;

use pgsim_core::{choice, clock, effect, fault, ids, trace};
use pgwire_core::cancel;
use tokio::sync::{mpsc, oneshot, watch};

use crate::{broker, error};

/// Worker lifecycle and broker status/shutdown commands.
pub(super) enum LifecycleCmd {
    Register {
        worker: ids::WorkerId,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    Checkpoint {
        worker: ids::WorkerId,
        label: trace::CheckpointLabel,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    Parked {
        worker: ids::WorkerId,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    Unparked {
        worker: ids::WorkerId,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    Done {
        worker: ids::WorkerId,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    Status {
        reply: oneshot::Sender<broker::BrokerStatus>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

/// Deterministic scheduler step-turn commands scoped to a `(WorkerId, ConnectionId)` or external
/// effect boundary.
pub(super) enum StepCmd {
    RequestStep {
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    CompleteStep {
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        completion: broker::StepCompletion,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    External {
        worker: ids::WorkerId,
        label: trace::EffectLabel,
        reply: oneshot::Sender<Result<effect::ExternalStepOutcome, error::ProxyError>>,
    },
}

/// Fault-site recording and evaluation commands.
pub(super) enum FaultCmd {
    EvaluateSite {
        worker: ids::WorkerId,
        kind: fault::SiteKind,
        sql_fingerprint: Option<trace::SqlFingerprint>,
        isolation: Option<fault::IsolationLevel>,
        tx_control: fault::TxControlSite,
        reply: oneshot::Sender<Result<fault::FaultAction, error::ProxyError>>,
    },
    RecordWireSignals {
        signals: broker::UnitWireSignals,
        reply: oneshot::Sender<()>,
    },
}

/// Connection registration, lock-wait observation, and teardown barrier commands.
pub(super) enum ControlCmd {
    AttachConnection {
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
        reply: oneshot::Sender<Result<ids::ConnectionId, error::ProxyError>>,
    },
    AttachUnbound {
        pid: Option<cancel::BackendPid>,
        reply: oneshot::Sender<Result<ids::ConnectionId, error::ProxyError>>,
    },
    AttachAutoAssigned {
        pid: Option<cancel::BackendPid>,
        reply: oneshot::Sender<Result<(ids::ConnectionId, ids::WorkerId), error::ProxyError>>,
    },
    RebindConnection {
        conn: ids::ConnectionId,
        target: broker::ConnectionBinding,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    DetachConnection {
        conn: ids::ConnectionId,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    ObserveBlocked {
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
        reply: oneshot::Sender<Result<broker::ObserveBlockedOutcome, error::ProxyError>>,
    },
    TeardownAndTerminate {
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
}

/// Deterministic `any()` choice oracle request commands.
pub(super) enum ChoiceCmd {
    Choose {
        worker: ids::WorkerId,
        domain: choice::ChoiceDomain,
        reply: oneshot::Sender<Result<choice::ChoiceValue, error::ProxyError>>,
    },
}

/// Deterministic virtual clock query and advance commands.
pub(super) enum ClockCmd {
    Now {
        reply: oneshot::Sender<Result<clock::SimTimestamp, error::ProxyError>>,
    },
    Advance {
        worker: Option<ids::WorkerId>,
        delta: clock::ClockDelta,
        reply: oneshot::Sender<Result<clock::SimTimestamp, error::ProxyError>>,
    },
}

/// Internal message sent over [`BrokerHandle`] to the single-threaded [`super::SimBroker`] loop.
pub(super) enum BrokerCmd {
    Lifecycle(LifecycleCmd),
    Step(StepCmd),
    Fault(FaultCmd),
    Control(ControlCmd),
    Choice(ChoiceCmd),
    Clock(ClockCmd),
}

/// Clonable async handle for sending scheduling, fault, and lifecycle commands to
/// [`super::SimBroker`].
#[derive(Clone)]
pub struct BrokerHandle {
    tx: mpsc::Sender<BrokerCmd>,
    shutdown_tx: watch::Sender<broker::ShutdownSignal>,
    shutdown_rx: watch::Receiver<broker::ShutdownSignal>,
}

impl fmt::Debug for BrokerHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BrokerHandle")
            .field("is_closed", &self.tx.is_closed())
            .field("shutdown", &*self.shutdown_rx.borrow())
            .finish()
    }
}

impl BrokerHandle {
    pub(super) const fn new(
        tx: mpsc::Sender<BrokerCmd>,
        shutdown_tx: watch::Sender<broker::ShutdownSignal>,
        shutdown_rx: watch::Receiver<broker::ShutdownSignal>,
    ) -> Self {
        Self {
            tx,
            shutdown_tx,
            shutdown_rx,
        }
    }

    /// Subscribes to the broker's shutdown lifecycle signal.
    #[must_use]
    pub fn subscribe_shutdown(&self) -> watch::Receiver<broker::ShutdownSignal> {
        self.shutdown_rx.clone()
    }

    /// Returns the broker's currently observed shutdown lifecycle signal.
    #[must_use]
    pub(crate) fn shutdown_signal(&self) -> broker::ShutdownSignal {
        *self.shutdown_rx.borrow()
    }

    /// Broadcasts the shutdown signal without blocking or awaiting the broker loop.
    ///
    /// Safe to invoke from synchronous [`Drop`] implementations.
    pub fn signal_shutdown(&self) {
        let _ = self.shutdown_tx.send(broker::ShutdownSignal::Stopping);
    }

    /// Registers a logical worker (idempotent if already registered).
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::BrokerClosed`] or [`error::ProxyError::Core`].
    pub async fn register_worker(&self, worker: ids::WorkerId) -> Result<(), error::ProxyError> {
        self.request(|reply| BrokerCmd::Lifecycle(LifecycleCmd::Register { worker, reply }))
            .await?
    }

    /// Emits a validated non-secret developer checkpoint event for `worker`.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::BrokerClosed`] or [`error::ProxyError::Core`].
    pub async fn checkpoint(
        &self,
        worker: ids::WorkerId,
        label: trace::CheckpointLabel,
    ) -> Result<(), error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Lifecycle(LifecycleCmd::Checkpoint {
                worker,
                label,
                reply,
            })
        })
        .await?
    }

    /// Schedules a cross-service external side-effect step for `(worker, label)` and returns
    /// whether the caller should proceed or simulate a scheduled external fault.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::BrokerClosed`] if the broker stopped, or
    /// [`error::ProxyError::Core`] if scheduling or virtual clock advancement fails.
    pub async fn external_step(
        &self,
        worker: ids::WorkerId,
        label: trace::EffectLabel,
    ) -> Result<effect::ExternalStepOutcome, error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Step(StepCmd::External {
                worker,
                label,
                reply,
            })
        })
        .await?
    }

    /// Marks a worker temporarily parked outside the database.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if the broker closed or the transition failed.
    pub async fn mark_parked(&self, worker: ids::WorkerId) -> Result<(), error::ProxyError> {
        self.request(|reply| BrokerCmd::Lifecycle(LifecycleCmd::Parked { worker, reply }))
            .await?
    }

    /// Marks a previously parked worker unparked.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if the broker closed or the transition failed.
    pub async fn mark_unparked(&self, worker: ids::WorkerId) -> Result<(), error::ProxyError> {
        self.request(|reply| BrokerCmd::Lifecycle(LifecycleCmd::Unparked { worker, reply }))
            .await?
    }

    /// Marks a worker finished, releasing any locks it held once all connections detach.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if the broker closed or the transition failed.
    pub async fn mark_done(&self, worker: ids::WorkerId) -> Result<(), error::ProxyError> {
        self.request(|reply| BrokerCmd::Lifecycle(LifecycleCmd::Done { worker, reply }))
            .await?
    }

    /// Fetches a snapshot of worker states and completed steps.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::BrokerClosed`] if the broker stopped.
    pub async fn status(&self) -> Result<broker::BrokerStatus, error::ProxyError> {
        self.request(|reply| BrokerCmd::Lifecycle(LifecycleCmd::Status { reply }))
            .await
    }

    /// Requests graceful broker shutdown.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::BrokerClosed`] if the broker already stopped.
    pub async fn shutdown(&self) -> Result<(), error::ProxyError> {
        self.request(|reply| BrokerCmd::Lifecycle(LifecycleCmd::Shutdown { reply }))
            .await
    }

    /// Requests a deterministic choice within `domain` for `worker`.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::BrokerClosed`] if the broker stopped, or
    /// [`error::ProxyError::Core`] if the choice oracle diverged or overflowed its index.
    pub async fn choose(
        &self,
        worker: ids::WorkerId,
        domain: choice::ChoiceDomain,
    ) -> Result<choice::ChoiceValue, error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Choice(ChoiceCmd::Choose {
                worker,
                domain,
                reply,
            })
        })
        .await?
    }

    /// Reads the current virtual clock timestamp.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::BrokerClosed`] if the broker stopped, or
    /// [`error::ProxyError::Core`] with `ClockNotVirtual` in wall-clock mode.
    pub async fn clock_now(&self) -> Result<clock::SimTimestamp, error::ProxyError> {
        self.request(|reply| BrokerCmd::Clock(ClockCmd::Now { reply }))
            .await?
    }

    /// Advances the virtual clock by `delta` and synchronizes PostgreSQL before returning.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::BrokerClosed`] if the broker stopped, or
    /// [`error::ProxyError::Core`] on `ClockNotVirtual`, `ClockOverflow`, or unknown worker.
    pub async fn advance_clock(
        &self,
        worker: Option<ids::WorkerId>,
        delta: clock::ClockDelta,
    ) -> Result<clock::SimTimestamp, error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Clock(ClockCmd::Advance {
                worker,
                delta,
                reply,
            })
        })
        .await?
    }

    /// Attaches a new connection slot for `worker` (with optional backend PID) and returns its
    /// unique [`ids::ConnectionId`].
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if registration fails or the broker closed.
    pub(crate) async fn attach_connection(
        &self,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
    ) -> Result<ids::ConnectionId, error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Control(ControlCmd::AttachConnection { worker, pid, reply })
        })
        .await?
    }

    /// Attaches an unbound connection slot in `DynamicSession` mode without registering a worker.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::BrokerClosed`] if the broker stopped.
    pub(crate) async fn attach_unbound(
        &self,
        pid: Option<cancel::BackendPid>,
    ) -> Result<ids::ConnectionId, error::ProxyError> {
        self.request(|reply| BrokerCmd::Control(ControlCmd::AttachUnbound { pid, reply }))
            .await?
    }

    /// Deterministically assigns and registers a worker ID, attaching the connection under
    /// `config.on_disconnect`.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if the worker ID space is exhausted, registration fails, or
    /// the broker closed.
    pub(crate) async fn attach_auto_assigned(
        &self,
        pid: Option<cancel::BackendPid>,
    ) -> Result<(ids::ConnectionId, ids::WorkerId), error::ProxyError> {
        self.request(|reply| BrokerCmd::Control(ControlCmd::AttachAutoAssigned { pid, reply }))
            .await?
    }

    /// Rebinds an idle connection to `target` without disturbing its backend PID mapping.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if the connection holds an active step token, is detached or
    /// terminating, worker registration fails, or the broker closed.
    pub(crate) async fn rebind_connection(
        &self,
        conn: ids::ConnectionId,
        target: broker::ConnectionBinding,
    ) -> Result<(), error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Control(ControlCmd::RebindConnection {
                conn,
                target,
                reply,
            })
        })
        .await?
    }

    /// Removes a connection slot without terminating a backend.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::BrokerClosed`] if the broker stopped.
    pub(crate) async fn detach_connection(
        &self,
        conn: ids::ConnectionId,
    ) -> Result<(), error::ProxyError> {
        self.request(|reply| BrokerCmd::Control(ControlCmd::DetachConnection { conn, reply }))
            .await?
    }

    /// Acquires a scheduled step turn for `(worker, conn)`, respecting active teardown barriers.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if scheduling fails or the broker closed.
    pub(crate) async fn request_step(
        &self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
    ) -> Result<(), error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Step(StepCmd::RequestStep {
                conn,
                worker,
                pid,
                reply,
            })
        })
        .await?
    }

    /// Records a candidate fault site and queries the configured fault injector.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if site index tracking overflows or the broker closed.
    pub(crate) async fn evaluate_site(
        &self,
        worker: ids::WorkerId,
        kind: fault::SiteKind,
        sql_fingerprint: Option<trace::SqlFingerprint>,
        isolation: Option<fault::IsolationLevel>,
        tx_control: fault::TxControlSite,
    ) -> Result<fault::FaultAction, error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Fault(FaultCmd::EvaluateSite {
                worker,
                kind,
                sql_fingerprint,
                isolation,
                tx_control,
                reply,
            })
        })
        .await?
    }

    /// Records wire-level coverage signals from an ungranted or faulted execution unit.
    ///
    /// Ignores broker shutdown errors so coverage reporting never disrupts teardown.
    pub(crate) async fn record_wire_signals(&self, signals: broker::UnitWireSignals) {
        if signals.is_empty() {
            return;
        }

        let _ = self
            .request(|reply| BrokerCmd::Fault(FaultCmd::RecordWireSignals { signals, reply }))
            .await;
    }

    /// Marks the active unit owned by `conn` completed (or wakes a previously blocked waiter).
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if the coordinator update fails or the broker closed.
    pub(crate) async fn complete_step(
        &self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        completion: broker::StepCompletion,
    ) -> Result<(), error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Step(StepCmd::CompleteStep {
                conn,
                worker,
                completion,
                reply,
            })
        })
        .await?
    }

    /// Queries `pg_blocking_pids(pid)` and updates the wait-for lock graph.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if the control query or broker fails.
    pub(crate) async fn observe_blocked(
        &self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
    ) -> Result<broker::ObserveBlockedOutcome, error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Control(ControlCmd::ObserveBlocked {
                conn,
                worker,
                pid,
                reply,
            })
        })
        .await?
    }

    /// Returns `true` if shutdown has been signalled on the broker's watch channel.
    #[must_use]
    pub fn is_stopping(&self) -> bool {
        *self.shutdown_rx.borrow() == broker::ShutdownSignal::Stopping
    }

    /// Runs the asynchronous `pg_terminate_backend` + `pg_stat_activity` teardown barrier.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] if termination times out or fails.
    pub(crate) async fn teardown_and_terminate(
        &self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
    ) -> Result<(), error::ProxyError> {
        self.request(|reply| {
            BrokerCmd::Control(ControlCmd::TeardownAndTerminate {
                conn,
                worker,
                pid,
                reply,
            })
        })
        .await?
    }

    async fn request<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<T>) -> BrokerCmd,
    ) -> Result<T, error::ProxyError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(build(reply))
            .await
            .map_err(|_| error::ProxyError::BrokerClosed)?;

        rx.await.map_err(|_| error::ProxyError::BrokerClosed)
    }
}
