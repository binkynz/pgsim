//! First-class `(WorkerId, ConnectionId)` tracking owning per-connection backend PIDs,
//! open-transaction lock footprints, step-waiter queues, and termination barriers.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use pgsim_core::{effect, ids, policy::dpor::dependence, trace};
use pgwire_core::cancel;
use tokio::sync::oneshot;

use crate::{config, error};

/// Ownership binding of a proxied connection to a logical simulation worker.
///
/// Unbound idle pool connections cannot hold step tokens, open-transaction lock footprints, or
/// appear in wait-for lock graphs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConnectionBinding {
    /// Attached without an active logical worker (idle pooled connection in `DynamicSession`).
    Unbound,
    /// Bound to a registered logical simulation worker.
    Bound(ids::WorkerId),
}

impl ConnectionBinding {
    /// Returns the bound [`ids::WorkerId`], or `None` when [`Self::Unbound`].
    pub(crate) const fn worker(self) -> Option<ids::WorkerId> {
        match self {
            Self::Unbound => None,
            Self::Bound(worker) => Some(worker),
        }
    }
}

/// Result of attempting to rebind a live connection to a new [`ConnectionBinding`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RebindOutcome {
    /// The connection already had the requested binding.
    Unchanged,
    /// The connection moved from `from` to `to`.
    Rebound {
        from: ConnectionBinding,
        to: ConnectionBinding,
    },
}

/// Result of detaching a connection slot without backend termination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DetachOutcome {
    /// Connection was absent or already detached.
    Missing,
    /// Detached an unbound connection without touching any worker slot.
    Unbound,
    /// Detached a connection bound to `worker`.
    Bound {
        worker: ids::WorkerId,
        was_active: bool,
        has_remaining: bool,
    },
}

/// Disconnect lifecycle policy assigned to a worker slot.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) enum WorkerLifecycle {
    /// Explicit or dynamic worker whose `Done` transition is caller-managed.
    #[default]
    Managed,
    /// Auto-assigned worker following `policy` when its last live connection closes.
    AutoAssigned(config::DisconnectPolicy),
}

/// Waiter channel resolving when the broker grants a connection its next DB step turn.
pub(super) type StepGrantReply = oneshot::Sender<Result<(), error::ProxyError>>;

/// Waiter channel resolving when the broker grants and evaluates a worker's external step.
pub(super) type ExternalStepReply =
    oneshot::Sender<Result<effect::ExternalStepOutcome, error::ProxyError>>;

/// Queued scheduler waiter belonging to a worker.
///
/// Closing or terminating a database connection cancels only matching [`Self::Database`] waiters,
/// preserving pending [`Self::External`] waiters.
pub(super) enum StepWaiter {
    /// Database wire step awaiting a broker turn for `conn`.
    Database {
        conn: ids::ConnectionId,
        reply: StepGrantReply,
    },
    /// Cross-service external side-effect step awaiting a broker turn and fault evaluation.
    External {
        label: trace::EffectLabel,
        reply: ExternalStepReply,
    },
}

impl StepWaiter {
    const fn is_for_conn(&self, target: ids::ConnectionId) -> bool {
        matches!(self, Self::Database { conn, .. } if conn.get() == target.get())
    }

    fn fail(self, err: error::ProxyError) {
        match self {
            Self::Database { reply, .. } => {
                let _ = reply.send(Err(err));
            }
            Self::External { reply, .. } => {
                let _ = reply.send(Err(err));
            }
        }
    }
}

/// Execution phase of a connection currently holding a broker-granted step token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActivePhase {
    /// Actively executing a scheduled step in PostgreSQL.
    Active,
    /// Blocked in PostgreSQL while executing `step`.
    Blocked,
    /// PostgreSQL finished `step`; `pg_locks` relation/advisory snapshot capture is in flight.
    CapturingLocks,
}

/// Step-token state of a live connection (FIFO waiters live exclusively in `WorkerSlot`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnTurn {
    /// Connected and not currently holding a scheduled step turn.
    Idle,
    /// Holding the broker's step token for `step` in `phase`.
    HoldingStep {
        step: ids::StepIndex,
        phase: ActivePhase,
    },
}

impl ConnTurn {
    fn clear_active(&mut self) -> Option<ids::StepIndex> {
        match std::mem::replace(self, Self::Idle) {
            Self::HoldingStep { step, .. } => Some(step),
            Self::Idle => None,
        }
    }

    const fn is_active(self) -> bool {
        matches!(
            self,
            Self::HoldingStep {
                phase: ActivePhase::Active,
                ..
            }
        )
    }

    const fn is_blocked(self) -> bool {
        matches!(
            self,
            Self::HoldingStep {
                phase: ActivePhase::Blocked,
                ..
            }
        )
    }

    const fn is_capturing_step(self, expected: ids::StepIndex) -> bool {
        matches!(
            self,
            Self::HoldingStep {
                step,
                phase: ActivePhase::CapturingLocks,
            } if step.get() == expected.get()
        )
    }

    const fn is_active_or_capturing(self) -> bool {
        matches!(
            self,
            Self::HoldingStep {
                phase: ActivePhase::Active | ActivePhase::CapturingLocks,
                ..
            }
        )
    }

    const fn holds_step(self) -> bool {
        matches!(self, Self::HoldingStep { .. })
    }

    const fn dispatch_step(self) -> Option<ids::StepIndex> {
        match self {
            Self::HoldingStep {
                step,
                phase: ActivePhase::Active | ActivePhase::Blocked,
            } => Some(step),
            Self::Idle
            | Self::HoldingStep {
                phase: ActivePhase::CapturingLocks,
                ..
            } => None,
        }
    }
}

/// Lifecycle state of a single managed PostgreSQL connection.
///
/// Backend PID and open-transaction lock footprints exist only while [`ConnState::Live`],
/// making stale metadata on terminating connections unrepresentable.
enum ConnState {
    /// Live connection owning an optional backend PID, lock footprint, and step turn.
    Live {
        pid: Option<cancel::BackendPid>,
        tx_locks: Option<dependence::AccessFootprint>,
        turn: ConnTurn,
    },
    /// Undergoing asynchronous `pg_terminate_backend` + `pg_stat_activity` teardown.
    Terminating,
}

impl ConnState {
    const fn live(pid: Option<cancel::BackendPid>) -> Self {
        Self::Live {
            pid,
            tx_locks: None,
            turn: ConnTurn::Idle,
        }
    }

    const fn live_pid(&self) -> Option<cancel::BackendPid> {
        match self {
            Self::Live { pid, .. } => *pid,
            Self::Terminating => None,
        }
    }

    const fn is_live(&self) -> bool {
        matches!(self, Self::Live { .. })
    }

    const fn is_terminating(&self) -> bool {
        matches!(self, Self::Terminating)
    }

    const fn is_active(&self) -> bool {
        match self {
            Self::Live { turn, .. } => turn.is_active(),
            Self::Terminating => false,
        }
    }

    const fn is_blocked(&self) -> bool {
        match self {
            Self::Live { turn, .. } => turn.is_blocked(),
            Self::Terminating => false,
        }
    }

    const fn is_capturing_step(&self, step: ids::StepIndex) -> bool {
        match self {
            Self::Live { turn, .. } => turn.is_capturing_step(step),
            Self::Terminating => false,
        }
    }

    const fn is_active_or_capturing(&self) -> bool {
        match self {
            Self::Live { turn, .. } => turn.is_active_or_capturing(),
            Self::Terminating => false,
        }
    }

    const fn holds_step(&self) -> bool {
        match self {
            Self::Live { turn, .. } => turn.holds_step(),
            Self::Terminating => false,
        }
    }

    const fn dispatch_step(&self) -> Option<ids::StepIndex> {
        match self {
            Self::Live { turn, .. } => turn.dispatch_step(),
            Self::Terminating => None,
        }
    }

    const fn has_tx_locks(&self) -> bool {
        match self {
            Self::Live { tx_locks, .. } => tx_locks.is_some(),
            Self::Terminating => false,
        }
    }

    fn clear_tx_locks(&mut self) {
        if let Self::Live { tx_locks, .. } = self {
            *tx_locks = None;
        }
    }

    fn clear_active(&mut self) -> Option<ids::StepIndex> {
        match self {
            Self::Live { turn, .. } => turn.clear_active(),
            Self::Terminating => None,
        }
    }
}

/// Live state owned by one attached PostgreSQL connection.
struct ConnectionSlot {
    binding: ConnectionBinding,
    state: ConnState,
}

impl ConnectionSlot {
    const fn bound_worker(&self) -> Option<ids::WorkerId> {
        self.binding.worker()
    }
}

/// Scheduling intent for a worker, making `DonePending && ExplicitlyParked` unrepresentable.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum WorkerIntent {
    #[default]
    Active,
    ExplicitlyParked,
    DonePending,
}

/// Whether a cascade-drain poll is currently in flight for a worker.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum DrainStatus {
    #[default]
    Idle,
    InFlight,
}

/// Per-worker index of live connections, FIFO step waiters, scheduling intent, lifecycle, and
/// drain status.
#[derive(Default)]
struct WorkerSlot {
    connections: BTreeSet<ids::ConnectionId>,
    waiter_queue: VecDeque<StepWaiter>,
    intent: WorkerIntent,
    drain: DrainStatus,
    lifecycle: WorkerLifecycle,
}

/// Owns all live `(WorkerId, ConnectionId)` slots and enforces consistent PID/waiter indices.
pub(super) struct ConnectionRegistry {
    next_conn_id: ids::ConnectionId,
    conns: BTreeMap<ids::ConnectionId, ConnectionSlot>,
    workers: BTreeMap<ids::WorkerId, WorkerSlot>,
    pid_index: BTreeMap<cancel::BackendPid, ids::ConnectionId>,
}

impl ConnectionRegistry {
    pub(super) fn new() -> Self {
        Self {
            next_conn_id: ids::ConnectionId::new(1),
            conns: BTreeMap::new(),
            workers: BTreeMap::new(),
            pid_index: BTreeMap::new(),
        }
    }

    pub(super) fn ensure_worker(&mut self, worker: ids::WorkerId) {
        self.workers.entry(worker).or_default();
    }

    pub(super) fn has_worker(&self, worker: ids::WorkerId) -> bool {
        self.workers.contains_key(&worker)
    }

    pub(super) fn set_worker_lifecycle(
        &mut self,
        worker: ids::WorkerId,
        lifecycle: WorkerLifecycle,
    ) {
        self.workers.entry(worker).or_default().lifecycle = lifecycle;
    }

    pub(super) fn is_auto_mark_done(&self, worker: ids::WorkerId) -> bool {
        self.workers.get(&worker).is_some_and(|slot| {
            matches!(
                slot.lifecycle,
                WorkerLifecycle::AutoAssigned(config::DisconnectPolicy::MarkDone)
            )
        })
    }

    fn alloc_conn_id(&mut self) -> Result<ids::ConnectionId, error::ProxyError> {
        let conn_id = self.next_conn_id;
        let next_raw = conn_id
            .get()
            .checked_add(1)
            .ok_or(error::ProxyError::ConnectionIdExhausted)?;

        self.next_conn_id = ids::ConnectionId::new(next_raw);

        Ok(conn_id)
    }

    fn index_pid(&mut self, conn_id: ids::ConnectionId, pid: Option<cancel::BackendPid>) {
        if let Some(backend_pid) = pid
            && let Some(prev_conn) = self.pid_index.insert(backend_pid, conn_id)
            && prev_conn != conn_id
            && let Some(prev_slot) = self.conns.get_mut(&prev_conn)
            && let ConnState::Live { pid: prev_pid, .. } = &mut prev_slot.state
        {
            *prev_pid = None;
        }
    }

    pub(super) fn attach(
        &mut self,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
    ) -> Result<ids::ConnectionId, error::ProxyError> {
        let conn_id = self.alloc_conn_id()?;
        self.index_pid(conn_id, pid);

        let slot = ConnectionSlot {
            binding: ConnectionBinding::Bound(worker),
            state: ConnState::live(pid),
        };

        self.conns.insert(conn_id, slot);
        self.workers
            .entry(worker)
            .or_default()
            .connections
            .insert(conn_id);

        Ok(conn_id)
    }

    pub(super) fn attach_unbound(
        &mut self,
        pid: Option<cancel::BackendPid>,
    ) -> Result<ids::ConnectionId, error::ProxyError> {
        let conn_id = self.alloc_conn_id()?;
        self.index_pid(conn_id, pid);

        let slot = ConnectionSlot {
            binding: ConnectionBinding::Unbound,
            state: ConnState::live(pid),
        };

        self.conns.insert(conn_id, slot);

        Ok(conn_id)
    }

    /// Checks whether `conn` is live and idle (eligible for safe rebinding) without mutating
    /// registry state.
    pub(super) fn check_rebindable(
        &self,
        conn: ids::ConnectionId,
    ) -> Result<(), error::ProxyError> {
        let Some(slot) = self.conns.get(&conn) else {
            return Err(error::ProxyError::SessionClosed {
                detail: "cannot rebind detached connection",
            });
        };

        if !slot.state.is_live() {
            return Err(error::ProxyError::SessionClosed {
                detail: "cannot rebind terminating connection",
            });
        }

        if slot.state.holds_step() {
            return Err(error::ProxyError::RebindWhileActive { conn });
        }

        Ok(())
    }

    /// Rebinds a live idle connection to `target`, clearing any open-transaction lock footprint
    /// and updating worker indices without disturbing `pid_index`.
    ///
    /// Rejects detached/terminating connections and connections currently holding a step token.
    pub(super) fn rebind(
        &mut self,
        conn: ids::ConnectionId,
        target: ConnectionBinding,
    ) -> Result<RebindOutcome, error::ProxyError> {
        self.check_rebindable(conn)?;
        let prev = self
            .conns
            .get(&conn)
            .map_or(ConnectionBinding::Unbound, |slot| slot.binding);

        if prev == target {
            return Ok(RebindOutcome::Unchanged);
        }

        if let ConnectionBinding::Bound(old_worker) = prev {
            if let Some(w_slot) = self.workers.get_mut(&old_worker) {
                w_slot.connections.remove(&conn);
            }
            self.fail_queued_waiters_for_conn(old_worker, conn, || {
                error::ProxyError::SessionClosed {
                    detail: "connection rebound before step grant",
                }
            });
        }

        if let Some(slot) = self.conns.get_mut(&conn) {
            slot.binding = target;
            slot.state.clear_tx_locks();
        }

        if let ConnectionBinding::Bound(new_worker) = target {
            self.workers
                .entry(new_worker)
                .or_default()
                .connections
                .insert(conn);
        }

        Ok(RebindOutcome::Rebound {
            from: prev,
            to: target,
        })
    }

    pub(super) fn registered_workers(&self) -> Vec<ids::WorkerId> {
        self.workers.keys().copied().collect()
    }

    pub(super) fn drain_in_flight_workers(&self) -> Vec<ids::WorkerId> {
        self.workers
            .iter()
            .filter_map(|(&worker, slot)| {
                matches!(slot.drain, DrainStatus::InFlight).then_some(worker)
            })
            .collect()
    }

    pub(super) fn is_drain_in_flight(&self, worker: ids::WorkerId) -> bool {
        self.workers
            .get(&worker)
            .is_some_and(|slot| matches!(slot.drain, DrainStatus::InFlight))
    }

    pub(super) fn mark_drain_in_flight(&mut self, worker: ids::WorkerId) {
        self.workers.entry(worker).or_default().drain = DrainStatus::InFlight;
    }

    pub(super) fn clear_drain_in_flight(&mut self, worker: ids::WorkerId) {
        if let Some(slot) = self.workers.get_mut(&worker) {
            slot.drain = DrainStatus::Idle;
        }
    }

    pub(super) fn set_explicitly_parked(&mut self, worker: ids::WorkerId, parked: bool) {
        let slot = self.workers.entry(worker).or_default();

        if parked {
            if !matches!(slot.intent, WorkerIntent::DonePending) {
                slot.intent = WorkerIntent::ExplicitlyParked;
            }
        } else if matches!(slot.intent, WorkerIntent::ExplicitlyParked) {
            slot.intent = WorkerIntent::Active;
        }
    }

    pub(super) fn is_explicitly_parked(&self, worker: ids::WorkerId) -> bool {
        self.workers
            .get(&worker)
            .is_some_and(|slot| matches!(slot.intent, WorkerIntent::ExplicitlyParked))
    }

    pub(super) fn worker_for_pid(&self, pid: cancel::BackendPid) -> Option<ids::WorkerId> {
        let conn = self.pid_index.get(&pid)?;

        self.conns.get(conn)?.bound_worker()
    }

    pub(super) fn has_connections(&self, worker: ids::WorkerId) -> bool {
        self.workers
            .get(&worker)
            .is_some_and(|slot| !slot.connections.is_empty())
    }

    /// Returns `true` if `worker` has at least one attached connection not yet terminating.
    pub(super) fn has_live_connections(&self, worker: ids::WorkerId) -> bool {
        let Some(slot) = self.workers.get(&worker) else {
            return false;
        };

        slot.connections
            .iter()
            .any(|conn| self.conns.get(conn).is_some_and(|c| c.state.is_live()))
    }

    /// Returns `true` if `worker` has at least one attached connection currently terminating.
    pub(super) fn has_terminating_connections(&self, worker: ids::WorkerId) -> bool {
        let Some(slot) = self.workers.get(&worker) else {
            return false;
        };

        slot.connections.iter().any(|conn| {
            self.conns
                .get(conn)
                .is_some_and(|c| c.state.is_terminating())
        })
    }

    /// Returns all `(ConnectionId, BackendPid)` pairs belonging to `worker` that currently have a
    /// live (non-terminating) backend PID.
    pub(super) fn live_pids_for_worker(
        &self,
        worker: ids::WorkerId,
    ) -> Vec<(ids::ConnectionId, cancel::BackendPid)> {
        let Some(slot) = self.workers.get(&worker) else {
            return Vec::new();
        };

        slot.connections
            .iter()
            .filter_map(|&conn| {
                let c = self.conns.get(&conn)?;
                c.state.live_pid().map(|pid| (conn, pid))
            })
            .collect()
    }

    pub(super) fn is_conn_active(&self, conn: ids::ConnectionId) -> bool {
        self.conns.get(&conn).is_some_and(|c| c.state.is_active())
    }

    /// Returns `true` when `conn` belongs to `worker` and is currently capturing locks for
    /// `step`.
    pub(super) fn is_capturing_step(
        &self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        step: ids::StepIndex,
    ) -> bool {
        self.conns
            .get(&conn)
            .is_some_and(|c| c.bound_worker() == Some(worker) && c.state.is_capturing_step(step))
    }

    pub(super) fn dispatch_step(&self, conn: ids::ConnectionId) -> Option<ids::StepIndex> {
        self.conns.get(&conn)?.state.dispatch_step()
    }

    /// Returns `true` when `conn` belongs to `worker`, is not terminating, and currently owns
    /// `pid`.
    pub(super) fn is_live_conn_with_pid(
        &self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
    ) -> bool {
        self.conns
            .get(&conn)
            .is_some_and(|c| c.bound_worker() == Some(worker) && c.state.live_pid() == Some(pid))
    }

    /// Returns `true` when an in-flight `BlockingPidsPolled` event still matches the connection's
    /// owner, live PID, and active or blocked dispatch step.
    pub(super) fn matches_blocking_poll(
        &self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
        dispatch_step: ids::StepIndex,
    ) -> bool {
        self.conns.get(&conn).is_some_and(|c| {
            c.bound_worker() == Some(worker)
                && c.state.live_pid() == Some(pid)
                && c.state.dispatch_step() == Some(dispatch_step)
        })
    }

    pub(super) fn worker_has_active(&self, worker: ids::WorkerId) -> bool {
        let Some(slot) = self.workers.get(&worker) else {
            return false;
        };

        slot.connections
            .iter()
            .any(|conn| self.conns.get(conn).is_some_and(|c| c.state.holds_step()))
    }

    pub(super) fn worker_has_blocked(&self, worker: ids::WorkerId) -> bool {
        let Some(slot) = self.workers.get(&worker) else {
            return false;
        };

        slot.connections
            .iter()
            .any(|conn| self.conns.get(conn).is_some_and(|c| c.state.is_blocked()))
    }

    pub(super) fn has_active_units(&self) -> bool {
        self.conns
            .values()
            .any(|c| c.state.is_active_or_capturing())
    }

    pub(super) fn has_active_teardowns(&self) -> bool {
        self.conns.values().any(|c| c.state.is_terminating())
    }

    pub(super) fn take_tx_locks(
        &mut self,
        conn: ids::ConnectionId,
    ) -> Option<dependence::AccessFootprint> {
        match &mut self.conns.get_mut(&conn)?.state {
            ConnState::Live { tx_locks, .. } => tx_locks.take(),
            ConnState::Terminating => None,
        }
    }

    pub(super) fn set_tx_locks(
        &mut self,
        conn: ids::ConnectionId,
        locks: Option<dependence::AccessFootprint>,
    ) {
        if let Some(slot) = self.conns.get_mut(&conn)
            && let ConnState::Live { tx_locks, .. } = &mut slot.state
        {
            *tx_locks = locks;
        }
    }

    pub(super) fn mark_done_pending(&mut self, worker: ids::WorkerId) {
        self.workers.entry(worker).or_default().intent = WorkerIntent::DonePending;
    }

    pub(super) fn is_done_pending(&self, worker: ids::WorkerId) -> bool {
        self.workers
            .get(&worker)
            .is_some_and(|slot| matches!(slot.intent, WorkerIntent::DonePending))
    }

    pub(super) fn take_done_pending(&mut self, worker: ids::WorkerId) -> bool {
        let Some(slot) = self.workers.get_mut(&worker) else {
            return false;
        };

        if matches!(slot.intent, WorkerIntent::DonePending) {
            slot.intent = WorkerIntent::Active;
            return true;
        }

        false
    }

    pub(super) fn enqueue_waiter(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
        reply: StepGrantReply,
    ) -> Result<(), StepGrantReply> {
        let needs_pid_update = {
            let Some(slot) = self.conns.get(&conn) else {
                return Err(reply);
            };

            let ConnState::Live { pid: existing, .. } = &slot.state else {
                return Err(reply);
            };

            if slot.bound_worker() != Some(worker) {
                return Err(reply);
            }

            pid.filter(|_| existing.is_none())
        };

        if let Some(backend_pid) = needs_pid_update {
            self.index_pid(conn, Some(backend_pid));
            if let Some(slot) = self.conns.get_mut(&conn)
                && let ConnState::Live { pid: slot_pid, .. } = &mut slot.state
            {
                *slot_pid = Some(backend_pid);
            }
        }

        let queue = &mut self.workers.entry(worker).or_default().waiter_queue;
        // If the connection was somehow already waiting, fail the previous reply rather than
        // leaking a duplicate queue entry.
        if let Some(pos) = queue.iter().position(|waiter| waiter.is_for_conn(conn))
            && let Some(old_waiter) = queue.remove(pos)
        {
            old_waiter.fail(error::ProxyError::SessionClosed {
                detail: "replaced by newer step request on same connection",
            });
        }

        queue.push_back(StepWaiter::Database { conn, reply });

        Ok(())
    }

    pub(super) fn enqueue_external_waiter(
        &mut self,
        worker: ids::WorkerId,
        label: trace::EffectLabel,
        reply: ExternalStepReply,
    ) {
        let queue = &mut self.workers.entry(worker).or_default().waiter_queue;

        queue.push_back(StepWaiter::External { label, reply });
    }

    pub(super) fn pop_waiter(&mut self, worker: ids::WorkerId) -> Option<StepWaiter> {
        let queue = &mut self.workers.get_mut(&worker)?.waiter_queue;

        while let Some(waiter) = queue.pop_front() {
            match waiter {
                StepWaiter::Database { conn, reply } => {
                    if self.conns.get(&conn).is_some_and(|c| c.state.is_live()) {
                        return Some(StepWaiter::Database { conn, reply });
                    }
                }
                StepWaiter::External { label, reply } => {
                    return Some(StepWaiter::External { label, reply });
                }
            }
        }

        None
    }

    pub(super) fn mark_active(
        &mut self,
        conn: ids::ConnectionId,
        step: ids::StepIndex,
    ) -> Result<(), error::ProxyError> {
        let Some(slot) = self.conns.get_mut(&conn) else {
            return Err(error::ProxyError::SessionClosed {
                detail: "mark_active on missing connection slot",
            });
        };

        let ConnState::Live { turn, .. } = &mut slot.state else {
            return Err(error::ProxyError::SessionClosed {
                detail: "mark_active on terminating connection slot",
            });
        };

        if turn.holds_step() {
            return Err(error::ProxyError::UnhandledSchedulerState {
                context: "mark_active",
                state: format!("connection {conn} already holds a step when granting {step}"),
            });
        }

        *turn = ConnTurn::HoldingStep {
            step,
            phase: ActivePhase::Active,
        };

        Ok(())
    }

    pub(super) fn mark_capturing_locks(&mut self, conn: ids::ConnectionId) {
        if let Some(slot) = self.conns.get_mut(&conn)
            && let ConnState::Live {
                turn:
                    ConnTurn::HoldingStep {
                        phase: phase @ (ActivePhase::Active | ActivePhase::Blocked),
                        ..
                    },
                ..
            } = &mut slot.state
        {
            *phase = ActivePhase::CapturingLocks;
        }
    }

    pub(super) fn mark_blocked_for_worker(&mut self, worker: ids::WorkerId) {
        let Some(slot) = self.workers.get(&worker) else {
            return;
        };

        for &conn in &slot.connections {
            if let Some(c) = self.conns.get_mut(&conn)
                && let ConnState::Live {
                    turn:
                        ConnTurn::HoldingStep {
                            phase: phase @ ActivePhase::Active,
                            ..
                        },
                    ..
                } = &mut c.state
            {
                *phase = ActivePhase::Blocked;
            }
        }
    }

    pub(super) fn mark_unblocked_for_worker(&mut self, worker: ids::WorkerId) {
        let Some(slot) = self.workers.get(&worker) else {
            return;
        };

        for &conn in &slot.connections {
            if let Some(c) = self.conns.get_mut(&conn)
                && let ConnState::Live {
                    turn:
                        ConnTurn::HoldingStep {
                            phase: phase @ ActivePhase::Blocked,
                            ..
                        },
                    ..
                } = &mut c.state
            {
                *phase = ActivePhase::Active;
            }
        }
    }

    pub(super) fn clear_active_conn(&mut self, conn: ids::ConnectionId) -> Option<ids::StepIndex> {
        let slot = self.conns.get_mut(&conn)?;

        slot.state.clear_active()
    }

    pub(super) fn clear_active_for_worker(&mut self, worker: ids::WorkerId) {
        let Some(slot) = self.workers.get(&worker) else {
            return;
        };

        for &conn in &slot.connections {
            if let Some(c) = self.conns.get_mut(&conn) {
                let _ = c.state.clear_active();
            }
        }
    }

    /// Marks `conn` as terminating, removes its PID from `pid_index`, removes any queued waiter,
    /// and returns `(was_active, has_live_siblings)`.
    pub(super) fn begin_terminate(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
    ) -> (bool, bool) {
        let Some(slot) = self.conns.get_mut(&conn) else {
            return (false, self.has_live_connections(worker));
        };

        let was_active = match std::mem::replace(&mut slot.state, ConnState::Terminating) {
            ConnState::Live { pid, turn, .. } => {
                if let Some(backend_pid) = pid
                    && self.pid_index.get(&backend_pid) == Some(&conn)
                {
                    self.pid_index.remove(&backend_pid);
                }
                turn.holds_step()
            }
            ConnState::Terminating => false,
        };

        self.fail_queued_waiters_for_conn(worker, conn, || error::ProxyError::BrokerClosed);

        let has_live_siblings = self.has_live_connections(worker);

        (was_active, has_live_siblings)
    }

    /// Removes a connection after teardown finishes.
    /// Returns `true` when `worker` has no remaining connections (including terminating ones).
    pub(super) fn finish_terminate(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
    ) -> bool {
        let _ = self.remove_slot(conn);

        !self.has_connections(worker)
    }

    /// Detaches a connection without backend termination, handling both bound and unbound slots.
    pub(super) fn detach(&mut self, conn: ids::ConnectionId) -> DetachOutcome {
        let Some(removed) = self.remove_slot(conn) else {
            return DetachOutcome::Missing;
        };

        match removed.binding {
            ConnectionBinding::Unbound => DetachOutcome::Unbound,
            ConnectionBinding::Bound(worker) => DetachOutcome::Bound {
                worker,
                was_active: removed.state.holds_step(),
                has_remaining: self.has_connections(worker),
            },
        }
    }

    fn remove_slot(&mut self, conn: ids::ConnectionId) -> Option<ConnectionSlot> {
        let removed = self.conns.remove(&conn)?;

        match &removed.state {
            ConnState::Live { pid, .. } => {
                if let Some(backend_pid) = pid
                    && self.pid_index.get(backend_pid) == Some(&conn)
                {
                    self.pid_index.remove(backend_pid);
                }
            }
            ConnState::Terminating => {}
        }

        if let ConnectionBinding::Bound(worker) = removed.binding
            && let Some(w_slot) = self.workers.get_mut(&worker)
        {
            w_slot.connections.remove(&conn);
            w_slot
                .waiter_queue
                .retain(|waiter| !waiter.is_for_conn(conn));
        }

        Some(removed)
    }

    pub(super) fn prune_closed_waiters(&mut self) {
        for slot in self.workers.values_mut() {
            slot.waiter_queue.retain(|waiter| match waiter {
                StepWaiter::Database { conn, reply } => {
                    !reply.is_closed() && self.conns.contains_key(conn)
                }
                StepWaiter::External { reply, .. } => !reply.is_closed(),
            });
        }
    }

    pub(super) fn queued_waiter_counts(&self) -> BTreeMap<ids::WorkerId, usize> {
        self.workers
            .iter()
            .filter(|(_, slot)| !slot.waiter_queue.is_empty())
            .map(|(&worker, slot)| (worker, slot.waiter_queue.len()))
            .collect()
    }

    pub(super) fn has_waiters(&self, worker: ids::WorkerId) -> bool {
        self.workers
            .get(&worker)
            .is_some_and(|slot| !slot.waiter_queue.is_empty())
    }

    pub(super) fn waiting_workers(&self) -> BTreeSet<ids::WorkerId> {
        self.workers
            .iter()
            .filter_map(|(&worker, slot)| (!slot.waiter_queue.is_empty()).then_some(worker))
            .collect()
    }

    pub(super) fn fail_one_waiter(&mut self, err: pgsim_core::error::CoreError) {
        let worker_order: Vec<ids::WorkerId> = self.workers.keys().copied().collect();

        for worker in worker_order {
            if let Some(waiter) = self.pop_waiter(worker) {
                waiter.fail(error::ProxyError::Core(err));
                return;
            }
        }
    }

    pub(super) fn drain_all_waiters(&mut self) {
        let worker_order: Vec<ids::WorkerId> = self.workers.keys().copied().collect();

        for worker in worker_order {
            while let Some(waiter) = self.pop_waiter(worker) {
                waiter.fail(error::ProxyError::BrokerClosed);
            }
        }
    }

    pub(super) fn fail_all_waiters_with(
        &mut self,
        mut make_err: impl FnMut() -> error::ProxyError,
    ) {
        let worker_order: Vec<ids::WorkerId> = self.workers.keys().copied().collect();

        for worker in worker_order {
            while let Some(waiter) = self.pop_waiter(worker) {
                waiter.fail(make_err());
            }
        }
    }

    fn fail_queued_waiters_for_conn(
        &mut self,
        worker: ids::WorkerId,
        conn: ids::ConnectionId,
        mut make_err: impl FnMut() -> error::ProxyError,
    ) {
        let Some(slot) = self.workers.get_mut(&worker) else {
            return;
        };

        let mut idx = 0;
        while idx < slot.waiter_queue.len() {
            if slot.waiter_queue[idx].is_for_conn(conn)
                && let Some(waiter) = slot.waiter_queue.remove(idx)
            {
                waiter.fail(make_err());
            } else {
                idx += 1;
            }
        }
    }

    #[cfg(any(debug_assertions, test))]
    pub(super) fn assert_invariants(&self) {
        for (&conn, slot) in &self.conns {
            match slot.binding {
                ConnectionBinding::Unbound => {
                    debug_assert!(
                        !slot.state.holds_step(),
                        "unbound connection {conn} must never hold a step token"
                    );
                    debug_assert!(
                        !slot.state.has_tx_locks(),
                        "unbound connection {conn} must never hold tx_locks"
                    );
                }
                ConnectionBinding::Bound(worker) => {
                    let Some(worker_slot) = self.workers.get(&worker) else {
                        debug_assert!(
                            false,
                            "every bound connection's worker must exist in workers map"
                        );
                        continue;
                    };
                    debug_assert!(
                        worker_slot.connections.contains(&conn),
                        "connection {conn} missing from worker {worker} set"
                    );
                }
            }

            if let Some(pid) = slot.state.live_pid() {
                debug_assert_eq!(
                    self.pid_index.get(&pid),
                    Some(&conn),
                    "pid_index mismatch for live connection {conn} pid {pid}"
                );
            }
        }

        for (&pid, &conn) in &self.pid_index {
            let Some(slot) = self.conns.get(&conn) else {
                debug_assert!(false, "pid_index must reference an existing connection");
                continue;
            };
            debug_assert_eq!(
                slot.state.live_pid(),
                Some(pid),
                "pid_index entry {pid} -> {conn} disagrees with live_pid {:?}",
                slot.state.live_pid()
            );
            debug_assert!(
                slot.state.is_live(),
                "terminating connection {conn} must not remain in pid_index"
            );
        }

        for (&worker, w_slot) in &self.workers {
            for &conn in &w_slot.connections {
                let Some(slot) = self.conns.get(&conn) else {
                    debug_assert!(false, "worker connection set must reference existing slot");
                    continue;
                };
                debug_assert_eq!(slot.binding, ConnectionBinding::Bound(worker));
            }

            let mut seen_queued = BTreeSet::new();
            for waiter in &w_slot.waiter_queue {
                let StepWaiter::Database { conn, .. } = waiter else {
                    continue;
                };

                debug_assert!(
                    seen_queued.insert(*conn),
                    "duplicate waiter {conn} in worker {worker} queue"
                );
                let Some(slot) = self.conns.get(conn) else {
                    debug_assert!(false, "waiter queue must reference existing slot");
                    continue;
                };
                debug_assert_eq!(slot.binding, ConnectionBinding::Bound(worker));
                debug_assert!(
                    slot.state.is_live(),
                    "queued connection {conn} must be in Live state"
                );
            }
        }
    }
}
