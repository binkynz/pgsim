//! First-class `(WorkerId, ConnectionId)` tracking owning per-connection backend PIDs,
//! open-transaction lock footprints, step-waiter queues, and termination barriers.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use pgsim_core::{ids, policy::dpor::dependence};
use pgwire_core::cancel;
use tokio::sync::oneshot;

use crate::error;

/// Waiter channel resolving when the broker grants a connection its next DB step turn.
pub(super) type StepGrantReply = oneshot::Sender<Result<(), error::ProxyError>>;

/// Lifecycle state of a single managed PostgreSQL connection.
enum ConnState {
    /// Connected and not currently waiting for or holding a scheduled step turn.
    Idle,
    /// Queued in its owning worker's FIFO waiter queue awaiting a step grant.
    Waiting(StepGrantReply),
    /// Holding the broker's active step token for `step`, optionally with a pipelined waiter.
    Active {
        step: ids::StepIndex,
        next_waiter: Option<StepGrantReply>,
    },
    /// Blocked in PostgreSQL while executing `step`, retaining any pipelined waiter.
    Blocked {
        step: ids::StepIndex,
        next_waiter: Option<StepGrantReply>,
    },
    /// PostgreSQL finished `step`; `pg_locks` relation/advisory snapshot capture is in flight.
    CapturingLocks {
        step: ids::StepIndex,
        next_waiter: Option<StepGrantReply>,
    },
    /// Undergoing asynchronous `pg_terminate_backend` + `pg_stat_activity` teardown.
    Terminating,
}

impl ConnState {
    fn set_waiter(&mut self, reply: StepGrantReply) -> Option<StepGrantReply> {
        match self {
            Self::Idle => {
                *self = Self::Waiting(reply);
                None
            }
            Self::Waiting(existing) => Some(std::mem::replace(existing, reply)),
            Self::Active { next_waiter, .. }
            | Self::Blocked { next_waiter, .. }
            | Self::CapturingLocks { next_waiter, .. } => next_waiter.replace(reply),
            Self::Terminating => Some(reply),
        }
    }

    fn take_waiter(&mut self) -> Option<StepGrantReply> {
        match self {
            Self::Waiting(_) => match std::mem::replace(self, Self::Idle) {
                Self::Waiting(reply) => Some(reply),
                _ => None,
            },
            Self::Active { next_waiter, .. }
            | Self::Blocked { next_waiter, .. }
            | Self::CapturingLocks { next_waiter, .. } => next_waiter.take(),
            Self::Idle | Self::Terminating => None,
        }
    }

    fn waiter_is_closed(&self) -> bool {
        match self {
            Self::Waiting(reply) => reply.is_closed(),
            Self::Active {
                next_waiter: Some(reply),
                ..
            }
            | Self::Blocked {
                next_waiter: Some(reply),
                ..
            }
            | Self::CapturingLocks {
                next_waiter: Some(reply),
                ..
            } => reply.is_closed(),
            Self::Idle
            | Self::Active {
                next_waiter: None, ..
            }
            | Self::Blocked {
                next_waiter: None, ..
            }
            | Self::CapturingLocks {
                next_waiter: None, ..
            }
            | Self::Terminating => true,
        }
    }

    fn clear_active(&mut self) -> Option<ids::StepIndex> {
        match std::mem::replace(self, Self::Idle) {
            Self::Active { step, next_waiter }
            | Self::Blocked { step, next_waiter }
            | Self::CapturingLocks { step, next_waiter } => {
                if let Some(reply) = next_waiter {
                    *self = Self::Waiting(reply);
                }
                Some(step)
            }
            other => {
                *self = other;
                None
            }
        }
    }

    #[cfg(any(debug_assertions, test))]
    const fn is_waiting(&self) -> bool {
        matches!(
            self,
            Self::Waiting(_)
                | Self::Active {
                    next_waiter: Some(_),
                    ..
                }
                | Self::Blocked {
                    next_waiter: Some(_),
                    ..
                }
                | Self::CapturingLocks {
                    next_waiter: Some(_),
                    ..
                }
        )
    }

    const fn is_active(&self) -> bool {
        matches!(self, Self::Active { .. })
    }

    const fn is_blocked(&self) -> bool {
        matches!(self, Self::Blocked { .. })
    }

    const fn is_active_or_capturing(&self) -> bool {
        matches!(self, Self::Active { .. } | Self::CapturingLocks { .. })
    }

    const fn holds_step(&self) -> bool {
        matches!(
            self,
            Self::Active { .. } | Self::Blocked { .. } | Self::CapturingLocks { .. }
        )
    }

    const fn is_terminating(&self) -> bool {
        matches!(self, Self::Terminating)
    }

    const fn dispatch_step(&self) -> Option<ids::StepIndex> {
        match self {
            Self::Active { step, .. } | Self::Blocked { step, .. } => Some(*step),
            Self::Idle | Self::Waiting(_) | Self::CapturingLocks { .. } | Self::Terminating => None,
        }
    }
}

/// Live state owned by one attached PostgreSQL connection.
struct ConnectionSlot {
    worker: ids::WorkerId,
    pid: Option<cancel::BackendPid>,
    tx_locks: Option<dependence::AccessFootprint>,
    state: ConnState,
}

/// Per-worker index of live connections, FIFO step waiters, deferred `done`, drain state, and
/// explicit park markers.
#[derive(Default)]
struct WorkerSlot {
    connections: BTreeSet<ids::ConnectionId>,
    waiter_queue: VecDeque<ids::ConnectionId>,
    done_pending: bool,
    drain_in_flight: bool,
    explicitly_parked: bool,
}

/// Owns all live `(WorkerId, ConnectionId)` slots and enforces consistent PID/waiter indices.
pub(super) struct ConnectionRegistry {
    next_conn_id: u64,
    conns: BTreeMap<ids::ConnectionId, ConnectionSlot>,
    workers: BTreeMap<ids::WorkerId, WorkerSlot>,
    pid_index: BTreeMap<cancel::BackendPid, ids::ConnectionId>,
    active_teardowns: usize,
}

impl ConnectionRegistry {
    pub(super) fn new() -> Self {
        Self {
            next_conn_id: 1,
            conns: BTreeMap::new(),
            workers: BTreeMap::new(),
            pid_index: BTreeMap::new(),
            active_teardowns: 0,
        }
    }

    pub(super) fn ensure_worker(&mut self, worker: ids::WorkerId) {
        self.workers.entry(worker).or_default();
    }

    pub(super) fn attach(
        &mut self,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
    ) -> ids::ConnectionId {
        let conn_id = ids::ConnectionId::new(self.next_conn_id);
        self.next_conn_id = self.next_conn_id.saturating_add(1);

        if let Some(backend_pid) = pid
            && let Some(prev_conn) = self.pid_index.insert(backend_pid, conn_id)
            && let Some(prev_slot) = self.conns.get_mut(&prev_conn)
        {
            prev_slot.pid = None;
        }

        let slot = ConnectionSlot {
            worker,
            pid,
            tx_locks: None,
            state: ConnState::Idle,
        };

        self.conns.insert(conn_id, slot);
        self.workers
            .entry(worker)
            .or_default()
            .connections
            .insert(conn_id);

        conn_id
    }

    pub(super) fn has_conn(&self, conn: ids::ConnectionId) -> bool {
        self.conns.contains_key(&conn)
    }

    pub(super) fn registered_workers(&self) -> Vec<ids::WorkerId> {
        self.workers.keys().copied().collect()
    }

    pub(super) fn drain_in_flight_workers(&self) -> Vec<ids::WorkerId> {
        self.workers
            .iter()
            .filter_map(|(&worker, slot)| slot.drain_in_flight.then_some(worker))
            .collect()
    }

    pub(super) fn is_drain_in_flight(&self, worker: ids::WorkerId) -> bool {
        self.workers
            .get(&worker)
            .is_some_and(|slot| slot.drain_in_flight)
    }

    pub(super) fn mark_drain_in_flight(&mut self, worker: ids::WorkerId) {
        self.workers.entry(worker).or_default().drain_in_flight = true;
    }

    pub(super) fn clear_drain_in_flight(&mut self, worker: ids::WorkerId) {
        if let Some(slot) = self.workers.get_mut(&worker) {
            slot.drain_in_flight = false;
        }
    }

    pub(super) fn set_explicitly_parked(&mut self, worker: ids::WorkerId, parked: bool) {
        self.workers.entry(worker).or_default().explicitly_parked = parked;
    }

    pub(super) fn is_explicitly_parked(&self, worker: ids::WorkerId) -> bool {
        self.workers
            .get(&worker)
            .is_some_and(|slot| slot.explicitly_parked)
    }

    pub(super) fn worker_for_pid(&self, pid: cancel::BackendPid) -> Option<ids::WorkerId> {
        let conn = self.pid_index.get(&pid)?;

        self.conns.get(conn).map(|slot| slot.worker)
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

        slot.connections.iter().any(|conn| {
            self.conns
                .get(conn)
                .is_some_and(|c| !c.state.is_terminating())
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
                (!c.state.is_terminating())
                    .then_some(c.pid)
                    .flatten()
                    .map(|pid| (conn, pid))
            })
            .collect()
    }

    pub(super) fn is_conn_terminating(&self, conn: ids::ConnectionId) -> bool {
        self.conns
            .get(&conn)
            .is_some_and(|c| c.state.is_terminating())
    }

    pub(super) fn is_conn_active(&self, conn: ids::ConnectionId) -> bool {
        self.conns.get(&conn).is_some_and(|c| c.state.is_active())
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
            .is_some_and(|c| c.worker == worker && !c.state.is_terminating() && c.pid == Some(pid))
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
            c.worker == worker
                && !c.state.is_terminating()
                && c.pid == Some(pid)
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

    pub(super) const fn has_active_teardowns(&self) -> bool {
        self.active_teardowns > 0
    }

    pub(super) fn take_tx_locks(
        &mut self,
        conn: ids::ConnectionId,
    ) -> Option<dependence::AccessFootprint> {
        self.conns.get_mut(&conn)?.tx_locks.take()
    }

    pub(super) fn set_tx_locks(
        &mut self,
        conn: ids::ConnectionId,
        locks: Option<dependence::AccessFootprint>,
    ) {
        if let Some(slot) = self.conns.get_mut(&conn) {
            slot.tx_locks = locks;
        }
    }

    pub(super) fn mark_done_pending(&mut self, worker: ids::WorkerId) {
        self.workers.entry(worker).or_default().done_pending = true;
    }

    pub(super) fn is_done_pending(&self, worker: ids::WorkerId) -> bool {
        self.workers
            .get(&worker)
            .is_some_and(|slot| slot.done_pending)
    }

    pub(super) fn take_done_pending(&mut self, worker: ids::WorkerId) -> bool {
        self.workers
            .get_mut(&worker)
            .is_some_and(|slot| std::mem::take(&mut slot.done_pending))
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

            if slot.worker != worker || slot.state.is_terminating() {
                return Err(reply);
            }

            pid.filter(|_| slot.pid.is_none())
        };

        if let Some(backend_pid) = needs_pid_update {
            if let Some(prev_conn) = self.pid_index.insert(backend_pid, conn)
                && prev_conn != conn
                && let Some(prev_slot) = self.conns.get_mut(&prev_conn)
            {
                prev_slot.pid = None;
            }
            if let Some(slot) = self.conns.get_mut(&conn) {
                slot.pid = Some(backend_pid);
            }
        }

        let old_reply = self
            .conns
            .get_mut(&conn)
            .and_then(|slot| slot.state.set_waiter(reply));

        // If the connection was somehow already waiting, fail the previous reply rather than
        // leaking a duplicate queue entry.
        if let Some(old_reply) = old_reply {
            let _ = old_reply.send(Err(error::ProxyError::SessionClosed {
                detail: "replaced by newer step request on same connection",
            }));
            self.remove_from_waiter_queue(worker, conn);
        }

        self.workers
            .entry(worker)
            .or_default()
            .waiter_queue
            .push_back(conn);

        Ok(())
    }

    pub(super) fn pop_waiter(
        &mut self,
        worker: ids::WorkerId,
    ) -> Option<(ids::ConnectionId, StepGrantReply)> {
        let queue = &mut self.workers.get_mut(&worker)?.waiter_queue;

        while let Some(conn) = queue.pop_front() {
            let Some(slot) = self.conns.get_mut(&conn) else {
                continue;
            };

            if let Some(reply) = slot.state.take_waiter() {
                return Some((conn, reply));
            }
        }

        None
    }

    pub(super) fn mark_active(&mut self, conn: ids::ConnectionId, step: ids::StepIndex) {
        if let Some(slot) = self.conns.get_mut(&conn) {
            debug_assert!(
                !slot.state.holds_step(),
                "cannot grant new step {step} on connection {conn} already holding a step"
            );
            if slot.state.holds_step() {
                return;
            }
            let next_waiter = slot.state.take_waiter();
            slot.state = ConnState::Active { step, next_waiter };
        }
    }

    pub(super) fn mark_capturing_locks(&mut self, conn: ids::ConnectionId) {
        if let Some(slot) = self.conns.get_mut(&conn)
            && matches!(
                slot.state,
                ConnState::Active { .. } | ConnState::Blocked { .. }
            )
        {
            let old = std::mem::replace(&mut slot.state, ConnState::Idle);
            if let ConnState::Active { step, next_waiter }
            | ConnState::Blocked { step, next_waiter } = old
            {
                slot.state = ConnState::CapturingLocks { step, next_waiter };
            }
        }
    }

    pub(super) fn mark_blocked_for_worker(&mut self, worker: ids::WorkerId) {
        let Some(slot) = self.workers.get(&worker) else {
            return;
        };

        for &conn in &slot.connections {
            if let Some(c) = self.conns.get_mut(&conn)
                && matches!(c.state, ConnState::Active { .. })
            {
                let old = std::mem::replace(&mut c.state, ConnState::Idle);
                if let ConnState::Active { step, next_waiter } = old {
                    c.state = ConnState::Blocked { step, next_waiter };
                }
            }
        }
    }

    pub(super) fn mark_unblocked_for_worker(&mut self, worker: ids::WorkerId) {
        let Some(slot) = self.workers.get(&worker) else {
            return;
        };

        for &conn in &slot.connections {
            if let Some(c) = self.conns.get_mut(&conn)
                && matches!(c.state, ConnState::Blocked { .. })
            {
                let old = std::mem::replace(&mut c.state, ConnState::Idle);
                if let ConnState::Blocked { step, next_waiter } = old {
                    c.state = ConnState::Active { step, next_waiter };
                }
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

        let was_active = slot.state.holds_step();
        if let Some(old_reply) = slot.state.take_waiter() {
            let _ = old_reply.send(Err(error::ProxyError::BrokerClosed));
            self.remove_from_waiter_queue(worker, conn);
        }

        if let Some(pid) = self.conns.get(&conn).and_then(|c| c.pid)
            && self.pid_index.get(&pid) == Some(&conn)
        {
            self.pid_index.remove(&pid);
        }

        if let Some(slot) = self.conns.get_mut(&conn) {
            if !slot.state.is_terminating() {
                slot.state = ConnState::Terminating;
                self.active_teardowns = self.active_teardowns.saturating_add(1);
            }
            slot.tx_locks = None;
        }

        let has_live_siblings = self.has_live_connections(worker);

        (was_active, has_live_siblings)
    }

    /// Removes a connection after teardown finishes and decrements `active_teardowns`.
    /// Returns `true` when `worker` has no remaining connections (including terminating ones).
    pub(super) fn finish_terminate(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
    ) -> bool {
        let _ = self.remove_slot(conn, worker);

        !self.has_connections(worker)
    }

    /// Detaches a connection without backend termination, returning `(was_active, has_remaining)`.
    pub(super) fn detach(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
    ) -> (bool, bool) {
        let Some(removed) = self.remove_slot(conn, worker) else {
            return (false, self.has_connections(worker));
        };

        (removed.state.holds_step(), self.has_connections(worker))
    }

    fn remove_slot(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
    ) -> Option<ConnectionSlot> {
        let removed = self.conns.remove(&conn)?;

        if removed.state.is_terminating() {
            self.active_teardowns = self.active_teardowns.saturating_sub(1);
        }

        if let Some(pid) = removed.pid
            && self.pid_index.get(&pid) == Some(&conn)
        {
            self.pid_index.remove(&pid);
        }

        if let Some(w_slot) = self.workers.get_mut(&worker) {
            w_slot.connections.remove(&conn);
            w_slot.waiter_queue.retain(|&c| c != conn);
        }

        Some(removed)
    }

    pub(super) fn prune_closed_waiters(&mut self) {
        let mut dropped = Vec::new();

        for (&worker, slot) in &mut self.workers {
            let mut idx = 0;

            while idx < slot.waiter_queue.len() {
                let conn = slot.waiter_queue[idx];
                let is_closed = self
                    .conns
                    .get(&conn)
                    .is_none_or(|c| c.state.waiter_is_closed());

                if is_closed {
                    slot.waiter_queue.remove(idx);
                    dropped.push((worker, conn));
                } else {
                    idx += 1;
                }
            }
        }

        for (_worker, conn) in dropped {
            if let Some(c) = self.conns.get_mut(&conn) {
                let _ = c.state.take_waiter();
            }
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
            if let Some((_conn, reply)) = self.pop_waiter(worker) {
                let _ = reply.send(Err(error::ProxyError::Core(err)));
                return;
            }
        }
    }

    pub(super) fn drain_all_waiters(&mut self) {
        let worker_order: Vec<ids::WorkerId> = self.workers.keys().copied().collect();

        for worker in worker_order {
            while let Some((_conn, reply)) = self.pop_waiter(worker) {
                let _ = reply.send(Err(error::ProxyError::BrokerClosed));
            }
        }
    }

    pub(super) fn fail_all_waiters_with(
        &mut self,
        mut make_err: impl FnMut() -> error::ProxyError,
    ) {
        let worker_order: Vec<ids::WorkerId> = self.workers.keys().copied().collect();

        for worker in worker_order {
            while let Some((_conn, reply)) = self.pop_waiter(worker) {
                let _ = reply.send(Err(make_err()));
            }
        }
    }

    fn remove_from_waiter_queue(&mut self, worker: ids::WorkerId, conn: ids::ConnectionId) {
        if let Some(slot) = self.workers.get_mut(&worker) {
            slot.waiter_queue.retain(|&c| c != conn);
        }
    }

    #[cfg(any(debug_assertions, test))]
    pub(super) fn assert_invariants(&self) {
        for (&conn, slot) in &self.conns {
            let Some(worker_slot) = self.workers.get(&slot.worker) else {
                debug_assert!(false, "every connection's worker must exist in workers map");
                continue;
            };
            debug_assert!(
                worker_slot.connections.contains(&conn),
                "connection {conn} missing from worker {} set",
                slot.worker
            );

            if !slot.state.is_terminating()
                && let Some(pid) = slot.pid
            {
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
                slot.pid,
                Some(pid),
                "pid_index entry {pid} -> {conn} disagrees with slot.pid {:?}",
                slot.pid
            );
            debug_assert!(
                !slot.state.is_terminating(),
                "terminating connection {conn} must not remain in pid_index"
            );
        }

        for (&worker, w_slot) in &self.workers {
            for &conn in &w_slot.connections {
                let Some(slot) = self.conns.get(&conn) else {
                    debug_assert!(false, "worker connection set must reference existing slot");
                    continue;
                };
                debug_assert_eq!(slot.worker, worker);
            }

            let mut seen_queued = BTreeSet::new();
            for &conn in &w_slot.waiter_queue {
                debug_assert!(
                    seen_queued.insert(conn),
                    "duplicate waiter {conn} in worker {worker} queue"
                );
                let Some(slot) = self.conns.get(&conn) else {
                    debug_assert!(false, "waiter queue must reference existing slot");
                    continue;
                };
                debug_assert_eq!(slot.worker, worker);
                debug_assert!(
                    slot.state.is_waiting(),
                    "queued connection {conn} must be in Waiting state"
                );
            }
        }

        let terminating_count = self
            .conns
            .values()
            .filter(|c| c.state.is_terminating())
            .count();
        debug_assert_eq!(
            self.active_teardowns, terminating_count,
            "active_teardowns counter out of sync with ConnState::Terminating count"
        );
    }
}
