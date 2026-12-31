//! Abstract Stateright model of the `(WorkerId, ConnectionId)` `BrokerState` lifecycle.
//!
//! Verifies teardown barriers, single-active-step-per-worker guarantees, `done_pending`
//! cleanup when the last connection detaches or finishes terminating, invalidation of
//! `BlockingPidsPolled` across `CapturingLocks` and PID reuse, and reachability of both
//! clean `AllDone` and fatal `Draining` completion after connection activity.

use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{Hash, Hasher},
};

use stateright::{Model, Property};

/// Maximum number of logical workers in the abstract broker model.
const WORKER_COUNT: usize = 2;

/// Maximum number of simultaneously attached connections per worker.
const MAX_CONNS_PER_WORKER: usize = 3;

/// Compact PID pool forcing PID reuse across re-attaching connections.
const PID_POOL: u8 = 2;

/// Maximum number of concurrent in-flight `pg_blocking_pids` polls retained in the model.
const MAX_PENDING_POLLS: usize = 2;

/// Monotonic connection generation identifier in [`BrokerModel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConnId(pub u8);

impl ConnId {
    const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

/// Logical worker index (`0..WORKER_COUNT`) in [`BrokerModel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkerIdx(pub u8);

impl WorkerIdx {
    const fn as_index(self) -> usize {
        self.0 as usize
    }
}

/// Simulated PostgreSQL backend PID in [`BrokerModel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Pid(pub u8);

/// Monotonic step grant token in [`BrokerModel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StepToken(pub u8);

impl StepToken {
    const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

/// Lifecycle phase of a single managed connection slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ConnPhase {
    /// Attached and idle.
    Idle,
    /// Queued awaiting a broker step grant.
    Waiting,
    /// Holding the broker's active step token for `step`.
    Active(StepToken),
    /// Blocked in PostgreSQL while executing `step`.
    Blocked(StepToken),
    /// Capturing `pg_locks` after step completion; still holds the step slot while invalidating
    /// `dispatch_step` against late `BlockingPidsPolled` responses.
    CapturingLocks(StepToken),
    /// Undergoing asynchronous backend teardown.
    Terminating,
}

impl ConnPhase {
    const fn holds_step(self) -> bool {
        matches!(
            self,
            Self::Active(_) | Self::Blocked(_) | Self::CapturingLocks(_)
        )
    }

    const fn dispatch_step(self) -> Option<StepToken> {
        match self {
            Self::Active(s) | Self::Blocked(s) => Some(s),
            Self::Idle | Self::Waiting | Self::CapturingLocks(_) | Self::Terminating => None,
        }
    }
}

/// Abstract connection slot tracked by [`BrokerModel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnSlot {
    /// Monotonic connection generation ID.
    pub id: ConnId,
    /// Owning worker index (`0..WORKER_COUNT`).
    pub worker: WorkerIdx,
    /// Current backend PID, if attached and not yet terminating.
    pub pid: Option<Pid>,
    /// Current lifecycle phase.
    pub phase: ConnPhase,
}

/// Whether a worker has a deferred `done()` request awaiting connection close.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum DonePending {
    None,
    Pending,
}

/// Whether a worker is marked explicitly parked by its owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ExplicitlyParked {
    No,
    Yes,
}

/// Lifecycle state of a worker slot mirroring `coordinator::WorkerState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum WorkerLifecycle {
    Parked,
    Runnable,
    InFlight,
    Blocked,
    Terminating,
    Done,
}

/// Abstract worker slot tracked by [`BrokerModel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorkerSlot {
    done_pending: DonePending,
    explicitly_parked: ExplicitlyParked,
    lifecycle: WorkerLifecycle,
}

impl WorkerSlot {
    const fn new() -> Self {
        Self {
            done_pending: DonePending::None,
            explicitly_parked: ExplicitlyParked::No,
            lifecycle: WorkerLifecycle::Parked,
        }
    }

    /// Returns whether the worker has a deferred `done()` pending connection close.
    #[must_use]
    pub const fn is_done_pending(&self) -> bool {
        matches!(self.done_pending, DonePending::Pending)
    }

    /// Returns whether the worker is explicitly parked.
    #[must_use]
    pub const fn is_explicitly_parked(&self) -> bool {
        matches!(self.explicitly_parked, ExplicitlyParked::Yes)
    }

    /// Returns whether the worker is currently `Parked`.
    #[must_use]
    pub const fn is_parked(&self) -> bool {
        matches!(self.lifecycle, WorkerLifecycle::Parked)
    }

    /// Returns whether the worker is currently `Runnable`.
    #[must_use]
    pub const fn is_runnable(&self) -> bool {
        matches!(self.lifecycle, WorkerLifecycle::Runnable)
    }

    /// Returns whether the worker reached terminal `Done` state.
    #[must_use]
    pub const fn is_done(&self) -> bool {
        matches!(self.lifecycle, WorkerLifecycle::Done)
    }

    /// Returns whether the worker is in the `Terminating` barrier.
    #[must_use]
    pub const fn is_terminating(&self) -> bool {
        matches!(self.lifecycle, WorkerLifecycle::Terminating)
    }
}

/// Overall health mode mirroring `BrokerHealth`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Health {
    /// Normal scheduling and lock-wait observation.
    Healthy,
    /// Fatal scheduler/oracle error; reject new work while allowing detach and teardown.
    Draining,
}

/// In-flight `pg_blocking_pids` poll token captured when `ObserveBlocked` starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PendingPoll {
    /// Connection ID captured when the poll started.
    pub conn_id: ConnId,
    /// Owning worker captured when the poll started.
    pub worker: WorkerIdx,
    /// Backend PID captured when the poll started.
    pub pid: Pid,
    /// Active step token captured when the poll started.
    pub dispatch_step: StepToken,
}

/// Action applied to the abstract broker model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum BrokerAction {
    /// Attach a new connection for `worker` with `pid` (reusing PIDs from existing slots).
    Attach {
        /// Worker opening the connection.
        worker: WorkerIdx,
        /// Assigned backend PID.
        pid: Pid,
    },
    /// Request a step grant on `conn_id`.
    RequestStep(ConnId),
    /// Complete the active/blocked step on `conn_id` directly.
    CompleteStep(ConnId),
    /// Transition an active/blocked step into `CapturingLocks`, invalidating `dispatch_step`.
    StartCaptureLocks(ConnId),
    /// Complete `CapturingLocks` and release the step slot back to `Idle`.
    FinishCaptureLocks(ConnId),
    /// Capture an in-flight `pg_blocking_pids` poll and mark `conn_id` blocked.
    ObserveBlocked(ConnId),
    /// Detach `conn_id` without backend termination.
    Detach(ConnId),
    /// Begin asynchronous backend teardown for `conn_id`.
    StartTerminate(ConnId),
    /// Finish asynchronous backend teardown for `conn_id` successfully.
    FinishTerminate(ConnId),
    /// Fail asynchronous backend teardown for `conn_id`, entering fatal `Draining` mode.
    FailTerminate(ConnId),
    /// Explicitly mark `worker` parked (preserving intent across `Terminating`, ignored when
    /// waiters are queued).
    MarkParked(WorkerIdx),
    /// Mark `worker` done (deferred via `done_pending` while connections remain, including
    /// `Terminating` connections).
    MarkDone(WorkerIdx),
    /// Deliver a previously captured (potentially stale / PID-reused) `BlockingPidsPolled`.
    StalePollResponse(PendingPoll),
    /// Begin an asynchronous `DrainWaiter` poll for `worker` (sets `drain_in_flight`).
    StartDrainWaiter(WorkerIdx),
    /// Complete an in-flight `DrainWaiter` poll, clearing `drain_in_flight` and optionally
    /// re-polling after delay if the worker remains blocked.
    FinishDrainWaiter {
        /// Polled blocked worker.
        worker: WorkerIdx,
        /// Whether the worker remained blocked and requires a delayed re-poll.
        reblocked: bool,
    },
    /// Emit the deferred `Stop` effect after transitioning into fatal `Draining` mode.
    EmitStop,
    /// Transition the broker into fatal `Draining` mode and enqueue a `Stop` effect.
    EnterDraining,
}

/// Structural observation recorded when a `StalePollResponse` is applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct PollEffect {
    poll: PendingPoll,
    mutated_target: bool,
    target_after_matches_poll: bool,
    other_slots_preserved: bool,
    pid_index_preserved: bool,
    broker_was_healthy: bool,
    target_was_live_for_poll: bool,
}

/// State of the abstract `(WorkerId, ConnectionId)` broker model.
#[derive(Debug, Clone)]
pub struct AbstractBrokerState {
    next_conn_id: ConnId,
    next_step: StepToken,
    health: Health,
    workers: [WorkerSlot; WORKER_COUNT],
    conns: BTreeMap<ConnId, ConnSlot>,
    pid_index: BTreeMap<Pid, ConnId>,
    pending_polls: BTreeSet<PendingPoll>,
    drain_in_flight: BTreeSet<WorkerIdx>,
    stop_pending: bool,
    stop_emitted: bool,
    actions_taken: usize,
    granted_during_teardown: bool,
    granted_during_drain: bool,
    accepted_work_while_draining: bool,
    sibling_terminated_while_draining: bool,
    terminate_failed: bool,
    last_poll_effect: Option<PollEffect>,
}

#[derive(PartialEq, Eq, Hash)]
struct BrokerStateKey<'a> {
    next_conn_id: ConnId,
    next_step: StepToken,
    health: Health,
    workers: &'a [WorkerSlot; WORKER_COUNT],
    conns: &'a BTreeMap<ConnId, ConnSlot>,
    pid_index: &'a BTreeMap<Pid, ConnId>,
    pending_polls: &'a BTreeSet<PendingPoll>,
    drain_in_flight: &'a BTreeSet<WorkerIdx>,
    stop_pending: bool,
    stop_emitted: bool,
    granted_during_teardown: bool,
    granted_during_drain: bool,
    accepted_work_while_draining: bool,
    sibling_terminated_while_draining: bool,
    terminate_failed: bool,
    last_poll_effect: Option<PollEffect>,
}

impl AbstractBrokerState {
    const fn dedup_key(&self) -> BrokerStateKey<'_> {
        BrokerStateKey {
            next_conn_id: self.next_conn_id,
            next_step: self.next_step,
            health: self.health,
            workers: &self.workers,
            conns: &self.conns,
            pid_index: &self.pid_index,
            pending_polls: &self.pending_polls,
            drain_in_flight: &self.drain_in_flight,
            stop_pending: self.stop_pending,
            stop_emitted: self.stop_emitted,
            granted_during_teardown: self.granted_during_teardown,
            granted_during_drain: self.granted_during_drain,
            accepted_work_while_draining: self.accepted_work_while_draining,
            sibling_terminated_while_draining: self.sibling_terminated_while_draining,
            terminate_failed: self.terminate_failed,
            last_poll_effect: self.last_poll_effect,
        }
    }
}

impl PartialEq for AbstractBrokerState {
    fn eq(&self, other: &Self) -> bool {
        self.dedup_key() == other.dedup_key()
    }
}

impl Eq for AbstractBrokerState {}

impl Hash for AbstractBrokerState {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.dedup_key().hash(state);
    }
}

impl AbstractBrokerState {
    fn has_active_teardowns(&self) -> bool {
        self.conns
            .values()
            .any(|c| c.phase == ConnPhase::Terminating)
    }

    fn worker_conn_count(&self, worker: WorkerIdx) -> usize {
        self.conns.values().filter(|c| c.worker == worker).count()
    }

    fn worker_has_connections(&self, worker: WorkerIdx) -> bool {
        self.conns.values().any(|c| c.worker == worker)
    }

    fn worker_has_live_connections(&self, worker: WorkerIdx) -> bool {
        self.conns
            .values()
            .any(|c| c.worker == worker && c.phase != ConnPhase::Terminating)
    }

    fn worker_has_terminating_connections(&self, worker: WorkerIdx) -> bool {
        self.conns
            .values()
            .any(|c| c.worker == worker && c.phase == ConnPhase::Terminating)
    }

    fn worker_active_step_count(&self, worker: WorkerIdx) -> usize {
        self.conns
            .values()
            .filter(|c| c.worker == worker && c.phase.holds_step())
            .count()
    }

    fn worker_has_active_step(&self, worker: WorkerIdx) -> bool {
        self.worker_active_step_count(worker) > 0
    }

    fn worker_has_waiters(&self, worker: WorkerIdx) -> bool {
        self.conns
            .values()
            .any(|c| c.worker == worker && c.phase == ConnPhase::Waiting)
    }

    fn active_step_pairs(&self) -> BTreeSet<(ConnId, StepToken)> {
        self.conns
            .values()
            .filter_map(|c| match c.phase {
                ConnPhase::Active(step) => Some((c.id, step)),
                _ => None,
            })
            .collect()
    }

    fn target_matches_poll(&self, poll: PendingPoll) -> bool {
        let w = &self.workers[poll.worker.as_index()];
        !w.is_done()
            && !w.is_terminating()
            && self.conns.get(&poll.conn_id).is_some_and(|c| {
                c.worker == poll.worker
                    && c.phase != ConnPhase::Terminating
                    && c.pid == Some(poll.pid)
                    && c.phase.dispatch_step() == Some(poll.dispatch_step)
            })
    }

    fn remove_conn(&mut self, conn_id: ConnId) -> Option<ConnSlot> {
        let removed = self.conns.remove(&conn_id)?;
        if let Some(pid) = removed.pid
            && self.pid_index.get(&pid) == Some(&conn_id)
        {
            self.pid_index.remove(&pid);
        }
        Some(removed)
    }

    fn grant_ready_waiters(&mut self) {
        if self.health != Health::Healthy
            || self.has_active_teardowns()
            || !self.drain_in_flight.is_empty()
        {
            return;
        }

        let waiter_ids: Vec<(WorkerIdx, ConnId)> = self
            .conns
            .values()
            .filter(|c| c.phase == ConnPhase::Waiting)
            .map(|c| (c.worker, c.id))
            .collect();

        for (worker, conn_id) in waiter_ids {
            let w_slot = self.workers[worker.as_index()];
            if w_slot.is_done() || w_slot.is_terminating() || self.worker_has_active_step(worker) {
                continue;
            }
            let step = self.next_step;
            self.next_step = self.next_step.next();
            if let Some(slot) = self.conns.get_mut(&conn_id) {
                slot.phase = ConnPhase::Active(step);
                self.workers[worker.as_index()].lifecycle = WorkerLifecycle::InFlight;
            }
        }
    }

    fn apply_attach(&mut self, worker: WorkerIdx, pid: Pid) -> bool {
        if self.health != Health::Healthy
            || self.worker_conn_count(worker) >= MAX_CONNS_PER_WORKER
            || self.workers[worker.as_index()].is_done()
        {
            return false;
        }

        let id = self.next_conn_id;
        self.next_conn_id = self.next_conn_id.next();

        if let Some(prev_conn) = self.pid_index.insert(pid, id)
            && let Some(prev_slot) = self.conns.get_mut(&prev_conn)
        {
            prev_slot.pid = None;
        }

        self.conns.insert(
            id,
            ConnSlot {
                id,
                worker,
                pid: Some(pid),
                phase: ConnPhase::Idle,
            },
        );
        true
    }

    fn apply_request_step(&mut self, conn_id: ConnId) -> bool {
        if self.health != Health::Healthy {
            return false;
        }
        let Some(slot) = self.conns.get_mut(&conn_id) else {
            return false;
        };
        if slot.phase != ConnPhase::Idle || self.workers[slot.worker.as_index()].is_done() {
            return false;
        }

        let worker = slot.worker;
        slot.phase = ConnPhase::Waiting;
        let w = &mut self.workers[worker.as_index()];
        w.explicitly_parked = ExplicitlyParked::No;
        if w.is_parked() {
            w.lifecycle = WorkerLifecycle::Runnable;
        }
        self.grant_ready_waiters();
        true
    }

    fn apply_complete_step(&mut self, conn_id: ConnId) -> bool {
        if self.health != Health::Healthy {
            return false;
        }
        let Some(slot) = self.conns.get_mut(&conn_id) else {
            return false;
        };
        if !matches!(slot.phase, ConnPhase::Active(_) | ConnPhase::Blocked(_)) {
            return false;
        }

        let worker = slot.worker;
        slot.phase = ConnPhase::Idle;
        if !self.worker_has_active_step(worker) {
            let has_waiters = self.worker_has_waiters(worker);
            self.workers[worker.as_index()].lifecycle = if has_waiters {
                WorkerLifecycle::Runnable
            } else {
                WorkerLifecycle::Parked
            };
        }
        self.grant_ready_waiters();
        true
    }

    fn apply_start_capture_locks(&mut self, conn_id: ConnId) -> bool {
        if self.health != Health::Healthy {
            return false;
        }
        let Some(slot) = self.conns.get_mut(&conn_id) else {
            return false;
        };
        let Some(step) = slot.phase.dispatch_step() else {
            return false;
        };

        slot.phase = ConnPhase::CapturingLocks(step);
        true
    }

    fn apply_finish_capture_locks(&mut self, conn_id: ConnId) -> bool {
        if self.health != Health::Healthy {
            return false;
        }
        let Some(slot) = self.conns.get_mut(&conn_id) else {
            return false;
        };
        if !matches!(slot.phase, ConnPhase::CapturingLocks(_)) {
            return false;
        }

        let worker = slot.worker;
        slot.phase = ConnPhase::Idle;
        if !self.worker_has_active_step(worker) {
            let has_waiters = self.worker_has_waiters(worker);
            self.workers[worker.as_index()].lifecycle = if has_waiters {
                WorkerLifecycle::Runnable
            } else {
                WorkerLifecycle::Parked
            };
        }
        self.grant_ready_waiters();
        true
    }

    fn apply_observe_blocked(&mut self, conn_id: ConnId) -> bool {
        if self.health != Health::Healthy || self.pending_polls.len() >= MAX_PENDING_POLLS {
            return false;
        }
        let Some(slot) = self.conns.get_mut(&conn_id) else {
            return false;
        };
        let (ConnPhase::Active(step), Some(pid)) = (slot.phase, slot.pid) else {
            return false;
        };

        let worker = slot.worker;
        let poll = PendingPoll {
            conn_id,
            worker,
            pid,
            dispatch_step: step,
        };
        slot.phase = ConnPhase::Blocked(step);
        self.workers[worker.as_index()].lifecycle = WorkerLifecycle::Blocked;
        let _ = self.pending_polls.insert(poll);
        true
    }

    fn apply_detach(&mut self, conn_id: ConnId) -> bool {
        let Some(removed) = self.remove_conn(conn_id) else {
            return false;
        };
        debug_assert_ne!(removed.phase, ConnPhase::Terminating);
        let worker = removed.worker;
        let was_active = removed.phase.holds_step();

        if !self.worker_has_connections(worker) {
            let w = &mut self.workers[worker.as_index()];
            if w.is_done_pending() {
                w.done_pending = DonePending::None;
                w.explicitly_parked = ExplicitlyParked::No;
                w.lifecycle = WorkerLifecycle::Done;
            } else if w.is_runnable() || was_active {
                w.lifecycle = WorkerLifecycle::Parked;
            }
        } else if was_active && !self.worker_has_active_step(worker) {
            let has_waiters = self.worker_has_waiters(worker);
            self.workers[worker.as_index()].lifecycle = if has_waiters {
                WorkerLifecycle::Runnable
            } else {
                WorkerLifecycle::Parked
            };
        }

        self.grant_ready_waiters();
        true
    }

    fn apply_start_terminate(&mut self, conn_id: ConnId) -> bool {
        let Some(slot) = self.conns.get_mut(&conn_id) else {
            return false;
        };
        if slot.phase == ConnPhase::Terminating {
            return false;
        }
        let worker = slot.worker;
        let was_active = slot.phase.holds_step();
        if let Some(pid) = slot.pid.take()
            && self.pid_index.get(&pid) == Some(&conn_id)
        {
            self.pid_index.remove(&pid);
        }
        slot.phase = ConnPhase::Terminating;

        if !self.worker_has_live_connections(worker) {
            let w = &mut self.workers[worker.as_index()];
            if !w.is_done() {
                w.lifecycle = WorkerLifecycle::Terminating;
            }
        } else if was_active && !self.worker_has_active_step(worker) {
            let has_waiters = self.worker_has_waiters(worker);
            let w = &mut self.workers[worker.as_index()];
            if !w.is_done() && !w.is_terminating() {
                w.lifecycle = if has_waiters {
                    WorkerLifecycle::Runnable
                } else {
                    WorkerLifecycle::Parked
                };
            }
        }
        true
    }

    fn apply_finish_terminate(&mut self, conn_id: ConnId) -> bool {
        let Some(slot) = self.conns.get(&conn_id) else {
            return false;
        };
        if slot.phase != ConnPhase::Terminating {
            return false;
        }
        let worker = slot.worker;
        let _ = self.remove_conn(conn_id);

        if !self.worker_has_connections(worker) {
            let w = &mut self.workers[worker.as_index()];
            if w.is_done_pending() {
                w.done_pending = DonePending::None;
                w.explicitly_parked = ExplicitlyParked::No;
                w.lifecycle = WorkerLifecycle::Done;
            } else if w.is_terminating() {
                w.lifecycle = WorkerLifecycle::Parked;
            }
        } else if !self.worker_has_terminating_connections(worker) {
            let has_waiters = self.worker_has_waiters(worker);
            let w = &mut self.workers[worker.as_index()];
            if w.is_terminating() {
                w.lifecycle = WorkerLifecycle::Parked;
                if has_waiters {
                    w.lifecycle = WorkerLifecycle::Runnable;
                }
            }
        }

        self.grant_ready_waiters();
        true
    }

    fn apply_fail_terminate(&mut self, conn_id: ConnId) -> bool {
        let Some(slot) = self.conns.get(&conn_id) else {
            return false;
        };
        if slot.phase != ConnPhase::Terminating {
            return false;
        }
        self.health = Health::Draining;
        self.terminate_failed = true;
        if !self.stop_emitted {
            self.stop_pending = true;
        }
        true
    }

    fn apply_mark_parked(&mut self, worker: WorkerIdx) -> bool {
        if self.health != Health::Healthy {
            return false;
        }
        let has_waiters = self.worker_has_waiters(worker);
        let has_active = self.worker_has_active_step(worker);
        let w = &mut self.workers[worker.as_index()];
        if w.is_done() || w.is_done_pending() {
            return false;
        }

        if w.is_terminating() {
            if !has_waiters {
                w.explicitly_parked = ExplicitlyParked::Yes;
            }
            return true;
        }

        if has_waiters {
            return true;
        }

        w.explicitly_parked = ExplicitlyParked::Yes;
        if w.is_runnable() && !has_active {
            w.lifecycle = WorkerLifecycle::Parked;
        }
        true
    }

    fn apply_mark_done(&mut self, worker: WorkerIdx) -> bool {
        if self.health != Health::Healthy {
            return false;
        }
        let has_conns = self.worker_has_connections(worker);
        let w = &mut self.workers[worker.as_index()];
        if w.is_done() || w.is_done_pending() {
            return false;
        }

        w.explicitly_parked = ExplicitlyParked::No;
        if has_conns {
            w.done_pending = DonePending::Pending;
        } else {
            w.lifecycle = WorkerLifecycle::Done;
        }

        true
    }

    fn apply_stale_poll(&mut self, poll: PendingPoll) -> bool {
        if !self.pending_polls.remove(&poll) {
            return false;
        }

        if self.health != Health::Healthy {
            return true;
        }

        if self.target_matches_poll(poll)
            && let Some(slot) = self.conns.get_mut(&poll.conn_id)
        {
            slot.phase = ConnPhase::Blocked(poll.dispatch_step);
            self.workers[poll.worker.as_index()].lifecycle = WorkerLifecycle::Blocked;
        }
        true
    }

    fn apply_start_drain_waiter(&mut self, worker: WorkerIdx) -> bool {
        if self.health != Health::Healthy
            || self.has_active_teardowns()
            || self.drain_in_flight.contains(&worker)
        {
            return false;
        }

        let has_blocked = self
            .conns
            .values()
            .any(|c| c.worker == worker && matches!(c.phase, ConnPhase::Blocked(_)));
        if !has_blocked {
            return false;
        }

        self.drain_in_flight.insert(worker)
    }

    fn apply_finish_drain_waiter(&mut self, worker: WorkerIdx, reblocked: bool) -> bool {
        if !self.drain_in_flight.remove(&worker) {
            return false;
        }

        if self.health != Health::Healthy {
            return true;
        }

        if !reblocked {
            let mut unblocked = false;
            for slot in self.conns.values_mut() {
                if slot.worker == worker
                    && let ConnPhase::Blocked(step) = slot.phase
                {
                    slot.phase = ConnPhase::Active(step);
                    unblocked = true;
                }
            }
            if unblocked && self.workers[worker.as_index()].lifecycle == WorkerLifecycle::Blocked {
                let has_active_or_waiters =
                    self.worker_has_active_step(worker) || self.worker_has_waiters(worker);
                self.workers[worker.as_index()].lifecycle = if has_active_or_waiters {
                    WorkerLifecycle::Runnable
                } else {
                    WorkerLifecycle::Parked
                };
            }
        }

        self.grant_ready_waiters();
        true
    }
}

fn ghost_poll_valid(state: &AbstractBrokerState, poll: PendingPoll) -> bool {
    if state.health != Health::Healthy {
        return false;
    }

    let worker = &state.workers[poll.worker.as_index()];
    if worker.is_done() || worker.is_terminating() {
        return false;
    }

    state.conns.get(&poll.conn_id).is_some_and(|slot| {
        slot.worker == poll.worker
            && slot.phase != ConnPhase::Terminating
            && slot.pid == Some(poll.pid)
            && matches!(
                slot.phase,
                ConnPhase::Active(step) | ConnPhase::Blocked(step) if step == poll.dispatch_step
            )
    })
}

fn record_poll_effect(
    before: &AbstractBrokerState,
    after: &AbstractBrokerState,
    poll: PendingPoll,
) -> PollEffect {
    let broker_was_healthy = before.health == Health::Healthy;
    let target_was_live_for_poll = ghost_poll_valid(before, poll);
    let pid_index_preserved = after.pid_index == before.pid_index;
    let other_slots_preserved = after.conns.len() == before.conns.len()
        && after
            .conns
            .iter()
            .filter(|&(&id, _)| id != poll.conn_id)
            .all(|(&id, slot)| before.conns.get(&id) == Some(slot));
    let mutated_target = after.conns.get(&poll.conn_id) != before.conns.get(&poll.conn_id);
    let target_after_matches_poll = after.conns.get(&poll.conn_id).is_some_and(|slot| {
        slot.worker == poll.worker
            && slot.pid == Some(poll.pid)
            && slot.phase == ConnPhase::Blocked(poll.dispatch_step)
    });

    PollEffect {
        poll,
        mutated_target,
        target_after_matches_poll,
        other_slots_preserved,
        pid_index_preserved,
        broker_was_healthy,
        target_was_live_for_poll,
    }
}

/// Exhaustive Stateright model of the abstract `BrokerState` connection lifecycle.
#[derive(Debug, Clone, Copy)]
pub struct BrokerModel {
    max_actions: usize,
}

impl BrokerModel {
    /// Creates a bounded [`BrokerModel`] with at most `max_actions` transitions.
    #[must_use]
    pub const fn new(max_actions: usize) -> Self {
        Self { max_actions }
    }
}

impl Model for BrokerModel {
    type State = AbstractBrokerState;
    type Action = BrokerAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![AbstractBrokerState {
            next_conn_id: ConnId(1),
            next_step: StepToken(1),
            health: Health::Healthy,
            workers: [WorkerSlot::new(); WORKER_COUNT],
            conns: BTreeMap::new(),
            pid_index: BTreeMap::new(),
            pending_polls: BTreeSet::new(),
            drain_in_flight: BTreeSet::new(),
            stop_pending: false,
            stop_emitted: false,
            actions_taken: 0,
            granted_during_teardown: false,
            granted_during_drain: false,
            accepted_work_while_draining: false,
            sibling_terminated_while_draining: false,
            terminate_failed: false,
            last_poll_effect: None,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.actions_taken >= self.max_actions {
            return;
        }

        if state.health == Health::Healthy {
            actions.push(BrokerAction::EnterDraining);
        } else if state.stop_pending && !state.stop_emitted {
            actions.push(BrokerAction::EmitStop);
        }

        for idx in 0..WORKER_COUNT as u8 {
            let worker = WorkerIdx(idx);
            let w = state.workers[worker.as_index()];
            // Emit `Attach` in both `Healthy` and `Draining` so `apply_attach`'s draining guard
            // is actively exercised during exploration.
            if !w.is_done() && state.worker_conn_count(worker) < MAX_CONNS_PER_WORKER {
                for pid in 0..PID_POOL {
                    actions.push(BrokerAction::Attach {
                        worker,
                        pid: Pid(pid),
                    });
                }
            }
            if state.health == Health::Healthy && !w.is_done() && !w.is_done_pending() {
                actions.push(BrokerAction::MarkDone(worker));
                actions.push(BrokerAction::MarkParked(worker));
            }
        }

        for (&conn_id, slot) in &state.conns {
            match slot.phase {
                ConnPhase::Idle => {
                    // Emit `RequestStep` in both `Healthy` and `Draining` so its draining guard
                    // is actively exercised during exploration.
                    if !state.workers[slot.worker.as_index()].is_done() {
                        actions.push(BrokerAction::RequestStep(conn_id));
                    }
                    actions.push(BrokerAction::Detach(conn_id));
                    actions.push(BrokerAction::StartTerminate(conn_id));
                }
                ConnPhase::Waiting => {
                    actions.push(BrokerAction::Detach(conn_id));
                    actions.push(BrokerAction::StartTerminate(conn_id));
                }
                ConnPhase::Active(_) => {
                    if state.health == Health::Healthy {
                        actions.push(BrokerAction::CompleteStep(conn_id));
                        actions.push(BrokerAction::StartCaptureLocks(conn_id));
                        if slot.pid.is_some() && state.pending_polls.len() < MAX_PENDING_POLLS {
                            actions.push(BrokerAction::ObserveBlocked(conn_id));
                        }
                    }
                    actions.push(BrokerAction::Detach(conn_id));
                    actions.push(BrokerAction::StartTerminate(conn_id));
                }
                ConnPhase::Blocked(_) => {
                    if state.health == Health::Healthy {
                        actions.push(BrokerAction::CompleteStep(conn_id));
                        actions.push(BrokerAction::StartCaptureLocks(conn_id));
                    }
                    actions.push(BrokerAction::Detach(conn_id));
                    actions.push(BrokerAction::StartTerminate(conn_id));
                }
                ConnPhase::CapturingLocks(_) => {
                    if state.health == Health::Healthy {
                        actions.push(BrokerAction::FinishCaptureLocks(conn_id));
                    }
                    actions.push(BrokerAction::Detach(conn_id));
                    actions.push(BrokerAction::StartTerminate(conn_id));
                }
                ConnPhase::Terminating => {
                    actions.push(BrokerAction::FinishTerminate(conn_id));
                    if state.health == Health::Healthy {
                        actions.push(BrokerAction::FailTerminate(conn_id));
                    }
                }
            }
        }

        for &poll in &state.pending_polls {
            actions.push(BrokerAction::StalePollResponse(poll));
        }

        for idx in 0..WORKER_COUNT as u8 {
            let worker = WorkerIdx(idx);
            if state.drain_in_flight.contains(&worker) {
                actions.push(BrokerAction::FinishDrainWaiter {
                    worker,
                    reblocked: false,
                });
                actions.push(BrokerAction::FinishDrainWaiter {
                    worker,
                    reblocked: true,
                });
            } else if !state.has_active_teardowns()
                && state
                    .conns
                    .values()
                    .any(|c| c.worker == worker && matches!(c.phase, ConnPhase::Blocked(_)))
            {
                // Emit `StartDrainWaiter` in both `Healthy` and `Draining` so its draining guard
                // is actively exercised during exploration.
                actions.push(BrokerAction::StartDrainWaiter(worker));
            }
        }
    }

    fn next_state(&self, last_state: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last_state.clone();
        next.actions_taken += 1;
        next.last_poll_effect = None;

        let prev_active_steps = last_state.active_step_pairs();
        let was_draining = last_state.health == Health::Draining;

        let ok = match action {
            BrokerAction::Attach { worker, pid } => next.apply_attach(worker, pid),
            BrokerAction::RequestStep(conn_id) => next.apply_request_step(conn_id),
            BrokerAction::CompleteStep(conn_id) => next.apply_complete_step(conn_id),
            BrokerAction::StartCaptureLocks(conn_id) => next.apply_start_capture_locks(conn_id),
            BrokerAction::FinishCaptureLocks(conn_id) => next.apply_finish_capture_locks(conn_id),
            BrokerAction::ObserveBlocked(conn_id) => next.apply_observe_blocked(conn_id),
            BrokerAction::Detach(conn_id) => next.apply_detach(conn_id),
            BrokerAction::StartTerminate(conn_id) => next.apply_start_terminate(conn_id),
            BrokerAction::FinishTerminate(conn_id) => {
                let applied = next.apply_finish_terminate(conn_id);
                if applied && was_draining {
                    next.sibling_terminated_while_draining = true;
                }
                applied
            }
            BrokerAction::FailTerminate(conn_id) => next.apply_fail_terminate(conn_id),
            BrokerAction::MarkParked(worker) => next.apply_mark_parked(worker),
            BrokerAction::MarkDone(worker) => next.apply_mark_done(worker),
            BrokerAction::StalePollResponse(poll) => {
                let applied = next.apply_stale_poll(poll);
                if applied {
                    next.last_poll_effect = Some(record_poll_effect(last_state, &next, poll));
                }
                applied
            }
            BrokerAction::StartDrainWaiter(worker) => next.apply_start_drain_waiter(worker),
            BrokerAction::FinishDrainWaiter { worker, reblocked } => {
                next.apply_finish_drain_waiter(worker, reblocked)
            }
            BrokerAction::EmitStop => {
                if next.health == Health::Draining && next.stop_pending && !next.stop_emitted {
                    next.stop_pending = false;
                    next.stop_emitted = true;
                    true
                } else {
                    false
                }
            }
            BrokerAction::EnterDraining => {
                if next.health == Health::Healthy {
                    next.health = Health::Draining;
                    next.stop_pending = true;
                    true
                } else {
                    false
                }
            }
        };

        if !ok {
            return None;
        }

        let newly_granted = next.conns.values().any(|c| match c.phase {
            ConnPhase::Active(step) => !prev_active_steps.contains(&(c.id, step)),
            _ => false,
        });
        if newly_granted && next.has_active_teardowns() {
            next.granted_during_teardown = true;
        }
        if newly_granted && !next.drain_in_flight.is_empty() {
            next.granted_during_drain = true;
        }
        if was_draining
            && matches!(
                action,
                BrokerAction::Attach { .. }
                    | BrokerAction::RequestStep(_)
                    | BrokerAction::StartDrainWaiter(_)
            )
        {
            next.accepted_work_while_draining = true;
        }

        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("teardown barrier prevents step grant", |_, state| {
                !state.granted_during_teardown
            }),
            Property::<Self>::always("drain in flight prevents step grant", |_, state| {
                !state.granted_during_drain
            }),
            Property::<Self>::always("stop effect emitted only while draining", |_, state| {
                !state.stop_emitted || state.health == Health::Draining
            }),
            Property::<Self>::always("no new work accepted while draining", |_, state| {
                !state.accepted_work_while_draining
            }),
            Property::<Self>::always("single active step per worker", |_, state| {
                (0..WORKER_COUNT as u8).all(|w| state.worker_active_step_count(WorkerIdx(w)) <= 1)
            }),
            Property::<Self>::always(
                "no stranded done_pending after last connection closes",
                |_, state| {
                    (0..WORKER_COUNT as u8).all(|w| {
                        let worker = WorkerIdx(w);
                        let slot = state.workers[worker.as_index()];
                        !slot.is_done_pending() || state.worker_has_connections(worker)
                    })
                },
            ),
            Property::<Self>::always(
                "no wedged Terminating worker without terminating connections",
                |_, state| {
                    (0..WORKER_COUNT as u8).all(|w| {
                        let worker = WorkerIdx(w);
                        !state.workers[worker.as_index()].is_terminating()
                            || state.worker_has_terminating_connections(worker)
                    })
                },
            ),
            Property::<Self>::always(
                "waiting connection never stranded on Parked worker",
                |_, state| {
                    (0..WORKER_COUNT as u8).all(|w| {
                        let worker = WorkerIdx(w);
                        let slot = state.workers[worker.as_index()];
                        slot.is_done()
                            || slot.is_terminating()
                            || !state.worker_has_waiters(worker)
                            || !slot.is_parked()
                    })
                },
            ),
            Property::<Self>::always(
                "explicitly_parked never set while worker has waiters",
                |_, state| {
                    (0..WORKER_COUNT as u8).all(|w| {
                        let worker = WorkerIdx(w);
                        !state.workers[worker.as_index()].is_explicitly_parked()
                            || !state.worker_has_waiters(worker)
                    })
                },
            ),
            Property::<Self>::always(
                "poll responses obey structural post-conditions",
                |_, state| {
                    let Some(effect) = state.last_poll_effect else {
                        return true;
                    };

                    if !effect.pid_index_preserved || !effect.other_slots_preserved {
                        return false;
                    }

                    if effect.broker_was_healthy && effect.target_was_live_for_poll {
                        effect.target_after_matches_poll
                            && state.conns.get(&effect.poll.conn_id).is_some_and(|c| {
                                c.phase == ConnPhase::Blocked(effect.poll.dispatch_step)
                            })
                    } else {
                        !effect.mutated_target
                    }
                },
            ),
            Property::<Self>::always("pid index matches live connections", |_, state| {
                state.conns.iter().all(|(&id, slot)| {
                    slot.phase == ConnPhase::Terminating
                        || slot
                            .pid
                            .is_none_or(|pid| state.pid_index.get(&pid) == Some(&id))
                }) && state.pid_index.iter().all(|(&pid, &id)| {
                    state
                        .conns
                        .get(&id)
                        .is_some_and(|s| s.pid == Some(pid) && s.phase != ConnPhase::Terminating)
                })
            }),
            Property::<Self>::sometimes("clean AllDone reachable after activity", |_, state| {
                state.health == Health::Healthy
                    && state.conns.is_empty()
                    && state.workers.iter().all(WorkerSlot::is_done)
                    && state.next_conn_id.0 > 1
            }),
            Property::<Self>::sometimes(
                "Draining completion reachable after activity",
                |_, state| {
                    state.health == Health::Draining
                        && state.conns.is_empty()
                        && state.next_conn_id.0 > 1
                },
            ),
            Property::<Self>::sometimes("deferred done_pending reachable", |_, state| {
                state.workers.iter().any(WorkerSlot::is_done_pending)
            }),
            Property::<Self>::sometimes("teardown barrier observed", |_, state| {
                state.has_active_teardowns()
                    && state.conns.values().any(|c| c.phase == ConnPhase::Waiting)
            }),
            Property::<Self>::sometimes("reconnect during termination observed", |_, state| {
                state.workers.iter().any(WorkerSlot::is_terminating)
                    && state.conns.values().any(|c| {
                        c.phase == ConnPhase::Waiting
                            && state.workers[c.worker.as_index()].is_terminating()
                    })
            }),
            Property::<Self>::sometimes("stale poll observed while invalid", |_, state| {
                state
                    .pending_polls
                    .iter()
                    .any(|&p| !ghost_poll_valid(state, p))
            }),
            Property::<Self>::sometimes("CapturingLocks invalidates pending poll", |_, state| {
                state.pending_polls.iter().any(|&p| {
                    matches!(
                        state.conns.get(&p.conn_id).map(|c| c.phase),
                        Some(ConnPhase::CapturingLocks(_))
                    )
                })
            }),
            Property::<Self>::sometimes("drain_in_flight reachable", |_, state| {
                !state.drain_in_flight.is_empty()
            }),
            Property::<Self>::sometimes("stop pending while draining", |_, state| {
                state.health == Health::Draining && state.stop_pending && !state.stop_emitted
            }),
            Property::<Self>::sometimes("FailTerminate enters Draining", |_, state| {
                state.health == Health::Draining
                    && state.terminate_failed
                    && state.has_active_teardowns()
            }),
            Property::<Self>::sometimes("explicitly parked reachable", |_, state| {
                state.workers.iter().any(WorkerSlot::is_explicitly_parked)
            }),
            Property::<Self>::sometimes(
                "sibling terminating finishes after EnterDraining Stop",
                |_, state| {
                    state.health == Health::Draining
                        && state.stop_emitted
                        && state.sibling_terminated_while_draining
                        && !state.has_active_teardowns()
                },
            ),
        ]
    }
}

#[cfg(test)]
mod tests {
    use stateright::Checker;

    use super::*;

    #[test]
    fn exhaustive_broker_lifecycle_invariants() {
        let model = BrokerModel::new(6);
        let checker = model.checker().spawn_bfs().join();

        eprintln!(
            "BrokerModel explored {} unique states",
            checker.unique_state_count()
        );
        assert!(checker.unique_state_count() > 500);
        checker.assert_properties();
    }

    #[test]
    fn draining_rejects_new_work_actions() {
        let model = BrokerModel::new(6);
        let mut s = model.init_states().pop().unwrap();
        s = model
            .next_state(
                &s,
                BrokerAction::Attach {
                    worker: WorkerIdx(0),
                    pid: Pid(0),
                },
            )
            .unwrap();
        let conn_id = *s.conns.keys().next().unwrap();
        s = model.next_state(&s, BrokerAction::EnterDraining).unwrap();

        assert!(
            model
                .next_state(
                    &s,
                    BrokerAction::Attach {
                        worker: WorkerIdx(0),
                        pid: Pid(1),
                    },
                )
                .is_none()
        );
        assert!(
            model
                .next_state(&s, BrokerAction::RequestStep(conn_id))
                .is_none()
        );
        assert!(
            model
                .next_state(&s, BrokerAction::StartDrainWaiter(WorkerIdx(0)))
                .is_none()
        );
    }

    #[test]
    fn reconnect_during_termination_does_not_wedge() {
        let model = BrokerModel::new(10);
        let mut s = model.init_states().pop().unwrap();
        let w0 = WorkerIdx(0);

        s = model
            .next_state(
                &s,
                BrokerAction::Attach {
                    worker: w0,
                    pid: Pid(0),
                },
            )
            .unwrap();
        let c1 = *s.conns.keys().next().unwrap();

        s = model
            .next_state(&s, BrokerAction::StartTerminate(c1))
            .unwrap();
        assert!(s.workers[w0.as_index()].is_terminating());

        s = model
            .next_state(
                &s,
                BrokerAction::Attach {
                    worker: w0,
                    pid: Pid(1),
                },
            )
            .unwrap();
        let c2 = *s.conns.keys().find(|&&id| id != c1).unwrap();
        s = model.next_state(&s, BrokerAction::RequestStep(c2)).unwrap();
        assert_eq!(s.conns.get(&c2).map(|c| c.phase), Some(ConnPhase::Waiting));

        // Finishing c1 while c2 is attached and waiting must exit Terminating and grant c2.
        s = model
            .next_state(&s, BrokerAction::FinishTerminate(c1))
            .unwrap();
        assert!(!s.workers[w0.as_index()].is_terminating());
        assert!(matches!(
            s.conns.get(&c2).map(|c| c.phase),
            Some(ConnPhase::Active(_))
        ));

        // Mark done while c2 is live, then detach c2 -> worker transitions cleanly to Done.
        s = model.next_state(&s, BrokerAction::MarkDone(w0)).unwrap();
        assert!(s.workers[w0.as_index()].is_done_pending());
        s = model.next_state(&s, BrokerAction::Detach(c2)).unwrap();
        assert!(s.workers[w0.as_index()].is_done());
        assert!(!s.workers[w0.as_index()].is_done_pending());
    }

    #[test]
    fn concurrent_double_termination_with_reconnect_and_errors() {
        let model = BrokerModel::new(12);
        let mut s = model.init_states().pop().unwrap();
        let w0 = WorkerIdx(0);

        s = model
            .next_state(
                &s,
                BrokerAction::Attach {
                    worker: w0,
                    pid: Pid(0),
                },
            )
            .unwrap();
        let c1 = ConnId(1);
        s = model
            .next_state(
                &s,
                BrokerAction::Attach {
                    worker: w0,
                    pid: Pid(1),
                },
            )
            .unwrap();
        let c2 = ConnId(2);

        s = model
            .next_state(&s, BrokerAction::StartTerminate(c1))
            .unwrap();
        assert!(!s.workers[w0.as_index()].is_terminating());
        s = model
            .next_state(&s, BrokerAction::StartTerminate(c2))
            .unwrap();
        assert!(s.workers[w0.as_index()].is_terminating());

        // Third connection reconnects and waits while both c1 and c2 are terminating.
        s = model
            .next_state(
                &s,
                BrokerAction::Attach {
                    worker: w0,
                    pid: Pid(0),
                },
            )
            .unwrap();
        let c3 = ConnId(3);
        s = model.next_state(&s, BrokerAction::RequestStep(c3)).unwrap();
        assert_eq!(s.conns.get(&c3).map(|c| c.phase), Some(ConnPhase::Waiting));

        // Finishing c1 while c2 is still terminating keeps w0 Terminating.
        s = model
            .next_state(&s, BrokerAction::FinishTerminate(c1))
            .unwrap();
        assert!(s.workers[w0.as_index()].is_terminating());
        assert_eq!(s.conns.get(&c3).map(|c| c.phase), Some(ConnPhase::Waiting));

        // Branch A: FailTerminate(c2) enters Draining with stop_pending and rejects new work.
        let failed = model
            .next_state(&s, BrokerAction::FailTerminate(c2))
            .unwrap();
        assert_eq!(failed.health, Health::Draining);
        assert!(failed.stop_pending);
        assert!(
            model
                .next_state(
                    &failed,
                    BrokerAction::Attach {
                        worker: w0,
                        pid: Pid(1),
                    },
                )
                .is_none()
        );

        // Branch B: FinishTerminate(c2) exits Terminating -> Parked -> Runnable -> InFlight.
        let ok = model
            .next_state(&s, BrokerAction::FinishTerminate(c2))
            .unwrap();
        assert!(!ok.workers[w0.as_index()].is_terminating());
        assert!(!ok.workers[w0.as_index()].is_parked());
        assert!(matches!(
            ok.conns.get(&c3).map(|c| c.phase),
            Some(ConnPhase::Active(_))
        ));
    }
}
