//! Step completion, lock-footprint capture, backend teardown barriers, `pg_blocking_pids`
//! observation, and cascade-drain resolution for [`super::BrokerState`].

use std::sync::Arc;

use pgsim_core::{clock, coordinator, fault, ids, lock_graph, observer, policy, trace};
use pgwire_core::cancel;
use tokio::sync::oneshot;

use crate::{
    broker::{self, state},
    config, error,
};

/// Remaining connections on a worker after one terminating backend finishes tearing down.
enum TerminationRemaining {
    /// No connections remain on the worker.
    None,
    /// Only live (non-terminating) connections remain.
    LiveOnly,
    /// At least one other connection is still terminating.
    HasTerminating,
}

impl<P, O, F> state::BrokerState<P, O, F>
where
    P: policy::Policy + Send + 'static,
    O: observer::Observer + Send + 'static,
    F: fault::FaultInjector + Send + 'static,
{
    pub(super) fn is_blocking_poll_valid(
        &self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
        dispatch_step: ids::StepIndex,
    ) -> bool {
        self.connections
            .matches_blocking_poll(conn, worker, pid, dispatch_step)
            && match self.engines.coordinator.worker_state(worker) {
                Some(coordinator::WorkerState::InFlight | coordinator::WorkerState::Runnable) => {
                    self.connections.is_conn_active(conn)
                }
                Some(coordinator::WorkerState::Blocked) => true,
                _ => false,
            }
    }

    pub(super) fn handle_complete_step(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        completion: broker::StepCompletion,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
        out: &mut Vec<broker::effects::BrokerEffect>,
    ) {
        self.ledger.record_wire_signals(&completion.wire_signals);

        let Some(state) = self.engines.coordinator.worker_state(worker) else {
            self.connections.clear_active_conn(conn);
            let _ = reply.send(Ok(()));
            return;
        };

        match state {
            coordinator::WorkerState::Blocked
            | coordinator::WorkerState::InFlight
            | coordinator::WorkerState::Runnable => {}
            coordinator::WorkerState::Parked
            | coordinator::WorkerState::Terminating
            | coordinator::WorkerState::Done => {
                self.connections.clear_active_conn(conn);
                let _ = reply.send(Ok(()));
                return;
            }
            other => {
                self.connections.clear_active_conn(conn);
                let _ = reply.send(Err(error::ProxyError::UnhandledSchedulerState {
                    context: "complete_step",
                    state: format!("{other:?}"),
                }));
                return;
            }
        }

        if self.config.proxy.lock_observation == config::LockObservationMode::WaitAndRelationLocks
            && let Some(step) = self.connections.dispatch_step(conn)
        {
            // Invalidate dispatch_step while pg_locks capture is in flight so late
            // BlockingPidsPolled results cannot mutate a completed step.
            self.connections.mark_capturing_locks(conn);
            out.push(broker::effects::BrokerEffect::CaptureStepLocks {
                conn,
                worker,
                step,
                completion,
                reply,
            });
            return;
        }

        self.connections.clear_active_conn(conn);
        match self.finalize_coordinator_step(worker, state, &completion) {
            Ok(Some(now)) => {
                if let Some(effect) = self
                    .clock_sync
                    .enqueue(now, broker::effects::SyncClockReply::StepComplete { reply })
                {
                    out.push(effect);
                }
            }
            Ok(None) => {
                let _ = reply.send(Ok(()));
                self.pump_decisions(out);
            }
            Err(err) => {
                let _ = reply.send(Err(err));
                self.pump_decisions(out);
            }
        }
    }

    pub(super) fn finish_step_locks(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        step: ids::StepIndex,
        completion: broker::StepCompletion,
        snapshot: policy::dpor::dependence::AccessFootprint,
    ) -> Result<Option<clock::SimTimestamp>, error::ProxyError> {
        let Some(state) = self.engines.coordinator.worker_state(worker) else {
            return Ok(None);
        };

        if !self.connections.is_capturing_step(conn, worker, step) {
            return Ok(None);
        }

        if !matches!(
            state,
            coordinator::WorkerState::Blocked
                | coordinator::WorkerState::InFlight
                | coordinator::WorkerState::Runnable
        ) {
            self.connections.clear_active_conn(conn);
            return Ok(None);
        }

        let prev_locks = self.connections.take_tx_locks(conn);
        let (step_fp, next_locks) =
            self.ledger
                .record_step_access(step, worker, &completion, prev_locks, snapshot);
        self.connections.set_tx_locks(conn, next_locks);
        self.connections.clear_active_conn(conn);
        self.engines
            .coordinator
            .record_step_access(step, worker, &step_fp);

        self.finalize_coordinator_step(worker, state, &completion)
    }

    fn finalize_coordinator_step(
        &mut self,
        worker: ids::WorkerId,
        state: coordinator::WorkerState,
        completion: &broker::StepCompletion,
    ) -> Result<Option<clock::SimTimestamp>, error::ProxyError> {
        let blocked_by = self.engines.coordinator.lock_graph().blockers_of(worker);

        if matches!(state, coordinator::WorkerState::Blocked) {
            self.engines.coordinator.record_wakeup_ready(worker)?;
        }

        let mut meta = trace::StepMetadata::new();
        meta.commands = completion.wire_signals.commands().iter().copied().collect();
        meta.tx_status = Some(completion.tx_status);
        meta.sqlstate = completion.wire_signals.sqlstates().iter().next().copied();
        meta.sql_fingerprint = completion.sql_fingerprint;
        meta.blocked_by = blocked_by;

        self.engines
            .coordinator
            .complete_step_with_meta(worker, Some(meta))?;

        let sync_target = self.advance_clock_after_step()?;
        self.park_if_idle(worker);

        Ok(sync_target)
    }

    /// Advances the virtual clock after a completed decision step and records
    /// [`trace::TraceEvent::ClockAdvanced`] when automatic per-step time advancement is enabled.
    pub(super) fn advance_clock_after_step(
        &mut self,
    ) -> Result<Option<clock::SimTimestamp>, error::ProxyError> {
        let advanced = self.engines.clock.on_step_completed()?;

        Ok(advanced.map(|(delta, now)| {
            let step = self.engines.coordinator.current_step();
            self.engines
                .coordinator
                .emit_event(&trace::TraceEvent::ClockAdvanced {
                    step,
                    worker: None,
                    delta_us: delta,
                    now_us: now,
                });

            now
        }))
    }

    pub(super) fn release_removed_step_state(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<(), error::ProxyError> {
        match self.engines.coordinator.worker_state(worker) {
            Some(coordinator::WorkerState::InFlight) => {
                self.engines.coordinator.complete_step(worker)?;
            }
            Some(coordinator::WorkerState::Blocked)
                if !self.connections.worker_has_blocked(worker) =>
            {
                self.engines.coordinator.mark_runnable(worker)?;
            }
            _ => {}
        }

        Ok(())
    }

    pub(super) fn start_terminate(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
        out: &mut Vec<broker::effects::BrokerEffect>,
    ) {
        let (was_active, has_live_siblings) = self.connections.begin_terminate(conn, worker);

        if was_active && let Err(err) = self.release_removed_step_state(worker) {
            self.record_fatal_error(err);
            let _ = reply.send(Err(self.clone_current_fatal()));
            return;
        }

        if has_live_siblings {
            if was_active {
                self.park_if_idle(worker);
            }
        } else {
            // Preserve `done_pending` so `finish_terminate` distinguishes explicit `done()` from
            // transient disconnect/RST teardown where the worker may reconnect on the same ID.
            let should_transition = matches!(
                self.engines.coordinator.worker_state(worker),
                Some(
                    coordinator::WorkerState::Runnable
                        | coordinator::WorkerState::InFlight
                        | coordinator::WorkerState::Blocked
                        | coordinator::WorkerState::Parked
                )
            );
            if should_transition && let Err(err) = self.engines.coordinator.mark_terminating(worker)
            {
                self.record_fatal_error(err.into());
                let _ = reply.send(Err(self.clone_current_fatal()));
                return;
            }
        }

        out.push(broker::effects::BrokerEffect::TerminateBackend {
            conn,
            worker,
            pid,
            reply,
        });
    }

    pub(super) fn finish_terminate(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        result: Result<(), error::ProxyError>,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
        out: &mut Vec<broker::effects::BrokerEffect>,
    ) {
        if let Err(err) = result {
            let shared = Arc::new(err);
            let caller_err = error::ProxyError::clone_fatal(&shared);

            // Transition to ImmediateStop and emit Stop so the broker stops accepting new work
            // while sibling TerminateBackend tasks wind down under teardown_timeout.
            self.record_fatal_arc(shared);
            let _ = reply.send(Err(caller_err));
            out.push(broker::effects::BrokerEffect::Stop);
            return;
        }

        let no_remaining = self.connections.finish_terminate(conn, worker);
        let worker_state = self.engines.coordinator.worker_state(worker);
        let remaining = if no_remaining {
            TerminationRemaining::None
        } else if self.connections.has_terminating_connections(worker) {
            TerminationRemaining::HasTerminating
        } else {
            TerminationRemaining::LiveOnly
        };

        if worker_state == Some(coordinator::WorkerState::Terminating) {
            if let Err(err) = self.complete_terminating_worker(worker, remaining) {
                self.record_fatal_error(err.into());
                let _ = reply.send(Err(self.clone_current_fatal()));
                return;
            }
        } else {
            let step = self.engines.coordinator.current_step();
            self.engines
                .coordinator
                .emit_event(&trace::TraceEvent::TeardownCompleted { step, worker });

            if no_remaining {
                self.engines.coordinator.release_holder_locks(worker);
                if self.take_should_finish_done(worker)
                    && let Err(err) = self.finish_worker_done(worker)
                {
                    self.record_fatal_error(err);
                    let _ = reply.send(Err(self.clone_current_fatal()));
                    return;
                }
            } else {
                self.engines.coordinator.enqueue_blocked_waiters(worker);
            }
        }

        let _ = reply.send(Ok(()));

        if self.health.is_healthy() {
            self.pump_decisions(out);
        }
    }

    fn complete_terminating_worker(
        &mut self,
        worker: ids::WorkerId,
        remaining: TerminationRemaining,
    ) -> Result<(), pgsim_core::error::CoreError> {
        match remaining {
            TerminationRemaining::None => {
                if self.take_should_finish_done(worker) {
                    self.engines.coordinator.mark_terminated(worker)?;
                } else {
                    self.engines.coordinator.mark_teardown_parked(worker)?;
                }
            }
            TerminationRemaining::HasTerminating => {
                let step = self.engines.coordinator.current_step();
                self.engines
                    .coordinator
                    .emit_event(&trace::TraceEvent::TeardownCompleted { step, worker });
            }
            TerminationRemaining::LiveOnly => {
                // Preserve `done_pending` so any reconnected live sibling/waiter can run and
                // finalize `worker` to `Done` once its remaining connections close.
                self.engines.coordinator.mark_teardown_parked(worker)?;

                if self.connections.has_waiters(worker) {
                    self.engines.coordinator.mark_runnable(worker)?;
                }
            }
        }

        Ok(())
    }

    pub(super) fn finish_observe_blocked(
        &mut self,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
        result: Result<Vec<cancel::BackendPid>, error::ProxyError>,
    ) -> Result<broker::ObserveBlockedOutcome, error::ProxyError> {
        if !matches!(
            self.engines.coordinator.worker_state(worker),
            Some(
                coordinator::WorkerState::InFlight
                    | coordinator::WorkerState::Blocked
                    | coordinator::WorkerState::Runnable
            )
        ) {
            return Ok(broker::ObserveBlockedOutcome::Unblocked);
        }

        let raw_blockers = result?;
        let raw_managed = self.partition_blockers(worker, pid, raw_blockers);

        self.apply_blocker_observation(worker, raw_managed)
    }

    pub(super) fn finish_drain_waiter(
        &mut self,
        worker: ids::WorkerId,
        result: Result<
            Vec<(
                ids::ConnectionId,
                cancel::BackendPid,
                Vec<cancel::BackendPid>,
            )>,
            error::ProxyError,
        >,
        out: &mut Vec<broker::effects::BrokerEffect>,
    ) {
        let raw_sets = match result {
            Ok(sets) => sets,
            Err(err) => {
                self.record_fatal_error(err);
                return;
            }
        };

        if !matches!(
            self.engines.coordinator.worker_state(worker),
            Some(coordinator::WorkerState::Blocked)
        ) {
            if self.health.is_healthy() {
                self.pump_decisions(out);
            }
            return;
        }

        let mut raw_managed = Vec::new();
        for (conn, pid, raw) in raw_sets {
            if !self.connections.is_live_conn_with_pid(conn, worker, pid) {
                tracing::debug!(
                    worker = %worker,
                    conn = %conn,
                    pid = %pid,
                    "ignoring drain poll result for detached, terminating, or replaced connection"
                );
                continue;
            }
            raw_managed.extend(self.partition_blockers(worker, pid, raw));
        }

        match self.apply_blocker_observation(worker, raw_managed) {
            Ok(broker::ObserveBlockedOutcome::Unblocked) => {
                if self.health.is_healthy() {
                    self.pump_decisions(out);
                }
            }
            Ok(broker::ObserveBlockedOutcome::Blocked) => {
                if self.health.is_healthy() {
                    self.pump_decisions_with_drain_delay(out, Some(worker));
                }
            }
            Ok(broker::ObserveBlockedOutcome::Deadlock(_)) => {}
            Err(err) => {
                self.record_fatal_error(err);
            }
        }
    }

    /// Applies a partitioned `pg_blocking_pids()` result consistently for both initial lock-wait
    /// probes and cascade-drain wakeups.
    fn apply_blocker_observation(
        &mut self,
        worker: ids::WorkerId,
        raw_managed: Vec<ids::WorkerId>,
    ) -> Result<broker::ObserveBlockedOutcome, error::ProxyError> {
        let is_blocked = matches!(
            self.engines.coordinator.worker_state(worker),
            Some(coordinator::WorkerState::Blocked)
        );
        let Ok(managed_blockers) = coordinator::NonEmptyWorkers::new(raw_managed) else {
            if is_blocked {
                self.engines.coordinator.record_wakeup_ready(worker)?;
                // Keep unblocked connection(s) Active so the worker is not parked while the
                // PostgreSQL step is still running.
                self.connections.mark_unblocked_for_worker(worker);
                self.park_if_idle(worker);
            }

            return Ok(broker::ObserveBlockedOutcome::Unblocked);
        };

        for &blocker in &managed_blockers {
            self.ledger.record_wait_edge(worker, blocker);
        }

        let observation = lock_graph::BlockerObservation {
            waiter: worker,
            blockers: managed_blockers,
        };

        if is_blocked {
            self.engines
                .coordinator
                .record_wakeup_reblocked(observation)?;
        } else {
            self.engines.coordinator.mark_blocked(observation)?;
        }

        if let Some(cycle) = self.engines.coordinator.observe_deadlock() {
            self.ledger.record_deadlock(&cycle);
            return Ok(broker::ObserveBlockedOutcome::Deadlock(cycle));
        }

        Ok(broker::ObserveBlockedOutcome::Blocked)
    }

    fn partition_blockers(
        &self,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
        raw_blockers: Vec<cancel::BackendPid>,
    ) -> Vec<ids::WorkerId> {
        let mut managed_blockers = Vec::new();
        let mut external_blockers = Vec::new();

        for blocker_pid in raw_blockers {
            if let Some(blocker_worker) = self.connections.worker_for_pid(blocker_pid) {
                if blocker_worker != worker
                    && !matches!(
                        self.engines.coordinator.worker_state(blocker_worker),
                        Some(coordinator::WorkerState::Done)
                    )
                {
                    managed_blockers.push(blocker_worker);
                }
            } else {
                external_blockers.push(blocker_pid);
            }
        }

        if !external_blockers.is_empty() {
            tracing::warn!(
                worker = %worker,
                pid = %pid,
                ?external_blockers,
                "backend blocked on unmanaged external PostgreSQL PIDs"
            );
        }

        managed_blockers
    }
}
