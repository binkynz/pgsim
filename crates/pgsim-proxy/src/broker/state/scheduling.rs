//! Step-pumping, arrival-wait grace timer (prefix arrival and step quiescence), worker parking,
//! decision dispatch, and status helpers for [`super::BrokerState`].

use std::{collections::BTreeMap, time::Duration};

use pgsim_core::{
    coordinator, effect, error as core_error, fault, ids, observer, policy,
    policy::dpor::dependence, trace,
};

use crate::{
    broker::{self, state},
    config, error,
};

impl<P, O, F> state::BrokerState<P, O, F>
where
    P: policy::Policy + Send + 'static,
    O: observer::Observer + Send + 'static,
    F: fault::FaultInjector + Send + 'static,
{
    pub(super) fn pump_decisions(&mut self, out: &mut Vec<broker::effects::BrokerEffect>) {
        self.pump_decisions_with_drain_delay(out, None);
    }

    pub(super) fn pump_decisions_with_drain_delay(
        &mut self,
        out: &mut Vec<broker::effects::BrokerEffect>,
        delayed_drain_worker: Option<ids::WorkerId>,
    ) {
        loop {
            if !self.health.is_healthy() {
                return;
            }

            if self.is_stopping() {
                self.on_shutdown_signal();
                return;
            }

            self.grant_done_waiters();

            if self.has_terminating_workers()
                || self.connections.has_active_teardowns()
                || self.clock_sync.is_in_flight()
            {
                self.reset_arrival_wait();
                return;
            }

            if self.has_in_flight_workers() || self.connections.has_active_units() {
                self.clear_arrival_deadline();
                return;
            }

            self.connections.prune_closed_waiters();
            self.park_idle_runnable_workers();
            self.unpark_waiting_workers();

            if self.should_wait_for_arrival() {
                return;
            }

            let decision = match self.engines.coordinator.next_decision() {
                Ok(d) => d,
                Err(err) => {
                    if matches!(
                        err,
                        core_error::CoreError::ScheduleDiverged { .. }
                            | core_error::CoreError::SleepSetPruned
                            | core_error::CoreError::MaxStepsExceeded { .. }
                    ) {
                        self.record_draining_fatal_error(error::ProxyError::Core(err));
                        return;
                    }

                    self.connections.fail_one_waiter(err);
                    return;
                }
            };

            if !self.dispatch_decision(decision, delayed_drain_worker, out) {
                return;
            }
        }
    }

    pub(super) fn should_wait_for_arrival(&mut self) -> bool {
        let current_step = self.engines.coordinator.current_step();

        if let Some(state) = self.health.arrival_wait_mut() {
            state.reset_if_stale(current_step, |worker| self.connections.has_waiters(worker));
        }

        if self.connections.waiting_workers().is_empty()
            || !self.engines.coordinator.drain_queue().is_empty()
            || self.engines.coordinator.lock_graph().find_cycle().is_some()
        {
            self.clear_arrival_deadline();
            return false;
        }

        if let policy::ExpectedStep::Strict { next } = self.engines.coordinator.expected_step() {
            let Some(expected) = next else {
                self.clear_arrival_deadline();
                return false;
            };

            let target_kind = state::ArrivalWaitKind::Prefix { worker: expected };
            let awaiting_arrival = !self.connections.has_waiters(expected)
                && !self.connections.is_done_pending(expected)
                && matches!(
                    self.engines.coordinator.worker_state(expected),
                    None | Some(coordinator::WorkerState::Parked)
                );

            let already_timed_out = self
                .health
                .arrival_wait()
                .is_some_and(|state| state.is_timed_out(current_step, target_kind));

            if !awaiting_arrival
                || self.config.proxy.timings.prefix_arrival_timeout.is_zero()
                || already_timed_out
            {
                self.clear_arrival_deadline();
                return false;
            }

            if let Some(state) = self.health.arrival_wait_mut() {
                state.arm_if_different(
                    target_kind,
                    self.config.proxy.timings.prefix_arrival_timeout,
                );
            }

            return true;
        }

        if self.config.proxy.lock_observation != config::LockObservationMode::WaitAndRelationLocks
            || self.config.proxy.timings.step_arrival_timeout.is_zero()
        {
            self.clear_arrival_deadline();
            return false;
        }

        let target_kind = state::ArrivalWaitKind::StepQuiescence;
        let already_timed_out = self
            .health
            .arrival_wait()
            .is_some_and(|state| state.is_timed_out(current_step, target_kind));
        if already_timed_out {
            return false;
        }

        if !self.has_unarrived_sibling() {
            self.clear_arrival_deadline();
            return false;
        }

        if let Some(state) = self.health.arrival_wait_mut() {
            state.arm_if_different(target_kind, self.config.proxy.timings.step_arrival_timeout);
        }

        true
    }

    fn has_unarrived_sibling(&self) -> bool {
        self.connections.registered_workers().into_iter().any(|w| {
            if self.connections.has_waiters(w)
                || self.connections.worker_has_active(w)
                || self.connections.is_done_pending(w)
                || self.connections.is_explicitly_parked(w)
            {
                return false;
            }

            !matches!(
                self.engines.coordinator.worker_state(w),
                Some(
                    coordinator::WorkerState::InFlight
                        | coordinator::WorkerState::Blocked
                        | coordinator::WorkerState::Done
                        | coordinator::WorkerState::Terminating
                )
            )
        })
    }

    fn park_idle_runnable_workers(&mut self) {
        for worker in self.connections.registered_workers() {
            self.park_if_idle(worker);
        }
    }

    fn unpark_waiting_workers(&mut self) {
        for worker in self.connections.waiting_workers() {
            if matches!(
                self.engines.coordinator.worker_state(worker),
                Some(coordinator::WorkerState::Parked)
            ) {
                let _ = self.engines.coordinator.mark_runnable(worker);
            }
        }
    }

    /// Returns `true` to continue pumping scheduler decisions, `false` to stop.
    fn dispatch_decision(
        &mut self,
        decision: coordinator::Decision,
        delayed_drain_worker: Option<ids::WorkerId>,
        out: &mut Vec<broker::effects::BrokerEffect>,
    ) -> bool {
        match decision {
            coordinator::Decision::AwaitTeardown(_)
            | coordinator::Decision::AwaitInFlight(_)
            | coordinator::Decision::AllDone => false,
            coordinator::Decision::DrainWaiter { worker } => {
                if self.connections.is_drain_in_flight(worker) {
                    return false;
                }

                let targets = self.connections.live_pids_for_worker(worker);
                let delay = if delayed_drain_worker == Some(worker) {
                    self.config.proxy.timings.lock_poll_interval
                } else {
                    Duration::ZERO
                };
                self.connections.mark_drain_in_flight(worker);
                out.push(broker::effects::BrokerEffect::DrainWaiter {
                    worker,
                    targets,
                    delay,
                });
                false
            }
            coordinator::Decision::Deadlock(cycle) => {
                self.ledger.record_deadlock(&cycle);
                false
            }
            coordinator::Decision::QuiescentDeadlock(workers) => {
                if !self.connections.waiting_workers().is_empty() {
                    tracing::warn!(?workers, "scheduler observed quiescent deadlock");
                }
                false
            }
            coordinator::Decision::Step { step, worker } => self.grant_step_to(step, worker, out),
            other => {
                tracing::warn!(decision = ?other, "unhandled scheduler decision");
                self.record_fatal_error(error::ProxyError::UnhandledSchedulerState {
                    context: "dispatch_decision",
                    state: format!("{other:?}"),
                });
                false
            }
        }
    }

    fn grant_step_to(
        &mut self,
        step: ids::StepIndex,
        worker: ids::WorkerId,
        out: &mut Vec<broker::effects::BrokerEffect>,
    ) -> bool {
        if let Some(waiter) = self.connections.pop_waiter(worker) {
            return match waiter {
                broker::connections::StepWaiter::Database { conn, reply } => {
                    if reply.send(Ok(())).is_ok() {
                        if let Err(err) = self.connections.mark_active(conn, step) {
                            self.record_fatal_error(err);
                            return false;
                        }
                        return false;
                    }

                    self.requeue_or_park_worker(worker);
                    true
                }
                broker::connections::StepWaiter::External { label, reply } => {
                    self.complete_external_step(step, worker, label, reply, out)
                }
            };
        }

        if !self.connections.worker_has_active(worker) {
            let _ = self.engines.coordinator.mark_parked(worker);
            return true;
        }

        let _ = self.engines.coordinator.mark_runnable(worker);

        false
    }

    fn complete_external_step(
        &mut self,
        step: ids::StepIndex,
        worker: ids::WorkerId,
        label: trace::EffectLabel,
        reply: broker::connections::ExternalStepReply,
        out: &mut Vec<broker::effects::BrokerEffect>,
    ) -> bool {
        if reply.is_closed() {
            self.requeue_or_park_worker(worker);
            return true;
        }

        let outcome = match self.engines.external_faults.evaluate(worker, &label) {
            Ok(outcome) => outcome,
            Err(err) => {
                let _ = reply.send(Err(err.into()));
                self.requeue_or_park_worker(worker);
                return true;
            }
        };
        let mut footprint = dependence::AccessFootprint::empty();
        footprint.add_external_effect(label.clone());
        self.ledger
            .record_external_step_access(step, worker, footprint.clone());
        self.engines
            .coordinator
            .record_step_access(step, worker, &footprint);

        let blocked_by = self.engines.coordinator.lock_graph().blockers_of(worker);
        let mut meta = trace::StepMetadata::new();
        meta.external = Some(trace::ExternalStepMeta::new(label, outcome.fault()));
        meta.blocked_by = blocked_by;

        if let Err(err) = self
            .engines
            .coordinator
            .complete_step_with_meta(worker, Some(meta))
        {
            let _ = reply.send(Err(err.into()));
            self.requeue_or_park_worker(worker);
            return true;
        }

        match self.advance_clock_after_step() {
            Ok(Some(now)) => {
                self.park_if_idle(worker);
                if let Some(effect) = self.clock_sync.enqueue(
                    now,
                    broker::effects::SyncClockReply::ExternalStepComplete { outcome, reply },
                ) {
                    out.push(effect);
                }
                false
            }
            Ok(None) => {
                let _ = reply.send(Ok(outcome));
                self.park_if_idle(worker);
                true
            }
            Err(err) => {
                let _ = reply.send(Err(err));
                self.park_if_idle(worker);
                true
            }
        }
    }

    fn requeue_or_park_worker(&mut self, worker: ids::WorkerId) {
        if !self.connections.has_waiters(worker) && !self.connections.worker_has_active(worker) {
            let _ = self.engines.coordinator.mark_parked(worker);
        } else {
            let _ = self.engines.coordinator.mark_runnable(worker);
        }
    }

    #[cfg(test)]
    pub(in crate::broker) fn test_grant_step(
        &mut self,
        step: ids::StepIndex,
        worker: ids::WorkerId,
    ) -> bool {
        let mut out = Vec::new();
        self.grant_step_to(step, worker, &mut out)
    }

    #[cfg(test)]
    pub(in crate::broker) fn test_next_decision(
        &mut self,
    ) -> Result<coordinator::Decision, core_error::CoreError> {
        self.park_idle_runnable_workers();
        self.unpark_waiting_workers();
        self.engines.coordinator.next_decision()
    }

    fn grant_done_waiters(&mut self) {
        if self.has_terminating_workers() || self.connections.has_active_teardowns() {
            return;
        }

        let done_waiters: Vec<ids::WorkerId> = self
            .connections
            .waiting_workers()
            .into_iter()
            .filter(|&w| {
                matches!(
                    self.engines.coordinator.worker_state(w),
                    Some(coordinator::WorkerState::Done)
                )
            })
            .collect();

        for worker in done_waiters {
            if let Some(waiter) = self.connections.pop_waiter(worker) {
                match waiter {
                    broker::connections::StepWaiter::Database { conn, reply } => {
                        tracing::debug!(
                            worker = %worker,
                            conn = %conn,
                            "granting unscheduled pass-through step on terminal Done worker"
                        );
                        let _ = reply.send(Ok(()));
                    }
                    broker::connections::StepWaiter::External { label, reply } => {
                        tracing::debug!(
                            worker = %worker,
                            label = %label,
                            "granting unscheduled pass-through external step on terminal Done worker"
                        );
                        let _ = reply.send(Ok(effect::ExternalStepOutcome::Proceed));
                    }
                }
            }
        }
    }

    pub(super) fn has_terminating_workers(&self) -> bool {
        self.connections.registered_workers().into_iter().any(|w| {
            matches!(
                self.engines.coordinator.worker_state(w),
                Some(coordinator::WorkerState::Terminating)
            )
        })
    }

    fn has_in_flight_workers(&self) -> bool {
        self.connections.registered_workers().into_iter().any(|w| {
            matches!(
                self.engines.coordinator.worker_state(w),
                Some(coordinator::WorkerState::InFlight)
            )
        })
    }

    pub(super) fn build_status(&self) -> broker::BrokerStatus {
        let mut workers = BTreeMap::new();

        for worker in self.connections.registered_workers() {
            if let Some(state) = self.engines.coordinator.worker_state(worker) {
                workers.insert(worker, state);
            }
        }

        broker::BrokerStatus {
            workers,
            queued_waiters: self.connections.queued_waiter_counts(),
            step: self.engines.coordinator.current_step(),
        }
    }
}
