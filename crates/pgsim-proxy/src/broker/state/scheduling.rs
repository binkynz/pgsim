//! Step-pumping, arrival-wait grace timer (prefix arrival and step quiescence), worker parking,
//! decision dispatch, and status helpers for [`super::BrokerState`].

use std::collections::BTreeMap;

use pgsim_core::{coordinator, error as core_error, fault, ids, observer, policy};

use super as state;
use crate::{broker, config, error};

impl<P, O, F> state::BrokerState<P, O, F>
where
    P: policy::Policy + Send + 'static,
    O: observer::Observer + Send + 'static,
    F: fault::FaultInjector + Send + 'static,
{
    pub(super) fn pump_decisions(&mut self, out: &mut Vec<broker::effects::BrokerEffect>) {
        loop {
            if !self.health.is_healthy() {
                return;
            }

            if self.is_stopping() {
                self.on_shutdown_signal();
                return;
            }

            self.grant_done_waiters();

            if self.has_terminating_workers() || self.connections.has_active_teardowns() {
                self.set_arrival_wait(state::ArrivalWaitState::Idle);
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

            if !self.dispatch_decision(decision, out) {
                return;
            }
        }
    }

    pub(super) fn should_wait_for_arrival(&mut self) -> bool {
        let current_step = self.engines.coordinator.current_step();

        let reset_timed_out = match self.health.arrival_wait() {
            Some(state::ArrivalWaitState::TimedOut { step, kind }) => {
                *step != current_step
                    || matches!(kind, state::ArrivalWaitKind::Prefix { worker } if self.connections.has_waiters(*worker))
            }
            _ => false,
        };
        if reset_timed_out {
            self.set_arrival_wait(state::ArrivalWaitState::Idle);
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
                && matches!(
                    self.engines.coordinator.worker_state(expected),
                    None | Some(coordinator::WorkerState::Parked)
                );

            let already_timed_out = matches!(
                self.health.arrival_wait(),
                Some(state::ArrivalWaitState::TimedOut { step, kind })
                    if *step == current_step && *kind == target_kind
            );

            if !awaiting_arrival
                || self.config.proxy.prefix_arrival_timeout.is_zero()
                || already_timed_out
            {
                self.clear_arrival_deadline();
                return false;
            }

            if !matches!(
                self.health.arrival_wait(),
                Some(state::ArrivalWaitState::Waiting { kind, .. }) if *kind == target_kind
            ) {
                let deadline =
                    tokio::time::Instant::now() + self.config.proxy.prefix_arrival_timeout;
                self.set_arrival_wait(state::ArrivalWaitState::Waiting {
                    kind: target_kind,
                    deadline,
                });
            }

            return true;
        }

        if self.config.proxy.lock_observation != config::LockObservationMode::WaitAndRelationLocks
            || self.config.proxy.step_arrival_timeout.is_zero()
        {
            self.clear_arrival_deadline();
            return false;
        }

        let target_kind = state::ArrivalWaitKind::StepQuiescence;
        let already_timed_out = matches!(
            self.health.arrival_wait(),
            Some(state::ArrivalWaitState::TimedOut { step, kind })
                if *step == current_step && *kind == target_kind
        );
        if already_timed_out {
            return false;
        }

        if !self.has_unarrived_sibling() {
            self.clear_arrival_deadline();
            return false;
        }

        if !matches!(
            self.health.arrival_wait(),
            Some(state::ArrivalWaitState::Waiting { kind, .. }) if *kind == target_kind
        ) {
            let deadline = tokio::time::Instant::now() + self.config.proxy.step_arrival_timeout;
            self.set_arrival_wait(state::ArrivalWaitState::Waiting {
                kind: target_kind,
                deadline,
            });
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
        let idle: Vec<ids::WorkerId> = self
            .connections
            .registered_workers()
            .into_iter()
            .filter(|&worker| {
                matches!(
                    self.engines.coordinator.worker_state(worker),
                    Some(coordinator::WorkerState::Runnable)
                ) && !self.connections.has_waiters(worker)
                    && !self.connections.worker_has_active(worker)
            })
            .collect();

        for worker in idle {
            let _ = self.engines.coordinator.mark_parked(worker);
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
                self.connections.mark_drain_in_flight(worker);
                out.push(broker::effects::BrokerEffect::DrainWaiter { worker, targets });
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
            coordinator::Decision::Step { step, worker } => self.grant_step_to(step, worker),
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

    fn grant_step_to(&mut self, step: ids::StepIndex, worker: ids::WorkerId) -> bool {
        if let Some((conn, reply)) = self.connections.pop_waiter(worker) {
            if reply.send(Ok(())).is_ok() {
                self.connections.mark_active(conn, step);
                return false;
            }

            if !self.connections.has_waiters(worker) && !self.connections.worker_has_active(worker)
            {
                let _ = self.engines.coordinator.mark_parked(worker);
            } else {
                let _ = self.engines.coordinator.mark_runnable(worker);
            }

            return true;
        }

        if !self.connections.worker_has_active(worker) {
            let _ = self.engines.coordinator.mark_parked(worker);
            return true;
        }

        let _ = self.engines.coordinator.mark_runnable(worker);

        false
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
            if let Some((_conn, reply)) = self.connections.pop_waiter(worker) {
                let _ = reply.send(Ok(()));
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
