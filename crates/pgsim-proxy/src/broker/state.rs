//! Pure synchronous [`BrokerState`] owning simulation engines, connection registry, ledger,
//! shutdown channel, and broker health (with arrival-wait timer embedded when healthy) without
//! performing any `.await`.

use std::{collections::VecDeque, fmt, sync::Arc};

use pgsim_core::{
    choice, clock, coordinator, effect, error as core_error, fault, ids, observer, policy, trace,
};
use pgwire_core::cancel;
use tokio::sync::watch;

use super::{connections, effects, handle, ledger};
use crate::{broker, config, error};

mod control;
mod scheduling;

/// Reason an arrival-wait grace timer is armed or has already expired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArrivalWaitKind {
    /// Waiting for an expected forced-prefix or strict scripted worker to arrive.
    Prefix { worker: ids::WorkerId },
    /// Waiting for other registered, non-parked workers to arrive before dispatching a non-strict
    /// step in `WaitAndRelationLocks` mode.
    StepQuiescence,
}

/// Per-step grace-timer state waiting for an expected prefix worker or sibling worker arrival.
#[derive(Debug, Default)]
enum ArrivalWaitState {
    /// No grace timer is armed.
    #[default]
    Idle,
    /// Waiting until `deadline` for `kind` to be satisfied.
    Waiting {
        kind: ArrivalWaitKind,
        deadline: tokio::time::Instant,
    },
    /// The grace timer already fired for `(step, kind)`.
    TimedOut {
        step: ids::StepIndex,
        kind: ArrivalWaitKind,
    },
}

impl ArrivalWaitState {
    const fn deadline(&self) -> Option<tokio::time::Instant> {
        match self {
            Self::Waiting { deadline, .. } => Some(*deadline),
            Self::Idle | Self::TimedOut { .. } => None,
        }
    }

    fn clear_deadline(&mut self) {
        if matches!(self, Self::Waiting { .. }) {
            *self = Self::Idle;
        }
    }

    fn reset(&mut self) {
        *self = Self::Idle;
    }

    fn reset_if_stale(
        &mut self,
        current_step: ids::StepIndex,
        has_waiters: impl FnOnce(ids::WorkerId) -> bool,
    ) {
        let is_stale = match *self {
            Self::TimedOut { step, kind } => {
                step != current_step
                    || matches!(kind, ArrivalWaitKind::Prefix { worker } if has_waiters(worker))
            }
            Self::Idle | Self::Waiting { .. } => false,
        };
        if is_stale {
            *self = Self::Idle;
        }
    }

    fn is_timed_out(&self, current_step: ids::StepIndex, target: ArrivalWaitKind) -> bool {
        matches!(
            self,
            Self::TimedOut { step, kind } if *step == current_step && *kind == target
        )
    }

    fn arm_if_different(&mut self, target: ArrivalWaitKind, timeout: std::time::Duration) {
        if !matches!(self, Self::Waiting { kind, .. } if *kind == target) {
            *self = Self::Waiting {
                kind: target,
                deadline: tokio::time::Instant::now() + timeout,
            };
        }
    }

    fn take_waiting_kind(&mut self) -> Option<ArrivalWaitKind> {
        match std::mem::replace(self, Self::Idle) {
            Self::Waiting { kind, .. } => Some(kind),
            Self::Idle | Self::TimedOut { .. } => None,
        }
    }

    fn record_timeout(
        &mut self,
        current_step: ids::StepIndex,
        timed_out_kind: Option<ArrivalWaitKind>,
        fallback_prefix: Option<ids::WorkerId>,
    ) {
        if let Some(kind) = timed_out_kind {
            *self = Self::TimedOut {
                step: current_step,
                kind,
            };
        } else if let Some(worker) = fallback_prefix {
            *self = Self::TimedOut {
                step: current_step,
                kind: ArrivalWaitKind::Prefix { worker },
            };
        }
    }
}

/// Overall health and draining mode of the simulation broker.
///
/// The arrival-wait grace timer exists only in [`BrokerHealth::Healthy`], making unhealthy
/// armed timers unrepresentable.
#[derive(Debug)]
enum BrokerHealth {
    /// Normal scheduling and fault evaluation paired with the arrival-wait grace timer.
    Healthy { arrival_wait: ArrivalWaitState },
    /// Scheduler or oracle error (`SleepSetPruned`, `ScheduleDiverged`, `ChoiceDiverged`,
    /// `MaxStepsExceeded`): reject new work while continuing detach and teardown until shutdown.
    Draining(Arc<error::ProxyError>),
    /// Unrecoverable teardown or drain error: terminate the broker loop immediately.
    ImmediateStop(Arc<error::ProxyError>),
}

impl BrokerHealth {
    const fn healthy() -> Self {
        Self::Healthy {
            arrival_wait: ArrivalWaitState::Idle,
        }
    }

    const fn is_healthy(&self) -> bool {
        matches!(self, Self::Healthy { .. })
    }

    const fn arrival_wait(&self) -> Option<&ArrivalWaitState> {
        match self {
            Self::Healthy { arrival_wait } => Some(arrival_wait),
            Self::Draining(_) | Self::ImmediateStop(_) => None,
        }
    }

    fn arrival_wait_mut(&mut self) -> Option<&mut ArrivalWaitState> {
        match self {
            Self::Healthy { arrival_wait } => Some(arrival_wait),
            Self::Draining(_) | Self::ImmediateStop(_) => None,
        }
    }

    fn fatal_error(&self) -> Option<&Arc<error::ProxyError>> {
        match self {
            Self::Healthy { .. } => None,
            Self::Draining(err) | Self::ImmediateStop(err) => Some(err),
        }
    }

    const fn should_stop_immediately(&self) -> bool {
        matches!(self, Self::ImmediateStop(_))
    }

    fn into_fatal(self) -> Option<Arc<error::ProxyError>> {
        match self {
            Self::Healthy { .. } => None,
            Self::Draining(err) | Self::ImmediateStop(err) => Some(err),
        }
    }
}

/// Grouped deterministic scheduling, fault injection, external-effect fault, choice, and
/// virtual-clock engines owned by [`BrokerState`].
struct SimEngines<P, O, F> {
    coordinator: coordinator::Coordinator<P, observer::Tee<observer::TraceRecorder, O>>,
    fault_injector: F,
    external_faults: effect::ExternalFaultPlan,
    choice_oracle: Box<dyn choice::ChoiceOracle + Send>,
    clock: clock::SimClock,
}

/// Pending FIFO virtual-clock sync queued behind an active `SyncVirtualClock` effect.
struct PendingClockSync {
    now: clock::SimTimestamp,
    reply: effects::SyncClockReply,
}

/// Outcome returned by [`ClockSyncState::finish`] for [`BrokerState`] to act on.
enum ClockSyncCompletion {
    /// No more sync effects remain queued; the state machine is now [`ClockSyncState::Idle`].
    Drained,
    /// Follow-up `SyncVirtualClock` effect to dispatch while remaining [`ClockSyncState::InFlight`].
    NextEffect(effects::BrokerEffect),
    /// The active sync failed; the state machine has transitioned to [`ClockSyncState::Idle`] and
    /// detached pending waiters so [`BrokerState`] can fail them with its retained fatal error.
    Failed {
        err: Arc<error::ProxyError>,
        pending: VecDeque<PendingClockSync>,
    },
}

/// FIFO serialization state for out-of-band `SyncVirtualClock` control effects.
///
/// The pending queue exists only in [`ClockSyncState::InFlight`], making an idle state with
/// queued sync requests unrepresentable.
#[derive(Default)]
enum ClockSyncState {
    /// No `SyncVirtualClock` effect is currently executing.
    #[default]
    Idle,
    /// A `SyncVirtualClock` effect is in flight, with FIFO-ordered follow-ups waiting behind it.
    InFlight { queue: VecDeque<PendingClockSync> },
}

impl ClockSyncState {
    const fn is_in_flight(&self) -> bool {
        matches!(self, Self::InFlight { .. })
    }

    fn enqueue(
        &mut self,
        now: clock::SimTimestamp,
        reply: effects::SyncClockReply,
    ) -> Option<effects::BrokerEffect> {
        match self {
            Self::InFlight { queue } => {
                queue.push_back(PendingClockSync { now, reply });
                None
            }
            Self::Idle => {
                *self = Self::InFlight {
                    queue: VecDeque::new(),
                };
                Some(effects::BrokerEffect::SyncVirtualClock { now, reply })
            }
        }
    }

    fn finish(
        &mut self,
        result: Result<(), error::ProxyError>,
        reply: effects::SyncClockReply,
    ) -> ClockSyncCompletion {
        let failed_err = result.err().map(Arc::new);
        let reply_res = failed_err
            .as_ref()
            .map_or(Ok(()), |err| Err(error::ProxyError::clone_fatal(err)));

        match reply {
            effects::SyncClockReply::Caller { now, reply } => {
                let _ = reply.send(reply_res.map(|()| now));
            }
            effects::SyncClockReply::StepComplete { reply } => {
                let _ = reply.send(reply_res);
            }
            effects::SyncClockReply::ExternalStepComplete { outcome, reply } => {
                let _ = reply.send(reply_res.map(|()| outcome));
            }
        }

        if let Some(err) = failed_err {
            let pending = match std::mem::replace(self, Self::Idle) {
                Self::InFlight { queue } => queue,
                Self::Idle => VecDeque::new(),
            };

            return ClockSyncCompletion::Failed { err, pending };
        }

        match self {
            Self::InFlight { queue } => {
                if let Some(next) = queue.pop_front() {
                    ClockSyncCompletion::NextEffect(effects::BrokerEffect::SyncVirtualClock {
                        now: next.now,
                        reply: next.reply,
                    })
                } else {
                    *self = Self::Idle;
                    ClockSyncCompletion::Drained
                }
            }
            Self::Idle => ClockSyncCompletion::Drained,
        }
    }

    fn fail_pending(
        pending: VecDeque<PendingClockSync>,
        mut make_err: impl FnMut() -> error::ProxyError,
    ) {
        for item in pending {
            let err = make_err();

            match item.reply {
                effects::SyncClockReply::Caller { reply, .. } => {
                    let _ = reply.send(Err(err));
                }
                effects::SyncClockReply::StepComplete { reply } => {
                    let _ = reply.send(Err(err));
                }
                effects::SyncClockReply::ExternalStepComplete { reply, .. } => {
                    let _ = reply.send(Err(err));
                }
            }
        }
    }
}

/// Runtime attribution state embedding the [`ids::WorkerId`] cursor directly inside the
/// `AutoAssign` variant so mode/cursor mismatches are unrepresentable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttributionState {
    Static,
    DynamicSession,
    AutoAssign {
        config: config::AutoAssignConfig,
        next: Option<ids::WorkerId>,
    },
}

impl AttributionState {
    const fn from_mode(mode: config::AttributionMode) -> Self {
        match mode {
            config::AttributionMode::Explicit => Self::Static,
            config::AttributionMode::DynamicSession => Self::DynamicSession,
            config::AttributionMode::AutoAssign(config) => Self::AutoAssign {
                config,
                next: Some(config.first_worker),
            },
        }
    }
}

/// Pure synchronous state machine for [`broker::SimBroker`].
///
/// Every transition returns a `Vec<effects::BrokerEffect>` for [`effects::ControlExecutor`] to
/// execute off the state lock; no method performs `.await`.
pub(super) struct BrokerState<P, O, F> {
    config: broker::BrokerConfig,
    engines: SimEngines<P, O, F>,
    connections: connections::ConnectionRegistry,
    attribution: AttributionState,
    clock_sync: ClockSyncState,
    ledger: ledger::RunLedger,
    shutdown_tx: watch::Sender<broker::ShutdownSignal>,
    health: BrokerHealth,
}

impl<P, O, F> fmt::Debug for BrokerState<P, O, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BrokerState")
            .field("step", &self.engines.coordinator.current_step())
            .field("registered_workers", &self.connections.registered_workers())
            .field(
                "drain_in_flight",
                &self.connections.drain_in_flight_workers(),
            )
            .field("health", &self.health)
            .finish()
    }
}

impl<P, O, F> BrokerState<P, O, F>
where
    P: policy::Policy + Send + 'static,
    O: observer::Observer + Send + 'static,
    F: fault::FaultInjector + Send + 'static,
{
    pub(super) fn new(
        config: broker::BrokerConfig,
        coordinator: coordinator::Coordinator<P, O>,
        fault_injector: F,
        shutdown_tx: watch::Sender<broker::ShutdownSignal>,
    ) -> Self {
        let seed = config.seed;
        let clock = clock::SimClock::new(config.proxy.clock);
        let external_faults = config.external_faults.clone();
        let attribution = AttributionState::from_mode(config.proxy.attribution);
        let unified_coordinator =
            coordinator.map_observer(|obs| observer::Tee::new(observer::TraceRecorder::new(), obs));

        Self {
            config,
            engines: SimEngines {
                coordinator: unified_coordinator,
                fault_injector,
                external_faults,
                choice_oracle: Box::new(choice::SeededChoices::new(seed)),
                clock,
            },
            connections: connections::ConnectionRegistry::new(),
            attribution,
            clock_sync: ClockSyncState::default(),
            ledger: ledger::RunLedger::new(),
            shutdown_tx,
            health: BrokerHealth::healthy(),
        }
    }

    pub(super) fn set_choice_oracle(&mut self, oracle: Box<dyn choice::ChoiceOracle + Send>) {
        self.engines.choice_oracle = oracle;
    }

    pub(super) const fn teardown_timeout(&self) -> std::time::Duration {
        self.config.proxy.timings.teardown_timeout
    }

    pub(super) const fn arrival_deadline(&self) -> Option<tokio::time::Instant> {
        match self.health.arrival_wait() {
            Some(state) => state.deadline(),
            None => None,
        }
    }

    pub(super) fn is_stopping(&self) -> bool {
        *self.shutdown_tx.borrow() == broker::ShutdownSignal::Stopping
    }

    fn clear_arrival_deadline(&mut self) {
        if let Some(state) = self.health.arrival_wait_mut() {
            state.clear_deadline();
        }
    }

    fn reset_arrival_wait(&mut self) {
        if let Some(state) = self.health.arrival_wait_mut() {
            state.reset();
        }
    }

    pub(super) fn on_shutdown_signal(&mut self) {
        self.clear_arrival_deadline();

        if self.health.is_healthy() {
            self.connections.drain_all_waiters();
        }
    }

    pub(super) fn on_arrival_timeout(&mut self) -> Vec<effects::BrokerEffect> {
        let timed_out_kind = self
            .health
            .arrival_wait_mut()
            .and_then(ArrivalWaitState::take_waiting_kind);

        if !self.health.is_healthy()
            || self.is_stopping()
            || self.has_terminating_workers()
            || self.connections.has_active_teardowns()
        {
            return Vec::new();
        }

        let current_step = self.engines.coordinator.current_step();
        let fallback_prefix = match self.engines.coordinator.expected_step() {
            policy::ExpectedStep::Strict { next } => next,
            _ => None,
        };
        let target_worker = match timed_out_kind {
            Some(ArrivalWaitKind::Prefix { worker }) => Some(worker),
            Some(ArrivalWaitKind::StepQuiescence) => None,
            None => fallback_prefix,
        };
        let worker_state = target_worker.and_then(|w| self.engines.coordinator.worker_state(w));

        tracing::warn!(
            current_step = %current_step,
            timed_out_kind = ?timed_out_kind,
            worker_state = ?worker_state,
            "arrival wait timer expired"
        );

        if let Some(state) = self.health.arrival_wait_mut() {
            state.record_timeout(current_step, timed_out_kind, fallback_prefix);
        }

        let mut out = Vec::new();
        self.pump_decisions(&mut out);
        self.debug_check();

        out
    }

    fn finish_dispatch_epilogue(&mut self, out: &mut Vec<effects::BrokerEffect>) {
        if self.health.should_stop_immediately()
            && !out.iter().any(|e| matches!(e, effects::BrokerEffect::Stop))
        {
            out.push(effects::BrokerEffect::Stop);
        }

        self.debug_check();
    }

    fn dispatch_step_completion(
        &mut self,
        now: Option<clock::SimTimestamp>,
        reply: tokio::sync::oneshot::Sender<Result<(), error::ProxyError>>,
        out: &mut Vec<effects::BrokerEffect>,
    ) {
        match now {
            Some(ts) => {
                if let Some(effect) = self
                    .clock_sync
                    .enqueue(ts, effects::SyncClockReply::StepComplete { reply })
                {
                    out.push(effect);
                }
            }
            None => {
                let _ = reply.send(Ok(()));
                if self.health.is_healthy() {
                    self.pump_decisions(out);
                }
            }
        }
    }

    fn reconcile_worker_after_conn_removed(
        &mut self,
        worker: ids::WorkerId,
        conn: ids::ConnectionId,
        was_active: bool,
        has_remaining: bool,
    ) -> Result<(), error::ProxyError> {
        let is_terminating = matches!(
            self.engines.coordinator.worker_state(worker),
            Some(coordinator::WorkerState::Terminating)
        );

        if !has_remaining {
            if self.take_should_finish_done(worker) {
                return self.finish_worker_done(worker);
            }

            if is_terminating {
                self.engines.coordinator.mark_teardown_parked(worker)?;
                return Ok(());
            }
        } else if is_terminating && !self.connections.has_terminating_connections(worker) {
            tracing::warn!(
                worker = %worker,
                conn = %conn,
                "terminating connection detached while live siblings remained; exiting Terminating"
            );
            self.engines.coordinator.mark_teardown_parked(worker)?;

            if self.connections.has_waiters(worker) {
                self.engines.coordinator.mark_runnable(worker)?;
            }

            return Ok(());
        }

        if was_active || !has_remaining {
            self.release_removed_step_state(worker)?;
            self.park_if_idle(worker);
        }

        Ok(())
    }

    pub(super) fn handle_cmd(&mut self, cmd: handle::BrokerCmd) -> Vec<effects::BrokerEffect> {
        let mut out = Vec::new();

        if let Some(fatal) = self.health.fatal_error().cloned() {
            self.handle_draining_cmd(cmd, &fatal, &mut out);
            self.debug_check();
            return out;
        }

        match cmd {
            handle::BrokerCmd::Lifecycle(sub) => self.handle_lifecycle_cmd(sub, &mut out),
            handle::BrokerCmd::Step(sub) => self.handle_step_cmd(sub, &mut out),
            handle::BrokerCmd::Fault(sub) => self.handle_fault_cmd(sub),
            handle::BrokerCmd::Control(sub) => self.handle_control_cmd(sub, &mut out),
            handle::BrokerCmd::Choice(sub) => self.handle_choice_cmd(sub),
            handle::BrokerCmd::Clock(sub) => self.handle_clock_cmd(sub, &mut out),
        }

        self.finish_dispatch_epilogue(&mut out);

        out
    }

    pub(super) fn handle_control_event(
        &mut self,
        event: effects::ControlEvent,
    ) -> Vec<effects::BrokerEffect> {
        let mut out = Vec::new();

        match event {
            effects::ControlEvent::BlockingPidsPolled {
                conn,
                worker,
                pid,
                dispatch_step,
                result,
                reply,
            } => {
                if !self.is_blocking_poll_valid(conn, worker, pid, dispatch_step) {
                    let _ = reply.send(Ok(broker::ObserveBlockedOutcome::Unblocked));
                    return out;
                }
                let res = self.finish_observe_blocked(worker, pid, result);
                let found_deadlock = matches!(res, Ok(broker::ObserveBlockedOutcome::Deadlock(_)));
                if matches!(
                    res,
                    Ok(broker::ObserveBlockedOutcome::Blocked
                        | broker::ObserveBlockedOutcome::Deadlock(_))
                ) {
                    self.connections.mark_blocked_for_worker(worker);
                }
                let _ = reply.send(res);
                if !found_deadlock && self.health.is_healthy() {
                    self.pump_decisions(&mut out);
                }
            }
            effects::ControlEvent::DrainWaiterPolled { worker, result } => {
                self.connections.clear_drain_in_flight(worker);
                self.finish_drain_waiter(worker, result, &mut out);
            }
            effects::ControlEvent::StepLocksCaptured {
                conn,
                worker,
                step,
                completion,
                snapshot,
                reply,
            } => match self.finish_step_locks(conn, worker, step, completion, snapshot) {
                Ok(now) => self.dispatch_step_completion(now, reply, &mut out),
                Err(err) => {
                    let _ = reply.send(Err(err));
                    if self.health.is_healthy() {
                        self.pump_decisions(&mut out);
                    }
                }
            },
            effects::ControlEvent::TerminateFinished {
                conn,
                worker,
                result,
                reply,
            } => {
                self.finish_terminate(conn, worker, result, reply, &mut out);
            }
            effects::ControlEvent::VirtualClockSynced { result, reply } => {
                match self.clock_sync.finish(result, reply) {
                    ClockSyncCompletion::NextEffect(effect) => out.push(effect),
                    ClockSyncCompletion::Failed { err, pending } => {
                        self.record_fatal_arc(err);
                        ClockSyncState::fail_pending(pending, || self.clone_current_fatal());
                    }
                    ClockSyncCompletion::Drained => {
                        if self.health.is_healthy() {
                            self.pump_decisions(&mut out);
                        }
                    }
                }
            }
            effects::ControlEvent::TaskPanicked(join_err) => {
                self.record_fatal_error(error::ProxyError::TaskJoin(join_err));
            }
        }

        self.finish_dispatch_epilogue(&mut out);

        out
    }

    pub(super) fn into_run_output(mut self) -> broker::BrokerRunOutput<P> {
        self.reset_arrival_wait();
        let _ = self.shutdown_tx.send(broker::ShutdownSignal::Stopping);

        if let Some(fatal) = self.health.into_fatal() {
            self.connections
                .fail_all_waiters_with(|| error::ProxyError::clone_fatal(&fatal));
            let (policy, _tee) = self.engines.coordinator.into_parts();

            return broker::BrokerRunOutput {
                outcome: Err(error::ProxyError::unwrap_or_clone_fatal(fatal)),
                policy,
            };
        }

        self.connections.drain_all_waiters();

        let final_step = self.engines.coordinator.current_step();
        let clock_config = self.engines.clock.config();
        let workers = self.connections.registered_workers();
        let (policy, tee) = self.engines.coordinator.into_parts();
        let (recorder, _ext_observer) = tee.into_parts();
        let outcome = self
            .ledger
            .into_outcome(
                recorder,
                self.config.seed,
                self.config.mode,
                workers,
                final_step,
            )
            .map(|mut out| {
                if let Some(cfg) = clock_config {
                    out.trace = out.trace.with_clock(cfg);
                }

                out
            });

        broker::BrokerRunOutput { outcome, policy }
    }

    fn handle_draining_cmd(
        &mut self,
        cmd: handle::BrokerCmd,
        fatal: &Arc<error::ProxyError>,
        out: &mut Vec<effects::BrokerEffect>,
    ) {
        match cmd {
            handle::BrokerCmd::Lifecycle(handle::LifecycleCmd::Shutdown { reply }) => {
                let _ = self.shutdown_tx.send(broker::ShutdownSignal::Stopping);
                let _ = reply.send(());
                out.push(effects::BrokerEffect::Stop);
            }
            handle::BrokerCmd::Lifecycle(handle::LifecycleCmd::Status { reply }) => {
                let _ = reply.send(self.build_status());
            }
            handle::BrokerCmd::Lifecycle(handle::LifecycleCmd::Checkpoint { reply, .. }) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
            handle::BrokerCmd::Control(handle::ControlCmd::DetachConnection { conn, reply }) => {
                let _ = reply.send(self.do_detach_connection(conn));
            }
            handle::BrokerCmd::Control(handle::ControlCmd::TeardownAndTerminate {
                conn,
                worker,
                pid,
                reply,
            }) => {
                self.start_terminate(conn, worker, pid, reply, out);
            }
            handle::BrokerCmd::Fault(handle::FaultCmd::RecordWireSignals { reply, .. }) => {
                let _ = reply.send(());
            }
            handle::BrokerCmd::Lifecycle(
                handle::LifecycleCmd::Register { reply, .. }
                | handle::LifecycleCmd::Parked { reply, .. }
                | handle::LifecycleCmd::Unparked { reply, .. }
                | handle::LifecycleCmd::Done { reply, .. },
            ) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
            handle::BrokerCmd::Step(
                handle::StepCmd::RequestStep { reply, .. }
                | handle::StepCmd::CompleteStep { reply, .. },
            ) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
            handle::BrokerCmd::Step(handle::StepCmd::External { reply, .. }) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
            handle::BrokerCmd::Fault(handle::FaultCmd::EvaluateSite { reply, .. }) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
            handle::BrokerCmd::Choice(handle::ChoiceCmd::Choose { reply, .. }) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
            handle::BrokerCmd::Clock(
                handle::ClockCmd::Now { reply } | handle::ClockCmd::Advance { reply, .. },
            ) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
            handle::BrokerCmd::Control(
                handle::ControlCmd::AttachConnection { reply, .. }
                | handle::ControlCmd::AttachUnbound { reply, .. },
            ) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
            handle::BrokerCmd::Control(handle::ControlCmd::AttachAutoAssigned {
                reply, ..
            }) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
            handle::BrokerCmd::Control(handle::ControlCmd::RebindConnection { reply, .. }) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
            handle::BrokerCmd::Control(handle::ControlCmd::ObserveBlocked { reply, .. }) => {
                let _ = reply.send(Err(error::ProxyError::clone_fatal(fatal)));
            }
        }
    }

    fn handle_lifecycle_cmd(
        &mut self,
        cmd: handle::LifecycleCmd,
        out: &mut Vec<effects::BrokerEffect>,
    ) {
        match cmd {
            handle::LifecycleCmd::Register { worker, reply } => {
                let _ = reply.send(self.ensure_worker_registered(worker));
            }
            handle::LifecycleCmd::Checkpoint {
                worker,
                label,
                reply,
            } => {
                let _ = reply.send(
                    self.engines
                        .coordinator
                        .record_checkpoint(worker, label)
                        .map_err(Into::into),
                );
            }
            handle::LifecycleCmd::Parked { worker, reply } => {
                let _ = reply.send(self.do_mark_parked(worker));
                self.pump_decisions(out);
            }
            handle::LifecycleCmd::Unparked { worker, reply } => {
                let _ = reply.send(self.do_mark_unparked(worker));
                self.pump_decisions(out);
            }
            handle::LifecycleCmd::Done { worker, reply } => {
                let _ = reply.send(self.do_mark_done(worker));
                self.pump_decisions(out);
            }
            handle::LifecycleCmd::Status { reply } => {
                let _ = reply.send(self.build_status());
            }
            handle::LifecycleCmd::Shutdown { reply } => {
                self.reset_arrival_wait();
                let _ = self.shutdown_tx.send(broker::ShutdownSignal::Stopping);
                let _ = reply.send(());
                out.push(effects::BrokerEffect::Stop);
            }
        }
    }

    fn handle_step_cmd(&mut self, cmd: handle::StepCmd, out: &mut Vec<effects::BrokerEffect>) {
        match cmd {
            handle::StepCmd::RequestStep {
                conn,
                worker,
                pid,
                reply,
            } => {
                self.handle_request_step(conn, worker, pid, reply, out);
            }
            handle::StepCmd::CompleteStep {
                conn,
                worker,
                completion,
                reply,
            } => {
                self.handle_complete_step(conn, worker, completion, reply, out);
            }
            handle::StepCmd::External {
                worker,
                label,
                reply,
            } => {
                self.handle_external_step(worker, label, reply, out);
            }
        }
    }

    fn handle_fault_cmd(&mut self, cmd: handle::FaultCmd) {
        match cmd {
            handle::FaultCmd::EvaluateSite {
                worker,
                kind,
                sql_fingerprint,
                isolation,
                tx_control,
                reply,
            } => {
                let _ = reply.send(self.do_evaluate_site(
                    worker,
                    kind,
                    sql_fingerprint,
                    isolation,
                    tx_control,
                ));
            }
            handle::FaultCmd::RecordWireSignals { signals, reply } => {
                self.ledger.record_wire_signals(&signals);
                let _ = reply.send(());
            }
        }
    }

    fn handle_choice_cmd(&mut self, cmd: handle::ChoiceCmd) {
        match cmd {
            handle::ChoiceCmd::Choose {
                worker,
                domain,
                reply,
            } => {
                let _ = reply.send(self.do_choose(worker, domain));
            }
        }
    }

    fn handle_clock_cmd(&mut self, cmd: handle::ClockCmd, out: &mut Vec<effects::BrokerEffect>) {
        match cmd {
            handle::ClockCmd::Now { reply } => {
                let res = self
                    .engines
                    .clock
                    .now()
                    .ok_or_else(|| core_error::CoreError::ClockNotVirtual.into());
                let _ = reply.send(res);
            }
            handle::ClockCmd::Advance {
                worker,
                delta,
                reply,
            } => {
                if let Some(worker_id) = worker
                    && let Err(err) = self.ensure_worker_registered(worker_id)
                {
                    let _ = reply.send(Err(err));
                    return;
                }

                let now = match self.engines.clock.advance(delta) {
                    Ok(now) => now,
                    Err(err) => {
                        let _ = reply.send(Err(err.into()));
                        return;
                    }
                };
                let step = self.engines.coordinator.current_step();

                self.engines
                    .coordinator
                    .emit_event(&trace::TraceEvent::ClockAdvanced {
                        step,
                        worker,
                        delta_us: delta,
                        now_us: now,
                    });
                if let Some(effect) = self
                    .clock_sync
                    .enqueue(now, effects::SyncClockReply::Caller { now, reply })
                {
                    out.push(effect);
                }
            }
        }
    }

    fn handle_control_cmd(
        &mut self,
        cmd: handle::ControlCmd,
        out: &mut Vec<effects::BrokerEffect>,
    ) {
        match cmd {
            handle::ControlCmd::AttachConnection { worker, pid, reply } => {
                let _ = reply.send(self.do_attach_connection(worker, pid));
            }
            handle::ControlCmd::AttachUnbound { pid, reply } => {
                let _ = reply.send(self.connections.attach_unbound(pid));
            }
            handle::ControlCmd::AttachAutoAssigned { pid, reply } => {
                let _ = reply.send(self.do_attach_auto_assigned(pid));
            }
            handle::ControlCmd::RebindConnection {
                conn,
                target,
                reply,
            } => {
                let res = self.do_rebind_connection(conn, target);
                let _ = reply.send(res);
                self.pump_decisions(out);
            }
            handle::ControlCmd::DetachConnection { conn, reply } => {
                let _ = reply.send(self.do_detach_connection(conn));
                self.pump_decisions(out);
            }
            handle::ControlCmd::ObserveBlocked {
                conn,
                worker,
                pid,
                reply,
            } => {
                let dispatch_step = self
                    .connections
                    .dispatch_step(conn)
                    .filter(|&step| self.is_blocking_poll_valid(conn, worker, pid, step));
                let Some(dispatch_step) = dispatch_step else {
                    let _ = reply.send(Ok(broker::ObserveBlockedOutcome::Unblocked));
                    return;
                };

                out.push(effects::BrokerEffect::PollBlockingPids {
                    conn,
                    worker,
                    pid,
                    dispatch_step,
                    reply,
                });
            }
            handle::ControlCmd::TeardownAndTerminate {
                conn,
                worker,
                pid,
                reply,
            } => {
                self.start_terminate(conn, worker, pid, reply, out);
            }
        }
    }

    fn do_attach_connection(
        &mut self,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
    ) -> Result<ids::ConnectionId, error::ProxyError> {
        self.ensure_worker_registered(worker)?;

        match self.engines.coordinator.worker_state(worker) {
            Some(coordinator::WorkerState::Done) => {
                tracing::warn!(
                    worker = %worker,
                    ?pid,
                    "worker reconnected after entering terminal Done state"
                );
            }
            Some(coordinator::WorkerState::Terminating) => {
                tracing::debug!(
                    worker = %worker,
                    ?pid,
                    "worker reconnected while backend teardown is in progress"
                );
            }
            _ => {}
        }

        self.connections.attach(worker, pid)
    }

    fn do_attach_auto_assigned(
        &mut self,
        pid: Option<cancel::BackendPid>,
    ) -> Result<(ids::ConnectionId, ids::WorkerId), error::ProxyError> {
        let (auto_cfg, mut next_opt) = match self.attribution {
            AttributionState::AutoAssign { config, next } => (config, next),
            AttributionState::Static | AttributionState::DynamicSession => {
                return Err(error::ProxyError::UnhandledSchedulerState {
                    context: "attach_auto_assigned",
                    state: format!("{:?}", self.attribution),
                });
            }
        };

        let mut candidate = next_opt.ok_or(error::ProxyError::WorkerIdExhausted {
            first_worker: auto_cfg.first_worker,
        })?;

        loop {
            let taken = self.engines.coordinator.worker_state(candidate).is_some()
                || self.connections.has_worker(candidate);

            if !taken {
                next_opt = candidate.0.checked_add(1).map(ids::WorkerId);
                self.attribution = AttributionState::AutoAssign {
                    config: auto_cfg,
                    next: next_opt,
                };
                self.ensure_worker_registered(candidate)?;
                let conn = self.connections.attach(candidate, pid)?;
                self.connections.set_worker_lifecycle(
                    candidate,
                    connections::WorkerLifecycle::AutoAssigned(auto_cfg.on_disconnect),
                );

                return Ok((conn, candidate));
            }

            candidate = candidate
                .0
                .checked_add(1)
                .map(ids::WorkerId)
                .ok_or_else(|| {
                    self.attribution = AttributionState::AutoAssign {
                        config: auto_cfg,
                        next: None,
                    };
                    error::ProxyError::WorkerIdExhausted {
                        first_worker: auto_cfg.first_worker,
                    }
                })?;
        }
    }

    fn do_rebind_connection(
        &mut self,
        conn: ids::ConnectionId,
        target: broker::ConnectionBinding,
    ) -> Result<(), error::ProxyError> {
        if let broker::ConnectionBinding::Bound(new_worker) = target {
            self.connections.check_rebindable(conn)?;
            self.ensure_worker_registered(new_worker)?;
        }

        let outcome = self.connections.rebind(conn, target)?;
        if let connections::RebindOutcome::Rebound {
            from: broker::ConnectionBinding::Bound(old_worker),
            ..
        } = outcome
        {
            if !self.connections.has_connections(old_worker)
                && self.take_should_finish_done(old_worker)
            {
                return self.finish_worker_done(old_worker);
            }

            self.park_if_idle(old_worker);
        }

        Ok(())
    }

    fn handle_request_step(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
        reply: connections::StepGrantReply,
        out: &mut Vec<effects::BrokerEffect>,
    ) {
        if self.is_stopping() {
            let _ = reply.send(Err(error::ProxyError::BrokerClosed));
            return;
        }

        if let Err(err) = self.ensure_worker_registered(worker) {
            let _ = reply.send(Err(err));
            return;
        }

        if let Err(reply) = self.connections.enqueue_waiter(conn, worker, pid, reply) {
            let _ = reply.send(Err(error::ProxyError::SessionClosed {
                detail: "step requested on detached or terminating connection",
            }));
            return;
        }

        self.connections.set_explicitly_parked(worker, false);

        if matches!(
            self.engines.coordinator.worker_state(worker),
            Some(coordinator::WorkerState::Parked)
        ) {
            let _ = self.engines.coordinator.mark_runnable(worker);
        }

        self.pump_decisions(out);
    }

    fn handle_external_step(
        &mut self,
        worker: ids::WorkerId,
        label: trace::EffectLabel,
        reply: connections::ExternalStepReply,
        out: &mut Vec<effects::BrokerEffect>,
    ) {
        if self.is_stopping() {
            let _ = reply.send(Err(error::ProxyError::BrokerClosed));
            return;
        }

        if let Err(err) = self.ensure_worker_registered(worker) {
            let _ = reply.send(Err(err));
            return;
        }

        self.connections
            .enqueue_external_waiter(worker, label, reply);
        self.connections.set_explicitly_parked(worker, false);

        if matches!(
            self.engines.coordinator.worker_state(worker),
            Some(coordinator::WorkerState::Parked)
        ) {
            let _ = self.engines.coordinator.mark_runnable(worker);
        }

        self.pump_decisions(out);
    }

    fn ensure_worker_registered(&mut self, worker: ids::WorkerId) -> Result<(), error::ProxyError> {
        if self.engines.coordinator.worker_state(worker).is_some() {
            return Ok(());
        }

        self.engines.coordinator.register_worker(worker)?;
        // Park until the worker actively submits a step so idle Rust futures never stall siblings.
        self.engines.coordinator.mark_parked(worker)?;
        self.connections.ensure_worker(worker);

        Ok(())
    }

    fn do_mark_parked(&mut self, worker: ids::WorkerId) -> Result<(), error::ProxyError> {
        self.ensure_worker_registered(worker)?;

        if self.connections.is_done_pending(worker) {
            return Ok(());
        }

        let worker_state = self.engines.coordinator.worker_state(worker);

        if matches!(worker_state, Some(coordinator::WorkerState::Done)) {
            return Ok(());
        }

        if matches!(worker_state, Some(coordinator::WorkerState::Terminating)) {
            if !self.connections.has_waiters(worker) {
                self.connections.set_explicitly_parked(worker, true);
            }
            return Ok(());
        }

        if self.connections.has_waiters(worker) {
            return Ok(());
        }

        self.connections.set_explicitly_parked(worker, true);

        if matches!(worker_state, Some(coordinator::WorkerState::Runnable))
            && !self.connections.worker_has_active(worker)
        {
            self.engines.coordinator.mark_parked(worker)?;
        }

        Ok(())
    }

    fn do_mark_unparked(&mut self, worker: ids::WorkerId) -> Result<(), error::ProxyError> {
        self.ensure_worker_registered(worker)?;
        self.connections.set_explicitly_parked(worker, false);

        if self.connections.has_waiters(worker)
            && matches!(
                self.engines.coordinator.worker_state(worker),
                Some(coordinator::WorkerState::Parked)
            )
        {
            self.engines.coordinator.mark_runnable(worker)?;
        }

        Ok(())
    }

    fn do_detach_connection(&mut self, conn: ids::ConnectionId) -> Result<(), error::ProxyError> {
        let (worker, was_active, has_remaining) = match self.connections.detach(conn) {
            connections::DetachOutcome::Missing | connections::DetachOutcome::Unbound => {
                return Ok(());
            }
            connections::DetachOutcome::Bound {
                worker,
                was_active,
                has_remaining,
            } => (worker, was_active, has_remaining),
        };

        self.reconcile_worker_after_conn_removed(worker, conn, was_active, has_remaining)
    }

    fn do_mark_done(&mut self, worker: ids::WorkerId) -> Result<(), error::ProxyError> {
        self.ensure_worker_registered(worker)?;
        self.connections.set_explicitly_parked(worker, false);

        if self.connections.has_connections(worker) {
            // Defer releasing LockGraph edges until all live PostgreSQL connections detach.
            self.connections.mark_done_pending(worker);
            return Ok(());
        }

        let _ = self.connections.take_done_pending(worker);
        self.finish_worker_done(worker)
    }

    pub(super) fn finish_worker_done(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<(), error::ProxyError> {
        self.connections.set_explicitly_parked(worker, false);
        self.connections.clear_active_for_worker(worker);

        match self.engines.coordinator.worker_state(worker) {
            Some(coordinator::WorkerState::Done) => return Ok(()),
            Some(coordinator::WorkerState::Terminating) => {
                if self.connections.has_terminating_connections(worker) {
                    self.connections.mark_done_pending(worker);
                    return Ok(());
                }

                self.engines.coordinator.mark_terminated(worker)?;
                return Ok(());
            }
            Some(coordinator::WorkerState::Parked | coordinator::WorkerState::Blocked) => {
                self.engines.coordinator.mark_runnable(worker)?;
            }
            Some(coordinator::WorkerState::Runnable | coordinator::WorkerState::InFlight)
            | None => {}
            Some(other) => {
                tracing::warn!(worker = %worker, state = ?other, "unhandled worker state in finish_worker_done");
                return Err(error::ProxyError::UnhandledSchedulerState {
                    context: "finish_worker_done",
                    state: format!("{other:?}"),
                });
            }
        }

        self.engines.coordinator.mark_done(worker)?;

        Ok(())
    }

    fn do_evaluate_site(
        &mut self,
        worker: ids::WorkerId,
        kind: fault::SiteKind,
        sql_fingerprint: Option<trace::SqlFingerprint>,
        isolation: Option<fault::IsolationLevel>,
        tx_control: fault::TxControlSite,
    ) -> Result<fault::FaultAction, error::ProxyError> {
        self.ensure_worker_registered(worker)?;

        let site = self.ledger.record_site_with_context(
            worker,
            kind,
            sql_fingerprint,
            isolation,
            tx_control,
        )?;
        let effective_isolation = isolation.unwrap_or(self.config.proxy.isolation_level);
        let action = self
            .engines
            .fault_injector
            .evaluate(&site, effective_isolation);

        if let Some(fault_kind) = action.fault_kind() {
            let step = self.engines.coordinator.current_step();
            self.ledger.record_fault(&site, fault_kind);
            self.engines
                .coordinator
                .emit_event(&trace::TraceEvent::FaultInjected {
                    step,
                    worker: site.worker,
                    site_index: site.index,
                    kind: fault_kind,
                });
        }

        Ok(action)
    }

    fn do_choose(
        &mut self,
        worker: ids::WorkerId,
        domain: choice::ChoiceDomain,
    ) -> Result<choice::ChoiceValue, error::ProxyError> {
        self.ensure_worker_registered(worker)?;

        if let Some(
            state @ (coordinator::WorkerState::Done | coordinator::WorkerState::Terminating),
        ) = self.engines.coordinator.worker_state(worker)
        {
            return Err(core_error::CoreError::InvalidWorkerState {
                worker,
                state,
                action: coordinator::WorkerAction::Choose,
            }
            .into());
        }

        let _ = self.ledger.peek_next_choice_index()?;
        let value = match self.engines.choice_oracle.choose(worker, domain) {
            Ok(value) => value,
            Err(err) => {
                if matches!(err, core_error::CoreError::ChoiceDiverged { .. }) {
                    self.record_draining_fatal_error(error::ProxyError::Core(err.clone()));
                }

                return Err(err.into());
            }
        };
        let decision = self.ledger.record_choice(worker, domain, value)?;
        let step = self.engines.coordinator.current_step();

        self.engines
            .coordinator
            .emit_event(&trace::TraceEvent::ChoiceMade { step, decision });

        Ok(decision.value())
    }

    pub(super) fn record_draining_fatal_error(&mut self, err: error::ProxyError) {
        self.record_draining_fatal_arc(Arc::new(err));
    }

    pub(super) fn record_draining_fatal_arc(&mut self, shared: Arc<error::ProxyError>) {
        self.connections
            .fail_all_waiters_with(|| error::ProxyError::clone_fatal(&shared));
        let _ = self.shutdown_tx.send(broker::ShutdownSignal::Stopping);

        if self.health.is_healthy() {
            self.health = BrokerHealth::Draining(shared);
        }
    }

    pub(super) fn record_fatal_error(&mut self, err: error::ProxyError) {
        self.record_fatal_arc(Arc::new(err));
    }

    pub(super) fn record_fatal_arc(&mut self, shared: Arc<error::ProxyError>) {
        self.connections
            .fail_all_waiters_with(|| error::ProxyError::clone_fatal(&shared));
        let _ = self.shutdown_tx.send(broker::ShutdownSignal::Stopping);

        let retained = match &self.health {
            BrokerHealth::Healthy { .. } => shared,
            BrokerHealth::Draining(existing) | BrokerHealth::ImmediateStop(existing) => {
                Arc::clone(existing)
            }
        };
        self.health = BrokerHealth::ImmediateStop(retained);
    }

    pub(super) fn clone_current_fatal(&self) -> error::ProxyError {
        self.health.fatal_error().map_or(
            error::ProxyError::BrokerClosed,
            error::ProxyError::clone_fatal,
        )
    }

    #[cfg(any(debug_assertions, test))]
    pub(super) fn assert_invariants(&self) {
        self.connections.assert_invariants();

        for worker in self.connections.registered_workers() {
            assert!(
                self.engines.coordinator.worker_state(worker).is_some(),
                "registered worker {worker} missing from coordinator"
            );
        }
    }

    #[cfg(debug_assertions)]
    fn debug_check(&self) {
        self.assert_invariants();
    }

    #[cfg(not(debug_assertions))]
    const fn debug_check(&self) {}

    #[cfg(test)]
    pub(super) fn worker_state(&self, worker: ids::WorkerId) -> Option<coordinator::WorkerState> {
        self.engines.coordinator.worker_state(worker)
    }

    #[cfg(test)]
    pub(super) fn test_attach(
        &mut self,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
    ) -> ids::ConnectionId {
        self.do_attach_connection(worker, pid).unwrap()
    }

    #[cfg(test)]
    pub(super) fn test_enqueue_waiter(
        &mut self,
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
        reply: connections::StepGrantReply,
    ) {
        self.connections
            .enqueue_waiter(conn, worker, pid, reply)
            .unwrap();
    }

    #[cfg(test)]
    pub(super) fn test_pump(&mut self) -> Vec<effects::BrokerEffect> {
        let mut out = Vec::new();
        self.pump_decisions(&mut out);
        out
    }

    #[cfg(test)]
    pub(super) fn test_repump_with_drain_delay(
        &mut self,
        worker: ids::WorkerId,
    ) -> Vec<effects::BrokerEffect> {
        self.connections.clear_drain_in_flight(worker);
        let mut out = Vec::new();
        self.pump_decisions_with_drain_delay(&mut out, Some(worker));
        out
    }

    #[cfg(test)]
    pub(super) fn test_policy(&self) -> &P {
        self.engines.coordinator.policy()
    }

    #[cfg(test)]
    pub(super) fn test_choose(
        &mut self,
        worker: ids::WorkerId,
        domain: choice::ChoiceDomain,
    ) -> Result<choice::ChoiceValue, error::ProxyError> {
        self.do_choose(worker, domain)
    }

    #[cfg(test)]
    pub(super) fn test_mark_done(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<(), error::ProxyError> {
        self.do_mark_done(worker)
    }

    #[cfg(test)]
    pub(super) fn test_ensure_registered(&mut self, worker: ids::WorkerId) {
        self.ensure_worker_registered(worker).unwrap();
    }

    #[cfg(test)]
    pub(super) fn test_attach_unbound(
        &mut self,
        pid: Option<cancel::BackendPid>,
    ) -> ids::ConnectionId {
        self.connections.attach_unbound(pid).unwrap()
    }

    /// Clears `done_pending` and returns `true` when `worker` should transition to `Done`
    /// because an explicit `done()` was recorded or auto-assign `MarkDone` applies with no queued
    /// waiters.
    pub(super) fn take_should_finish_done(&mut self, worker: ids::WorkerId) -> bool {
        let done_pending = self.connections.take_done_pending(worker);
        let auto_done =
            self.connections.is_auto_mark_done(worker) && !self.connections.has_waiters(worker);

        done_pending || auto_done
    }

    /// Parks `worker` when it is currently `Runnable` with neither queued waiters nor active
    /// in-flight connections.
    pub(super) fn park_if_idle(&mut self, worker: ids::WorkerId) {
        if !self.connections.has_waiters(worker)
            && !self.connections.worker_has_active(worker)
            && matches!(
                self.engines.coordinator.worker_state(worker),
                Some(coordinator::WorkerState::Runnable)
            )
        {
            let _ = self.engines.coordinator.mark_parked(worker);
        }
    }

    #[cfg(test)]
    pub(super) fn test_attach_auto_assigned(
        &mut self,
        pid: Option<cancel::BackendPid>,
    ) -> Result<(ids::ConnectionId, ids::WorkerId), error::ProxyError> {
        self.do_attach_auto_assigned(pid)
    }

    #[cfg(test)]
    pub(super) fn test_rebind(
        &mut self,
        conn: ids::ConnectionId,
        target: broker::ConnectionBinding,
    ) -> Result<(), error::ProxyError> {
        self.do_rebind_connection(conn, target)
    }

    #[cfg(test)]
    pub(super) fn test_detach(&mut self, conn: ids::ConnectionId) -> Result<(), error::ProxyError> {
        self.do_detach_connection(conn)
    }

    #[cfg(test)]
    pub(super) fn test_worker_for_pid(&self, pid: cancel::BackendPid) -> Option<ids::WorkerId> {
        self.connections.worker_for_pid(pid)
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;

    use super::*;

    fn ts(us: i64) -> clock::SimTimestamp {
        clock::SimTimestamp::from_epoch_micros(us).unwrap()
    }

    #[test]
    fn clock_sync_state_serializes_fifo_and_returns_to_idle() {
        let mut state = ClockSyncState::default();
        assert!(!state.is_in_flight());

        let (tx1, rx1) = oneshot::channel();
        let (tx2, rx2) = oneshot::channel();
        let (tx3, rx3) = oneshot::channel();

        let first = state
            .enqueue(
                ts(10),
                effects::SyncClockReply::Caller {
                    now: ts(10),
                    reply: tx1,
                },
            )
            .expect("first enqueue emits immediately");
        assert!(state.is_in_flight());
        assert!(
            state
                .enqueue(ts(20), effects::SyncClockReply::StepComplete { reply: tx2 })
                .is_none()
        );
        assert!(
            state
                .enqueue(
                    ts(30),
                    effects::SyncClockReply::Caller {
                        now: ts(30),
                        reply: tx3,
                    },
                )
                .is_none()
        );

        let effects::BrokerEffect::SyncVirtualClock { now: n1, reply: r1 } = first else {
            panic!("expected SyncVirtualClock");
        };
        assert_eq!(n1, ts(10));

        let ClockSyncCompletion::NextEffect(second) = state.finish(Ok(()), r1) else {
            panic!("expected queued second effect");
        };
        assert!(state.is_in_flight());
        assert_eq!(rx1.blocking_recv().unwrap().unwrap(), ts(10));

        let effects::BrokerEffect::SyncVirtualClock { now: n2, reply: r2 } = second else {
            panic!("expected SyncVirtualClock");
        };
        assert_eq!(n2, ts(20));

        let ClockSyncCompletion::NextEffect(third) = state.finish(Ok(()), r2) else {
            panic!("expected queued third effect");
        };
        assert!(state.is_in_flight());
        rx2.blocking_recv().unwrap().unwrap();

        let effects::BrokerEffect::SyncVirtualClock { now: n3, reply: r3 } = third else {
            panic!("expected SyncVirtualClock");
        };
        assert_eq!(n3, ts(30));

        assert!(matches!(
            state.finish(Ok(()), r3),
            ClockSyncCompletion::Drained
        ));
        assert!(!state.is_in_flight());
        assert_eq!(rx3.blocking_recv().unwrap().unwrap(), ts(30));
    }

    #[test]
    fn clock_sync_state_failure_resets_to_idle_and_fails_pending() {
        let mut state = ClockSyncState::default();
        let (tx1, rx1) = oneshot::channel();
        let (tx2, rx2) = oneshot::channel();
        let (tx3, rx3) = oneshot::channel();

        let first = state
            .enqueue(
                ts(100),
                effects::SyncClockReply::Caller {
                    now: ts(100),
                    reply: tx1,
                },
            )
            .expect("first enqueue emits immediately");
        assert!(
            state
                .enqueue(
                    ts(200),
                    effects::SyncClockReply::StepComplete { reply: tx2 }
                )
                .is_none()
        );
        assert!(
            state
                .enqueue(
                    ts(300),
                    effects::SyncClockReply::Caller {
                        now: ts(300),
                        reply: tx3,
                    },
                )
                .is_none()
        );

        let effects::BrokerEffect::SyncVirtualClock { reply: r1, .. } = first else {
            panic!("expected SyncVirtualClock");
        };

        let ClockSyncCompletion::Failed { err, pending } =
            state.finish(Err(error::ProxyError::BrokerClosed), r1)
        else {
            panic!("expected Failed outcome");
        };
        assert!(!state.is_in_flight());
        assert_eq!(pending.len(), 2);
        assert!(matches!(
            rx1.blocking_recv().unwrap(),
            Err(error::ProxyError::BrokerClosed)
        ));

        ClockSyncState::fail_pending(pending, || error::ProxyError::clone_fatal(&err));
        assert!(matches!(
            rx2.blocking_recv().unwrap(),
            Err(error::ProxyError::BrokerClosed)
        ));
        assert!(matches!(
            rx3.blocking_recv().unwrap(),
            Err(error::ProxyError::BrokerClosed)
        ));
    }
}
