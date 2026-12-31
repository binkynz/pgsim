//! Sans-IO coordinator kernel enforcing teardown barriers, wakeup drains, and cycle detection.

use std::collections::BTreeMap;

use crate::{error, ids, lock_graph, observer, policy, trace};

mod waits;
mod workers;

pub use workers::{NonEmptyWorkers, WorkerAction, WorkerState};

/// Next action emitted by [`Coordinator::next_decision`] under strict safety priority.
///
/// Priority order:
/// 1. [`Self::AwaitTeardown`]
/// 2. [`Self::DrainWaiter`]
/// 3. [`Self::Deadlock`]
/// 4. [`Self::Step`]
/// 5. [`Self::AwaitInFlight`]
/// 6. [`Self::AllDone`]
/// 7. [`Self::QuiescentDeadlock`]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Decision {
    /// Dispatch `worker` for completed-step sequence index `step` (transitions `worker` to
    /// `InFlight`).
    ///
    /// `step` advances only when [`Coordinator::complete_step`] runs, so concurrently `InFlight`
    /// dispatches share the same [`ids::StepIndex`] until completions are recorded.
    Step {
        /// Zero-based completed-step sequence index active at dispatch.
        step: ids::StepIndex,
        /// Selected runnable worker.
        worker: ids::WorkerId,
    },
    /// Poll an unblocked waiter before scheduling further runnable workers.
    DrainWaiter {
        /// Waiter whose recorded blockers have cleared.
        worker: ids::WorkerId,
    },
    /// Pause scheduling until backend teardown is confirmed for all terminating workers.
    AwaitTeardown(NonEmptyWorkers),
    /// Wait for already-dispatched workers to complete or report blocking.
    AwaitInFlight(NonEmptyWorkers),
    /// A directed wait-for cycle was detected among blocked workers.
    Deadlock(lock_graph::WaitCycle),
    /// No worker is terminating, draining, runnable, in-flight, or in a cycle, yet not all are done.
    QuiescentDeadlock(NonEmptyWorkers),
    /// Every registered worker has reached [`WorkerState::Done`].
    AllDone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TeardownTarget {
    Done,
    Parked,
}

/// Completed-step sequence counter and most recently completed worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StepProgress {
    step: ids::StepIndex,
    last_worker: Option<ids::WorkerId>,
}

impl StepProgress {
    const fn new() -> Self {
        Self {
            step: ids::StepIndex::ZERO,
            last_worker: None,
        }
    }

    fn advance(&mut self, worker: ids::WorkerId) -> Result<ids::StepIndex, error::CoreError> {
        let completed = self.step;
        self.step = completed.next()?;
        self.last_worker = Some(worker);

        Ok(completed)
    }
}

/// Deterministic scheduler state machine combining a [`policy::Policy`] and [`observer::Observer`].
#[derive(Debug, Clone)]
pub struct Coordinator<P, O = observer::Noop> {
    workers: BTreeMap<ids::WorkerId, WorkerState>,
    waits: waits::WaitTracker,
    progress: StepProgress,
    policy: P,
    observer: O,
}

impl<P> Coordinator<P, observer::Noop> {
    /// Creates a coordinator with the given scheduling policy and a no-op observer.
    #[must_use]
    pub fn new(policy: P) -> Self {
        Self::with_observer(policy, observer::Noop)
    }
}

impl<P, O> Coordinator<P, O>
where
    P: policy::Policy,
    O: observer::Observer,
{
    /// Registers a new worker in [`WorkerState::Runnable`] and notifies the policy.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::DuplicateWorker`] if `worker` is already registered.
    pub fn register_worker(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        if self.workers.contains_key(&worker) {
            return Err(error::CoreError::DuplicateWorker(worker));
        }

        self.set_worker_state(worker, WorkerState::Runnable);
        self.policy.on_worker_registered(worker);
        self.assert_invariants();

        Ok(())
    }

    /// Marks an `InFlight` or `Runnable` worker's step complete and advances the step counter.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`], [`error::CoreError::InvalidWorkerState`], or
    /// [`error::CoreError::StepOverflow`].
    pub fn complete_step(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        self.complete_step_with_meta(worker, None)
    }

    /// Marks an `InFlight` or `Runnable` worker's step complete with optional redacted
    /// [`trace::StepMetadata`] and advances the step counter.
    ///
    /// Empty metadata records are normalized to `None` so trace files omit empty objects.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`], [`error::CoreError::InvalidWorkerState`], or
    /// [`error::CoreError::StepOverflow`].
    pub fn complete_step_with_meta(
        &mut self,
        worker: ids::WorkerId,
        meta: Option<trace::StepMetadata>,
    ) -> Result<(), error::CoreError> {
        self.transition_guard(worker, WorkerAction::CompleteStep, |state| {
            matches!(state, WorkerState::InFlight | WorkerState::Runnable)
        })?;

        let completed_step = self.progress.advance(worker)?;
        self.set_worker_state(worker, WorkerState::Runnable);
        self.policy.on_step_completed(completed_step, worker);

        let normalized_meta = meta.and_then(trace::StepMetadata::non_empty);
        self.observer.on_event(&trace::TraceEvent::Step {
            step: completed_step,
            worker,
            meta: normalized_meta,
        });
        self.assert_invariants();

        Ok(())
    }

    /// Emits a non-secret developer checkpoint event for an active (non-`Done`) worker.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] if `worker` is unregistered or
    /// [`error::CoreError::InvalidWorkerState`] if `worker` is already [`WorkerState::Done`].
    pub fn record_checkpoint(
        &mut self,
        worker: ids::WorkerId,
        label: trace::CheckpointLabel,
    ) -> Result<(), error::CoreError> {
        self.transition_guard(worker, WorkerAction::RecordCheckpoint, |state| {
            !matches!(state, WorkerState::Done)
        })?;

        self.observer.on_event(&trace::TraceEvent::Checkpoint {
            step: self.progress.step,
            worker,
            label,
        });

        Ok(())
    }

    /// Records a lock-wait observation and marks `observation.waiter` as [`WorkerState::Blocked`].
    ///
    /// Removes `waiter` from the pending drain queue if it was previously queued for wakeup
    /// polling.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] if the waiter or any blocker is unregistered,
    /// or [`error::CoreError::InvalidWorkerState`] if the waiter cannot enter `Blocked` or any
    /// blocker is already [`WorkerState::Done`].
    pub fn mark_blocked(
        &mut self,
        observation: lock_graph::BlockerObservation,
    ) -> Result<(), error::CoreError> {
        let waiter = observation.waiter;
        self.transition_guard(waiter, WorkerAction::MarkBlocked, |state| {
            matches!(
                state,
                WorkerState::Runnable | WorkerState::InFlight | WorkerState::Blocked
            )
        })?;

        self.validate_blocker_observation(&observation, WorkerAction::MarkBlocked)?;

        self.waits.record_wait(observation);
        self.set_worker_state(waiter, WorkerState::Blocked);
        self.assert_invariants();

        Ok(())
    }

    /// Transitions a `Runnable` or `InFlight` worker to [`WorkerState::Parked`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_parked(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        self.transition_guard(worker, WorkerAction::MarkParked, |state| {
            matches!(state, WorkerState::Runnable | WorkerState::InFlight)
        })?;

        self.set_worker_state(worker, WorkerState::Parked);
        self.assert_invariants();

        Ok(())
    }

    /// Transitions a non-terminal, non-terminating worker back to [`WorkerState::Runnable`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_runnable(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        self.transition_guard(worker, WorkerAction::MarkRunnable, |state| {
            !matches!(state, WorkerState::Terminating | WorkerState::Done)
        })?;

        self.waits.clear_waiter(worker);
        self.set_worker_state(worker, WorkerState::Runnable);
        self.assert_invariants();

        Ok(())
    }

    /// Enters the teardown barrier for `worker`, pausing further step dispatches until confirmed.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_terminating(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        self.transition_guard(worker, WorkerAction::MarkTerminating, |state| {
            !matches!(state, WorkerState::Done)
        })?;

        self.waits.clear_waiter(worker);
        self.set_worker_state(worker, WorkerState::Terminating);
        self.assert_invariants();

        Ok(())
    }

    /// Confirms backend teardown for a terminating worker, releases its locks, and enqueues waiters.
    ///
    /// Transitions `worker` to terminal [`WorkerState::Done`]. For transient connection teardown
    /// where the worker may reconnect on the same [`ids::WorkerId`], use
    /// [`Self::mark_teardown_parked`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_terminated(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        self.complete_teardown(worker, TeardownTarget::Done)
    }

    /// Confirms backend teardown for a terminating worker, releases its held locks to blocked
    /// waiters, and returns the worker to [`WorkerState::Parked`] so it can reconnect and continue
    /// on the same [`ids::WorkerId`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_teardown_parked(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        self.complete_teardown(worker, TeardownTarget::Parked)
    }

    /// Marks a `Runnable` or `InFlight` worker cleanly done, releasing its held locks to waiters.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_done(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        self.transition_guard(worker, WorkerAction::MarkDone, |state| {
            matches!(state, WorkerState::Runnable | WorkerState::InFlight)
        })?;

        self.finish_worker_and_release(worker);
        self.assert_invariants();

        Ok(())
    }

    /// Records that a polled blocked waiter became ready and transitions it to `Runnable`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn record_wakeup_ready(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        self.transition_guard(worker, WorkerAction::RecordWakeupReady, |state| {
            matches!(state, WorkerState::Blocked)
        })?;

        self.waits.record_wakeup_ready(worker);
        self.set_worker_state(worker, WorkerState::Runnable);
        self.observer.on_event(&trace::TraceEvent::WakeupObserved {
            step: self.progress.step,
            worker,
        });
        self.assert_invariants();

        Ok(())
    }

    /// Records that a polled blocked waiter re-blocked on a new set of blockers.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] if the waiter or any blocker is unregistered,
    /// or [`error::CoreError::InvalidWorkerState`] if the waiter is not `Blocked` or any blocker
    /// is already [`WorkerState::Done`].
    pub fn record_wakeup_reblocked(
        &mut self,
        observation: lock_graph::BlockerObservation,
    ) -> Result<(), error::CoreError> {
        let waiter = observation.waiter;
        self.transition_guard(waiter, WorkerAction::RecordWakeupReblocked, |state| {
            matches!(state, WorkerState::Blocked)
        })?;

        self.validate_blocker_observation(&observation, WorkerAction::RecordWakeupReblocked)?;

        self.waits.record_wait(observation);
        self.assert_invariants();

        Ok(())
    }

    /// Checks for a wait-for cycle, emitting [`trace::TraceEvent::DeadlockObserved`] only when
    /// the cycle differs from the last reported cycle.
    ///
    /// Clears the deduplication latch whenever no cycle is present in the lock graph so a cycle
    /// that resolves and later re-forms is emitted again.
    pub fn observe_deadlock(&mut self) -> Option<lock_graph::WaitCycle> {
        let (cycle, is_new) = self.waits.observe_cycle();
        if is_new && let Some(ref c) = cycle {
            self.observer
                .on_event(&trace::TraceEvent::DeadlockObserved {
                    step: self.progress.step,
                    cycle: c.clone(),
                });
        }

        cycle
    }

    /// Emits a structured simulation event directly to the coordinator's observer.
    pub fn emit_event(&mut self, event: &trace::TraceEvent) {
        self.observer.on_event(event);
    }

    /// Forwards the observed relation-lock access footprint for `step` and `worker` to the
    /// scheduling policy.
    pub fn record_step_access(
        &mut self,
        step: ids::StepIndex,
        worker: ids::WorkerId,
        access: &policy::dpor::dependence::AccessFootprint,
    ) {
        self.policy.on_step_access(step, worker, access);
    }

    /// Returns the scheduling policy's expectation for the next dispatched step.
    #[must_use]
    pub fn expected_step(&self) -> policy::ExpectedStep {
        self.policy.expected_step()
    }

    /// Computes the next safety-prioritized scheduler decision.
    ///
    /// [`Decision::Step::step`] reflects the completed-step sequence counter (see
    /// [`Self::current_step`]) and may repeat across concurrently `InFlight` dispatches until
    /// [`Self::complete_step`] advances it.
    ///
    /// # Errors
    ///
    /// Propagates policy selection errors (such as [`error::CoreError::ScheduleDiverged`]), or
    /// returns [`error::CoreError::InvalidPolicyChoice`] if the policy returns a worker outside
    /// the runnable set.
    pub fn next_decision(&mut self) -> Result<Decision, error::CoreError> {
        if let Some(terminating) = self.workers_in_state(WorkerState::Terminating) {
            return Ok(Decision::AwaitTeardown(terminating));
        }

        if let Some(worker) = self.waits.next_to_poll() {
            return Ok(Decision::DrainWaiter { worker });
        }

        if let Some(cycle) = self.observe_deadlock() {
            return Ok(Decision::Deadlock(cycle));
        }

        if let Some(runnable) = self.workers_in_state(WorkerState::Runnable) {
            let worker =
                self.policy
                    .pick(self.progress.step, &runnable, self.progress.last_worker)?;

            if !runnable.contains(worker) {
                return Err(error::CoreError::InvalidPolicyChoice { worker });
            }

            self.set_worker_state(worker, WorkerState::InFlight);
            self.assert_invariants();

            return Ok(Decision::Step {
                step: self.progress.step,
                worker,
            });
        }

        if let Some(in_flight) = self.workers_in_state(WorkerState::InFlight) {
            return Ok(Decision::AwaitInFlight(in_flight));
        }

        let stuck = self
            .workers
            .iter()
            .filter_map(|(&id, &state)| (!matches!(state, WorkerState::Done)).then_some(id));

        if let Ok(non_empty) = NonEmptyWorkers::new(stuck) {
            return Ok(Decision::QuiescentDeadlock(non_empty));
        }

        Ok(Decision::AllDone)
    }

    fn complete_teardown(
        &mut self,
        worker: ids::WorkerId,
        target: TeardownTarget,
    ) -> Result<(), error::CoreError> {
        let action = match target {
            TeardownTarget::Done => WorkerAction::MarkTerminated,
            TeardownTarget::Parked => WorkerAction::MarkTeardownParked,
        };
        self.transition_guard(worker, action, |state| {
            matches!(state, WorkerState::Terminating)
        })?;

        match target {
            TeardownTarget::Done => self.finish_worker_and_release(worker),
            TeardownTarget::Parked => {
                self.set_worker_state(worker, WorkerState::Parked);
                self.release_holder_locks(worker);
            }
        }

        self.observer
            .on_event(&trace::TraceEvent::TeardownCompleted {
                step: self.progress.step,
                worker,
            });
        self.assert_invariants();

        Ok(())
    }

    fn finish_worker_and_release(&mut self, worker: ids::WorkerId) {
        self.set_worker_state(worker, WorkerState::Done);
        self.release_holder_locks(worker);
    }

    /// Releases lock-graph wait edges held by `worker` and enqueues newly unblocked `Blocked`
    /// waiters onto the cascade-drain poll queue.
    pub fn release_holder_locks(&mut self, worker: ids::WorkerId) {
        let unblocked = self.waits.release_holder(worker);

        for waiter in unblocked {
            if matches!(self.workers.get(&waiter), Some(WorkerState::Blocked)) {
                self.waits.enqueue_waiter(waiter);
            }
        }

        self.assert_invariants();
    }

    /// Enqueues any `Blocked` waiters currently waiting on `holder` onto the cascade-drain poll
    /// queue without removing lock-graph edges (used when a sibling backend terminates while live
    /// siblings remain on `holder`).
    pub fn enqueue_blocked_waiters(&mut self, holder: ids::WorkerId) {
        let waiters = self.waits.locks().waiters_of(holder);

        for waiter in waiters {
            if matches!(self.workers.get(&waiter), Some(WorkerState::Blocked)) {
                self.waits.enqueue_waiter(waiter);
            }
        }

        self.assert_invariants();
    }
}

impl<P, O> Coordinator<P, O> {
    /// Creates a coordinator with the given scheduling policy and event observer.
    #[must_use]
    pub fn with_observer(policy: P, observer: O) -> Self {
        Self {
            workers: BTreeMap::new(),
            waits: waits::WaitTracker::new(),
            progress: StepProgress::new(),
            policy,
            observer,
        }
    }

    /// Returns the current lifecycle state of `worker`, if registered.
    #[must_use]
    pub fn worker_state(&self, worker: ids::WorkerId) -> Option<WorkerState> {
        self.workers.get(&worker).copied()
    }

    /// Returns a shared reference to the wait-for lock graph.
    #[must_use]
    pub const fn lock_graph(&self) -> &lock_graph::LockGraph {
        self.waits.locks()
    }

    /// Returns a shared reference to the cascade wakeup drain queue.
    #[must_use]
    pub const fn drain_queue(&self) -> &lock_graph::CascadeDrain {
        self.waits.drain()
    }

    /// Returns a shared reference to the scheduling policy.
    #[must_use]
    pub const fn policy(&self) -> &P {
        &self.policy
    }

    /// Returns a mutable reference to the scheduling policy.
    #[must_use]
    pub const fn policy_mut(&mut self) -> &mut P {
        &mut self.policy
    }

    /// Returns a shared reference to the observer.
    #[must_use]
    pub const fn observer(&self) -> &O {
        &self.observer
    }

    /// Returns a mutable reference to the observer.
    #[must_use]
    pub const fn observer_mut(&mut self) -> &mut O {
        &mut self.observer
    }

    /// Consumes the coordinator and returns its policy and observer.
    #[must_use]
    pub fn into_parts(self) -> (P, O) {
        (self.policy, self.observer)
    }

    /// Transforms the coordinator's observer while preserving all scheduling state.
    #[must_use]
    pub fn map_observer<O2>(self, f: impl FnOnce(O) -> O2) -> Coordinator<P, O2> {
        Coordinator {
            workers: self.workers,
            waits: self.waits,
            progress: self.progress,
            policy: self.policy,
            observer: f(self.observer),
        }
    }

    /// Returns the completed-step sequence counter attached to emitted [`Decision::Step`] values.
    #[must_use]
    pub const fn current_step(&self) -> ids::StepIndex {
        self.progress.step
    }

    /// Returns the worker that most recently completed a step, if any.
    #[must_use]
    pub const fn last_worker(&self) -> Option<ids::WorkerId> {
        self.progress.last_worker
    }

    fn set_worker_state(&mut self, worker: ids::WorkerId, state: WorkerState) {
        self.workers.insert(worker, state);
    }

    fn transition_guard(
        &self,
        worker: ids::WorkerId,
        action: WorkerAction,
        allowed: impl FnOnce(WorkerState) -> bool,
    ) -> Result<WorkerState, error::CoreError> {
        let state = self.expect_state(worker)?;

        if !allowed(state) {
            return Err(error::CoreError::InvalidWorkerState {
                worker,
                state,
                action,
            });
        }

        Ok(state)
    }

    fn validate_blocker_observation(
        &self,
        observation: &lock_graph::BlockerObservation,
        action: WorkerAction,
    ) -> Result<(), error::CoreError> {
        if observation.blockers.contains(observation.waiter) {
            return Err(error::CoreError::SelfBlockingEdge {
                worker: observation.waiter,
            });
        }

        for &blocker in &observation.blockers {
            let blocker_state = self.expect_state(blocker)?;

            if matches!(blocker_state, WorkerState::Done) {
                return Err(error::CoreError::InvalidWorkerState {
                    worker: blocker,
                    state: blocker_state,
                    action,
                });
            }
        }

        Ok(())
    }

    fn expect_state(&self, worker: ids::WorkerId) -> Result<WorkerState, error::CoreError> {
        self.workers
            .get(&worker)
            .copied()
            .ok_or(error::CoreError::UnknownWorker(worker))
    }

    fn workers_in_state(&self, target: WorkerState) -> Option<NonEmptyWorkers> {
        let matching = self
            .workers
            .iter()
            .filter_map(|(&id, &state)| (state == target).then_some(id));

        NonEmptyWorkers::new(matching).ok()
    }

    #[cfg(debug_assertions)]
    fn assert_invariants(&self) {
        for (&worker, &state) in &self.workers {
            if matches!(state, WorkerState::Blocked) {
                debug_assert!(
                    self.waits.locks().is_blocked(worker)
                        || self.waits.drain().pending().contains(&worker),
                    "blocked worker {worker} must be tracked in locks or drain"
                );
            } else {
                debug_assert!(
                    !self.waits.locks().is_blocked(worker),
                    "non-blocked worker {worker} in state {state} must not have lock wait edges"
                );
            }

            if matches!(state, WorkerState::Done) {
                debug_assert!(
                    !self.waits.drain().pending().contains(&worker),
                    "done worker {worker} must not remain in drain queue"
                );
            }
        }

        for &waiter in self.waits.drain().pending() {
            debug_assert!(
                matches!(self.workers.get(&waiter), Some(WorkerState::Blocked)),
                "drain queue entry {waiter} must be in Blocked state"
            );
        }
    }

    #[cfg(not(debug_assertions))]
    const fn assert_invariants(&self) {}
}
