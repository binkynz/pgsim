//! Sans-IO coordinator kernel enforcing teardown barriers, wakeup drains, and cycle detection.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{error, ids, lock_graph, observer, policy, trace};

/// Sorted, deduplicated, guaranteed non-empty list of worker IDs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NonEmptyWorkers(Vec<ids::WorkerId>);

impl NonEmptyWorkers {
    /// Collects, sorts, deduplicates, and validates that at least one worker is present.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::EmptyWorkerSet`] if the iterator yields no workers.
    pub fn new(workers: impl IntoIterator<Item = ids::WorkerId>) -> Result<Self, error::CoreError> {
        let sorted: BTreeSet<ids::WorkerId> = workers.into_iter().collect();

        if sorted.is_empty() {
            return Err(error::CoreError::EmptyWorkerSet);
        }

        Ok(Self(sorted.into_iter().collect()))
    }

    /// Returns the sorted unique worker IDs.
    #[must_use]
    pub fn as_slice(&self) -> &[ids::WorkerId] {
        &self.0
    }

    /// Iterates over the sorted unique worker IDs.
    #[must_use = "iterators are lazy and do nothing unless consumed"]
    pub fn iter(&self) -> std::slice::Iter<'_, ids::WorkerId> {
        self.0.iter()
    }

    /// Returns the smallest worker ID in this non-empty set.
    #[must_use]
    pub fn first(&self) -> ids::WorkerId {
        self.0[0]
    }

    /// Returns `true` if `worker` is present in this sorted set.
    #[must_use]
    pub fn contains(&self, worker: ids::WorkerId) -> bool {
        self.0.binary_search(&worker).is_ok()
    }

    /// Returns the number of workers (always `>= 1`).
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Always returns `false` because [`NonEmptyWorkers`] cannot be constructed empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Consumes the wrapper and returns its backing sorted vector.
    #[must_use]
    pub fn into_vec(self) -> Vec<ids::WorkerId> {
        self.0
    }
}

impl AsRef<[ids::WorkerId]> for NonEmptyWorkers {
    fn as_ref(&self) -> &[ids::WorkerId] {
        self.as_slice()
    }
}

impl IntoIterator for NonEmptyWorkers {
    type Item = ids::WorkerId;
    type IntoIter = std::vec::IntoIter<ids::WorkerId>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a NonEmptyWorkers {
    type Item = &'a ids::WorkerId;
    type IntoIter = std::slice::Iter<'a, ids::WorkerId>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl Serialize for NonEmptyWorkers {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for NonEmptyWorkers {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = Vec::<ids::WorkerId>::deserialize(deserializer)?;

        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

/// Lifecycle state of a registered worker inside [`Coordinator`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WorkerState {
    /// Eligible to be selected for the next scheduled step.
    Runnable,
    /// Dispatched via [`Decision::Step`] and awaiting [`Coordinator::complete_step`].
    InFlight,
    /// Waiting on one or more lock holders recorded in [`lock_graph::LockGraph`].
    Blocked,
    /// Externally paused until explicitly marked runnable.
    Parked,
    /// Disconnecting; blocks all further step dispatches until teardown completes.
    Terminating,
    /// Terminal state after normal completion or confirmed backend teardown.
    Done,
}

impl WorkerState {
    /// Returns the canonical snake_case status label reported over RPC and broker snapshots.
    #[must_use]
    pub const fn as_status_str(self) -> &'static str {
        match self {
            Self::Runnable => "runnable",
            Self::InFlight => "in_flight",
            Self::Blocked => "blocked",
            Self::Parked => "parked",
            Self::Terminating => "terminating",
            Self::Done => "done",
        }
    }
}

impl fmt::Display for WorkerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_status_str())
    }
}

/// Coordinator lifecycle transition action reported in [`error::CoreError::InvalidWorkerState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WorkerAction {
    /// Completing an active step (`complete_step`).
    CompleteStep,
    /// Marking a worker blocked on lock holders (`mark_blocked`).
    MarkBlocked,
    /// Externally parking a worker (`mark_parked`).
    MarkParked,
    /// Returning a worker to runnable (`mark_runnable`).
    MarkRunnable,
    /// Entering the teardown barrier (`mark_terminating`).
    MarkTerminating,
    /// Confirming backend teardown (`mark_terminated`).
    MarkTerminated,
    /// Marking a worker cleanly done (`mark_done`).
    MarkDone,
    /// Recording a polled waiter ready (`record_wakeup_ready`).
    RecordWakeupReady,
    /// Recording a polled waiter re-blocked (`record_wakeup_reblocked`).
    RecordWakeupReblocked,
    /// Answering a nondeterministic choice request (`choose`).
    Choose,
    /// Recording a non-secret developer checkpoint (`record_checkpoint`).
    RecordCheckpoint,
}

impl WorkerAction {
    /// Returns the canonical snake_case method name for this transition action.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CompleteStep => "complete_step",
            Self::MarkBlocked => "mark_blocked",
            Self::MarkParked => "mark_parked",
            Self::MarkRunnable => "mark_runnable",
            Self::MarkTerminating => "mark_terminating",
            Self::MarkTerminated => "mark_terminated",
            Self::MarkDone => "mark_done",
            Self::RecordWakeupReady => "record_wakeup_ready",
            Self::RecordWakeupReblocked => "record_wakeup_reblocked",
            Self::Choose => "choose",
            Self::RecordCheckpoint => "record_checkpoint",
        }
    }
}

impl fmt::Display for WorkerAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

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

/// Encapsulated lock-wait graph, wakeup drain queue, and auto-invalidating cycle latch.
#[derive(Debug, Default, Clone)]
struct WaitTracker {
    locks: lock_graph::LockGraph,
    drain: lock_graph::CascadeDrain,
    last_reported_cycle: Option<lock_graph::WaitCycle>,
}

impl WaitTracker {
    fn new() -> Self {
        Self::default()
    }

    fn record_wait(&mut self, observation: lock_graph::BlockerObservation) {
        self.drain.record_reblocked(observation.waiter);
        self.locks.record_wait(observation);
        self.invalidate_cycle_if_changed();
    }

    fn clear_waiter(&mut self, waiter: ids::WorkerId) {
        self.locks.clear_waiter(waiter);
        self.drain.record_reblocked(waiter);
        self.invalidate_cycle_if_changed();
    }

    fn record_wakeup_ready(&mut self, waiter: ids::WorkerId) {
        self.drain.record_ready(waiter);
        self.locks.clear_waiter(waiter);
        self.invalidate_cycle_if_changed();
    }

    fn release_holder(&mut self, holder: ids::WorkerId) -> Vec<ids::WorkerId> {
        let unblocked = self.locks.release_holder(holder);
        self.invalidate_cycle_if_changed();

        unblocked
    }

    fn enqueue_waiter(&mut self, waiter: ids::WorkerId) {
        self.drain.enqueue(waiter);
    }

    fn next_to_poll(&self) -> Option<ids::WorkerId> {
        self.drain.next_to_poll()
    }

    fn observe_cycle(&mut self) -> (Option<lock_graph::WaitCycle>, bool) {
        let Some(cycle) = self.locks.find_cycle() else {
            self.last_reported_cycle = None;
            return (None, false);
        };

        let is_new = self.last_reported_cycle.as_ref() != Some(&cycle);
        if is_new {
            self.last_reported_cycle = Some(cycle.clone());
        }

        (Some(cycle), is_new)
    }

    const fn locks(&self) -> &lock_graph::LockGraph {
        &self.locks
    }

    const fn drain(&self) -> &lock_graph::CascadeDrain {
        &self.drain
    }

    fn invalidate_cycle_if_changed(&mut self) {
        if let Some(reported) = &self.last_reported_cycle
            && self.locks.find_cycle().as_ref() != Some(reported)
        {
            self.last_reported_cycle = None;
        }
    }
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
    waits: WaitTracker,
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

        self.workers.insert(worker, WorkerState::Runnable);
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
        let state = self.expect_state(worker)?;

        if !matches!(state, WorkerState::InFlight | WorkerState::Runnable) {
            return Err(error::CoreError::InvalidWorkerState {
                worker,
                state,
                action: WorkerAction::CompleteStep,
            });
        }

        let completed_step = self.progress.advance(worker)?;
        self.workers.insert(worker, WorkerState::Runnable);
        self.policy.on_step_completed(completed_step, worker);

        let normalized_meta = meta.filter(|m| !m.is_empty());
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
        let state = self.expect_state(worker)?;

        if matches!(state, WorkerState::Done) {
            return Err(error::CoreError::InvalidWorkerState {
                worker,
                state,
                action: WorkerAction::RecordCheckpoint,
            });
        }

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
        let state = self.expect_state(waiter)?;

        if !matches!(
            state,
            WorkerState::Runnable | WorkerState::InFlight | WorkerState::Blocked
        ) {
            return Err(error::CoreError::InvalidWorkerState {
                worker: waiter,
                state,
                action: WorkerAction::MarkBlocked,
            });
        }

        self.validate_blocker_observation(&observation, WorkerAction::MarkBlocked)?;

        self.waits.record_wait(observation);
        self.workers.insert(waiter, WorkerState::Blocked);
        self.assert_invariants();

        Ok(())
    }

    /// Transitions a `Runnable` or `InFlight` worker to [`WorkerState::Parked`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_parked(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        let state = self.expect_state(worker)?;

        if !matches!(state, WorkerState::Runnable | WorkerState::InFlight) {
            return Err(error::CoreError::InvalidWorkerState {
                worker,
                state,
                action: WorkerAction::MarkParked,
            });
        }

        self.workers.insert(worker, WorkerState::Parked);
        self.assert_invariants();

        Ok(())
    }

    /// Transitions a non-terminal, non-terminating worker back to [`WorkerState::Runnable`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_runnable(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        let state = self.expect_state(worker)?;

        if matches!(state, WorkerState::Terminating | WorkerState::Done) {
            return Err(error::CoreError::InvalidWorkerState {
                worker,
                state,
                action: WorkerAction::MarkRunnable,
            });
        }

        self.waits.clear_waiter(worker);
        self.workers.insert(worker, WorkerState::Runnable);
        self.assert_invariants();

        Ok(())
    }

    /// Enters the teardown barrier for `worker`, pausing further step dispatches until confirmed.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_terminating(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        let state = self.expect_state(worker)?;

        if matches!(state, WorkerState::Done) {
            return Err(error::CoreError::InvalidWorkerState {
                worker,
                state,
                action: WorkerAction::MarkTerminating,
            });
        }

        self.waits.clear_waiter(worker);
        self.workers.insert(worker, WorkerState::Terminating);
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
        let state = self.expect_state(worker)?;

        if !matches!(state, WorkerState::Terminating) {
            return Err(error::CoreError::InvalidWorkerState {
                worker,
                state,
                action: WorkerAction::MarkTerminated,
            });
        }

        self.finish_worker_and_release(worker);
        self.observer
            .on_event(&trace::TraceEvent::TeardownCompleted {
                step: self.progress.step,
                worker,
            });
        self.assert_invariants();

        Ok(())
    }

    /// Confirms backend teardown for a terminating worker, releases its held locks to blocked
    /// waiters, and returns the worker to [`WorkerState::Parked`] so it can reconnect and continue
    /// on the same [`ids::WorkerId`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_teardown_parked(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        let state = self.expect_state(worker)?;

        if !matches!(state, WorkerState::Terminating) {
            return Err(error::CoreError::InvalidWorkerState {
                worker,
                state,
                action: WorkerAction::MarkTerminated,
            });
        }

        self.workers.insert(worker, WorkerState::Parked);
        self.release_holder_locks(worker);
        self.observer
            .on_event(&trace::TraceEvent::TeardownCompleted {
                step: self.progress.step,
                worker,
            });
        self.assert_invariants();

        Ok(())
    }

    /// Marks a `Runnable` or `InFlight` worker cleanly done, releasing its held locks to waiters.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] or [`error::CoreError::InvalidWorkerState`].
    pub fn mark_done(&mut self, worker: ids::WorkerId) -> Result<(), error::CoreError> {
        let state = self.expect_state(worker)?;

        if !matches!(state, WorkerState::Runnable | WorkerState::InFlight) {
            return Err(error::CoreError::InvalidWorkerState {
                worker,
                state,
                action: WorkerAction::MarkDone,
            });
        }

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
        let state = self.expect_state(worker)?;

        if !matches!(state, WorkerState::Blocked) {
            return Err(error::CoreError::InvalidWorkerState {
                worker,
                state,
                action: WorkerAction::RecordWakeupReady,
            });
        }

        self.waits.record_wakeup_ready(worker);
        self.workers.insert(worker, WorkerState::Runnable);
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
        let state = self.expect_state(waiter)?;

        if !matches!(state, WorkerState::Blocked) {
            return Err(error::CoreError::InvalidWorkerState {
                worker: waiter,
                state,
                action: WorkerAction::RecordWakeupReblocked,
            });
        }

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

            self.workers.insert(worker, WorkerState::InFlight);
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

    fn finish_worker_and_release(&mut self, worker: ids::WorkerId) {
        self.workers.insert(worker, WorkerState::Done);
        self.release_holder_locks(worker);
    }

    fn release_holder_locks(&mut self, worker: ids::WorkerId) {
        let unblocked = self.waits.release_holder(worker);

        for waiter in unblocked {
            if matches!(self.workers.get(&waiter), Some(WorkerState::Blocked)) {
                self.waits.enqueue_waiter(waiter);
            }
        }
    }
}

impl<P, O> Coordinator<P, O> {
    /// Creates a coordinator with the given scheduling policy and event observer.
    #[must_use]
    pub fn with_observer(policy: P, observer: O) -> Self {
        Self {
            workers: BTreeMap::new(),
            waits: WaitTracker::new(),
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

    fn validate_blocker_observation(
        &self,
        observation: &lock_graph::BlockerObservation,
        action: WorkerAction,
    ) -> Result<(), error::CoreError> {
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
