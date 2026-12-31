//! Stateright models over `pgsim_core::coordinator::Coordinator` with `Pct`, `RoundRobin`,
//! and `ShrinkSchedulePolicy::Sticky` policies and full worker lifecycle transitions.

use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{Hash, Hasher},
};

use pgsim_core::{coordinator, ids, lock_graph, observer, policy, shrink};
use stateright::{Model, Property};

/// Scheduling policy exercised by [`CoordinatorModel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PolicyKind {
    /// Probabilistic Concurrency Testing policy.
    Pct,
    /// Deterministic round-robin policy.
    RoundRobin,
    /// Deterministic sticky override policy used when shrinking DPOR traces.
    Sticky,
}

#[derive(Debug, Clone)]
enum SimCoord {
    Pct(Box<coordinator::Coordinator<policy::pct::Pct, observer::Noop>>),
    RoundRobin(coordinator::Coordinator<policy::round_robin::RoundRobin, observer::Noop>),
    Sticky(coordinator::Coordinator<shrink::ShrinkSchedulePolicy, observer::Noop>),
}

impl SimCoord {
    fn register_worker(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.register_worker(worker),
            Self::RoundRobin(c) => c.register_worker(worker),
            Self::Sticky(c) => c.register_worker(worker),
        }
    }

    fn worker_state(&self, worker: ids::WorkerId) -> Option<coordinator::WorkerState> {
        match self {
            Self::Pct(c) => c.worker_state(worker),
            Self::RoundRobin(c) => c.worker_state(worker),
            Self::Sticky(c) => c.worker_state(worker),
        }
    }

    fn lock_graph(&self) -> &lock_graph::LockGraph {
        match self {
            Self::Pct(c) => c.lock_graph(),
            Self::RoundRobin(c) => c.lock_graph(),
            Self::Sticky(c) => c.lock_graph(),
        }
    }

    fn drain_queue(&self) -> &lock_graph::CascadeDrain {
        match self {
            Self::Pct(c) => c.drain_queue(),
            Self::RoundRobin(c) => c.drain_queue(),
            Self::Sticky(c) => c.drain_queue(),
        }
    }

    fn current_step(&self) -> ids::StepIndex {
        match self {
            Self::Pct(c) => c.current_step(),
            Self::RoundRobin(c) => c.current_step(),
            Self::Sticky(c) => c.current_step(),
        }
    }

    fn last_worker(&self) -> Option<ids::WorkerId> {
        match self {
            Self::Pct(c) => c.last_worker(),
            Self::RoundRobin(c) => c.last_worker(),
            Self::Sticky(c) => c.last_worker(),
        }
    }

    fn next_decision(&mut self) -> Result<coordinator::Decision, pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.next_decision(),
            Self::RoundRobin(c) => c.next_decision(),
            Self::Sticky(c) => c.next_decision(),
        }
    }

    fn complete_step(&mut self, worker: ids::WorkerId) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.complete_step(worker),
            Self::RoundRobin(c) => c.complete_step(worker),
            Self::Sticky(c) => c.complete_step(worker),
        }
    }

    fn mark_blocked(
        &mut self,
        obs: lock_graph::BlockerObservation,
    ) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.mark_blocked(obs),
            Self::RoundRobin(c) => c.mark_blocked(obs),
            Self::Sticky(c) => c.mark_blocked(obs),
        }
    }

    fn mark_parked(&mut self, worker: ids::WorkerId) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.mark_parked(worker),
            Self::RoundRobin(c) => c.mark_parked(worker),
            Self::Sticky(c) => c.mark_parked(worker),
        }
    }

    fn mark_runnable(&mut self, worker: ids::WorkerId) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.mark_runnable(worker),
            Self::RoundRobin(c) => c.mark_runnable(worker),
            Self::Sticky(c) => c.mark_runnable(worker),
        }
    }

    fn mark_terminating(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.mark_terminating(worker),
            Self::RoundRobin(c) => c.mark_terminating(worker),
            Self::Sticky(c) => c.mark_terminating(worker),
        }
    }

    fn mark_terminated(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.mark_terminated(worker),
            Self::RoundRobin(c) => c.mark_terminated(worker),
            Self::Sticky(c) => c.mark_terminated(worker),
        }
    }

    fn mark_teardown_parked(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.mark_teardown_parked(worker),
            Self::RoundRobin(c) => c.mark_teardown_parked(worker),
            Self::Sticky(c) => c.mark_teardown_parked(worker),
        }
    }

    fn record_wakeup_ready(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.record_wakeup_ready(worker),
            Self::RoundRobin(c) => c.record_wakeup_ready(worker),
            Self::Sticky(c) => c.record_wakeup_ready(worker),
        }
    }

    fn record_wakeup_reblocked(
        &mut self,
        obs: lock_graph::BlockerObservation,
    ) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.record_wakeup_reblocked(obs),
            Self::RoundRobin(c) => c.record_wakeup_reblocked(obs),
            Self::Sticky(c) => c.record_wakeup_reblocked(obs),
        }
    }

    fn mark_done(&mut self, worker: ids::WorkerId) -> Result<(), pgsim_core::error::CoreError> {
        match self {
            Self::Pct(c) => c.mark_done(worker),
            Self::RoundRobin(c) => c.mark_done(worker),
            Self::Sticky(c) => c.mark_done(worker),
        }
    }
}

/// Action applied to the modeled coordinator state machine.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SimAction {
    /// Dynamically register a previously unregistered worker.
    Register(ids::WorkerId),
    /// Invoke `Coordinator::next_decision` to advance scheduling or observe barriers.
    Decide,
    /// Complete an in-flight worker's step.
    CompleteStep(ids::WorkerId),
    /// Block `waiter` on non-empty `blockers` (from `Runnable`, `InFlight`, or `Blocked`).
    BlockOn {
        /// Worker entering or updating `Blocked`.
        waiter: ids::WorkerId,
        /// Non-empty set of workers currently holding the contested locks.
        blockers: Vec<ids::WorkerId>,
    },
    /// Externally pause a `Runnable`, `InFlight`, or `Blocked` worker.
    Park(ids::WorkerId),
    /// Resume a parked worker back to `Runnable`.
    Unpark(ids::WorkerId),
    /// Enter the teardown barrier for `worker` from `Runnable`, `InFlight`, `Blocked`, or `Parked`.
    BeginTerminate(ids::WorkerId),
    /// Confirm backend teardown for a terminating worker.
    ConfirmTerminated(ids::WorkerId),
    /// Confirm transient backend teardown for a terminating worker, returning it to `Parked`.
    ConfirmTeardownParked(ids::WorkerId),
    /// Observe a drained waiter ready to run.
    WakeupReady(ids::WorkerId),
    /// Observe a drained waiter re-blocked on `blocker`.
    WakeupReblocked {
        /// Polled waiter remaining in `Blocked`.
        waiter: ids::WorkerId,
        /// Non-terminal blocker now waited on.
        blocker: ids::WorkerId,
    },
    /// Mark an in-flight worker cleanly done.
    Finish(ids::WorkerId),
}

/// Snapshot pairing a [`SimCoord`] with observable safety tracking.
#[derive(Debug, Clone)]
pub struct SimState {
    coord: SimCoord,
    workers: Vec<ids::WorkerId>,
    last_decision: Option<coordinator::Decision>,
    actions_taken: usize,
    contended_run_worker: Option<ids::WorkerId>,
    contended_run_len: usize,
    yield_violated: bool,
}

#[derive(PartialEq, Eq, Hash)]
struct SnapshotKey {
    states: Vec<(ids::WorkerId, Option<coordinator::WorkerState>)>,
    waits: Vec<(ids::WorkerId, Vec<ids::WorkerId>)>,
    drain_order: Vec<ids::WorkerId>,
    step: u64,
    last_worker: Option<ids::WorkerId>,
    last_decision: Option<coordinator::Decision>,
    pct_priorities: Vec<(ids::WorkerId, policy::pct::PriorityRank)>,
    pct_change_points: Vec<ids::StepIndex>,
    pct_consecutive_worker: Option<ids::WorkerId>,
    pct_consecutive_steps: usize,
    contended_run_worker: Option<ids::WorkerId>,
    contended_run_len: usize,
    yield_violated: bool,
}

impl SimState {
    fn snapshot_key(&self) -> SnapshotKey {
        let states = self
            .workers
            .iter()
            .map(|&w| (w, self.coord.worker_state(w)))
            .collect();
        let waits = self
            .workers
            .iter()
            .map(|&w| (w, self.coord.lock_graph().blockers_of(w)))
            .collect();
        let drain_order = self.coord.drain_queue().pending().iter().copied().collect();
        let (pct_priorities, pct_change_points, pct_consecutive_worker, pct_consecutive_steps) =
            match &self.coord {
                SimCoord::Pct(c) => {
                    let pct = c.policy();

                    (
                        pct.priorities().iter().map(|(&w, &r)| (w, r)).collect(),
                        pct.change_points().iter().copied().collect(),
                        pct.consecutive_worker(),
                        pct.consecutive_steps(),
                    )
                }
                SimCoord::RoundRobin(_) | SimCoord::Sticky(_) => (Vec::new(), Vec::new(), None, 0),
            };

        SnapshotKey {
            states,
            waits,
            drain_order,
            step: self.coord.current_step().get(),
            last_worker: self.coord.last_worker(),
            last_decision: self.last_decision.clone(),
            pct_priorities,
            pct_change_points,
            pct_consecutive_worker,
            pct_consecutive_steps,
            contended_run_worker: self.contended_run_worker,
            contended_run_len: self.contended_run_len,
            yield_violated: self.yield_violated,
        }
    }
}

impl PartialEq for SimState {
    fn eq(&self, other: &Self) -> bool {
        self.snapshot_key() == other.snapshot_key()
    }
}

impl Eq for SimState {}

impl Hash for SimState {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.snapshot_key().hash(state);
    }
}

/// Bounded model checking `Coordinator` safety invariants for both `Pct` and `RoundRobin`.
#[derive(Debug, Clone)]
pub struct CoordinatorModel {
    policy_kind: PolicyKind,
    worker_count: u32,
    initial_registered: u32,
    max_actions: usize,
    seed: ids::Seed,
    yield_budget: ids::YieldBudget,
    max_preemptions: ids::PreemptionBound,
    estimated_steps: ids::EstimatedSteps,
}

impl CoordinatorModel {
    /// Builds a bounded coordinator model with explicit policy, worker count, depth bound, and seed.
    #[must_use]
    pub const fn new(
        policy_kind: PolicyKind,
        worker_count: u32,
        max_actions: usize,
        seed: ids::Seed,
        yield_budget: ids::YieldBudget,
    ) -> Self {
        Self {
            policy_kind,
            worker_count,
            initial_registered: worker_count,
            max_actions,
            seed,
            yield_budget,
            max_preemptions: ids::PreemptionBound::DEFAULT,
            estimated_steps: ids::EstimatedSteps::DEFAULT,
        }
    }

    /// Starts with only `count` workers registered so remaining workers join via `Register`.
    #[must_use]
    pub const fn with_initial_registered(mut self, count: u32) -> Self {
        self.initial_registered = count;
        self
    }

    /// Overrides the PCT preemption bound and estimated step count used by the model.
    #[must_use]
    pub const fn with_pct_params(
        mut self,
        max_preemptions: ids::PreemptionBound,
        estimated_steps: ids::EstimatedSteps,
    ) -> Self {
        self.max_preemptions = max_preemptions;
        self.estimated_steps = estimated_steps;
        self
    }

    fn worker_ids(&self) -> Vec<ids::WorkerId> {
        (0..self.worker_count).map(ids::WorkerId).collect()
    }

    fn eligible_blockers(state: &SimState, waiter: ids::WorkerId) -> Vec<ids::WorkerId> {
        state
            .workers
            .iter()
            .copied()
            .filter(|&other| {
                other != waiter
                    && matches!(
                        state.coord.worker_state(other),
                        Some(
                            coordinator::WorkerState::Runnable
                                | coordinator::WorkerState::InFlight
                                | coordinator::WorkerState::Blocked
                                | coordinator::WorkerState::Parked
                                | coordinator::WorkerState::Terminating
                        )
                    )
            })
            .collect()
    }

    fn apply_decide(&self, next: &mut SimState) -> Option<()> {
        let runnable_before = next
            .workers
            .iter()
            .filter(|&&w| {
                matches!(
                    next.coord.worker_state(w),
                    Some(coordinator::WorkerState::Runnable)
                )
            })
            .count();
        let decision = next.coord.next_decision().ok()?;

        if let coordinator::Decision::Step { worker, .. } = &decision
            && matches!(self.policy_kind, PolicyKind::Pct)
            && runnable_before > 1
            && next.coord.last_worker() == Some(*worker)
            && next.contended_run_worker == Some(*worker)
            && next.contended_run_len >= self.yield_budget.get()
        {
            next.yield_violated = true;
        }

        next.last_decision = Some(decision);
        Some(())
    }

    fn apply_complete_step(next: &mut SimState, worker: ids::WorkerId) -> Option<()> {
        next.last_decision = None;
        next.coord.complete_step(worker).ok()?;

        if next.contended_run_worker == Some(worker) {
            next.contended_run_len += 1;
        } else {
            next.contended_run_worker = Some(worker);
            next.contended_run_len = 1;
        }
        Some(())
    }

    fn apply_action(&self, next: &mut SimState, action: SimAction) -> Option<()> {
        match action {
            SimAction::Register(worker) => {
                next.last_decision = None;
                next.coord.register_worker(worker).ok()?;
            }
            SimAction::Decide => self.apply_decide(next)?,
            SimAction::CompleteStep(worker) => Self::apply_complete_step(next, worker)?,
            SimAction::BlockOn { waiter, blockers } => {
                next.last_decision = None;
                let non_empty = coordinator::NonEmptyWorkers::new(blockers).ok()?;
                next.coord
                    .mark_blocked(lock_graph::BlockerObservation {
                        waiter,
                        blockers: non_empty,
                    })
                    .ok()?;
            }
            SimAction::Park(worker) => {
                next.last_decision = None;
                next.coord.mark_parked(worker).ok()?;
            }
            SimAction::Unpark(worker) => {
                next.last_decision = None;
                next.coord.mark_runnable(worker).ok()?;
            }
            SimAction::BeginTerminate(worker) => {
                next.last_decision = None;
                next.coord.mark_terminating(worker).ok()?;
            }
            SimAction::ConfirmTerminated(worker) => {
                next.last_decision = None;
                next.coord.mark_terminated(worker).ok()?;
            }
            SimAction::ConfirmTeardownParked(worker) => {
                next.last_decision = None;
                next.coord.mark_teardown_parked(worker).ok()?;
            }
            SimAction::WakeupReady(worker) => {
                next.last_decision = None;
                next.coord.record_wakeup_ready(worker).ok()?;
            }
            SimAction::WakeupReblocked { waiter, blocker } => {
                next.last_decision = None;
                let non_empty = coordinator::NonEmptyWorkers::new([blocker]).ok()?;
                next.coord
                    .record_wakeup_reblocked(lock_graph::BlockerObservation {
                        waiter,
                        blockers: non_empty,
                    })
                    .ok()?;
            }
            SimAction::Finish(worker) => {
                next.last_decision = None;
                next.coord.mark_done(worker).ok()?;
            }
        }
        Some(())
    }
}

impl Model for CoordinatorModel {
    type State = SimState;
    type Action = SimAction;

    fn init_states(&self) -> Vec<Self::State> {
        let workers = self.worker_ids();
        let mut coord = match self.policy_kind {
            PolicyKind::Pct => {
                let config = policy::pct::PctConfig::with_params(
                    self.seed,
                    self.max_preemptions,
                    self.estimated_steps,
                    self.yield_budget,
                );
                SimCoord::Pct(Box::new(coordinator::Coordinator::new(
                    policy::pct::Pct::new(config),
                )))
            }
            PolicyKind::RoundRobin => SimCoord::RoundRobin(coordinator::Coordinator::new(
                policy::round_robin::RoundRobin::new(),
            )),
            PolicyKind::Sticky => {
                let mut overrides = BTreeMap::new();
                if self.worker_count >= 2 {
                    overrides.insert(ids::StepIndex(1), ids::WorkerId(1));
                }
                let policy = shrink::ShrinkSchedulePolicy::Sticky {
                    first_worker: workers.first().copied(),
                    preemption_overrides: overrides,
                };
                SimCoord::Sticky(coordinator::Coordinator::new(policy))
            }
        };

        for &worker in workers.iter().take(self.initial_registered as usize) {
            let _ = coord.register_worker(worker);
        }

        vec![SimState {
            coord,
            workers,
            last_decision: None,
            actions_taken: 0,
            contended_run_worker: None,
            contended_run_len: 0,
            yield_violated: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.actions_taken >= self.max_actions {
            return;
        }

        actions.push(SimAction::Decide);

        // Register the lowest-ID unregistered worker next to avoid redundant permutations.
        if let Some(&next_unreg) = state
            .workers
            .iter()
            .find(|&&w| state.coord.worker_state(w).is_none())
        {
            actions.push(SimAction::Register(next_unreg));
        }

        for &worker in &state.workers {
            match state.coord.worker_state(worker) {
                Some(coordinator::WorkerState::Runnable) => {
                    actions.push(SimAction::Park(worker));
                    actions.push(SimAction::BeginTerminate(worker));

                    for &other in &Self::eligible_blockers(state, worker) {
                        actions.push(SimAction::BlockOn {
                            waiter: worker,
                            blockers: vec![other],
                        });
                    }
                }
                Some(coordinator::WorkerState::InFlight) => {
                    actions.push(SimAction::CompleteStep(worker));
                    actions.push(SimAction::Finish(worker));
                    actions.push(SimAction::Park(worker));
                    actions.push(SimAction::BeginTerminate(worker));

                    let eligible = Self::eligible_blockers(state, worker);

                    for &other in &eligible {
                        actions.push(SimAction::BlockOn {
                            waiter: worker,
                            blockers: vec![other],
                        });
                    }

                    if eligible.len() >= 2 {
                        actions.push(SimAction::BlockOn {
                            waiter: worker,
                            blockers: eligible,
                        });
                    }
                }
                Some(coordinator::WorkerState::Parked) => {
                    actions.push(SimAction::Unpark(worker));
                    actions.push(SimAction::BeginTerminate(worker));
                }
                Some(coordinator::WorkerState::Terminating) => {
                    actions.push(SimAction::ConfirmTerminated(worker));
                    actions.push(SimAction::ConfirmTeardownParked(worker));
                }
                Some(coordinator::WorkerState::Blocked) => {
                    actions.push(SimAction::Park(worker));
                    actions.push(SimAction::BeginTerminate(worker));

                    let is_next_to_poll = state.coord.drain_queue().next_to_poll() == Some(worker);
                    if is_next_to_poll {
                        actions.push(SimAction::WakeupReady(worker));
                    }

                    for &other in &Self::eligible_blockers(state, worker) {
                        actions.push(SimAction::BlockOn {
                            waiter: worker,
                            blockers: vec![other],
                        });
                        if is_next_to_poll {
                            actions.push(SimAction::WakeupReblocked {
                                waiter: worker,
                                blocker: other,
                            });
                        }
                    }
                }
                _ => {}
            }
        }
    }

    fn next_state(&self, last_state: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last_state.clone();
        next.actions_taken += 1;
        self.apply_action(&mut next, action)?;
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("teardown barrier blocks dispatch", |_, state| {
                teardown_barrier_holds(state)
            }),
            Property::<Self>::always("cascade drain precedes runnable steps", |_, state| {
                cascade_drain_holds(state)
            }),
            Property::<Self>::always("deadlock cycles follow recorded wait edges", |_, state| {
                deadlock_edges_valid(state)
            }),
            Property::<Self>::always(
                "quiescent deadlock implies no runnable or in-flight workers",
                |_, state| quiescent_deadlock_holds(state),
            ),
            Property::<Self>::always("spin-poller yields within budget", |_, state| {
                !state.yield_violated
            }),
            Property::<Self>::sometimes("teardown reachable", |_, state| {
                matches!(
                    state.last_decision,
                    Some(coordinator::Decision::AwaitTeardown(_))
                )
            }),
            Property::<Self>::sometimes("drain reachable", |_, state| {
                matches!(
                    state.last_decision,
                    Some(coordinator::Decision::DrainWaiter { .. })
                )
            }),
            Property::<Self>::sometimes("deadlock reachable", |_, state| {
                matches!(
                    state.last_decision,
                    Some(coordinator::Decision::Deadlock(_))
                )
            }),
            Property::<Self>::sometimes("quiescent deadlock reachable", |_, state| {
                matches!(
                    state.last_decision,
                    Some(coordinator::Decision::QuiescentDeadlock(_))
                )
            }),
            Property::<Self>::sometimes("all done reachable", |_, state| {
                matches!(state.last_decision, Some(coordinator::Decision::AllDone))
            }),
            Property::<Self>::sometimes("dynamic register reachable", |model, state| {
                model.initial_registered < model.worker_count
                    && state
                        .workers
                        .iter()
                        .all(|&w| state.coord.worker_state(w).is_some())
            }),
        ]
    }
}

fn teardown_barrier_holds(state: &SimState) -> bool {
    let terminating: BTreeSet<_> = state
        .workers
        .iter()
        .copied()
        .filter(|&w| {
            matches!(
                state.coord.worker_state(w),
                Some(coordinator::WorkerState::Terminating)
            )
        })
        .collect();

    if terminating.is_empty() {
        return true;
    }

    let mut probe = state.coord.clone();
    match probe.next_decision() {
        Ok(coordinator::Decision::AwaitTeardown(reported)) => {
            reported.as_slice().iter().copied().collect::<BTreeSet<_>>() == terminating
        }
        _ => false,
    }
}

fn cascade_drain_holds(state: &SimState) -> bool {
    let has_terminating = state.workers.iter().any(|&w| {
        matches!(
            state.coord.worker_state(w),
            Some(coordinator::WorkerState::Terminating)
        )
    });
    if has_terminating {
        return true;
    }

    let Some(expected) = state.coord.drain_queue().next_to_poll() else {
        return true;
    };

    let mut probe = state.coord.clone();
    matches!(
        probe.next_decision(),
        Ok(coordinator::Decision::DrainWaiter { worker }) if worker == expected
    )
}

fn deadlock_edges_valid(state: &SimState) -> bool {
    let Some(coordinator::Decision::Deadlock(cycle)) = &state.last_decision else {
        return true;
    };

    let slice = cycle.as_slice();
    if slice.is_empty() {
        return false;
    }

    (0..slice.len()).all(|idx| {
        let from = slice[idx];
        let to = slice[(idx + 1) % slice.len()];
        state.coord.lock_graph().blockers_of(from).contains(&to)
    })
}

fn quiescent_deadlock_holds(state: &SimState) -> bool {
    let Some(coordinator::Decision::QuiescentDeadlock(reported)) = &state.last_decision else {
        return true;
    };

    let reported_set: BTreeSet<_> = reported.as_slice().iter().copied().collect();
    let active_set: BTreeSet<_> = state
        .workers
        .iter()
        .copied()
        .filter(|&w| {
            matches!(
                state.coord.worker_state(w),
                Some(coordinator::WorkerState::Blocked | coordinator::WorkerState::Parked)
            )
        })
        .collect();
    let has_other_live = state.workers.iter().any(|&w| {
        matches!(
            state.coord.worker_state(w),
            Some(
                coordinator::WorkerState::Runnable
                    | coordinator::WorkerState::InFlight
                    | coordinator::WorkerState::Terminating
            )
        )
    });

    !reported_set.is_empty()
        && !has_other_live
        && state.coord.drain_queue().next_to_poll().is_none()
        && state.coord.lock_graph().find_cycle().is_none()
        && reported_set == active_set
}

#[cfg(test)]
mod tests {
    use stateright::Checker;

    use super::*;

    fn assert_safety_and_reachability(checker: &impl Checker<CoordinatorModel>) {
        checker.assert_no_discovery("teardown barrier blocks dispatch");
        checker.assert_no_discovery("cascade drain precedes runnable steps");
        checker.assert_no_discovery("deadlock cycles follow recorded wait edges");
        checker.assert_no_discovery("quiescent deadlock implies no runnable or in-flight workers");
        checker.assert_no_discovery("spin-poller yields within budget");
        let _ = checker.assert_any_discovery("teardown reachable");
        let _ = checker.assert_any_discovery("drain reachable");
        let _ = checker.assert_any_discovery("deadlock reachable");
        let _ = checker.assert_any_discovery("quiescent deadlock reachable");
        let _ = checker.assert_any_discovery("all done reachable");
        let _ = checker.assert_any_discovery("dynamic register reachable");
    }

    #[test]
    fn exhaustive_two_worker_pct_coordinator_invariants() {
        let model = CoordinatorModel::new(
            PolicyKind::Pct,
            2,
            8,
            ids::Seed(11),
            ids::YieldBudget::new(2).unwrap(),
        )
        .with_initial_registered(1)
        .with_pct_params(
            ids::PreemptionBound(4),
            ids::EstimatedSteps::new(8).unwrap(),
        );

        let checker = model.checker().spawn_bfs().join();

        eprintln!(
            "2-worker PCT CoordinatorModel explored {} unique states",
            checker.unique_state_count()
        );
        assert!(checker.unique_state_count() > 500);
        assert_safety_and_reachability(&checker);
    }

    #[test]
    fn exhaustive_two_worker_round_robin_coordinator_invariants() {
        let model = CoordinatorModel::new(
            PolicyKind::RoundRobin,
            2,
            8,
            ids::Seed(11),
            ids::YieldBudget::new(2).unwrap(),
        )
        .with_initial_registered(1);

        let checker = model.checker().spawn_bfs().join();

        eprintln!(
            "2-worker RoundRobin CoordinatorModel explored {} unique states",
            checker.unique_state_count()
        );
        assert!(checker.unique_state_count() > 500);
        assert_safety_and_reachability(&checker);
    }

    #[test]
    fn exhaustive_two_worker_sticky_coordinator_invariants() {
        let model = CoordinatorModel::new(
            PolicyKind::Sticky,
            2,
            8,
            ids::Seed(11),
            ids::YieldBudget::new(2).unwrap(),
        )
        .with_initial_registered(1);

        let checker = model.checker().spawn_bfs().join();

        eprintln!(
            "2-worker Sticky CoordinatorModel explored {} unique states",
            checker.unique_state_count()
        );
        assert!(checker.unique_state_count() > 500);
        assert_safety_and_reachability(&checker);
    }

    #[test]
    fn exhaustive_three_worker_pct_rr_and_sticky_safety() {
        for policy_kind in [PolicyKind::Pct, PolicyKind::RoundRobin, PolicyKind::Sticky] {
            let model = CoordinatorModel::new(
                policy_kind,
                3,
                5,
                ids::Seed(29),
                ids::YieldBudget::new(2).unwrap(),
            )
            .with_initial_registered(2)
            .with_pct_params(
                ids::PreemptionBound(3),
                ids::EstimatedSteps::new(6).unwrap(),
            );

            let checker = model.checker().spawn_bfs().join();

            eprintln!(
                "3-worker {policy_kind:?} CoordinatorModel explored {} unique states",
                checker.unique_state_count()
            );
            assert!(checker.unique_state_count() > 200);
            checker.assert_no_discovery("teardown barrier blocks dispatch");
            checker.assert_no_discovery("cascade drain precedes runnable steps");
            checker.assert_no_discovery("deadlock cycles follow recorded wait edges");
            checker
                .assert_no_discovery("quiescent deadlock implies no runnable or in-flight workers");
            checker.assert_no_discovery("spin-poller yields within budget");
            let _ = checker.assert_any_discovery("teardown reachable");
            let _ = checker.assert_any_discovery("dynamic register reachable");
            // `drain`, `deadlock`, `quiescent deadlock`, and `all done` require >= 6 actions
            // with 3 workers starting from 2 registered (register + decide + finish/block/etc.).
        }
    }
}
