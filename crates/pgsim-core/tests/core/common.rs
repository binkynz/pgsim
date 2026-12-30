use std::{
    collections::{BTreeSet, VecDeque},
    num::NonZeroUsize,
};

use pgsim_core::{coordinator, ids, policy};
use serde_json::Value;

pub fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

pub fn ne(workers: impl IntoIterator<Item = ids::WorkerId>) -> coordinator::NonEmptyWorkers {
    coordinator::NonEmptyWorkers::new(workers).unwrap()
}

pub fn adv_key(
    classid: u32,
    objid: u32,
    objsubid: i16,
) -> policy::dpor::dependence::AdvisoryLockKey {
    policy::dpor::dependence::AdvisoryLockKey {
        classid,
        objid,
        objsubid,
    }
}

pub fn rel_fp(
    rel: u32,
    mode: policy::dpor::dependence::PgLockMode,
) -> policy::dpor::dependence::AccessFootprint {
    policy::dpor::dependence::AccessFootprint::from_locks([
        policy::dpor::dependence::RelationLock {
            relation: policy::dpor::dependence::RelationOid(rel),
            mode,
            grant: policy::dpor::dependence::LockGrantState::Granted,
        },
    ])
}

pub fn adv_fp(
    key: policy::dpor::dependence::AdvisoryLockKey,
    mode: policy::dpor::dependence::PgLockMode,
) -> policy::dpor::dependence::AccessFootprint {
    policy::dpor::dependence::AccessFootprint::from_relation_and_advisory_locks(
        std::iter::empty(),
        [policy::dpor::dependence::AdvisoryLock {
            key,
            mode,
            grant: policy::dpor::dependence::LockGrantState::Granted,
        }],
    )
}

/// Applies field mutations to a base JSON value and returns its serialized representation.
#[allow(dead_code)]
pub fn json_with_patch(base: &Value, patch: impl FnOnce(&mut Value)) -> String {
    let mut cloned = base.clone();
    patch(&mut cloned);
    serde_json::to_string(&cloned).unwrap()
}

/// Shared interface for abstract concurrent workloads checked by both BFS and DPOR drivers.
#[allow(dead_code)]
pub trait AbstractWorkload {
    type State: Clone;
    type Snapshot: Ord;

    fn initial_state(&self) -> Self::State;
    fn runnable(&self, state: &Self::State) -> BTreeSet<ids::WorkerId>;
    fn is_terminal(&self, state: &Self::State) -> bool {
        self.runnable(state).is_empty()
    }
    fn apply(
        &self,
        state: &Self::State,
        worker: ids::WorkerId,
    ) -> Option<(Self::State, policy::dpor::dependence::AccessFootprint)>;
    fn snapshot(&self, state: &Self::State) -> Self::Snapshot;
}

/// Whether DPOR receives per-step access footprints live or only at end-of-run trace build.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessReporting {
    Live,
    EndOfRunOnly,
}

/// Runs exhaustive BFS (optionally preemption-bounded) over an [`AbstractWorkload`].
#[allow(dead_code)]
pub fn run_bfs_workload<W: AbstractWorkload>(
    workload: &W,
    max_preemptions: Option<ids::PreemptionBound>,
) -> (BTreeSet<W::Snapshot>, usize) {
    let mut finals = BTreeSet::new();
    let mut queue: VecDeque<(W::State, Option<ids::WorkerId>, u32)> =
        VecDeque::from([(workload.initial_state(), None, 0)]);
    let mut total_traces = 0usize;

    while let Some((state, last_worker, used)) = queue.pop_front() {
        let runnable = workload.runnable(&state);

        if runnable.is_empty() {
            if workload.is_terminal(&state) {
                finals.insert(workload.snapshot(&state));
                total_traces += 1;
            }

            continue;
        }

        for worker in &runnable {
            let preempts =
                last_worker.is_some_and(|prev| prev != *worker && runnable.contains(&prev));
            let next_used = if preempts {
                used.saturating_add(1)
            } else {
                used
            };

            if let Some(bound) = max_preemptions
                && next_used > bound.get()
            {
                continue;
            }

            if let Some((next, _)) = workload.apply(&state, *worker) {
                queue.push_back((next, Some(*worker), next_used));
            }
        }
    }

    (finals, total_traces)
}

/// Result summary returned by [`run_dpor_workload`].
#[allow(dead_code)]
pub struct DporRunSummary<S> {
    pub finals: BTreeSet<S>,
    pub completed_orders: Vec<Vec<ids::WorkerId>>,
    pub runs_started: usize,
    pub pruned_branches: usize,
}

/// Runs DPOR exploration over an [`AbstractWorkload`] with configurable access reporting.
#[allow(dead_code)]
pub fn run_dpor_workload<W: AbstractWorkload>(
    workload: &W,
    config: policy::dpor::DporConfig,
    reporting: AccessReporting,
) -> DporRunSummary<W::Snapshot> {
    let mut explorer = policy::dpor::DporExplorer::new(config);
    let mut finals = BTreeSet::new();
    let mut completed_orders = Vec::new();

    while let Some(mut pol) = explorer.next_run() {
        let mut state = workload.initial_state();
        let mut step = ids::StepIndex::ZERO;
        let mut last_worker = None;
        let mut order = Vec::new();
        let mut accesses = Vec::new();

        loop {
            let Ok(runnable) = coordinator::NonEmptyWorkers::new(workload.runnable(&state)) else {
                if workload.is_terminal(&state) {
                    finals.insert(workload.snapshot(&state));
                }

                break;
            };

            match policy::Policy::pick(&mut pol, step, &runnable, last_worker) {
                Ok(worker) => {
                    let Some((next, access)) = workload.apply(&state, worker) else {
                        break;
                    };

                    if matches!(reporting, AccessReporting::Live) {
                        pol.record_step_access(step, worker, access.clone());
                    }

                    accesses.push(policy::dpor::dependence::StepAccessRecord {
                        step,
                        worker,
                        access,
                    });
                    state = next;
                    last_worker = Some(worker);
                    order.push(worker);

                    match step.next() {
                        Ok(next_step) => step = next_step,
                        Err(_) => break,
                    }
                }
                Err(_) => break,
            }
        }

        let trace = pol.build_trace(&accesses);

        if matches!(
            trace.sleep_status(),
            policy::dpor::SleepPruneStatus::Completed
        ) {
            completed_orders.push(order);
        }

        explorer.finish_run(trace);
    }

    DporRunSummary {
        finals,
        completed_orders,
        runs_started: explorer.runs_started(),
        pruned_branches: explorer.pruned_branches(),
    }
}
