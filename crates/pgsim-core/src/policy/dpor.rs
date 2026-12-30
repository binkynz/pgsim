//! Lock-driven Dynamic Partial Order Reduction (DPOR) scheduler and explorer.
//!
//! Implements the backtrack-set and sleep-set algorithm of Flanagan & Godefroid, *Dynamic
//! Partial-Order Reduction for Model Checking Software* (POPL 2005), specialized with PostgreSQL
//! relation-lock dependence footprints from [`dependence`].

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
};

use crate::{coordinator, error, ids, policy};

pub mod dependence;
mod explorer;
mod race;

pub use explorer::DporExplorer;

/// Default maximum number of executions explored by [`DporExplorer`].
pub const DEFAULT_MAX_DPOR_RUNS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1024 - 1);

/// Default maximum step count enforced per [`DporPolicy`] run.
pub const DEFAULT_MAX_DPOR_STEPS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(256 - 1);

/// Termination status of a single [`DporPolicy`] execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SleepPruneStatus {
    /// The execution completed without hitting an all-sleeping state.
    Completed,
    /// Every runnable worker at some decision step belonged to the active sleep set.
    SleepPruned,
}

/// Configuration bounds governing [`DporExplorer`] and [`DporPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct DporConfig {
    /// Optional preemption bound; `None` enables fully exhaustive DPOR.
    ///
    /// When a direct race backtrack would exceed this bound, [`DporExplorer`] records a fallback
    /// backtrack at the nearest ancestor prefix where the candidate fits within the bound.
    pub max_preemptions: Option<ids::PreemptionBound>,
    /// Maximum number of runs started by [`DporExplorer::next_run`].
    pub max_runs: NonZeroUsize,
    /// Maximum number of steps permitted per run before [`policy::Policy::pick`] returns
    /// [`error::CoreError::MaxStepsExceeded`].
    pub max_steps: NonZeroUsize,
}

impl DporConfig {
    /// Creates a configuration allowing up to `max_runs` executions with no preemption cap.
    #[must_use]
    pub const fn new(max_runs: NonZeroUsize) -> Self {
        Self {
            max_preemptions: None,
            max_runs,
            max_steps: DEFAULT_MAX_DPOR_STEPS,
        }
    }

    /// Sets the optional preemption bound on this configuration.
    #[must_use]
    pub const fn with_max_preemptions(
        mut self,
        max_preemptions: Option<ids::PreemptionBound>,
    ) -> Self {
        self.max_preemptions = max_preemptions;
        self
    }

    /// Sets the enforced per-run step limit on this configuration.
    #[must_use]
    pub const fn with_max_steps(mut self, max_steps: NonZeroUsize) -> Self {
        self.max_steps = max_steps;
        self
    }
}

impl Default for DporConfig {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_DPOR_RUNS)
    }
}

/// Mapping from sleeping workers to their conservative observed access footprints.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct SleepSet(BTreeMap<ids::WorkerId, dependence::AccessFootprint>);

impl SleepSet {
    pub(super) const fn empty() -> Self {
        Self(BTreeMap::new())
    }

    #[cfg(test)]
    pub(super) fn from_map(map: BTreeMap<ids::WorkerId, dependence::AccessFootprint>) -> Self {
        Self(map)
    }

    pub(super) fn contains(&self, worker: ids::WorkerId) -> bool {
        self.0.contains_key(&worker)
    }

    pub(super) fn workers(&self) -> BTreeSet<ids::WorkerId> {
        self.0.keys().copied().collect()
    }

    pub(super) fn insert_or_merge(
        &mut self,
        worker: ids::WorkerId,
        footprint: &dependence::AccessFootprint,
    ) {
        if footprint.is_opaque() {
            self.0.remove(&worker);
            return;
        }

        if let Some(existing) = self.0.get_mut(&worker) {
            existing.merge(footprint);
            if existing.is_opaque() {
                self.0.remove(&worker);
            }
        } else {
            self.0.insert(worker, footprint.clone());
        }
    }

    pub(super) fn filter_independent(
        self,
        worker: ids::WorkerId,
        access: &dependence::AccessFootprint,
    ) -> Self {
        if access.is_opaque() {
            return Self::empty();
        }

        let kept = self
            .0
            .into_iter()
            .filter(|(other, other_fp)| {
                *other != worker && !other_fp.is_opaque() && !other_fp.conflicts_with(access)
            })
            .collect();

        Self(kept)
    }
}

/// Decision step recorded during a DPOR-guided run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DporStepRecord {
    /// Zero-based step index.
    pub step: ids::StepIndex,
    /// Worker scheduled at this step.
    pub worker: ids::WorkerId,
    /// Non-empty set of runnable workers available when this decision was made.
    pub enabled: coordinator::NonEmptyWorkers,
    /// Conservative access footprint observed for this step.
    pub access: dependence::AccessFootprint,
}

/// Completed or sleep-pruned execution trace fed back into [`DporExplorer::finish_run`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DporRunTrace {
    steps: Vec<DporStepRecord>,
    sleep_status: SleepPruneStatus,
    forced_prefix: Vec<ids::WorkerId>,
    sleep_candidates: SleepSet,
}

impl DporRunTrace {
    /// Returns the ordered sequence of recorded decision steps.
    #[must_use]
    pub fn steps(&self) -> &[DporStepRecord] {
        &self.steps
    }

    /// Returns whether the run completed or stopped at an all-sleeping state.
    #[must_use]
    pub const fn sleep_status(&self) -> SleepPruneStatus {
        self.sleep_status
    }

    /// Returns the forced prefix replayed at the start of this branch.
    #[must_use]
    pub fn forced_prefix(&self) -> &[ids::WorkerId] {
        &self.forced_prefix
    }

    pub(super) const fn sleep_candidates(&self) -> &SleepSet {
        &self.sleep_candidates
    }
}

/// Forced prefix schedule and replay cursor inside [`DporPolicy`].
#[derive(Debug, Clone)]
struct ForcedPrefix {
    workers: Vec<ids::WorkerId>,
    cursor: usize,
}

impl ForcedPrefix {
    const fn new(workers: Vec<ids::WorkerId>) -> Self {
        Self { workers, cursor: 0 }
    }

    fn next_forced(&self) -> Option<ids::WorkerId> {
        self.workers.get(self.cursor).copied()
    }

    fn in_prefix(&self) -> bool {
        self.cursor < self.workers.len()
    }

    fn advance(
        &mut self,
        runnable: &coordinator::NonEmptyWorkers,
    ) -> Result<Option<ids::WorkerId>, error::CoreError> {
        let Some(&forced) = self.workers.get(self.cursor) else {
            return Ok(None);
        };

        if !runnable.contains(forced) {
            return Err(error::CoreError::ScheduleDiverged {
                expected: Some(forced),
            });
        }

        self.cursor += 1;

        Ok(Some(forced))
    }
}

/// Explicit lifecycle state of sleep-set propagation inside [`DporPolicy`].
#[derive(Debug, Clone)]
enum SleepPhase {
    Pending(SleepSet),
    AwaitingInitial(SleepSet),
    Active(SleepSet),
    AwaitingNext(SleepSet),
    Cleared,
}

/// Sleep-set propagation tracker paired with its initial branch candidates.
#[derive(Debug, Clone)]
struct SleepTracker {
    initial_candidates: SleepSet,
    phase: SleepPhase,
}

impl SleepTracker {
    fn new(candidates: SleepSet) -> Self {
        Self {
            initial_candidates: candidates.clone(),
            phase: SleepPhase::Pending(candidates),
        }
    }

    fn active_workers(&self) -> BTreeSet<ids::WorkerId> {
        match &self.phase {
            SleepPhase::Active(sleep) | SleepPhase::AwaitingNext(sleep) => sleep.workers(),
            SleepPhase::Pending(_) | SleepPhase::AwaitingInitial(_) | SleepPhase::Cleared => {
                BTreeSet::new()
            }
        }
    }

    fn is_sleeping(&self, worker: ids::WorkerId) -> bool {
        match &self.phase {
            SleepPhase::Active(sleep) | SleepPhase::AwaitingNext(sleep) => sleep.contains(worker),
            SleepPhase::Pending(_) | SleepPhase::AwaitingInitial(_) | SleepPhase::Cleared => false,
        }
    }

    fn flush_pending(&mut self) {
        if matches!(
            self.phase,
            SleepPhase::AwaitingInitial(_) | SleepPhase::AwaitingNext(_)
        ) {
            // Without a live `record_step_access` call, never reuse prior-run footprints.
            self.phase = SleepPhase::Cleared;
        }
    }

    fn arm_awaiting_access(&mut self) {
        let phase = std::mem::replace(&mut self.phase, SleepPhase::Cleared);

        self.phase = match phase {
            SleepPhase::Pending(candidates) | SleepPhase::AwaitingInitial(candidates) => {
                SleepPhase::AwaitingInitial(candidates)
            }
            SleepPhase::Active(sleep) | SleepPhase::AwaitingNext(sleep) => {
                SleepPhase::AwaitingNext(sleep)
            }
            SleepPhase::Cleared => SleepPhase::Cleared,
        };
    }

    fn propagate(
        &mut self,
        in_prefix: bool,
        worker: ids::WorkerId,
        access: &dependence::AccessFootprint,
    ) {
        let phase = std::mem::replace(&mut self.phase, SleepPhase::Cleared);

        self.phase = match phase {
            SleepPhase::AwaitingInitial(candidates) if in_prefix => SleepPhase::Pending(candidates),
            SleepPhase::AwaitingNext(sleep) if in_prefix => SleepPhase::Active(sleep),
            SleepPhase::AwaitingInitial(candidates) => {
                SleepPhase::Active(candidates.filter_independent(worker, access))
            }
            SleepPhase::AwaitingNext(sleep) => {
                SleepPhase::Active(sleep.filter_independent(worker, access))
            }
            other => other,
        };
    }
}

/// Recorded execution steps and status counters inside [`DporPolicy`].
#[derive(Debug, Clone)]
struct RunLog {
    records: Vec<DporStepRecord>,
    preemptions_used: u32,
    sleep_status: SleepPruneStatus,
}

impl RunLog {
    const fn new() -> Self {
        Self {
            records: Vec::new(),
            preemptions_used: 0,
            sleep_status: SleepPruneStatus::Completed,
        }
    }
}

/// Per-run scheduling policy produced by [`DporExplorer::next_run`].
///
/// Replays a forced prefix, then selects the lexicographically smallest runnable worker not in
/// the active sleep set (preferring `last_worker` once an optional preemption bound is reached).
#[derive(Debug, Clone)]
pub struct DporPolicy {
    config: DporConfig,
    prefix: ForcedPrefix,
    sleep: SleepTracker,
    log: RunLog,
}

impl DporPolicy {
    /// Creates an initial policy with empty forced prefix and sleep set.
    #[must_use]
    pub fn new(config: DporConfig) -> Self {
        Self::with_branch(config, Vec::new(), SleepSet::empty())
    }

    pub(super) fn with_branch(
        config: DporConfig,
        forced_prefix: Vec<ids::WorkerId>,
        pending_sleep_candidates: SleepSet,
    ) -> Self {
        Self {
            config,
            prefix: ForcedPrefix::new(forced_prefix),
            sleep: SleepTracker::new(pending_sleep_candidates),
            log: RunLog::new(),
        }
    }

    /// Records the access footprint for a previously scheduled step and propagates active sleep.
    ///
    /// Callers must invoke this synchronously before the next [`policy::Policy::pick`] call to
    /// propagate sleep sets across steps. If omitted, the next `pick` conservatively clears both
    /// active and pending sleep sets rather than reusing potentially stale footprints.
    ///
    /// Unknown or opaque footprints also conservatively clear the active sleep set.
    pub fn record_step_access(
        &mut self,
        step: ids::StepIndex,
        worker: ids::WorkerId,
        access: dependence::AccessFootprint,
    ) {
        if let Some(record) = self
            .log
            .records
            .iter_mut()
            .rev()
            .find(|r| r.step == step && r.worker == worker)
        {
            record.access = access.clone();
        }

        if let Some(last_record) = self.log.records.last()
            && last_record.step == step
            && last_record.worker == worker
        {
            self.sleep
                .propagate(self.prefix.in_prefix(), worker, &access);
        }
    }

    /// Materializes a [`DporRunTrace`] by overlaying `accesses` onto recorded steps.
    ///
    /// Carries this policy's branch metadata so [`DporExplorer::finish_run`] remains safe even
    /// when traces are submitted out of order.
    #[must_use]
    pub fn build_trace(&self, accesses: &[dependence::StepAccessRecord]) -> DporRunTrace {
        let mut steps = self.log.records.clone();

        for entry in accesses {
            if let Some(record) = steps
                .iter_mut()
                .rev()
                .find(|r| r.step == entry.step && r.worker == entry.worker)
            {
                record.access = entry.access.clone();
            }
        }

        DporRunTrace {
            steps,
            sleep_status: self.log.sleep_status,
            forced_prefix: self.prefix.workers.clone(),
            sleep_candidates: self.sleep.initial_candidates.clone(),
        }
    }

    /// Returns the number of preemptions taken during this run so far.
    #[must_use]
    pub const fn preemptions_used(&self) -> u32 {
        self.log.preemptions_used
    }

    /// Returns whether this run terminated due to sleep-set pruning.
    #[must_use]
    pub const fn sleep_status(&self) -> SleepPruneStatus {
        self.log.sleep_status
    }

    /// Returns the workers currently held in the active sleep set.
    #[must_use]
    pub fn sleep_set(&self) -> BTreeSet<ids::WorkerId> {
        self.sleep.active_workers()
    }

    fn select_post_prefix(
        &self,
        runnable: &coordinator::NonEmptyWorkers,
        last_worker: Option<ids::WorkerId>,
    ) -> Option<ids::WorkerId> {
        if let Some(bound) = self.config.max_preemptions
            && self.log.preemptions_used >= bound.get()
            && let Some(prev) = last_worker
            && runnable.contains(prev)
            && !self.sleep.is_sleeping(prev)
        {
            return Some(prev);
        }

        runnable
            .iter()
            .copied()
            .find(|&w| !self.sleep.is_sleeping(w))
    }
}

impl policy::Policy for DporPolicy {
    fn exploration_mode(&self) -> policy::ExplorationMode {
        policy::ExplorationMode::BoundedExhaustive
    }

    fn on_worker_registered(&mut self, _worker: ids::WorkerId) {}

    fn pick(
        &mut self,
        step: ids::StepIndex,
        runnable: &coordinator::NonEmptyWorkers,
        last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, error::CoreError> {
        if self.log.records.len() >= self.config.max_steps.get() {
            return Err(error::CoreError::MaxStepsExceeded {
                max_steps: self.config.max_steps.get(),
            });
        }

        self.sleep.flush_pending();

        let chosen = if let Some(forced) = self.prefix.advance(runnable)? {
            forced
        } else {
            let Some(picked) = self.select_post_prefix(runnable, last_worker) else {
                self.log.sleep_status = SleepPruneStatus::SleepPruned;

                return Err(error::CoreError::SleepSetPruned);
            };

            picked
        };

        if let Some(prev) = last_worker
            && prev != chosen
            && runnable.contains(prev)
        {
            self.log.preemptions_used = self.log.preemptions_used.saturating_add(1);
        }

        self.log.records.push(DporStepRecord {
            step,
            worker: chosen,
            enabled: runnable.clone(),
            access: dependence::AccessFootprint::opaque(),
        });

        self.sleep.arm_awaiting_access();

        Ok(chosen)
    }

    fn on_step_access(
        &mut self,
        step: ids::StepIndex,
        worker: ids::WorkerId,
        access: &dependence::AccessFootprint,
    ) {
        self.record_step_access(step, worker, access.clone());
    }

    fn expected_step(&self) -> policy::ExpectedStep {
        if let Some(next) = self.prefix.next_forced() {
            policy::ExpectedStep::Strict { next: Some(next) }
        } else {
            policy::ExpectedStep::Any
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::Policy as _;

    fn write_lock(oid: u32) -> dependence::AccessFootprint {
        dependence::AccessFootprint::from_locks([dependence::RelationLock {
            relation: dependence::RelationOid(oid),
            mode: dependence::PgLockMode::RowExclusive,
            grant: dependence::LockGrantState::Granted,
        }])
    }

    #[test]
    fn sleep_set_survives_multiple_independent_post_prefix_steps() {
        let w0 = ids::WorkerId(0);
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let runnable = coordinator::NonEmptyWorkers::new([w0, w1, w2]).unwrap();
        let candidates = SleepSet::from_map(BTreeMap::from([(w1, write_lock(1))]));

        let mut policy = DporPolicy::with_branch(
            DporConfig::new(NonZeroUsize::new(8).unwrap()),
            vec![w0],
            candidates,
        );

        // Forced prefix step seeds the sleep set with w1 (relation 1) after w0 touches relation 2.
        let picked0 = policy.pick(ids::StepIndex(0), &runnable, None).unwrap();
        assert_eq!(picked0, w0);
        policy.record_step_access(ids::StepIndex(0), w0, write_lock(2));
        assert_eq!(policy.sleep_set(), BTreeSet::from([w1]));

        // Two subsequent independent post-prefix steps must retain w1 in the sleep set.
        let picked1 = policy.pick(ids::StepIndex(1), &runnable, Some(w0)).unwrap();
        assert_eq!(picked1, w0);
        policy.record_step_access(ids::StepIndex(1), w0, write_lock(3));
        assert_eq!(policy.sleep_set(), BTreeSet::from([w1]));

        let picked2 = policy.pick(ids::StepIndex(2), &runnable, Some(w0)).unwrap();
        assert_eq!(picked2, w0);
        policy.record_step_access(ids::StepIndex(2), w0, write_lock(4));
        assert_eq!(policy.sleep_set(), BTreeSet::from([w1]));

        // A conflicting step on relation 1 removes w1 from the sleep set.
        let picked3 = policy.pick(ids::StepIndex(3), &runnable, Some(w0)).unwrap();
        assert_eq!(picked3, w0);
        policy.record_step_access(ids::StepIndex(3), w0, write_lock(1));
        assert!(policy.sleep_set().is_empty());
    }

    #[test]
    fn expected_step_tracks_forced_prefix_cursor() {
        let w0 = ids::WorkerId(0);
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let runnable = coordinator::NonEmptyWorkers::new([w0, w1]).unwrap();
        let mut policy = DporPolicy::with_branch(
            DporConfig::new(NonZeroUsize::new(8).unwrap()),
            vec![w1, w0],
            SleepSet::empty(),
        );

        assert_eq!(
            policy.expected_step(),
            policy::ExpectedStep::Strict { next: Some(w1) }
        );
        assert_eq!(policy.pick(ids::StepIndex(0), &runnable, None).unwrap(), w1);
        assert_eq!(
            policy.expected_step(),
            policy::ExpectedStep::Strict { next: Some(w0) }
        );
        assert_eq!(
            policy.pick(ids::StepIndex(1), &runnable, Some(w1)).unwrap(),
            w0
        );
        assert_eq!(policy.expected_step(), policy::ExpectedStep::Any);

        let empty = DporPolicy::new(DporConfig::new(NonZeroUsize::new(4).unwrap()));
        assert_eq!(empty.expected_step(), policy::ExpectedStep::Any);

        let mut nested = policy::scripted::Scripted::with_fallback(
            vec![w2],
            DporPolicy::with_branch(
                DporConfig::new(NonZeroUsize::new(8).unwrap()),
                vec![w1],
                SleepSet::empty(),
            ),
        );
        assert_eq!(
            nested.expected_step(),
            policy::ExpectedStep::Strict { next: Some(w2) }
        );
        let runnable_with_w2 = coordinator::NonEmptyWorkers::new([w0, w1, w2]).unwrap();
        assert_eq!(
            nested
                .pick(ids::StepIndex(0), &runnable_with_w2, None)
                .unwrap(),
            w2
        );
        assert_eq!(
            nested.expected_step(),
            policy::ExpectedStep::Strict { next: Some(w1) }
        );
        assert_eq!(
            nested
                .pick(ids::StepIndex(1), &runnable_with_w2, Some(w2))
                .unwrap(),
            w1
        );
        assert_eq!(nested.expected_step(), policy::ExpectedStep::Any);
    }
}
