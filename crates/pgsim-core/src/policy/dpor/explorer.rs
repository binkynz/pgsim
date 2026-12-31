//! Stateful prefix-tree DPOR explorer implementing Flanagan & Godefroid (POPL 2005).

use std::collections::{BTreeMap, BTreeSet};

use crate::{ids, policy::dpor};

#[derive(Debug, Clone, Default)]
struct DporNode {
    enabled: BTreeSet<ids::WorkerId>,
    backtrack: BTreeSet<ids::WorkerId>,
    done: BTreeSet<ids::WorkerId>,
    sleep_at_node: Option<dpor::SleepSet>,
    observed_access: BTreeMap<ids::WorkerId, dpor::dependence::AccessFootprint>,
    /// Cached preemption count consumed along the path reaching this node.
    preemptions_used: Option<u32>,
}

impl DporNode {
    fn is_sleeping(&self, worker: ids::WorkerId) -> bool {
        self.sleep_at_node
            .as_ref()
            .is_some_and(|set| set.contains(worker))
    }
}

/// Execution and pruning counters tracked by [`DporExplorer`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct DporStats {
    runs_started: usize,
    runs_completed: usize,
    pruned_branches: usize,
    diverged_branches: usize,
}

/// Stateful lock-driven DPOR search tree implementing Flanagan & Godefroid (POPL 2005).
///
/// Keyed by exact execution prefixes so every visited state forms a tree with unique sleep sets
/// and conservative merged access footprints. Branch metadata (`forced_prefix` and initial sleep
/// candidates) travels on each [`dpor::DporPolicy`] and [`dpor::DporRunTrace`], so finishing traces
/// out of order or starting multiple policies concurrently cannot corrupt another branch's sleep
/// set.
///
/// Footprint determinism contract: callers are expected to supply consistent footprints for a
/// given schedule prefix (or [`dpor::dependence::AccessFootprint::opaque`] when a step's accessed
/// relations vary with state or choices).
#[derive(Debug, Clone)]
pub struct DporExplorer {
    config: dpor::DporConfig,
    nodes: BTreeMap<Vec<ids::WorkerId>, DporNode>,
    stats: DporStats,
}

impl DporExplorer {
    /// Creates a new DPOR explorer bounded by `config`.
    #[must_use]
    pub fn new(config: dpor::DporConfig) -> Self {
        Self {
            config,
            nodes: BTreeMap::new(),
            stats: DporStats::default(),
        }
    }

    /// Returns the next [`dpor::DporPolicy`] to execute, or `None` when exploration is complete or
    /// capped.
    #[must_use]
    pub fn next_run(&mut self) -> Option<dpor::DporPolicy> {
        if self.stats.runs_started >= self.config.max_runs.get() {
            return None;
        }

        if self.stats.runs_started == 0 {
            self.stats.runs_started += 1;

            let root = self.nodes.entry(Vec::new()).or_default();

            root.sleep_at_node = Some(dpor::SleepSet::empty());

            return Some(dpor::DporPolicy::new(self.config));
        }

        let (prefix, worker) = self.find_next_backtrack()?;
        let pending_sleep = self.collect_sleep_candidates(&prefix, worker);

        if let Some(node) = self.nodes.get_mut(&prefix) {
            node.done.insert(worker);
        }

        let mut forced_prefix = prefix;

        forced_prefix.push(worker);
        self.stats.runs_started += 1;

        Some(dpor::DporPolicy::with_branch(
            self.config,
            forced_prefix,
            pending_sleep,
        ))
    }

    /// Records a finished or sleep-pruned run trace and updates backtrack sets for races.
    pub fn finish_run(&mut self, trace: dpor::DporRunTrace) {
        self.record_trace_nodes(&trace);

        if matches!(trace.sleep_status(), dpor::SleepPruneStatus::SleepPruned) {
            self.stats.pruned_branches += 1;

            return;
        }

        self.stats.runs_completed += 1;
        self.add_race_backtracks(trace.steps());
    }

    /// Records a branch that terminated due to schedule divergence without adding race backtracks
    /// or incrementing [`Self::pruned_branches`].
    pub const fn record_diverged_run(&mut self) {
        self.stats.diverged_branches = self.stats.diverged_branches.saturating_add(1);
    }

    /// Returns the number of runs started by [`Self::next_run`].
    #[must_use]
    pub const fn runs_started(&self) -> usize {
        self.stats.runs_started
    }

    /// Returns the number of runs completed without sleep-set pruning or divergence.
    #[must_use]
    pub const fn runs_completed(&self) -> usize {
        self.stats.runs_completed
    }

    /// Returns the number of branches pruned by the active sleep set.
    #[must_use]
    pub const fn pruned_branches(&self) -> usize {
        self.stats.pruned_branches
    }

    /// Returns the number of branches recorded as diverged via [`Self::record_diverged_run`].
    #[must_use]
    pub const fn diverged_branches(&self) -> usize {
        self.stats.diverged_branches
    }

    /// Returns the number of visited prefix nodes in the DPOR search tree.
    #[must_use]
    pub fn visited_nodes(&self) -> usize {
        self.nodes.len()
    }

    /// Returns the explorer's configuration.
    #[must_use]
    pub const fn config(&self) -> dpor::DporConfig {
        self.config
    }

    fn is_schedulable_backtrack(
        &self,
        prefix: &[ids::WorkerId],
        node: &DporNode,
        worker: ids::WorkerId,
    ) -> bool {
        !node.done.contains(&worker)
            && !node.is_sleeping(worker)
            && self.within_preemption_bound(prefix, worker, &node.enabled)
    }

    fn find_next_backtrack(&self) -> Option<(Vec<ids::WorkerId>, ids::WorkerId)> {
        let mut best: Option<(Vec<ids::WorkerId>, ids::WorkerId)> = None;

        for (prefix, node) in &self.nodes {
            let Some(&candidate) = node
                .backtrack
                .iter()
                .find(|&&w| self.is_schedulable_backtrack(prefix, node, w))
            else {
                continue;
            };

            let replace = match &best {
                None => true,
                Some((best_prefix, _)) => prefix.len() >= best_prefix.len(),
            };

            if replace {
                best = Some((prefix.clone(), candidate));
            }
        }

        best
    }

    fn preemptions_at(&self, prefix: &[ids::WorkerId]) -> u32 {
        if let Some(cached) = self
            .nodes
            .get(prefix)
            .and_then(|node| node.preemptions_used)
        {
            return cached;
        }

        let mut used = 0u32;

        for idx in 1..prefix.len() {
            let prev = prefix[idx - 1];
            let curr = prefix[idx];

            if prev == curr {
                continue;
            }

            let prev_was_enabled = self
                .nodes
                .get(&prefix[..idx])
                .is_some_and(|node| node.enabled.contains(&prev));

            if prev_was_enabled {
                used = used.saturating_add(1);
            }
        }

        used
    }

    fn within_preemption_bound(
        &self,
        prefix: &[ids::WorkerId],
        next_worker: ids::WorkerId,
        enabled_at_prefix: &BTreeSet<ids::WorkerId>,
    ) -> bool {
        let Some(bound) = self.config.max_preemptions else {
            return true;
        };

        let mut used = self.preemptions_at(prefix);

        if let Some(&prev) = prefix.last()
            && prev != next_worker
            && enabled_at_prefix.contains(&prev)
        {
            used = used.saturating_add(1);
        }

        used <= bound.get()
    }

    fn collect_sleep_candidates(
        &self,
        prefix: &[ids::WorkerId],
        chosen: ids::WorkerId,
    ) -> dpor::SleepSet {
        // Under a preemption bound, deferring a sibling's independent first step can mask a
        // within-bound schedule whose equivalent reordered trace requires extra preemptions.
        if self.config.max_preemptions.is_some() {
            return dpor::SleepSet::empty();
        }

        let Some(node) = self.nodes.get(prefix) else {
            return dpor::SleepSet::empty();
        };

        let mut candidates = node
            .sleep_at_node
            .clone()
            .unwrap_or_else(dpor::SleepSet::empty);

        for &sibling in &node.done {
            if sibling == chosen {
                continue;
            }

            if let Some(fp) = node.observed_access.get(&sibling) {
                candidates.insert_or_merge(sibling, fp);
            }
        }

        candidates
    }

    fn record_trace_nodes(&mut self, trace: &dpor::DporRunTrace) {
        let steps = trace.steps();
        let forced_prefix = trace.forced_prefix();
        let mut prefix = Vec::with_capacity(steps.len());
        let mut used_preemptions = 0u32;

        for (idx, step) in steps.iter().enumerate() {
            let node = self.nodes.entry(prefix.clone()).or_default();

            node.enabled.extend(step.enabled.iter().copied());
            node.done.insert(step.worker);
            node.backtrack.insert(step.worker);

            if idx > 0 {
                let prev = steps[idx - 1].worker;
                if prev != step.worker && node.enabled.contains(&prev) {
                    used_preemptions = used_preemptions.saturating_add(1);
                }
            }

            node.preemptions_used = Some(used_preemptions);

            match node.observed_access.get_mut(&step.worker) {
                Some(existing) => existing.merge(&step.access),
                None => {
                    node.observed_access
                        .insert(step.worker, step.access.clone());
                }
            }

            prefix.push(step.worker);
        }

        let forced_len = forced_prefix.len();
        let matches_forced = forced_len > 0
            && steps.len() >= forced_len
            && steps
                .iter()
                .take(forced_len)
                .map(|s| s.worker)
                .eq(forced_prefix.iter().copied());

        if matches_forced {
            let child_node = self.nodes.entry(forced_prefix.to_vec()).or_default();

            if child_node.sleep_at_node.is_none() {
                let last_step = &steps[forced_len - 1];

                child_node.sleep_at_node = Some(
                    trace
                        .sleep_candidates()
                        .clone()
                        .filter_independent(last_step.worker, &last_step.access),
                );
            }
        }
    }

    fn add_race_backtracks(&mut self, steps: &[dpor::DporStepRecord]) {
        let len = steps.len();

        if len < 2 {
            return;
        }

        let hb = dpor::race::HappensBefore::new(steps);

        for j in 1..len {
            let p_j = steps[j].worker;

            for i in hb.racing_ancestors(steps, j) {
                self.record_single_race(steps, &hb, i, j, p_j);
            }
        }
    }

    fn record_single_race(
        &mut self,
        steps: &[dpor::DporStepRecord],
        hb: &dpor::race::HappensBefore,
        i: usize,
        j: usize,
        p_j: ids::WorkerId,
    ) {
        let prefix: Vec<ids::WorkerId> = steps[..i].iter().map(|s| s.worker).collect();
        let p_i = steps[i].worker;
        let (enabled_i, initial_set, sleep_at_i, remaining, done_workers, backtrack_candidates) = {
            let node = self.nodes.entry(prefix.clone()).or_default();
            let enabled_i: BTreeSet<ids::WorkerId> = node
                .enabled
                .iter()
                .copied()
                .chain(steps[i].enabled.iter().copied())
                .collect();
            let initial_set: BTreeSet<ids::WorkerId> = enabled_i
                .iter()
                .copied()
                .filter(|&q| {
                    q != p_i
                        && (q == p_j
                            || ((i + 1)..=j)
                                .any(|k| steps[k].worker == q && (k == j || hb.is_ordered(k, j))))
                })
                .collect();
            let done_workers = node.done.clone();
            let backtrack_candidates: Vec<ids::WorkerId> = initial_set
                .iter()
                .copied()
                .filter(|&q| node.backtrack.contains(&q) && !node.is_sleeping(q))
                .collect();
            let remaining: Vec<_> = enabled_i
                .iter()
                .copied()
                .filter(|q| !node.done.contains(q) && !node.is_sleeping(*q))
                .collect();
            let sleep_at_i = node
                .sleep_at_node
                .clone()
                .unwrap_or_else(dpor::SleepSet::empty);

            (
                enabled_i,
                initial_set,
                sleep_at_i,
                remaining,
                done_workers,
                backtrack_candidates,
            )
        };

        let already_covered = initial_set.iter().any(|&q| done_workers.contains(&q))
            || backtrack_candidates
                .iter()
                .any(|&q| self.within_preemption_bound(&prefix, q, &enabled_i));

        if already_covered {
            return;
        }

        let non_sleeping_init: Vec<ids::WorkerId> = initial_set
            .iter()
            .copied()
            .filter(|q| !sleep_at_i.contains(*q))
            .collect();

        if let Some(preferred) = non_sleeping_init
            .iter()
            .copied()
            .find(|&q| self.within_preemption_bound(&prefix, q, &enabled_i))
        {
            if let Some(node) = self.nodes.get_mut(&prefix) {
                node.backtrack.insert(preferred);
            }

            return;
        }

        self.insert_fallback_backtracks(&prefix, &enabled_i, non_sleeping_init, remaining);
    }

    fn insert_fallback_backtracks(
        &mut self,
        prefix: &[ids::WorkerId],
        enabled_i: &BTreeSet<ids::WorkerId>,
        non_sleeping_init: Vec<ids::WorkerId>,
        remaining: Vec<ids::WorkerId>,
    ) {
        let fallback_candidates = if non_sleeping_init.is_empty() {
            let mut inserted_direct = false;

            for &candidate in &remaining {
                if self.within_preemption_bound(prefix, candidate, enabled_i) {
                    if let Some(node) = self.nodes.get_mut(prefix) {
                        node.backtrack.insert(candidate);
                    }

                    inserted_direct = true;
                }
            }

            if inserted_direct {
                return;
            }

            remaining
        } else {
            // Every member of `non_sleeping_init` was already checked against the preemption bound.
            non_sleeping_init
        };

        if self.config.max_preemptions.is_some() {
            for candidate in fallback_candidates {
                self.add_preemption_fallback_backtrack(prefix, candidate);
            }
        }
    }

    fn add_preemption_fallback_backtrack(
        &mut self,
        prefix: &[ids::WorkerId],
        candidate: ids::WorkerId,
    ) {
        for pos in (0..prefix.len()).rev() {
            let ancestor = &prefix[..pos];
            let Some(node) = self.nodes.get(ancestor) else {
                continue;
            };

            if !node.enabled.contains(&candidate)
                || node.done.contains(&candidate)
                || node.is_sleeping(candidate)
            {
                continue;
            }

            if !self.within_preemption_bound(ancestor, candidate, &node.enabled) {
                continue;
            }

            let ancestor_key = ancestor.to_vec();

            if let Some(node_mut) = self.nodes.get_mut(&ancestor_key) {
                node_mut.backtrack.insert(candidate);
            }

            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator;

    #[test]
    fn collect_sleep_candidates_merges_and_drops_opaque_observed_access() {
        let w0 = ids::WorkerId(0);
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let as_1 =
            dpor::dependence::AccessFootprint::from_locks([dpor::dependence::RelationLock {
                relation: dpor::dependence::RelationOid(1),
                mode: dpor::dependence::PgLockMode::AccessShare,
                grant: dpor::dependence::LockGrantState::Granted,
            }]);
        let re_1 =
            dpor::dependence::AccessFootprint::from_locks([dpor::dependence::RelationLock {
                relation: dpor::dependence::RelationOid(1),
                mode: dpor::dependence::PgLockMode::RowExclusive,
                grant: dpor::dependence::LockGrantState::Granted,
            }]);

        let mut explorer = DporExplorer::new(dpor::DporConfig::new(
            std::num::NonZeroUsize::new(8).unwrap(),
        ));
        let node = explorer.nodes.entry(Vec::new()).or_default();

        node.done.insert(w0);
        node.done.insert(w1);
        node.sleep_at_node = Some(dpor::SleepSet::from_map(BTreeMap::from([
            (w0, as_1.clone()),
            (w1, as_1),
        ])));
        // w0 later observed a stronger lock mode; w1 later observed Opaque.
        node.observed_access.insert(w0, re_1.clone());
        node.observed_access
            .insert(w1, dpor::dependence::AccessFootprint::opaque());

        let candidates = explorer.collect_sleep_candidates(&[], w2);

        assert!(!candidates.contains(w1));
        assert!(candidates.0[&w0].conflicts_with(&re_1));
    }

    #[test]
    fn record_trace_nodes_ignores_mismatched_forced_prefix() {
        let w0 = ids::WorkerId(0);
        let w1 = ids::WorkerId(1);
        let as_2 =
            dpor::dependence::AccessFootprint::from_locks([dpor::dependence::RelationLock {
                relation: dpor::dependence::RelationOid(2),
                mode: dpor::dependence::PgLockMode::AccessShare,
                grant: dpor::dependence::LockGrantState::Granted,
            }]);
        let mut explorer = DporExplorer::new(dpor::DporConfig::new(
            std::num::NonZeroUsize::new(8).unwrap(),
        ));

        let trace = dpor::DporRunTrace {
            steps: vec![dpor::DporStepRecord {
                step: ids::StepIndex(0),
                worker: w0,
                enabled: coordinator::NonEmptyWorkers::new([w0, w1]).unwrap(),
                access: as_2.clone(),
            }],
            sleep_status: dpor::SleepPruneStatus::Completed,
            forced_prefix: vec![w1],
            sleep_candidates: dpor::SleepSet::from_map(BTreeMap::from([(w0, as_2)])),
        };

        explorer.record_trace_nodes(&trace);

        assert!(
            explorer
                .nodes
                .get(&vec![w1])
                .is_none_or(|n| n.sleep_at_node.is_none())
        );
    }

    #[test]
    fn record_single_race_skips_sleeping_workers_and_triggers_preemption_fallback() {
        let w0 = ids::WorkerId(0);
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let re_1 =
            dpor::dependence::AccessFootprint::from_locks([dpor::dependence::RelationLock {
                relation: dpor::dependence::RelationOid(1),
                mode: dpor::dependence::PgLockMode::RowExclusive,
                grant: dpor::dependence::LockGrantState::Granted,
            }]);
        let as_2 =
            dpor::dependence::AccessFootprint::from_locks([dpor::dependence::RelationLock {
                relation: dpor::dependence::RelationOid(2),
                mode: dpor::dependence::PgLockMode::AccessShare,
                grant: dpor::dependence::LockGrantState::Granted,
            }]);

        let cfg = dpor::DporConfig::new(std::num::NonZeroUsize::new(8).unwrap())
            .with_max_preemptions(Some(ids::PreemptionBound(0)));
        let mut explorer = DporExplorer::new(cfg);

        // Root node [] has w0 done, and w2 enabled/not done/not sleeping (within bound 0 at []).
        let root = explorer.nodes.entry(Vec::new()).or_default();
        root.enabled = BTreeSet::from([w0, w1, w2]);
        root.done.insert(w0);

        // Node [w0] has w1 sleeping and w2 runnable, but switching w0 -> w2 costs 1 preemption (> 0).
        let at_w0 = explorer.nodes.entry(vec![w0]).or_default();
        at_w0.enabled = BTreeSet::from([w0, w1, w2]);
        at_w0.done.insert(w0);
        at_w0.sleep_at_node = Some(dpor::SleepSet::from_map(BTreeMap::from([(
            w1,
            re_1.clone(),
        )])));

        let steps = vec![
            dpor::DporStepRecord {
                step: ids::StepIndex(0),
                worker: w0,
                enabled: coordinator::NonEmptyWorkers::new([w0, w1, w2]).unwrap(),
                access: as_2,
            },
            dpor::DporStepRecord {
                step: ids::StepIndex(1),
                worker: w0,
                enabled: coordinator::NonEmptyWorkers::new([w0, w1, w2]).unwrap(),
                access: re_1.clone(),
            },
            dpor::DporStepRecord {
                step: ids::StepIndex(2),
                worker: w1,
                enabled: coordinator::NonEmptyWorkers::new([w1, w2]).unwrap(),
                access: re_1,
            },
        ];
        let hb = dpor::race::HappensBefore::new(&steps);

        explorer.record_single_race(&steps, &hb, 1, 2, w1);

        let node_w0 = &explorer.nodes[&vec![w0]];
        assert!(!node_w0.backtrack.contains(&w1));
        assert!(!node_w0.backtrack.contains(&w2));
        // Non-sleeping w2 must be pushed to the ancestor prefix [] where bound 0 allows it.
        assert!(explorer.nodes[&Vec::new()].backtrack.contains(&w2));
    }

    #[test]
    fn record_single_race_ignores_unschedulable_backtrack_entry_for_coverage() {
        let w0 = ids::WorkerId(0);
        let w1 = ids::WorkerId(1);
        let re_1 =
            dpor::dependence::AccessFootprint::from_locks([dpor::dependence::RelationLock {
                relation: dpor::dependence::RelationOid(1),
                mode: dpor::dependence::PgLockMode::RowExclusive,
                grant: dpor::dependence::LockGrantState::Granted,
            }]);
        let as_2 =
            dpor::dependence::AccessFootprint::from_locks([dpor::dependence::RelationLock {
                relation: dpor::dependence::RelationOid(2),
                mode: dpor::dependence::PgLockMode::AccessShare,
                grant: dpor::dependence::LockGrantState::Granted,
            }]);

        let cfg = dpor::DporConfig::new(std::num::NonZeroUsize::new(8).unwrap())
            .with_max_preemptions(Some(ids::PreemptionBound(0)));
        let mut explorer = DporExplorer::new(cfg);

        // Root node [] allows starting with w1 at 0 preemptions.
        let root = explorer.nodes.entry(Vec::new()).or_default();
        root.enabled = BTreeSet::from([w0, w1]);
        root.done.insert(w0);

        // At [w0], w1 is already in backtrack, not done, and not sleeping, yet switching w0 -> w1
        // costs 1 preemption (> bound 0), so it must NOT suppress fallback backtracking to [].
        let at_w0 = explorer.nodes.entry(vec![w0]).or_default();
        at_w0.enabled = BTreeSet::from([w0, w1]);
        at_w0.done.insert(w0);
        at_w0.backtrack.insert(w1);

        let steps = vec![
            dpor::DporStepRecord {
                step: ids::StepIndex(0),
                worker: w0,
                enabled: coordinator::NonEmptyWorkers::new([w0, w1]).unwrap(),
                access: as_2,
            },
            dpor::DporStepRecord {
                step: ids::StepIndex(1),
                worker: w0,
                enabled: coordinator::NonEmptyWorkers::new([w0, w1]).unwrap(),
                access: re_1.clone(),
            },
            dpor::DporStepRecord {
                step: ids::StepIndex(2),
                worker: w1,
                enabled: coordinator::NonEmptyWorkers::new([w1]).unwrap(),
                access: re_1,
            },
        ];
        let hb = dpor::race::HappensBefore::new(&steps);

        explorer.record_single_race(&steps, &hb, 1, 2, w1);

        assert!(
            !explorer.is_schedulable_backtrack(&[w0], &explorer.nodes[&vec![w0]], w1),
            "w1 exceeds preemption bound 0 at [w0]"
        );
        assert!(
            explorer.nodes[&Vec::new()].backtrack.contains(&w1),
            "unschedulable backtrack entry at [w0] must not suppress fallback to []"
        );
    }

    #[test]
    fn record_single_race_computes_uncached_preemptions_under_bound_one() {
        let w0 = ids::WorkerId(0);
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let re_1 =
            dpor::dependence::AccessFootprint::from_locks([dpor::dependence::RelationLock {
                relation: dpor::dependence::RelationOid(1),
                mode: dpor::dependence::PgLockMode::RowExclusive,
                grant: dpor::dependence::LockGrantState::Granted,
            }]);
        let as_2 =
            dpor::dependence::AccessFootprint::from_locks([dpor::dependence::RelationLock {
                relation: dpor::dependence::RelationOid(2),
                mode: dpor::dependence::PgLockMode::AccessShare,
                grant: dpor::dependence::LockGrantState::Granted,
            }]);

        let cfg = dpor::DporConfig::new(std::num::NonZeroUsize::new(8).unwrap())
            .with_max_preemptions(Some(ids::PreemptionBound(1)));
        let mut explorer = DporExplorer::new(cfg);

        // Root [] has w0, w1, and w2 enabled; w0 already ran.
        let root = explorer.nodes.entry(Vec::new()).or_default();
        root.enabled = BTreeSet::from([w0, w1, w2]);
        root.done.insert(w0);

        // [w0] switched to w1 (1 preemption used), with w2 enabled and schedulable fallback.
        let at_w0 = explorer.nodes.entry(vec![w0]).or_default();
        at_w0.enabled = BTreeSet::from([w0, w1]);
        at_w0.done.insert(w1);

        // [w0, w1] has NO cached preemptions_used (None) and switching w1 -> w2 costs a 2nd
        // preemption (> bound 1), so backtrack w2 here must NOT suppress fallback to [].
        let at_w0_w1 = explorer.nodes.entry(vec![w0, w1]).or_default();
        at_w0_w1.enabled = BTreeSet::from([w1, w2]);
        at_w0_w1.done.insert(w1);
        at_w0_w1.backtrack.insert(w2);
        assert!(at_w0_w1.preemptions_used.is_none());

        let steps = vec![
            dpor::DporStepRecord {
                step: ids::StepIndex(0),
                worker: w0,
                enabled: coordinator::NonEmptyWorkers::new([w0, w1]).unwrap(),
                access: as_2.clone(),
            },
            dpor::DporStepRecord {
                step: ids::StepIndex(1),
                worker: w1,
                enabled: coordinator::NonEmptyWorkers::new([w0, w1]).unwrap(),
                access: as_2,
            },
            dpor::DporStepRecord {
                step: ids::StepIndex(2),
                worker: w1,
                enabled: coordinator::NonEmptyWorkers::new([w1, w2]).unwrap(),
                access: re_1.clone(),
            },
            dpor::DporStepRecord {
                step: ids::StepIndex(3),
                worker: w2,
                enabled: coordinator::NonEmptyWorkers::new([w2]).unwrap(),
                access: re_1,
            },
        ];
        let hb = dpor::race::HappensBefore::new(&steps);

        explorer.record_single_race(&steps, &hb, 2, 3, w2);

        assert!(
            explorer.nodes[&vec![w0]].backtrack.contains(&w2)
                || explorer.nodes[&Vec::new()].backtrack.contains(&w2),
            "uncached preemptions_used at [w0, w1] must not falsely suppress fallback backtracking"
        );
    }
}
