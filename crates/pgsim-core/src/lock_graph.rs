//! Deterministic wait-for graph, validated wait cycles, and cascade wakeup drain queue.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{coordinator, error, ids};

/// Non-empty directed cycle of workers waiting on one another (`c[i]` waits on `c[(i+1) % len]`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WaitCycle(Vec<ids::WorkerId>);

impl WaitCycle {
    /// Validates and wraps a non-empty simple wait cycle with distinct vertices.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::EmptyWaitCycle`] if `cycle` is empty,
    /// [`error::CoreError::SelfWaitCycle`] if `cycle` contains a single worker waiting on itself,
    /// or [`error::CoreError::DuplicateWaitCycleWorker`] if any worker appears more than once.
    pub fn new(cycle: Vec<ids::WorkerId>) -> Result<Self, error::CoreError> {
        if cycle.is_empty() {
            return Err(error::CoreError::EmptyWaitCycle);
        }

        if cycle.len() == 1 {
            return Err(error::CoreError::SelfWaitCycle { worker: cycle[0] });
        }

        let mut seen = BTreeSet::new();

        for &worker in &cycle {
            if !seen.insert(worker) {
                return Err(error::CoreError::DuplicateWaitCycleWorker { worker });
            }
        }

        Ok(Self(cycle))
    }

    /// Returns the cycle members in wait-edge order.
    #[must_use]
    pub fn as_slice(&self) -> &[ids::WorkerId] {
        &self.0
    }

    /// Iterates over cycle members in wait-edge order.
    #[must_use = "iterators are lazy and do nothing unless consumed"]
    pub fn iter(&self) -> std::slice::Iter<'_, ids::WorkerId> {
        self.0.iter()
    }

    /// Returns the number of workers in the cycle (always `>= 2`).
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Always returns `false` because [`WaitCycle`] cannot be constructed empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Consumes the cycle and returns its backing vector.
    #[must_use]
    pub fn into_vec(self) -> Vec<ids::WorkerId> {
        self.0
    }
}

impl AsRef<[ids::WorkerId]> for WaitCycle {
    fn as_ref(&self) -> &[ids::WorkerId] {
        self.as_slice()
    }
}

impl fmt::Display for WaitCycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(first) = self.0.first() {
            for worker in &self.0 {
                write!(f, "{worker} -> ")?;
            }

            write!(f, "{first}")?;
        }

        Ok(())
    }
}

impl IntoIterator for WaitCycle {
    type Item = ids::WorkerId;
    type IntoIter = std::vec::IntoIter<ids::WorkerId>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a WaitCycle {
    type Item = &'a ids::WorkerId;
    type IntoIter = std::slice::Iter<'a, ids::WorkerId>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl Serialize for WaitCycle {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for WaitCycle {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = Vec::<ids::WorkerId>::deserialize(deserializer)?;

        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for WaitCycle {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("WaitCycle")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let item = generator.subschema_for::<ids::WorkerId>();

        schemars::json_schema!({
            "type": "array",
            "items": item,
            "minItems": 2
        })
    }
}

/// Snapshot of blocking edges observed for a single waiting worker (e.g. from `pg_blocking_pids`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockerObservation {
    /// Worker currently waiting for locks.
    pub waiter: ids::WorkerId,
    /// Non-empty deduplicated set of workers currently blocking `waiter`.
    pub blockers: coordinator::NonEmptyWorkers,
}

impl BlockerObservation {
    /// Constructs a validated blocker observation rejecting self-blocking edges.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::SelfBlockingEdge`] if `blockers` contains `waiter`.
    pub fn new(
        waiter: ids::WorkerId,
        blockers: coordinator::NonEmptyWorkers,
    ) -> Result<Self, error::CoreError> {
        if blockers.contains(waiter) {
            return Err(error::CoreError::SelfBlockingEdge { worker: waiter });
        }

        Ok(Self { waiter, blockers })
    }
}

/// Deterministic wait-for graph backed by ordered maps and sets.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct LockGraph {
    waits: BTreeMap<ids::WorkerId, BTreeSet<ids::WorkerId>>,
}

impl LockGraph {
    /// Creates an empty wait-for graph.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Replaces the recorded blockers for `observation.waiter`.
    pub fn record_wait(&mut self, observation: BlockerObservation) {
        let blockers: BTreeSet<ids::WorkerId> = observation.blockers.into_iter().collect();

        self.waits.insert(observation.waiter, blockers);
    }

    /// Removes any outgoing wait edges recorded for `waiter`.
    pub fn clear_waiter(&mut self, waiter: ids::WorkerId) {
        self.waits.remove(&waiter);
    }

    /// Removes `holder` from every waiter's blocker set and returns newly unblocked waiters.
    ///
    /// Returned worker IDs are sorted in ascending [`ids::WorkerId`] order.
    pub fn release_holder(&mut self, holder: ids::WorkerId) -> Vec<ids::WorkerId> {
        let mut unblocked = Vec::new();

        for (&waiter, blockers) in &mut self.waits {
            if blockers.remove(&holder) && blockers.is_empty() {
                unblocked.push(waiter);
            }
        }

        for &waiter in &unblocked {
            self.waits.remove(&waiter);
        }

        unblocked
    }

    /// Returns the workers currently blocking `waiter` in sorted order.
    #[must_use]
    pub fn blockers_of(&self, waiter: ids::WorkerId) -> Vec<ids::WorkerId> {
        self.waits
            .get(&waiter)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Returns the workers currently blocked on `holder` in sorted order.
    #[must_use]
    pub fn waiters_of(&self, holder: ids::WorkerId) -> Vec<ids::WorkerId> {
        self.waits
            .iter()
            .filter_map(|(&waiter, blockers)| blockers.contains(&holder).then_some(waiter))
            .collect()
    }

    /// Returns `true` if `waiter` has at least one recorded blocker.
    #[must_use]
    pub fn is_blocked(&self, waiter: ids::WorkerId) -> bool {
        self.waits.get(&waiter).is_some_and(|set| !set.is_empty())
    }

    /// Searches deterministically for a directed wait-for cycle.
    ///
    /// When a cycle exists, it is rotated so its smallest [`ids::WorkerId`] appears first while
    /// preserving directed wait edges `c[i] -> c[(i+1) % len]`.
    #[must_use]
    pub fn find_cycle(&self) -> Option<WaitCycle> {
        let mut visited = BTreeSet::new();
        let mut on_stack = BTreeSet::new();
        let mut stack = Vec::new();

        for &start in self.waits.keys() {
            if visited.contains(&start) {
                continue;
            }

            if let Some(cycle) = self.dfs(start, &mut visited, &mut on_stack, &mut stack) {
                return Some(cycle);
            }
        }

        None
    }

    fn dfs(
        &self,
        node: ids::WorkerId,
        visited: &mut BTreeSet<ids::WorkerId>,
        on_stack: &mut BTreeSet<ids::WorkerId>,
        stack: &mut Vec<ids::WorkerId>,
    ) -> Option<WaitCycle> {
        visited.insert(node);
        on_stack.insert(node);
        stack.push(node);

        if let Some(neighbors) = self.waits.get(&node) {
            for &next in neighbors {
                if !visited.contains(&next) {
                    if let Some(cycle) = self.dfs(next, visited, on_stack, stack) {
                        return Some(cycle);
                    }
                } else if on_stack.contains(&next)
                    && let Some(pos) = stack.iter().position(|&w| w == next)
                {
                    let mut cycle = stack[pos..].to_vec();

                    Self::rotate_to_min(&mut cycle);

                    return WaitCycle::new(cycle).ok();
                }
            }
        }

        stack.pop();
        on_stack.remove(&node);

        None
    }

    fn rotate_to_min(cycle: &mut [ids::WorkerId]) {
        if let Some((min_idx, _)) = cycle.iter().enumerate().min_by_key(|(_, id)| **id) {
            cycle.rotate_left(min_idx);
        }
    }
}

/// FIFO drain queue for waiters unblocked when a lock holder releases or terminates.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CascadeDrain {
    queue: VecDeque<ids::WorkerId>,
    queued: BTreeSet<ids::WorkerId>,
    wakeup_order: Vec<ids::WorkerId>,
}

impl CascadeDrain {
    /// Creates an empty cascade drain queue.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueues `waiter` for wakeup polling if it is not already queued.
    pub fn enqueue(&mut self, waiter: ids::WorkerId) {
        if self.queued.insert(waiter) {
            self.queue.push_back(waiter);
        }
    }

    /// Returns the next waiter to poll without removing it from the queue.
    #[must_use]
    pub fn next_to_poll(&self) -> Option<ids::WorkerId> {
        self.queue.front().copied()
    }

    /// Returns the pending waiter queue in FIFO poll order.
    #[must_use]
    pub const fn pending(&self) -> &VecDeque<ids::WorkerId> {
        &self.queue
    }

    /// Marks `waiter` as observed ready and appends it to the wakeup order when it was queued.
    pub fn record_ready(&mut self, waiter: ids::WorkerId) {
        if self.queued.remove(&waiter) {
            self.queue.retain(|&w| w != waiter);
            self.wakeup_order.push(waiter);
        }
    }

    /// Removes `waiter` from the pending drain queue after observing that it re-blocked.
    pub fn record_reblocked(&mut self, waiter: ids::WorkerId) {
        if self.queued.remove(&waiter) {
            self.queue.retain(|&w| w != waiter);
        }
    }

    /// Returns `true` when no unblocked waiters remain to be polled.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Returns the deterministic order in which waiters were observed ready.
    #[must_use]
    pub fn wakeup_order(&self) -> &[ids::WorkerId] {
        &self.wakeup_order
    }
}
