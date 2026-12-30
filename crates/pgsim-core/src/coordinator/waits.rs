//! Internal wait-for lock graph, wakeup drain queue, and auto-invalidating cycle latch.

use crate::{ids, lock_graph};

/// Encapsulated lock-wait graph, wakeup drain queue, and auto-invalidating cycle latch.
#[derive(Debug, Default, Clone)]
pub(super) struct WaitTracker {
    locks: lock_graph::LockGraph,
    drain: lock_graph::CascadeDrain,
    last_reported_cycle: Option<lock_graph::WaitCycle>,
}

impl WaitTracker {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn record_wait(&mut self, observation: lock_graph::BlockerObservation) {
        self.drain.record_reblocked(observation.waiter);
        self.locks.record_wait(observation);
        self.invalidate_cycle_if_changed();
    }

    pub(super) fn clear_waiter(&mut self, waiter: ids::WorkerId) {
        self.locks.clear_waiter(waiter);
        self.drain.record_reblocked(waiter);
        self.invalidate_cycle_if_changed();
    }

    pub(super) fn record_wakeup_ready(&mut self, waiter: ids::WorkerId) {
        self.drain.record_ready(waiter);
        self.locks.clear_waiter(waiter);
        self.invalidate_cycle_if_changed();
    }

    pub(super) fn release_holder(&mut self, holder: ids::WorkerId) -> Vec<ids::WorkerId> {
        let unblocked = self.locks.release_holder(holder);
        self.invalidate_cycle_if_changed();

        unblocked
    }

    pub(super) fn enqueue_waiter(&mut self, waiter: ids::WorkerId) {
        self.drain.enqueue(waiter);
    }

    pub(super) fn next_to_poll(&self) -> Option<ids::WorkerId> {
        self.drain.next_to_poll()
    }

    pub(super) fn observe_cycle(&mut self) -> (Option<lock_graph::WaitCycle>, bool) {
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

    pub(super) const fn locks(&self) -> &lock_graph::LockGraph {
        &self.locks
    }

    pub(super) const fn drain(&self) -> &lock_graph::CascadeDrain {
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
