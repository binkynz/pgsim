//! Deterministic cyclic round-robin scheduling policy.

use crate::{coordinator, error, ids, policy};

/// Selects runnable workers in ascending cyclic [`ids::WorkerId`] order.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RoundRobin {
    last_picked: Option<ids::WorkerId>,
}

impl RoundRobin {
    /// Creates a round-robin policy starting from the smallest runnable worker ID.
    #[must_use]
    pub const fn new() -> Self {
        Self { last_picked: None }
    }
}

impl policy::Policy for RoundRobin {
    fn exploration_mode(&self) -> policy::ExplorationMode {
        policy::ExplorationMode::ExhaustiveFaults
    }

    fn on_worker_registered(&mut self, _worker: ids::WorkerId) {}

    fn pick(
        &mut self,
        _step: ids::StepIndex,
        runnable: &coordinator::NonEmptyWorkers,
        _last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, error::CoreError> {
        let next = match self.last_picked {
            Some(prev) => runnable
                .iter()
                .copied()
                .find(|&w| w > prev)
                .unwrap_or_else(|| runnable.first()),
            None => runnable.first(),
        };

        self.last_picked = Some(next);

        Ok(next)
    }
}
