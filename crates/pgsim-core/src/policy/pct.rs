//! Probabilistic Concurrency Testing (PCT) scheduler with a spin-poller yield budget.
//!
//! Follows Burckhardt et al., *A Randomized Scheduler with Probabilistic Guarantees of Finding
//! Bugs* (ASPLOS 2010), augmented with a per-worker consecutive-step yield budget so spinning
//! workers (`SKIP LOCKED`, `pg_try_advisory_lock`) cannot starve runnable siblings.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
};

use rand_chacha::{ChaCha8Rng, rand_core::Rng};

use crate::{coordinator, error, ids, policy};

/// Reusable PCT tuning options grouping preemption bound and spin-poller yield budget.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PctOptions {
    /// Number of priority-change points (preemptions) sampled across a run.
    pub max_preemptions: ids::PreemptionBound,
    /// Maximum consecutive steps one worker may take while another worker is runnable.
    pub yield_budget: ids::YieldBudget,
}

impl PctOptions {
    /// Creates default PCT options.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_preemptions: ids::PreemptionBound::DEFAULT,
            yield_budget: ids::YieldBudget::DEFAULT,
        }
    }

    /// Sets the number of priority-change points sampled by PCT.
    #[must_use]
    pub fn max_preemptions(mut self, bound: impl Into<ids::PreemptionBound>) -> Self {
        self.max_preemptions = bound.into();
        self
    }

    /// Sets the consecutive-step yield budget preventing spin-poller starvation.
    #[must_use]
    pub fn yield_budget(mut self, budget: impl Into<ids::YieldBudget>) -> Self {
        self.yield_budget = budget.into();
        self
    }

    /// Materializes a [`PctConfig`] bound to `seed` with default estimated steps.
    #[must_use]
    pub const fn to_pct_config(self, seed: ids::Seed) -> PctConfig {
        PctConfig::with_params(
            seed,
            self.max_preemptions,
            ids::EstimatedSteps::DEFAULT,
            self.yield_budget,
        )
    }
}

/// Configuration controlling a [`Pct`] scheduler instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PctConfig {
    /// Seed deriving deterministic priorities and priority-change points.
    pub seed: ids::Seed,
    /// Number of priority-change points (preemptions) sampled across `1..=estimated_steps`.
    pub max_preemptions: ids::PreemptionBound,
    /// Estimated total number of scheduling steps for change-point sampling.
    pub estimated_steps: ids::EstimatedSteps,
    /// Maximum consecutive steps one worker may take while another worker is runnable.
    pub yield_budget: ids::YieldBudget,
}

impl PctConfig {
    /// Creates a configuration with the given seed and crate defaults.
    #[must_use]
    pub const fn new(seed: ids::Seed) -> Self {
        Self {
            seed,
            max_preemptions: ids::PreemptionBound::DEFAULT,
            estimated_steps: ids::EstimatedSteps::DEFAULT,
            yield_budget: ids::YieldBudget::DEFAULT,
        }
    }

    /// Creates a configuration specifying all PCT parameters explicitly.
    #[must_use]
    pub const fn with_params(
        seed: ids::Seed,
        max_preemptions: ids::PreemptionBound,
        estimated_steps: ids::EstimatedSteps,
        yield_budget: ids::YieldBudget,
    ) -> Self {
        Self {
            seed,
            max_preemptions,
            estimated_steps,
            yield_budget,
        }
    }
}

/// Deterministic priority rank assigned to a worker inside [`Pct`].
///
/// Ordered lexicographically by [`Self::epoch`] (lower epochs demote preempted or yielded
/// workers) and then random [`Self::weight`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PriorityRank {
    /// Priority epoch; initialized to `0` and decremented on preemption or yield.
    pub epoch: i64,
    /// Random tie-breaker drawn from the PCT seed RNG.
    pub weight: u64,
}

/// Non-empty consecutive completed-step streak for a single worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct WorkerStreak {
    worker: ids::WorkerId,
    steps: NonZeroUsize,
}

impl WorkerStreak {
    const fn start(worker: ids::WorkerId) -> Self {
        Self {
            worker,
            steps: NonZeroUsize::MIN,
        }
    }

    const fn increment(self) -> Self {
        Self {
            worker: self.worker,
            steps: self.steps.saturating_add(1),
        }
    }
}

/// Deterministic priority-based PCT policy with consecutive-step yield rotation.
#[derive(Debug, Clone)]
pub struct Pct {
    config: PctConfig,
    rng: ChaCha8Rng,
    priorities: BTreeMap<ids::WorkerId, PriorityRank>,
    change_points: BTreeSet<ids::StepIndex>,
    next_low_epoch: i64,
    streak: Option<WorkerStreak>,
}

impl Pct {
    /// Builds a [`Pct`] policy and samples its priority-change points deterministically.
    #[must_use]
    pub fn new(config: PctConfig) -> Self {
        let mut rng = config.seed.into_rng();
        let change_points = Self::sample_change_points(&mut rng, config);

        Self {
            config,
            rng,
            priorities: BTreeMap::new(),
            change_points,
            next_low_epoch: 0,
            streak: None,
        }
    }

    /// Returns the configuration used to build this policy.
    #[must_use]
    pub const fn config(&self) -> PctConfig {
        self.config
    }

    /// Returns the remaining unconsumed priority-change step indices.
    #[must_use]
    pub const fn change_points(&self) -> &BTreeSet<ids::StepIndex> {
        &self.change_points
    }

    /// Returns the worker tracked for consecutive completed steps, if any.
    #[must_use]
    pub const fn consecutive_worker(&self) -> Option<ids::WorkerId> {
        match self.streak {
            Some(streak) => Some(streak.worker),
            None => None,
        }
    }

    /// Returns the current deterministic priority rank table keyed by worker ID.
    #[must_use]
    pub const fn priorities(&self) -> &BTreeMap<ids::WorkerId, PriorityRank> {
        &self.priorities
    }

    /// Returns the consecutive completed-step count for the most recently stepped worker.
    #[must_use]
    pub const fn consecutive_steps(&self) -> usize {
        match self.streak {
            Some(streak) => streak.steps.get(),
            None => 0,
        }
    }

    fn sample_change_points(rng: &mut ChaCha8Rng, config: PctConfig) -> BTreeSet<ids::StepIndex> {
        let mut points = BTreeSet::new();
        let upper = config.estimated_steps.get();
        let count = u64::from(config.max_preemptions.get()).min(upper);

        if count == 0 {
            return points;
        }

        // Floyd's algorithm: O(count) uniform sample without replacement in 1..=upper.
        let start = upper - count + 1;

        for j in start..=upper {
            let candidate = 1 + ids::sample_u64(rng, j);

            if !points.insert(ids::StepIndex(candidate)) {
                points.insert(ids::StepIndex(j));
            }
        }

        points
    }

    fn ensure_priority(&mut self, worker: ids::WorkerId) -> PriorityRank {
        if let Some(&rank) = self.priorities.get(&worker) {
            return rank;
        }

        let rank = PriorityRank {
            epoch: 0,
            weight: self.rng.next_u64(),
        };

        self.priorities.insert(worker, rank);

        rank
    }

    fn lower_priority(&mut self, worker: ids::WorkerId) {
        self.next_low_epoch = self.next_low_epoch.saturating_sub(1);

        let rank = PriorityRank {
            epoch: self.next_low_epoch,
            weight: self.rng.next_u64(),
        };

        self.priorities.insert(worker, rank);
    }

    fn highest_priority_worker(
        &self,
        runnable: &coordinator::NonEmptyWorkers,
        exclude_a: Option<ids::WorkerId>,
        exclude_b: Option<ids::WorkerId>,
    ) -> Option<ids::WorkerId> {
        runnable
            .iter()
            .copied()
            .filter(|w| Some(*w) != exclude_a && Some(*w) != exclude_b)
            .max_by_key(|w| {
                let rank = self.priorities.get(w).copied().unwrap_or(PriorityRank {
                    epoch: 0,
                    weight: 0,
                });

                (rank, *w)
            })
    }
}

impl policy::Policy for Pct {
    fn exploration_mode(&self) -> policy::ExplorationMode {
        policy::ExplorationMode::Pct
    }

    fn on_worker_registered(&mut self, worker: ids::WorkerId) {
        let _ = self.ensure_priority(worker);
    }

    fn pick(
        &mut self,
        step: ids::StepIndex,
        runnable: &coordinator::NonEmptyWorkers,
        last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, error::CoreError> {
        for &worker in runnable {
            let _ = self.ensure_priority(worker);
        }

        let yield_excluded = if runnable.len() > 1
            && let Some(prev) = last_worker
            && runnable.contains(prev)
            && self.streak.is_some_and(|s| {
                s.worker == prev && s.steps.get() >= self.config.yield_budget.get()
            }) {
            self.lower_priority(prev);
            Some(prev)
        } else {
            None
        };

        let mut chosen = self
            .highest_priority_worker(runnable, yield_excluded, None)
            .unwrap_or_else(|| runnable.first());

        if self.change_points.remove(&step) {
            self.lower_priority(chosen);

            if runnable.len() > 1
                && let Some(alternative) =
                    self.highest_priority_worker(runnable, Some(chosen), yield_excluded)
            {
                chosen = alternative;
            }
        }

        Ok(chosen)
    }

    fn on_step_completed(&mut self, _step: ids::StepIndex, worker: ids::WorkerId) {
        self.streak = match self.streak {
            Some(s) if s.worker == worker => Some(s.increment()),
            _ => Some(WorkerStreak::start(worker)),
        };
    }
}
