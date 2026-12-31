//! Wire-coverage-guided evolutionary search policy, feedback types, and explorer state machine.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
};

use rand_chacha::{ChaCha8Rng, rand_core::Rng};
use serde::{Deserialize, Serialize};

use crate::{
    choice, coordinator, error, fault, ids, observer,
    policy::{self, pct},
};

mod corpus;
mod mutator;

pub use corpus::{Corpus, CorpusEntry, CorpusId, EvolutionInput};
pub use mutator::{MutationKind, MutationOp, Mutator, SingleMutationKind};

/// Default maximum number of iterations executed by [`CoverageExplorer`].
pub const DEFAULT_MAX_ITERATIONS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(64 - 1);

/// Default number of initial clean (zero-fault) seed iterations before mutations begin.
pub const DEFAULT_INITIAL_SEEDS: usize = 4;

/// Default maximum number of scheduled faults injected in a single mutated run.
pub const DEFAULT_MAX_FAULTS_PER_RUN: NonZeroUsize = NonZeroUsize::MIN.saturating_add(2 - 1);

/// Default upper bound on mutated PCT preemption counts.
pub const DEFAULT_MAX_PREEMPTION_BOUND: ids::PreemptionBound = ids::PreemptionBound(4);

/// Proof-carrying fault-mutation settings preventing empty fault sets paired with positive limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum FuzzFaults {
    /// Disable fault mutation completely; explore schedules and `any()` choices only.
    Disabled,
    /// Inject up to `max_per_run` faults chosen from the non-empty `kinds` set.
    Enabled {
        /// Guaranteed non-empty set of eligible fault classes.
        kinds: fault::FaultSet,
        /// Guaranteed non-zero maximum faults injected per mutated run.
        max_per_run: NonZeroUsize,
    },
}

impl FuzzFaults {
    /// Enables fault mutation up to `max_per_run` faults from `kinds`.
    #[must_use]
    pub fn up_to_per_run(max_per_run: NonZeroUsize, kinds: impl Into<fault::FaultSet>) -> Self {
        Self::Enabled {
            kinds: kinds.into(),
            max_per_run,
        }
    }

    /// Enables all built-in fault classes up to `max_per_run` faults per mutated run.
    #[must_use]
    pub const fn all_up_to(max_per_run: NonZeroUsize) -> Self {
        Self::Enabled {
            kinds: fault::FaultSet::ALL,
            max_per_run,
        }
    }

    /// Returns the maximum faults permitted per mutated run (`0` when [`Self::Disabled`]).
    #[must_use]
    pub const fn max_per_run(&self) -> usize {
        match self {
            Self::Disabled => 0,
            Self::Enabled { max_per_run, .. } => max_per_run.get(),
        }
    }

    /// Returns the non-empty [`fault::FaultSet`] when enabled, or `None` when disabled.
    #[must_use]
    pub const fn kinds(&self) -> Option<fault::FaultSet> {
        match self {
            Self::Disabled => None,
            Self::Enabled { kinds, .. } => Some(*kinds),
        }
    }
}

impl Default for FuzzFaults {
    fn default() -> Self {
        Self::all_up_to(DEFAULT_MAX_FAULTS_PER_RUN)
    }
}

/// Fault-injection mutation limits and policy configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct FaultMutationConfig {
    /// Fault classes and per-run mutation budget.
    pub faults: FuzzFaults,
    /// Isolation gating policy applied when generating faults.
    pub fault_policy: fault::FaultPolicy,
}

impl FaultMutationConfig {
    /// Creates default fault-mutation settings with all built-in fault kinds enabled under
    /// [`fault::FaultPolicy::strict`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            faults: FuzzFaults::all_up_to(DEFAULT_MAX_FAULTS_PER_RUN),
            fault_policy: fault::FaultPolicy::strict(),
        }
    }

    /// Replaces the fault-mutation mode, classes, and per-run budget.
    #[must_use]
    pub const fn with_faults(mut self, faults: FuzzFaults) -> Self {
        self.faults = faults;
        self
    }

    /// Sets the isolation gating policy applied when generating faults.
    #[must_use]
    pub const fn with_fault_policy(mut self, fault_policy: fault::FaultPolicy) -> Self {
        self.fault_policy = fault_policy;
        self
    }
}

impl Default for FaultMutationConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Schedule-mutation bounds governing PCT parameters inside [`CoverageExplorer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ScheduleMutationConfig {
    /// Upper bound on mutated PCT priority-change point counts.
    pub max_preemption_bound: ids::PreemptionBound,
    /// Upper bound on mutated spin-poller yield budgets.
    pub max_yield_budget: ids::YieldBudget,
    /// Estimated step count supplied to [`pct::Pct`] inside [`CoveragePolicy`].
    pub estimated_steps: ids::EstimatedSteps,
}

impl ScheduleMutationConfig {
    /// Creates default schedule-mutation bounds.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_preemption_bound: DEFAULT_MAX_PREEMPTION_BOUND,
            max_yield_budget: ids::YieldBudget::DEFAULT,
            estimated_steps: ids::EstimatedSteps::DEFAULT,
        }
    }

    /// Sets the upper bound on mutated PCT priority-change point counts.
    #[must_use]
    pub const fn with_max_preemption_bound(
        mut self,
        max_preemption_bound: ids::PreemptionBound,
    ) -> Self {
        self.max_preemption_bound = max_preemption_bound;
        self
    }

    /// Sets the upper bound on mutated spin-poller yield budgets.
    #[must_use]
    pub const fn with_max_yield_budget(mut self, max_yield_budget: ids::YieldBudget) -> Self {
        self.max_yield_budget = max_yield_budget;
        self
    }

    /// Sets the estimated step count supplied to [`pct::Pct`].
    #[must_use]
    pub const fn with_estimated_steps(mut self, estimated_steps: ids::EstimatedSteps) -> Self {
        self.estimated_steps = estimated_steps;
        self
    }
}

impl Default for ScheduleMutationConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Configuration governing [`CoverageExplorer`] and its mutation engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CoverageGuidedConfig {
    /// Master seed deriving deterministic corpus sampling and mutations.
    pub seed: ids::Seed,
    /// Hard cap on total inputs yielded by [`CoverageExplorer::next_input`].
    pub max_iterations: NonZeroUsize,
    /// Number of initial clean zero-fault runs used to harvest baseline sites and choices.
    pub initial_seeds: usize,
    /// Fault-injection mutation limits and policy.
    pub fault: FaultMutationConfig,
    /// PCT schedule-mutation bounds.
    pub schedule: ScheduleMutationConfig,
}

impl CoverageGuidedConfig {
    /// Creates a configuration derived from `seed` with default exploration limits and all
    /// built-in fault kinds enabled under [`fault::FaultPolicy::strict`].
    #[must_use]
    pub fn new(seed: ids::Seed) -> Self {
        Self {
            seed,
            max_iterations: DEFAULT_MAX_ITERATIONS,
            initial_seeds: DEFAULT_INITIAL_SEEDS,
            fault: FaultMutationConfig::default(),
            schedule: ScheduleMutationConfig::default(),
        }
    }

    /// Sets the maximum number of inputs yielded by [`CoverageExplorer::next_input`].
    #[must_use]
    pub const fn with_max_iterations(mut self, max_iterations: NonZeroUsize) -> Self {
        self.max_iterations = max_iterations;
        self
    }

    /// Sets the number of initial clean zero-fault runs.
    #[must_use]
    pub const fn with_initial_seeds(mut self, initial_seeds: usize) -> Self {
        self.initial_seeds = initial_seeds;
        self
    }

    /// Replaces the fault-mutation configuration.
    #[must_use]
    pub const fn with_fault(mut self, fault: FaultMutationConfig) -> Self {
        self.fault = fault;
        self
    }

    /// Replaces the schedule-mutation configuration.
    #[must_use]
    pub const fn with_schedule(mut self, schedule: ScheduleMutationConfig) -> Self {
        self.schedule = schedule;
        self
    }
}

impl Default for CoverageGuidedConfig {
    fn default() -> Self {
        Self::new(ids::Seed(0))
    }
}

/// Execution feedback reported back to [`CoverageExplorer::record_run`] after one run.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunFeedback {
    /// Wire- and trace-level coverage collected during the run.
    pub coverage: observer::CoverageSnapshot,
    /// Candidate fault sites observed in monotonic per-worker order.
    pub observed_sites: Vec<fault::FaultSite>,
    /// Deterministic `any()` choice decisions emitted during the run.
    pub observed_choices: Vec<choice::ChoiceDecision>,
    /// Unique worker identifiers observed in the run.
    pub observed_workers: BTreeSet<ids::WorkerId>,
    /// Final completed step index of the run.
    pub final_step: ids::StepIndex,
    /// Server-reported or overridden transaction isolation level active during the run.
    pub isolation: fault::IsolationLevel,
}

impl RunFeedback {
    /// Creates execution feedback from observed coverage, sites, choices, workers, final step,
    /// and isolation level.
    #[must_use]
    pub fn new(
        coverage: observer::CoverageSnapshot,
        observed_sites: Vec<fault::FaultSite>,
        observed_choices: Vec<choice::ChoiceDecision>,
        observed_workers: impl IntoIterator<Item = ids::WorkerId>,
        final_step: ids::StepIndex,
        isolation: fault::IsolationLevel,
    ) -> Self {
        Self {
            coverage,
            observed_sites,
            observed_choices,
            observed_workers: observed_workers.into_iter().collect(),
            final_step,
            isolation,
        }
    }
}

/// Scheduling policy combining [`pct::Pct`] with explicit per-step worker overrides.
///
/// Always delegates registration and completion callbacks to the inner [`pct::Pct`] instance;
/// when an override targets a worker that is not currently runnable, selection falls back
/// deterministically to [`pct::Pct`].
#[derive(Debug, Clone)]
pub struct CoveragePolicy {
    pct: pct::Pct,
    preemption_overrides: BTreeMap<ids::StepIndex, ids::WorkerId>,
}

impl CoveragePolicy {
    /// Builds a [`CoveragePolicy`] from `input` and `estimated_steps`.
    #[must_use]
    pub fn new(input: &EvolutionInput, estimated_steps: ids::EstimatedSteps) -> Self {
        let pct_cfg = pct::PctConfig::with_params(
            input.seed,
            input.max_preemptions,
            estimated_steps,
            input.yield_budget,
        );

        Self {
            pct: pct::Pct::new(pct_cfg),
            preemption_overrides: input.preemption_overrides.clone(),
        }
    }

    /// Returns a shared reference to the wrapped [`pct::Pct`] scheduler.
    #[must_use]
    pub const fn pct(&self) -> &pct::Pct {
        &self.pct
    }

    /// Returns the per-step override map configured for this run.
    #[must_use]
    pub const fn preemption_overrides(&self) -> &BTreeMap<ids::StepIndex, ids::WorkerId> {
        &self.preemption_overrides
    }
}

impl policy::Policy for CoveragePolicy {
    fn exploration_mode(&self) -> policy::ExplorationMode {
        policy::ExplorationMode::CoverageGuided
    }

    fn on_worker_registered(&mut self, worker: ids::WorkerId) {
        self.pct.on_worker_registered(worker);
    }

    fn pick(
        &mut self,
        step: ids::StepIndex,
        runnable: &coordinator::NonEmptyWorkers,
        last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, error::CoreError> {
        if let Some(&target) = self.preemption_overrides.get(&step)
            && runnable.contains(target)
        {
            return Ok(target);
        }

        self.pct.pick(step, runnable, last_worker)
    }

    fn on_step_completed(&mut self, step: ids::StepIndex, worker: ids::WorkerId) {
        self.pct.on_step_completed(step, worker);
    }
}

/// Iteration and novelty counters tracked by [`CoverageExplorer`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct ExplorerStats {
    iterations_started: usize,
    iterations_completed: usize,
    interesting_runs: usize,
}

/// Sans-IO evolutionary explorer driving wire-coverage-guided seed scheduling and mutation.
#[derive(Debug, Clone)]
pub struct CoverageExplorer {
    config: CoverageGuidedConfig,
    rng: ChaCha8Rng,
    corpus: Corpus,
    mutator: Mutator,
    stats: ExplorerStats,
}

impl CoverageExplorer {
    /// Creates a new explorer initialized from `config`.
    #[must_use]
    pub fn new(config: CoverageGuidedConfig) -> Self {
        let rng = config.seed.into_rng();
        let mutator = Mutator::new(&config);

        Self {
            config,
            rng,
            corpus: Corpus::new(),
            mutator,
            stats: ExplorerStats::default(),
        }
    }

    /// Generates the next [`EvolutionInput`], or returns `None` once
    /// [`CoverageGuidedConfig::max_iterations`] inputs have been issued.
    ///
    /// Iteration `0` is always a clean zero-fault baseline run using the configured master seed.
    pub fn next_input(&mut self) -> Option<EvolutionInput> {
        if self.stats.iterations_started >= self.config.max_iterations.get() {
            return None;
        }

        let iter_idx = self.stats.iterations_started;

        self.stats.iterations_started = self.stats.iterations_started.saturating_add(1);

        if iter_idx == 0 {
            return Some(self.clean_baseline_input());
        }

        if iter_idx < self.config.initial_seeds || self.corpus.is_empty() {
            return Some(self.sample_initial_seed());
        }

        let parent_id = self.corpus.select_parent(&mut self.rng)?;
        let parent_input = self.corpus.get(parent_id)?.input.clone();
        let partner_input = if self.corpus.len() >= 2 && (self.rng.next_u64() & 1) == 0 {
            self.corpus
                .select_secondary_parent(&mut self.rng, parent_id)
                .and_then(|id| self.corpus.get(id))
                .map(|entry| entry.input.clone())
        } else {
            None
        };
        let (child, _mutation) =
            self.mutator
                .mutate(&mut self.rng, &parent_input, partner_input.as_ref());

        Some(child)
    }

    /// Records feedback from executing `input` and returns the count of newly discovered global
    /// coverage features.
    ///
    /// Retains `input` in the corpus whenever it discovers at least one novel feature or when the
    /// corpus is still empty.
    pub fn record_run(&mut self, input: EvolutionInput, feedback: RunFeedback) -> usize {
        self.stats.iterations_completed = self.stats.iterations_completed.saturating_add(1);
        self.mutator.observe_feedback(&feedback);

        let new_features = self.corpus.merge_global_coverage(&feedback.coverage);

        if new_features > 0 || self.corpus.is_empty() {
            let _ = self.corpus.insert(input, feedback.coverage, new_features);

            if new_features > 0 {
                self.stats.interesting_runs = self.stats.interesting_runs.saturating_add(1);
            }
        }

        new_features
    }

    /// Returns the explorer configuration.
    #[must_use]
    pub const fn config(&self) -> &CoverageGuidedConfig {
        &self.config
    }

    /// Returns the union of all coverage features observed across completed runs.
    #[must_use]
    pub const fn global_coverage(&self) -> &observer::CoverageSnapshot {
        self.corpus.global_coverage()
    }

    /// Returns the retained energy-weighted corpus.
    #[must_use]
    pub const fn corpus(&self) -> &Corpus {
        &self.corpus
    }

    /// Returns the number of runs recorded via [`Self::record_run`].
    #[must_use]
    pub const fn iterations_completed(&self) -> usize {
        self.stats.iterations_completed
    }

    /// Returns the number of runs that discovered at least one novel global coverage feature.
    #[must_use]
    pub const fn interesting_runs(&self) -> usize {
        self.stats.interesting_runs
    }

    fn clean_baseline_input(&self) -> EvolutionInput {
        EvolutionInput {
            seed: self.config.seed,
            max_preemptions: ids::PreemptionBound::ZERO,
            yield_budget: self.config.schedule.max_yield_budget,
            faults: Vec::new(),
            choice_prefix: Vec::new(),
            preemption_overrides: BTreeMap::new(),
        }
    }

    fn sample_initial_seed(&mut self) -> EvolutionInput {
        let seed = ids::Seed(self.rng.next_u64());
        let preemption_upper =
            u64::from(self.config.schedule.max_preemption_bound.get()).saturating_add(1);
        let max_preemptions = ids::PreemptionBound(
            u32::try_from(ids::sample_u64(&mut self.rng, preemption_upper)).unwrap_or(0),
        );
        let yield_upper = self.config.schedule.max_yield_budget.get().max(1);
        let yield_raw = 1 + ids::sample_usize(&mut self.rng, yield_upper);
        let yield_budget =
            ids::YieldBudget::new(yield_raw).unwrap_or(self.config.schedule.max_yield_budget);

        EvolutionInput {
            seed,
            max_preemptions,
            yield_budget,
            faults: Vec::new(),
            choice_prefix: Vec::new(),
            preemption_overrides: BTreeMap::new(),
        }
    }
}
