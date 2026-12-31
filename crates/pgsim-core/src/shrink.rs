//! Decision-level scenario shrinking over `(workers, faults, preemptions, choices)`.
//!
//! Composes four stages of [`ddmin::Ddmin`] so failing runs shrink semantically valid inputs
//! rather than fragile wire-byte streams.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{choice, coordinator, error, fault, ids, policy, trace};

pub mod ddmin;

/// Oracle verdict fed back to a shrinker after evaluating a candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TestOutcome {
    /// The candidate still reproduces the target failure.
    ReproducesFailure,
    /// The candidate passed, diverged, or failed for an unrelated reason.
    PassedOrIrrelevant,
}

/// Recorded scheduling preemption point in a failing scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PreemptionPoint {
    /// Decision step index where the preemption occurred.
    pub step: ids::StepIndex,
    /// Worker dispatched next as a result of the preemption.
    pub next_worker: ids::WorkerId,
}

/// Causally valid scenario candidate ensuring every entry belongs to `workers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawShrinkCandidate")]
pub struct ShrinkCandidate {
    workers: BTreeSet<ids::WorkerId>,
    faults: Vec<fault::ScheduledFault>,
    preemptions: Vec<PreemptionPoint>,
    #[serde(default)]
    choices: Vec<choice::ChoiceDecision>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawShrinkCandidate {
    workers: BTreeSet<ids::WorkerId>,
    faults: Vec<fault::ScheduledFault>,
    preemptions: Vec<PreemptionPoint>,
    #[serde(default)]
    choices: Vec<choice::ChoiceDecision>,
}

impl TryFrom<RawShrinkCandidate> for ShrinkCandidate {
    type Error = error::CoreError;

    fn try_from(raw: RawShrinkCandidate) -> Result<Self, Self::Error> {
        ShrinkCandidate::validate(raw.workers, raw.faults, raw.preemptions, raw.choices)
    }
}

impl ShrinkCandidate {
    /// Constructs a validated candidate, rejecting any entry whose worker is absent from
    /// `workers`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::UnknownWorker`] if any fault, preemption, or choice references
    /// a worker not present in `workers`.
    pub fn new(
        workers: BTreeSet<ids::WorkerId>,
        faults: Vec<fault::ScheduledFault>,
        preemptions: Vec<PreemptionPoint>,
    ) -> Result<Self, error::CoreError> {
        Self::validate(workers, faults, preemptions, Vec::new())
    }

    /// Constructs a causally valid candidate by retaining only entries referencing `workers`.
    #[must_use]
    pub fn new_pruning(
        workers: BTreeSet<ids::WorkerId>,
        faults: Vec<fault::ScheduledFault>,
        preemptions: Vec<PreemptionPoint>,
    ) -> Self {
        Self::build(workers, faults, preemptions, Vec::new())
    }

    fn validate(
        workers: BTreeSet<ids::WorkerId>,
        faults: Vec<fault::ScheduledFault>,
        preemptions: Vec<PreemptionPoint>,
        choices: Vec<choice::ChoiceDecision>,
    ) -> Result<Self, error::CoreError> {
        for scheduled in &faults {
            if !workers.contains(&scheduled.worker) {
                return Err(error::CoreError::UnknownWorker(scheduled.worker));
            }
        }

        for preemption in &preemptions {
            if !workers.contains(&preemption.next_worker) {
                return Err(error::CoreError::UnknownWorker(preemption.next_worker));
            }
        }

        for decision in &choices {
            if !workers.contains(&decision.worker()) {
                return Err(error::CoreError::UnknownWorker(decision.worker()));
            }
        }

        Ok(Self {
            workers,
            faults,
            preemptions,
            choices,
        })
    }

    /// Extracts an initial [`ShrinkCandidate`] from a recorded [`trace::Trace`].
    ///
    /// Captures all registered workers, scheduled faults, worker-switch preemption points, and
    /// choice decisions emitted during the trace.
    #[must_use]
    pub fn from_trace(recorded: &trace::Trace) -> Self {
        let workers: BTreeSet<ids::WorkerId> = recorded.workers().iter().copied().collect();
        let faults = recorded.faults().to_vec();
        let mut preemptions = Vec::new();
        let mut prev_worker: Option<ids::WorkerId> = None;

        for event in recorded.events() {
            if let trace::TraceEvent::Step { step, worker, .. } = event {
                if let Some(prev) = prev_worker
                    && prev != *worker
                {
                    preemptions.push(PreemptionPoint {
                        step: *step,
                        next_worker: *worker,
                    });
                }

                prev_worker = Some(*worker);
            }
        }

        let choices = recorded.to_choice_decisions();

        Self::build(workers, faults, preemptions, choices)
    }

    fn build(
        workers: BTreeSet<ids::WorkerId>,
        faults: Vec<fault::ScheduledFault>,
        preemptions: Vec<PreemptionPoint>,
        choices: Vec<choice::ChoiceDecision>,
    ) -> Self {
        let filtered_faults = faults
            .into_iter()
            .filter(|f| workers.contains(&f.worker))
            .collect();
        let filtered_preemptions = preemptions
            .into_iter()
            .filter(|p| workers.contains(&p.next_worker))
            .collect();
        let filtered_choices = choices
            .into_iter()
            .filter(|c| workers.contains(&c.worker()))
            .collect();

        Self {
            workers,
            faults: filtered_faults,
            preemptions: filtered_preemptions,
            choices: filtered_choices,
        }
    }

    /// Returns the active worker set.
    #[must_use]
    pub const fn workers(&self) -> &BTreeSet<ids::WorkerId> {
        &self.workers
    }

    /// Returns the scheduled faults (each referencing a worker in [`Self::workers`]).
    #[must_use]
    pub fn faults(&self) -> &[fault::ScheduledFault] {
        &self.faults
    }

    /// Returns the preemption points (each referencing a worker in [`Self::workers`]).
    #[must_use]
    pub fn preemptions(&self) -> &[PreemptionPoint] {
        &self.preemptions
    }

    /// Returns the choice decisions (each referencing a worker in [`Self::workers`] and a value
    /// within its domain).
    ///
    /// Note that shrinking may drop intermediate decisions without re-indexing
    /// [`choice::ChoiceDecision::index`]; callers replaying sparsely should use
    /// [`choice::SparseChoices`].
    #[must_use]
    pub fn choices(&self) -> &[choice::ChoiceDecision] {
        &self.choices
    }

    /// Returns the combined element count (`workers + faults + preemptions + choices`).
    #[must_use]
    pub fn size(&self) -> usize {
        self.workers.len() + self.faults.len() + self.preemptions.len() + self.choices.len()
    }

    /// Consumes `self` and replaces `faults`, filtered to preserve causal validity.
    #[must_use]
    pub fn with_faults(self, faults: Vec<fault::ScheduledFault>) -> Self {
        Self::build(self.workers, faults, self.preemptions, self.choices)
    }

    /// Consumes `self` and replaces `preemptions`, filtered to preserve causal validity.
    #[must_use]
    pub fn with_preemptions(self, preemptions: Vec<PreemptionPoint>) -> Self {
        Self::build(self.workers, self.faults, preemptions, self.choices)
    }

    /// Consumes `self` and replaces `choices`, filtered to preserve causal validity.
    #[must_use]
    pub fn with_choices(self, choices: Vec<choice::ChoiceDecision>) -> Self {
        Self::build(self.workers, self.faults, self.preemptions, choices)
    }

    /// Consumes `self` and replaces `workers`, pruning orphaned entries.
    #[must_use]
    pub fn with_workers(self, workers: BTreeSet<ids::WorkerId>) -> Self {
        Self::build(workers, self.faults, self.preemptions, self.choices)
    }

    /// Returns a cloned candidate replacing `faults`, filtered to preserve causal validity.
    #[must_use]
    pub fn clone_with_faults(&self, faults: Vec<fault::ScheduledFault>) -> Self {
        Self::build(
            self.workers.clone(),
            faults,
            self.preemptions.clone(),
            self.choices.clone(),
        )
    }

    /// Returns a cloned candidate replacing `preemptions`, filtered to preserve causal validity.
    #[must_use]
    pub fn clone_with_preemptions(&self, preemptions: Vec<PreemptionPoint>) -> Self {
        Self::build(
            self.workers.clone(),
            self.faults.clone(),
            preemptions,
            self.choices.clone(),
        )
    }

    /// Returns a cloned candidate replacing `choices`, filtered to preserve causal validity.
    #[must_use]
    pub fn clone_with_choices(&self, choices: Vec<choice::ChoiceDecision>) -> Self {
        Self::build(
            self.workers.clone(),
            self.faults.clone(),
            self.preemptions.clone(),
            choices,
        )
    }

    /// Returns a cloned candidate replacing `workers`, pruning orphaned entries.
    #[must_use]
    pub fn clone_with_workers(&self, workers: BTreeSet<ids::WorkerId>) -> Self {
        Self::build(
            workers,
            self.faults.clone(),
            self.preemptions.clone(),
            self.choices.clone(),
        )
    }
}

/// Strategy derived from a recorded trace mode for selecting [`ShrinkSchedulePolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ShrinkScheduleMode {
    /// Use [`policy::coverage::CoveragePolicy`] backed by the trace's PCT seed.
    CoveragePct,
    /// Use [`ShrinkSchedulePolicy::Sticky`] anchored on the first recorded step's worker.
    StickyFromFirstWorker(Option<ids::WorkerId>),
}

impl ShrinkScheduleMode {
    /// Derives the shrink scheduling mode from `recorded`.
    ///
    /// Uses [`Self::StickyFromFirstWorker`] for [`policy::ExplorationMode::BoundedExhaustive`]
    /// traces (which carry a placeholder seed rather than a PCT seed) and [`Self::CoveragePct`]
    /// otherwise.
    #[must_use]
    pub fn from_trace(recorded: &trace::Trace) -> Self {
        match recorded.mode() {
            policy::ExplorationMode::BoundedExhaustive => {
                let first_worker = recorded.events().iter().find_map(|event| match event {
                    trace::TraceEvent::Step { worker, .. } => Some(*worker),
                    _ => None,
                });

                Self::StickyFromFirstWorker(first_worker)
            }
            _ => Self::CoveragePct,
        }
    }

    /// Builds the scheduling policy and recorded [`policy::ExplorationMode`] for evaluating
    /// `candidate`.
    #[must_use]
    pub fn build_policy(
        self,
        seed: ids::Seed,
        yield_budget: ids::YieldBudget,
        estimated_steps: ids::EstimatedSteps,
        candidate: &ShrinkCandidate,
    ) -> (ShrinkSchedulePolicy, policy::ExplorationMode) {
        let preemption_overrides: BTreeMap<ids::StepIndex, ids::WorkerId> = candidate
            .preemptions()
            .iter()
            .map(|pt| (pt.step, pt.next_worker))
            .collect();

        match self {
            Self::CoveragePct => {
                let max_preemptions = ids::PreemptionBound(
                    u32::try_from(candidate.preemptions().len()).unwrap_or(u32::MAX),
                );
                let input = policy::coverage::EvolutionInput::new(
                    seed,
                    max_preemptions,
                    yield_budget,
                    candidate.faults().to_vec(),
                    Vec::new(),
                    preemption_overrides,
                );

                (
                    ShrinkSchedulePolicy::Coverage {
                        inner: Box::new(policy::coverage::CoveragePolicy::new(
                            &input,
                            estimated_steps,
                        )),
                        choices: choice::SparseChoices::new(candidate.choices()),
                    },
                    // Recorded as `Pct` because `CoveragePolicy` does not consume relation locks.
                    policy::ExplorationMode::Pct,
                )
            }
            Self::StickyFromFirstWorker(first_worker) => (
                ShrinkSchedulePolicy::Sticky {
                    first_worker,
                    preemption_overrides,
                },
                policy::ExplorationMode::Scripted,
            ),
        }
    }
}

/// Scheduling strategy used while evaluating shrink candidates.
///
/// Traces emitted by [`policy::ExplorationMode::BoundedExhaustive`] (DPOR) carry a placeholder
/// seed rather than a PCT seed, so evaluating them under [`policy::coverage::CoveragePolicy`]
/// injects unrelated PCT choices at step 0 and between preemption overrides. The
/// [`Self::Sticky`] variant deterministically starts on the trace's initial worker, applies
/// explicit preemption overrides, and otherwise stays on the previous runnable worker without
/// introducing unrequested preemptions.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ShrinkSchedulePolicy {
    /// Coverage-guided PCT fallback used for PCT, sweep, and fuzz traces, paired with sparse
    /// choice replay preserving original decision indices.
    Coverage {
        /// Inner coverage-guided PCT scheduling policy.
        inner: Box<policy::coverage::CoveragePolicy>,
        /// Sparse choice replay preserving original indices after `ddmin` drops entries.
        choices: choice::SparseChoices,
    },
    /// Deterministic sticky override policy used for DPOR (`BoundedExhaustive`) traces.
    Sticky {
        /// First worker observed in the original failing trace, if any.
        first_worker: Option<ids::WorkerId>,
        /// Explicit per-step worker overrides retained in the candidate.
        preemption_overrides: BTreeMap<ids::StepIndex, ids::WorkerId>,
    },
}

impl policy::Policy for ShrinkSchedulePolicy {
    fn exploration_mode(&self) -> policy::ExplorationMode {
        match self {
            Self::Coverage { inner, .. } => inner.exploration_mode(),
            Self::Sticky { .. } => policy::ExplorationMode::Scripted,
        }
    }

    fn on_worker_registered(&mut self, worker: ids::WorkerId) {
        if let Self::Coverage { inner, .. } = self {
            inner.on_worker_registered(worker);
        }
    }

    fn pick(
        &mut self,
        step: ids::StepIndex,
        runnable: &coordinator::NonEmptyWorkers,
        last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, error::CoreError> {
        match self {
            Self::Coverage { inner, .. } => inner.pick(step, runnable, last_worker),
            Self::Sticky {
                first_worker,
                preemption_overrides,
            } => {
                if let Some(&target) = preemption_overrides.get(&step)
                    && runnable.contains(target)
                {
                    return Ok(target);
                }

                if let Some(last) = last_worker
                    && runnable.contains(last)
                {
                    return Ok(last);
                }

                if step == ids::StepIndex(0)
                    && let Some(first) = *first_worker
                    && runnable.contains(first)
                {
                    return Ok(first);
                }

                Ok(runnable.first())
            }
        }
    }

    fn on_step_completed(&mut self, step: ids::StepIndex, worker: ids::WorkerId) {
        if let Self::Coverage { inner, .. } = self {
            inner.on_step_completed(step, worker);
        }
    }
}

/// Summary returned when [`ScenarioShrinker`] completes all four shrinking stages.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShrinkReport {
    /// Minimized causally valid scenario candidate.
    pub minimal: ShrinkCandidate,
    /// Size of the initial candidate before shrinking.
    pub initial_size: usize,
    /// Size of the minimized candidate after shrinking.
    pub final_size: usize,
    /// Total number of oracle evaluations executed across all stages.
    pub evaluations: usize,
}

impl ShrinkReport {
    /// Constructs a report for an initial candidate that failed to reproduce and was not shrunk.
    #[must_use]
    pub fn not_reproduced(initial: ShrinkCandidate, evaluations: usize) -> Self {
        let initial_size = initial.size();

        Self {
            minimal: initial,
            initial_size,
            final_size: initial_size,
            evaluations,
        }
    }
}

/// Action yielded by [`ScenarioShrinker::next_step`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ShrinkStep {
    /// Evaluate the candidate scenario and pass the verdict to [`ScenarioShrinker::record_outcome`].
    Evaluate(ShrinkCandidate),
    /// Shrinking completed with the final report.
    Done(ShrinkReport),
}

#[derive(Debug)]
enum ShrinkStage {
    Faults(ddmin::Ddmin<fault::ScheduledFault>),
    Preemptions(ddmin::Ddmin<PreemptionPoint>),
    Choices(ddmin::Ddmin<choice::ChoiceDecision>),
    Workers(ddmin::Ddmin<ids::WorkerId>),
    Finished,
}

/// Four-stage decision-level shrinker minimizing faults, preemptions, choices, then workers.
///
/// Shrinking choices drops elements without re-indexing [`choice::ChoiceDecision::index`], so
/// oracle predicates matching retained choices should use [`choice::SparseChoices`].
#[derive(Debug)]
pub struct ScenarioShrinker {
    best: ShrinkCandidate,
    initial_size: usize,
    completed_evaluations: usize,
    stage: ShrinkStage,
}

impl ScenarioShrinker {
    /// Creates a shrinker initialized with `initial`.
    #[must_use]
    pub fn new(initial: ShrinkCandidate) -> Self {
        let initial_size = initial.size();
        let fault_ddmin = ddmin::Ddmin::new(initial.faults().to_vec());

        Self {
            best: initial,
            initial_size,
            completed_evaluations: 0,
            stage: ShrinkStage::Faults(fault_ddmin),
        }
    }

    /// Returns the next scenario candidate to test, or the final [`ShrinkReport`].
    #[must_use]
    pub fn next_step(&mut self) -> ShrinkStep {
        loop {
            match &mut self.stage {
                ShrinkStage::Faults(ddmin) => match ddmin.next_step() {
                    ddmin::DdminStep::Evaluate(faults) => {
                        return ShrinkStep::Evaluate(self.best.clone_with_faults(faults));
                    }
                    ddmin::DdminStep::Done(min_faults) => {
                        self.completed_evaluations = self
                            .completed_evaluations
                            .saturating_add(ddmin.evaluations());
                        self.best = self.best.clone_with_faults(min_faults);
                        self.stage = ShrinkStage::Preemptions(ddmin::Ddmin::new(
                            self.best.preemptions().to_vec(),
                        ));
                    }
                },
                ShrinkStage::Preemptions(ddmin) => match ddmin.next_step() {
                    ddmin::DdminStep::Evaluate(preemptions) => {
                        return ShrinkStep::Evaluate(self.best.clone_with_preemptions(preemptions));
                    }
                    ddmin::DdminStep::Done(min_preemptions) => {
                        self.completed_evaluations = self
                            .completed_evaluations
                            .saturating_add(ddmin.evaluations());
                        self.best = self.best.clone_with_preemptions(min_preemptions);
                        self.stage =
                            ShrinkStage::Choices(ddmin::Ddmin::new(self.best.choices().to_vec()));
                    }
                },
                ShrinkStage::Choices(ddmin) => match ddmin.next_step() {
                    ddmin::DdminStep::Evaluate(choices) => {
                        return ShrinkStep::Evaluate(self.best.clone_with_choices(choices));
                    }
                    ddmin::DdminStep::Done(min_choices) => {
                        self.completed_evaluations = self
                            .completed_evaluations
                            .saturating_add(ddmin.evaluations());
                        self.best = self.best.clone_with_choices(min_choices);
                        self.stage = ShrinkStage::Workers(ddmin::Ddmin::new(
                            self.best.workers().iter().copied().collect(),
                        ));
                    }
                },
                ShrinkStage::Workers(ddmin) => match ddmin.next_step() {
                    ddmin::DdminStep::Evaluate(workers) => {
                        let worker_set: BTreeSet<ids::WorkerId> = workers.into_iter().collect();

                        return ShrinkStep::Evaluate(self.best.clone_with_workers(worker_set));
                    }
                    ddmin::DdminStep::Done(min_workers) => {
                        self.completed_evaluations = self
                            .completed_evaluations
                            .saturating_add(ddmin.evaluations());

                        let worker_set: BTreeSet<ids::WorkerId> = min_workers.into_iter().collect();

                        self.best = self.best.clone_with_workers(worker_set);
                        self.stage = ShrinkStage::Finished;
                    }
                },
                ShrinkStage::Finished => {
                    return ShrinkStep::Done(ShrinkReport {
                        final_size: self.best.size(),
                        minimal: self.best.clone(),
                        initial_size: self.initial_size,
                        evaluations: self.completed_evaluations,
                    });
                }
            }
        }
    }

    /// Feeds the oracle verdict for the most recently yielded candidate back to the active stage.
    pub fn record_outcome(&mut self, outcome: TestOutcome) {
        match &mut self.stage {
            ShrinkStage::Faults(ddmin) => ddmin.record_outcome(outcome),
            ShrinkStage::Preemptions(ddmin) => ddmin.record_outcome(outcome),
            ShrinkStage::Choices(ddmin) => ddmin.record_outcome(outcome),
            ShrinkStage::Workers(ddmin) => ddmin.record_outcome(outcome),
            ShrinkStage::Finished => {}
        }
    }

    /// Drives the shrinker to completion using a synchronous oracle predicate.
    pub fn run(
        initial: ShrinkCandidate,
        mut predicate: impl FnMut(&ShrinkCandidate) -> TestOutcome,
    ) -> ShrinkReport {
        let mut shrinker = Self::new(initial);

        loop {
            match shrinker.next_step() {
                ShrinkStep::Evaluate(candidate) => {
                    let outcome = predicate(&candidate);

                    shrinker.record_outcome(outcome);
                }
                ShrinkStep::Done(report) => return report,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::Policy as _;

    #[test]
    fn shrink_schedule_mode_selects_sticky_for_bounded_exhaustive_and_pct_otherwise() {
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let dpor_trace = trace::Trace::new(
            ids::Seed(0),
            policy::ExplorationMode::BoundedExhaustive,
            vec![w1, w2],
            Vec::new(),
            vec![
                trace::TraceEvent::Step {
                    step: ids::StepIndex(0),
                    worker: w2,
                    meta: None,
                },
                trace::TraceEvent::Step {
                    step: ids::StepIndex(1),
                    worker: w1,
                    meta: None,
                },
            ],
        )
        .unwrap();

        let pct_trace = trace::Trace::new(
            ids::Seed(7),
            policy::ExplorationMode::Pct,
            vec![w1, w2],
            Vec::new(),
            Vec::new(),
        )
        .unwrap();

        let dpor_mode = ShrinkScheduleMode::from_trace(&dpor_trace);
        let pct_mode = ShrinkScheduleMode::from_trace(&pct_trace);

        assert_eq!(
            dpor_mode,
            ShrinkScheduleMode::StickyFromFirstWorker(Some(w2))
        );
        assert_eq!(pct_mode, ShrinkScheduleMode::CoveragePct);

        let candidate = ShrinkCandidate::from_trace(&dpor_trace);
        let (mut sticky_policy, sticky_trace_mode) = dpor_mode.build_policy(
            ids::Seed(0),
            ids::YieldBudget::DEFAULT,
            ids::EstimatedSteps::DEFAULT,
            &candidate,
        );
        let runnable = coordinator::NonEmptyWorkers::new([w1, w2]).unwrap();

        assert_eq!(sticky_trace_mode, policy::ExplorationMode::Scripted);
        assert_eq!(
            sticky_policy.exploration_mode(),
            policy::ExplorationMode::Scripted
        );
        assert_eq!(
            sticky_policy
                .pick(ids::StepIndex(0), &runnable, None)
                .unwrap(),
            w2
        );
        assert_eq!(
            sticky_policy
                .pick(ids::StepIndex(1), &runnable, Some(w2))
                .unwrap(),
            w1
        );
        assert_eq!(
            sticky_policy
                .pick(ids::StepIndex(2), &runnable, Some(w1))
                .unwrap(),
            w1
        );

        let custom_yield = ids::YieldBudget::new(7).unwrap();
        let custom_steps = ids::EstimatedSteps::new(250).unwrap();
        let (coverage_policy, coverage_trace_mode) =
            pct_mode.build_policy(ids::Seed(9), custom_yield, custom_steps, &candidate);

        assert_eq!(coverage_trace_mode, policy::ExplorationMode::Pct);
        match coverage_policy {
            ShrinkSchedulePolicy::Coverage { inner, .. } => {
                assert_eq!(inner.pct().config().yield_budget, custom_yield);
                assert_eq!(inner.pct().config().estimated_steps, custom_steps);
            }
            other => panic!("expected Coverage policy, got {other:?}"),
        }
    }
}
