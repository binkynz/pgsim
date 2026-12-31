//! Decision-level scenario shrinking over `(workers, faults, preemptions, choices)`.
//!
//! Composes four stages of [`ddmin::Ddmin`] so failing runs shrink semantically valid inputs
//! rather than fragile wire-byte streams.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{choice, error, fault, ids, trace};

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
        for scheduled in &raw.faults {
            if !raw.workers.contains(&scheduled.worker) {
                return Err(error::CoreError::UnknownWorker(scheduled.worker));
            }
        }

        for preemption in &raw.preemptions {
            if !raw.workers.contains(&preemption.next_worker) {
                return Err(error::CoreError::UnknownWorker(preemption.next_worker));
            }
        }

        for decision in &raw.choices {
            if !raw.workers.contains(&decision.worker()) {
                return Err(error::CoreError::UnknownWorker(decision.worker()));
            }
        }

        Ok(Self {
            workers: raw.workers,
            faults: raw.faults,
            preemptions: raw.preemptions,
            choices: raw.choices,
        })
    }
}

impl ShrinkCandidate {
    /// Constructs a causally valid candidate by retaining only entries referencing `workers`.
    #[must_use]
    pub fn new(
        workers: BTreeSet<ids::WorkerId>,
        faults: Vec<fault::ScheduledFault>,
        preemptions: Vec<PreemptionPoint>,
    ) -> Self {
        Self::build(workers, faults, preemptions, Vec::new())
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
