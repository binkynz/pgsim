//! Pluggable scheduling policies and exploration modes.

pub mod coverage;
pub mod dpor;
pub mod pct;
pub mod round_robin;
pub mod scripted;

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{coordinator, error, ids};

/// Exploration strategy driving schedule and fault selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExplorationMode {
    /// Run once cleanly, then inject each fault at every observed commit/DML site.
    ExhaustiveFaults,
    /// Enumerate bounded choice trees and preemptions with lock-driven DPOR pruning.
    BoundedExhaustive,
    /// Probabilistic Concurrency Testing with a per-worker consecutive-step yield budget.
    Pct,
    /// Evolutionary search guided by wire- and trace-level coverage novelty.
    CoverageGuided,
    /// Replay an explicit breakpoint schedule or committed `.trace` file.
    Scripted,
}

impl fmt::Display for ExplorationMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::ExhaustiveFaults => "exhaustive_faults",
            Self::BoundedExhaustive => "bounded_exhaustive",
            Self::Pct => "pct",
            Self::CoverageGuided => "coverage_guided",
            Self::Scripted => "scripted",
        };

        f.write_str(label)
    }
}

/// Whether a policy permits any runnable worker or enforces a strict next worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ExpectedStep {
    /// Policy may select any runnable worker without diverging.
    Any,
    /// Policy diverges (`ScheduleDiverged`) if `next` is unavailable or exhausted.
    Strict {
        /// Expected next worker, or `None` when the strict script is exhausted.
        next: Option<ids::WorkerId>,
    },
}

/// Deterministic scheduler policy selecting the next runnable worker at each decision point.
pub trait Policy {
    /// Returns the [`ExplorationMode`] corresponding to this policy strategy.
    fn exploration_mode(&self) -> ExplorationMode;

    /// Notifies the policy that a new worker has joined the scenario.
    fn on_worker_registered(&mut self, worker: ids::WorkerId);

    /// Selects the next worker to step from the guaranteed non-empty `runnable` set.
    ///
    /// # Errors
    ///
    /// Returns a policy-specific error such as [`error::CoreError::ScheduleDiverged`] or
    /// [`error::CoreError::SleepSetPruned`].
    fn pick(
        &mut self,
        step: ids::StepIndex,
        runnable: &coordinator::NonEmptyWorkers,
        last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, error::CoreError>;

    /// Notifies the policy that `worker` completed decision step `step`.
    fn on_step_completed(&mut self, _step: ids::StepIndex, _worker: ids::WorkerId) {}

    /// Records the observed relation-lock access footprint for a step before the next pick.
    ///
    /// Policies that do not track access footprints ignore this notification.
    fn on_step_access(
        &mut self,
        _step: ids::StepIndex,
        _worker: ids::WorkerId,
        _access: &dpor::dependence::AccessFootprint,
    ) {
    }

    /// Reports whether the policy expects a specific worker next or accepts any runnable worker.
    ///
    /// Brokers may wait briefly for `next` in [`ExpectedStep::Strict`] before invoking
    /// [`Self::pick`] and reporting [`error::CoreError::ScheduleDiverged`].
    fn expected_step(&self) -> ExpectedStep {
        ExpectedStep::Any
    }
}

impl<T: Policy + ?Sized> Policy for &mut T {
    fn exploration_mode(&self) -> ExplorationMode {
        (**self).exploration_mode()
    }

    fn on_worker_registered(&mut self, worker: ids::WorkerId) {
        (**self).on_worker_registered(worker);
    }

    fn pick(
        &mut self,
        step: ids::StepIndex,
        runnable: &coordinator::NonEmptyWorkers,
        last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, error::CoreError> {
        (**self).pick(step, runnable, last_worker)
    }

    fn on_step_completed(&mut self, step: ids::StepIndex, worker: ids::WorkerId) {
        (**self).on_step_completed(step, worker);
    }

    fn on_step_access(
        &mut self,
        step: ids::StepIndex,
        worker: ids::WorkerId,
        access: &dpor::dependence::AccessFootprint,
    ) {
        (**self).on_step_access(step, worker, access);
    }

    fn expected_step(&self) -> ExpectedStep {
        (**self).expected_step()
    }
}

impl<T: Policy + ?Sized> Policy for Box<T> {
    fn exploration_mode(&self) -> ExplorationMode {
        (**self).exploration_mode()
    }

    fn on_worker_registered(&mut self, worker: ids::WorkerId) {
        (**self).on_worker_registered(worker);
    }

    fn pick(
        &mut self,
        step: ids::StepIndex,
        runnable: &coordinator::NonEmptyWorkers,
        last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, error::CoreError> {
        (**self).pick(step, runnable, last_worker)
    }

    fn on_step_completed(&mut self, step: ids::StepIndex, worker: ids::WorkerId) {
        (**self).on_step_completed(step, worker);
    }

    fn on_step_access(
        &mut self,
        step: ids::StepIndex,
        worker: ids::WorkerId,
        access: &dpor::dependence::AccessFootprint,
    ) {
        (**self).on_step_access(step, worker, access);
    }

    fn expected_step(&self) -> ExpectedStep {
        (**self).expected_step()
    }
}
