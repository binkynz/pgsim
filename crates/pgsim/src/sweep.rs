//! Exhaustive single-fault sweep runner and shared invariant verdict types.

use std::{
    future::{self, Future},
    path::{Path, PathBuf},
};

use pgsim_core::{fault, trace};

use crate::{diagnostics, shrink, sim};

/// Outcome of evaluating a scenario invariant after a simulation run.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum InvariantStatus {
    /// All scenario invariants held for the run.
    Held,
    /// An invariant was violated with a human-readable explanation.
    Violated(String),
}

impl InvariantStatus {
    /// Returns [`Self::Held`].
    #[must_use]
    pub const fn ok() -> Self {
        Self::Held
    }

    /// Returns [`Self::Violated`] with the provided explanation.
    #[must_use]
    pub fn violated(reason: impl Into<String>) -> Self {
        Self::Violated(reason.into())
    }

    /// Returns `true` when the invariant held.
    #[must_use]
    pub const fn is_held(&self) -> bool {
        matches!(self, Self::Held)
    }

    /// Returns the violation message if the invariant failed.
    #[must_use]
    pub fn violation(&self) -> Option<&str> {
        match self {
            Self::Held => None,
            Self::Violated(reason) => Some(reason.as_str()),
        }
    }
}

/// Result returned by [`SweepRunner::run`] and [`SweepRunner::run_async`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SweepOutcome {
    /// The clean baseline and every generated single-fault run satisfied the invariant.
    AllPassed {
        /// Outcome of the clean baseline run.
        baseline: Box<sim::SimOutcome>,
        /// Total number of single-fault runs executed after the baseline.
        faults_tested: usize,
    },
    /// The clean baseline itself violated the invariant; no faults were injected.
    BaselineFailed {
        /// Outcome of the failing baseline run.
        outcome: Box<sim::SimOutcome>,
        /// Invariant violation message reported for the baseline run.
        reason: String,
        /// Minimized candidate report and trace when `auto_shrink()` ran after failure.
        shrunk: Option<Box<shrink::ShrinkOutcome>>,
        /// Saved `.trace` v1 file path when `save_trace()` wrote a failing trace.
        trace_path: Option<PathBuf>,
    },
    /// A single-fault run violated the invariant; the sweep stopped at the first failure.
    FailureFound {
        /// Exact fault that triggered the invariant violation.
        fault: fault::ScheduledFault,
        /// Outcome of the failing single-fault run.
        outcome: Box<sim::SimOutcome>,
        /// Invariant violation message reported for the failing run.
        reason: String,
        /// Number of single-fault runs executed up to and including this failure.
        faults_tested: usize,
        /// Minimized candidate report and trace when `auto_shrink()` ran after failure.
        shrunk: Option<Box<shrink::ShrinkOutcome>>,
        /// Saved `.trace` v1 file path when `save_trace()` wrote a failing trace.
        trace_path: Option<PathBuf>,
    },
}

impl SweepOutcome {
    /// Returns `true` when the baseline and every single-fault run satisfied the invariant.
    #[must_use]
    pub const fn is_passed(&self) -> bool {
        matches!(self, Self::AllPassed { .. })
    }

    /// Returns `true` when either the baseline or a single-fault run violated the invariant.
    #[must_use]
    pub const fn is_failed(&self) -> bool {
        !self.is_passed()
    }

    /// Returns the invariant violation message when the sweep stopped on a failure.
    #[must_use]
    pub fn failure_reason(&self) -> Option<&str> {
        match self {
            Self::AllPassed { .. } => None,
            Self::BaselineFailed { reason, .. } | Self::FailureFound { reason, .. } => {
                Some(reason.as_str())
            }
        }
    }

    /// Returns the auto-shrink outcome when shrinking ran after a failure.
    #[must_use]
    pub fn shrunk(&self) -> Option<&shrink::ShrinkOutcome> {
        match self {
            Self::AllPassed { .. } => None,
            Self::BaselineFailed { shrunk, .. } | Self::FailureFound { shrunk, .. } => {
                shrunk.as_deref()
            }
        }
    }

    /// Returns the saved failing trace path, if `save_trace()` persisted one.
    #[must_use]
    pub fn trace_path(&self) -> Option<&Path> {
        match self {
            Self::AllPassed { .. } => None,
            Self::BaselineFailed { trace_path, .. } | Self::FailureFound { trace_path, .. } => {
                trace_path.as_deref()
            }
        }
    }

    /// Returns the minimized trace when `auto_shrink()` produced a strictly smaller reproducing
    /// trace, or the initial failing trace otherwise.
    #[must_use]
    pub fn failing_trace(&self) -> Option<&trace::Trace> {
        match self {
            Self::AllPassed { .. } => None,
            Self::BaselineFailed {
                outcome, shrunk, ..
            }
            | Self::FailureFound {
                outcome, shrunk, ..
            } => shrunk
                .as_deref()
                .filter(|s| s.reproduced() && s.final_size() < s.initial_size())
                .and_then(shrink::ShrinkOutcome::trace)
                .or_else(|| Some(outcome.trace())),
        }
    }

    /// Asserts that the baseline and every single-fault run passed the invariant.
    #[track_caller]
    pub fn assert_passed(&self) {
        assert!(self.is_passed(), "{}", self.format_failure_report());
    }

    /// Formats a rich multi-line diagnostic report for failure variants.
    pub(crate) fn format_failure_report(&self) -> String {
        match self {
            Self::AllPassed { .. } => String::new(),
            Self::BaselineFailed {
                outcome,
                reason,
                shrunk,
                trace_path,
            } => {
                let has_shrunk_trace = shrunk
                    .as_deref()
                    .filter(|s| s.reproduced() && s.final_size() < s.initial_size())
                    .and_then(shrink::ShrinkOutcome::trace)
                    .is_some();
                let seed = outcome.trace().seed();
                let seed_label = if has_shrunk_trace {
                    "initial_seed"
                } else {
                    "seed"
                };
                let context_lines = [format!("{seed_label}={seed} | phase=baseline")];

                diagnostics::format_failure_report(&diagnostics::FailureReport {
                    heading: "sweep baseline failed",
                    reason,
                    context_lines: &context_lines,
                    shrunk: shrunk.as_deref(),
                    trace_path: trace_path.as_deref(),
                    failing_trace: self.failing_trace(),
                })
            }
            Self::FailureFound {
                fault,
                outcome,
                reason,
                faults_tested,
                shrunk,
                trace_path,
            } => {
                let has_shrunk_trace = shrunk
                    .as_deref()
                    .filter(|s| s.reproduced() && s.final_size() < s.initial_size())
                    .and_then(shrink::ShrinkOutcome::trace)
                    .is_some();
                let seed = outcome.trace().seed();
                let context_lines = if has_shrunk_trace {
                    [format!(
                        "initial_fault={fault} | faults_tested={faults_tested} | initial_seed={seed}"
                    )]
                } else {
                    [format!(
                        "fault={fault} | faults_tested={faults_tested} | seed={seed}"
                    )]
                };

                diagnostics::format_failure_report(&diagnostics::FailureReport {
                    heading: "sweep failed",
                    reason,
                    context_lines: &context_lines,
                    shrunk: shrunk.as_deref(),
                    trace_path: trace_path.as_deref(),
                    failing_trace: self.failing_trace(),
                })
            }
        }
    }

    /// Asserts that the sweep discovered a baseline or single-fault violation.
    #[track_caller]
    pub fn assert_failed(&self) {
        assert!(
            self.is_failed(),
            "expected sweep to fail, but all runs passed"
        );
    }

    /// Attaches post-failure auto-shrink and saved-trace metadata.
    pub(crate) fn attach_failure_artifacts(
        &mut self,
        shrunk_outcome: Option<shrink::ShrinkOutcome>,
        saved_trace_path: Option<PathBuf>,
    ) {
        match self {
            Self::AllPassed { .. } => {}
            Self::BaselineFailed {
                shrunk, trace_path, ..
            }
            | Self::FailureFound {
                shrunk, trace_path, ..
            } => {
                *shrunk = shrunk_outcome.map(Box::new);
                *trace_path = saved_trace_path;
            }
        }
    }
}

/// Runs a clean baseline followed by every valid single-fault plan generated from observed sites,
/// with optional site filtering and downsampling via [`fault::SweepFilter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepRunner {
    fault_kinds: fault::FaultSet,
    policy: fault::FaultPolicy,
    filter: fault::SweepFilter,
}

impl SweepRunner {
    /// Creates a sweep runner testing each fault class in `fault_kinds` under `policy`.
    #[must_use]
    pub fn new(fault_kinds: impl Into<fault::FaultSet>, policy: fault::FaultPolicy) -> Self {
        Self {
            fault_kinds: fault_kinds.into(),
            policy,
            filter: fault::SweepFilter::new(),
        }
    }

    /// Sets the site filter and downsampling policy applied after the baseline run.
    #[must_use]
    pub fn with_filter(mut self, filter: fault::SweepFilter) -> Self {
        self.filter = filter;
        self
    }

    /// Returns the configured [`fault::SweepFilter`].
    #[must_use]
    pub const fn filter(&self) -> &fault::SweepFilter {
        &self.filter
    }

    /// Returns the non-empty, deduplicated fault classes expanded during each sweep.
    #[must_use]
    pub const fn fault_kinds(&self) -> fault::FaultSet {
        self.fault_kinds
    }

    /// Returns the isolation gating policy applied to generated fault plans.
    #[must_use]
    pub const fn policy(&self) -> fault::FaultPolicy {
        self.policy
    }

    /// Executes the clean baseline (`run_once(None)`), expands candidate sites into single-fault
    /// plans via [`fault::SweepGenerator::from_baseline_filtered`], and stops at the first
    /// violation.
    ///
    /// # Errors
    ///
    /// Propagates any error `E` returned by `run_once`.
    pub async fn run<RunFn, RunFut, CheckFn, E>(
        &self,
        run_once: RunFn,
        mut check: CheckFn,
    ) -> Result<SweepOutcome, E>
    where
        RunFn: FnMut(Option<fault::FaultPlan>) -> RunFut,
        RunFut: Future<Output = Result<sim::SimOutcome, E>>,
        CheckFn: FnMut(&sim::SimOutcome) -> InvariantStatus,
    {
        self.run_async(run_once, |outcome| future::ready(check(outcome)))
            .await
    }

    /// Executes the clean baseline (`run_once(None)`), expands candidate sites into single-fault
    /// plans via [`fault::SweepGenerator::from_baseline_filtered`], and stops at the first
    /// violation reported by an async invariant check.
    ///
    /// # Errors
    ///
    /// Propagates any error `E` returned by `run_once`.
    pub async fn run_async<RunFn, RunFut, CheckFn, CheckFut, E>(
        &self,
        run_once: RunFn,
        mut check: CheckFn,
    ) -> Result<SweepOutcome, E>
    where
        RunFn: FnMut(Option<fault::FaultPlan>) -> RunFut,
        RunFut: Future<Output = Result<sim::SimOutcome, E>>,
        CheckFn: FnMut(&sim::SimOutcome) -> CheckFut,
        CheckFut: Future<Output = InvariantStatus>,
    {
        self.try_run_async(run_once, |outcome| {
            let fut = check(outcome);
            async move { Ok(fut.await) }
        })
        .await
    }

    /// Executes the clean baseline (`run_once(None)`), expands candidate sites into single-fault
    /// plans via [`fault::SweepGenerator::from_baseline_filtered`], and stops at the first
    /// violation or check error reported by a fallible async invariant check.
    ///
    /// # Errors
    ///
    /// Propagates any error `E` returned by `run_once` or `check`.
    pub async fn try_run_async<RunFn, RunFut, CheckFn, CheckFut, E>(
        &self,
        mut run_once: RunFn,
        mut check: CheckFn,
    ) -> Result<SweepOutcome, E>
    where
        RunFn: FnMut(Option<fault::FaultPlan>) -> RunFut,
        RunFut: Future<Output = Result<sim::SimOutcome, E>>,
        CheckFn: FnMut(&sim::SimOutcome) -> CheckFut,
        CheckFut: Future<Output = Result<InvariantStatus, E>>,
    {
        let baseline = run_once(None).await?;

        if let InvariantStatus::Violated(reason) = check(&baseline).await? {
            return Ok(SweepOutcome::BaselineFailed {
                outcome: Box::new(baseline),
                reason,
                shrunk: None,
                trace_path: None,
            });
        }

        let generator = fault::SweepGenerator::from_baseline_filtered(
            &baseline.broker.observed_sites,
            self.fault_kinds,
            self.policy,
            baseline.effective_isolation,
            &self.filter,
        );
        let scheduled = generator.scheduled_faults();

        for (idx, item) in scheduled.iter().enumerate() {
            let plan = fault::FaultPlan::single(item.clone(), self.policy);
            let outcome = run_once(Some(plan)).await?;
            let faults_tested = idx + 1;

            if let InvariantStatus::Violated(reason) = check(&outcome).await? {
                return Ok(SweepOutcome::FailureFound {
                    fault: item.clone(),
                    outcome: Box::new(outcome),
                    reason,
                    faults_tested,
                    shrunk: None,
                    trace_path: None,
                });
            }
        }

        Ok(SweepOutcome::AllPassed {
            baseline: Box::new(baseline),
            faults_tested: scheduled.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use pgsim_core::{ids, policy};

    use super::*;
    use crate::{error, test_support};

    fn stub_outcome(
        sites: Vec<fault::FaultSite>,
        fired: Vec<fault::ScheduledFault>,
    ) -> sim::SimOutcome {
        test_support::stub_outcome(
            policy::ExplorationMode::ExhaustiveFaults,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |artifacts| {
                artifacts.observed_sites = sites;
                artifacts.faults_fired = fired;
            },
        )
    }

    fn commit_sites() -> Vec<fault::FaultSite> {
        vec![
            fault::FaultSite::new(
                ids::WorkerId(1),
                ids::SiteIndex(0),
                fault::SiteKind::CommitBoundary,
            ),
            fault::FaultSite::new(
                ids::WorkerId(1),
                ids::SiteIndex(1),
                fault::SiteKind::CommitBoundary,
            ),
            fault::FaultSite::new(
                ids::WorkerId(1),
                ids::SiteIndex(2),
                fault::SiteKind::CommitBoundary,
            ),
        ]
    }

    #[tokio::test]
    async fn sweep_stops_on_baseline_failure() {
        let runner = SweepRunner::new(
            fault::FaultKind::AmbiguousCommit,
            fault::FaultPolicy::strict(),
        );
        let mut calls = 0usize;

        let outcome = runner
            .run(
                |plan| {
                    calls += 1;
                    assert!(plan.is_none());
                    async { Ok::<_, error::SimError>(stub_outcome(commit_sites(), Vec::new())) }
                },
                |_out| InvariantStatus::Violated("baseline broken".to_owned()),
            )
            .await
            .unwrap();

        assert_eq!(calls, 1);
        assert!(matches!(
            outcome,
            SweepOutcome::BaselineFailed { reason, .. } if reason == "baseline broken"
        ));
    }

    #[tokio::test]
    async fn sweep_stops_at_first_failing_single_fault() {
        let runner = SweepRunner::new(
            fault::FaultKind::AmbiguousCommit,
            fault::FaultPolicy::strict(),
        );
        let sites = commit_sites();

        let outcome = runner
            .run(
                |plan| {
                    let sites = sites.clone();
                    async move {
                        let fired = plan.map(|p| p.faults().to_vec()).unwrap_or_default();

                        Ok::<_, error::SimError>(stub_outcome(sites, fired))
                    }
                },
                |out| {
                    if out
                        .broker
                        .faults_fired
                        .iter()
                        .any(|f| f.site_index == ids::SiteIndex(1))
                    {
                        InvariantStatus::Violated("duplicate row".to_owned())
                    } else {
                        InvariantStatus::Held
                    }
                },
            )
            .await
            .unwrap();

        match outcome {
            SweepOutcome::FailureFound {
                fault,
                reason,
                faults_tested,
                ..
            } => {
                assert_eq!(fault.site_index, ids::SiteIndex(1));
                assert_eq!(fault.kind, fault::FaultKind::AmbiguousCommit);
                assert_eq!(reason, "duplicate row");
                assert_eq!(faults_tested, 2);
            }
            other => panic!("expected FailureFound, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn sweep_reports_all_passed_when_invariant_holds() {
        let runner = SweepRunner::new(
            fault::FaultKind::AmbiguousCommit,
            fault::FaultPolicy::strict(),
        );
        let sites = commit_sites();

        let outcome = runner
            .run(
                |plan| {
                    let sites = sites.clone();
                    async move {
                        let fired = plan.map(|p| p.faults().to_vec()).unwrap_or_default();

                        Ok::<_, error::SimError>(stub_outcome(sites, fired))
                    }
                },
                |_out| InvariantStatus::Held,
            )
            .await
            .unwrap();

        assert!(matches!(
            outcome,
            SweepOutcome::AllPassed {
                faults_tested: 3,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn sweep_propagates_custom_error_type() {
        let runner = SweepRunner::new(
            fault::FaultKind::AmbiguousCommit,
            fault::FaultPolicy::strict(),
        );

        let err = runner
            .run(
                |_plan| async { Err::<sim::SimOutcome, &'static str>("boom") },
                |_out| InvariantStatus::Held,
            )
            .await
            .unwrap_err();

        assert_eq!(err, "boom");
    }
}
