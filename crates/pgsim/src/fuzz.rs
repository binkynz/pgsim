//! High-level runner driving wire-coverage-guided evolutionary search over real PostgreSQL.

use std::{
    future::{self, Future},
    path::{Path, PathBuf},
};

use pgsim_core::{choice, fault, observer, policy, trace};

use crate::{diagnostics, shrink, sim, sweep};

/// Outcome of a single coverage-guided fuzz iteration.
#[derive(Debug)]
#[non_exhaustive]
pub enum FuzzRunOutcome {
    /// Execution completed normally.
    Completed(Box<sim::SimOutcome>),
    /// Execution diverged from a mutated `any()` choice prefix and should be skipped.
    ChoiceDiverged,
}

/// Concrete scheduling policy, fault plan, and choice tape materialized for one evolutionary run.
#[derive(Debug, Clone)]
pub struct CoverageRunPlan {
    input: policy::coverage::EvolutionInput,
    policy: policy::coverage::CoveragePolicy,
    fault_plan: fault::FaultPlan,
    choices: choice::ChoiceTape,
}

impl CoverageRunPlan {
    /// Creates a run plan bundling `input` with its materialized policy, fault plan, and choices.
    #[must_use]
    pub const fn new(
        input: policy::coverage::EvolutionInput,
        policy: policy::coverage::CoveragePolicy,
        fault_plan: fault::FaultPlan,
        choices: choice::ChoiceTape,
    ) -> Self {
        Self {
            input,
            policy,
            fault_plan,
            choices,
        }
    }

    /// Returns the mutable input genome selected for this run.
    #[must_use]
    pub const fn input(&self) -> &policy::coverage::EvolutionInput {
        &self.input
    }

    /// Returns the coverage-guided scheduling policy for this run.
    #[must_use]
    pub const fn policy(&self) -> &policy::coverage::CoveragePolicy {
        &self.policy
    }

    /// Returns the fault plan scheduled for this run.
    #[must_use]
    pub const fn fault_plan(&self) -> &fault::FaultPlan {
        &self.fault_plan
    }

    /// Returns the forced `any()` choice tape for this run.
    #[must_use]
    pub const fn choices(&self) -> &choice::ChoiceTape {
        &self.choices
    }

    /// Consumes the plan and returns its input genome, policy, fault plan, and choice tape.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        policy::coverage::EvolutionInput,
        policy::coverage::CoveragePolicy,
        fault::FaultPlan,
        choice::ChoiceTape,
    ) {
        (self.input, self.policy, self.fault_plan, self.choices)
    }
}

/// Aggregated result returned by `Scenario::fuzz` and [`CoverageGuidedRunner`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FuzzOutcome {
    /// All executed iterations satisfied the invariant without triggering a violation.
    AllPassed {
        /// Total number of iterations executed.
        runs_executed: usize,
        /// Number of interesting inputs retained in the corpus.
        corpus_size: usize,
        /// Total distinct coverage features discovered across all runs.
        coverage_features: usize,
        /// Global coverage union across all runs.
        coverage: observer::CoverageSnapshot,
    },
    /// An iteration violated the invariant; exploration stopped immediately.
    FailureFound {
        /// Zero-based index of the failing iteration.
        run_index: usize,
        /// Genome that triggered the invariant violation.
        input: policy::coverage::EvolutionInput,
        /// Full simulation outcome of the failing run.
        outcome: Box<sim::SimOutcome>,
        /// Invariant violation message reported by the checker.
        reason: String,
        /// Total distinct coverage features discovered up to and including this failure.
        coverage_features: usize,
        /// Minimized candidate report and trace when `auto_shrink()` ran after failure.
        shrunk: Option<Box<shrink::ShrinkOutcome>>,
        /// Saved `.trace` v1 file path when `save_trace()` wrote a failing trace.
        trace_path: Option<PathBuf>,
    },
}

impl FuzzOutcome {
    /// Returns `true` when all executed fuzz iterations satisfied the invariant.
    #[must_use]
    pub const fn is_passed(&self) -> bool {
        matches!(self, Self::AllPassed { .. })
    }

    /// Returns `true` when fuzzing stopped on an invariant violation.
    #[must_use]
    pub const fn is_failed(&self) -> bool {
        !self.is_passed()
    }

    /// Returns the invariant violation message when fuzzing failed.
    #[must_use]
    pub fn failure_reason(&self) -> Option<&str> {
        match self {
            Self::AllPassed { .. } => None,
            Self::FailureFound { reason, .. } => Some(reason.as_str()),
        }
    }

    /// Returns the auto-shrink outcome when shrinking ran after a failure.
    #[must_use]
    pub fn shrunk(&self) -> Option<&shrink::ShrinkOutcome> {
        match self {
            Self::AllPassed { .. } => None,
            Self::FailureFound { shrunk, .. } => shrunk.as_deref(),
        }
    }

    /// Returns the saved failing trace path, if `save_trace()` persisted one.
    #[must_use]
    pub fn trace_path(&self) -> Option<&Path> {
        match self {
            Self::AllPassed { .. } => None,
            Self::FailureFound { trace_path, .. } => trace_path.as_deref(),
        }
    }

    /// Returns the minimized trace when `auto_shrink()` produced a strictly smaller reproducing
    /// trace, or the initial failing trace otherwise.
    #[must_use]
    pub fn failing_trace(&self) -> Option<&trace::Trace> {
        match self {
            Self::AllPassed { .. } => None,
            Self::FailureFound {
                outcome, shrunk, ..
            } => shrunk
                .as_deref()
                .filter(|s| s.reproduced() && s.final_size() < s.initial_size())
                .and_then(shrink::ShrinkOutcome::trace)
                .or_else(|| Some(outcome.trace())),
        }
    }

    /// Asserts that every executed fuzz iteration passed the invariant.
    #[track_caller]
    pub fn assert_passed(&self) {
        assert!(self.is_passed(), "{}", self.format_failure_report());
    }

    /// Formats a rich multi-line diagnostic report for failure variants.
    pub(crate) fn format_failure_report(&self) -> String {
        let Self::FailureFound {
            run_index,
            input,
            reason,
            coverage_features,
            shrunk,
            trace_path,
            ..
        } = self
        else {
            return String::new();
        };

        let has_shrunk_trace = shrunk
            .as_deref()
            .filter(|s| s.reproduced() && s.final_size() < s.initial_size())
            .and_then(shrink::ShrinkOutcome::trace)
            .is_some();
        let faults_text = diagnostics::format_display_list(&input.faults);
        let context_lines = if has_shrunk_trace {
            [
                format!(
                    "run_index={run_index} | initial_seed={} | coverage_features={coverage_features}",
                    input.seed
                ),
                format!("initial_faults={faults_text}"),
            ]
        } else {
            [
                format!(
                    "run_index={run_index} | seed={} | coverage_features={coverage_features}",
                    input.seed
                ),
                format!("faults={faults_text}"),
            ]
        };

        diagnostics::format_failure_report(&diagnostics::FailureReport {
            heading: "fuzz run failed",
            reason,
            context_lines: &context_lines,
            shrunk: shrunk.as_deref(),
            trace_path: trace_path.as_deref(),
            failing_trace: self.failing_trace(),
        })
    }

    /// Asserts that fuzzing discovered an invariant violation.
    #[track_caller]
    pub fn assert_failed(&self) {
        assert!(
            self.is_failed(),
            "expected fuzz run to fail, but all iterations passed"
        );
    }

    /// Attaches post-failure auto-shrink and saved-trace metadata.
    pub(crate) fn attach_failure_artifacts(
        &mut self,
        shrunk_outcome: Option<shrink::ShrinkOutcome>,
        saved_trace_path: Option<PathBuf>,
    ) {
        if let Self::FailureFound {
            shrunk, trace_path, ..
        } = self
        {
            *shrunk = shrunk_outcome.map(Box::new);
            *trace_path = saved_trace_path;
        }
    }
}

/// Drives [`policy::coverage::CoverageExplorer`] against an async simulation closure and
/// invariant checker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageGuidedRunner {
    config: policy::coverage::CoverageGuidedConfig,
}

impl CoverageGuidedRunner {
    /// Creates a coverage-guided runner configured with `config`.
    #[must_use]
    pub const fn new(config: policy::coverage::CoverageGuidedConfig) -> Self {
        Self { config }
    }

    /// Returns the exploration configuration used by this runner.
    #[must_use]
    pub const fn config(&self) -> &policy::coverage::CoverageGuidedConfig {
        &self.config
    }

    /// Runs evolutionary search until the iteration budget is exhausted or a synchronous checker
    /// reports [`sweep::InvariantStatus::Violated`].
    ///
    /// # Errors
    ///
    /// Propagates any error `E` returned by `run_once`.
    pub async fn run<RunFn, RunFut, CheckFn, E>(
        &self,
        run_once: RunFn,
        mut check: CheckFn,
    ) -> Result<FuzzOutcome, E>
    where
        RunFn: FnMut(CoverageRunPlan) -> RunFut,
        RunFut: Future<Output = Result<FuzzRunOutcome, E>>,
        CheckFn: FnMut(&sim::SimOutcome) -> sweep::InvariantStatus,
    {
        self.run_async(run_once, |outcome| future::ready(check(outcome)))
            .await
    }

    /// Runs evolutionary search until the iteration budget is exhausted or an async checker
    /// reports [`sweep::InvariantStatus::Violated`].
    ///
    /// # Errors
    ///
    /// Propagates any error `E` returned by `run_once`.
    pub async fn run_async<RunFn, RunFut, CheckFn, CheckFut, E>(
        &self,
        run_once: RunFn,
        mut check: CheckFn,
    ) -> Result<FuzzOutcome, E>
    where
        RunFn: FnMut(CoverageRunPlan) -> RunFut,
        RunFut: Future<Output = Result<FuzzRunOutcome, E>>,
        CheckFn: FnMut(&sim::SimOutcome) -> CheckFut,
        CheckFut: Future<Output = sweep::InvariantStatus>,
    {
        self.try_run_async(run_once, |outcome| {
            let fut = check(outcome);
            async move { Ok(fut.await) }
        })
        .await
    }

    /// Runs evolutionary search until the iteration budget is exhausted or a fallible async
    /// checker reports [`sweep::InvariantStatus::Violated`] or returns `Err(E)`.
    ///
    /// # Errors
    ///
    /// Propagates any error `E` returned by `run_once` or `check`.
    pub async fn try_run_async<RunFn, RunFut, CheckFn, CheckFut, E>(
        &self,
        mut run_once: RunFn,
        mut check: CheckFn,
    ) -> Result<FuzzOutcome, E>
    where
        RunFn: FnMut(CoverageRunPlan) -> RunFut,
        RunFut: Future<Output = Result<FuzzRunOutcome, E>>,
        CheckFn: FnMut(&sim::SimOutcome) -> CheckFut,
        CheckFut: Future<Output = Result<sweep::InvariantStatus, E>>,
    {
        let mut explorer = policy::coverage::CoverageExplorer::new(self.config.clone());

        while let Some(input) = explorer.next_input() {
            let run_index = explorer.iterations_completed();
            let sched_policy =
                policy::coverage::CoveragePolicy::new(&input, self.config.schedule.estimated_steps);
            let fault_plan =
                fault::FaultPlan::new(input.faults.clone(), self.config.fault.fault_policy);
            let Ok(choices) = choice::ChoiceTape::new(input.choice_prefix.clone(), 0) else {
                continue;
            };
            let plan = CoverageRunPlan::new(input.clone(), sched_policy, fault_plan, choices);

            let outcome = match run_once(plan).await? {
                FuzzRunOutcome::Completed(outcome) => outcome,
                FuzzRunOutcome::ChoiceDiverged => continue,
            };
            let feedback = policy::coverage::RunFeedback::new(
                outcome.broker.coverage.clone(),
                outcome.broker.observed_sites.clone(),
                outcome.broker.choices.clone(),
                outcome.broker.trace.workers().iter().copied(),
                outcome.broker.final_step,
                outcome.effective_isolation,
            );

            let _new_features = explorer.record_run(input.clone(), feedback);

            if let sweep::InvariantStatus::Violated(reason) = check(&outcome).await? {
                return Ok(FuzzOutcome::FailureFound {
                    run_index,
                    input,
                    outcome,
                    reason,
                    coverage_features: explorer.global_coverage().len(),
                    shrunk: None,
                    trace_path: None,
                });
            }
        }

        Ok(FuzzOutcome::AllPassed {
            runs_executed: explorer.iterations_completed(),
            corpus_size: explorer.corpus().len(),
            coverage_features: explorer.global_coverage().len(),
            coverage: explorer.global_coverage().clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use pgsim_core::ids;

    use super::*;
    use crate::test_support;

    fn stub_outcome(
        isolation: fault::IsolationLevel,
        choices: Vec<choice::ChoiceDecision>,
    ) -> sim::SimOutcome {
        test_support::stub_outcome(
            policy::ExplorationMode::CoverageGuided,
            vec![ids::WorkerId(1)],
            isolation,
            |artifacts| {
                artifacts.observed_sites = vec![fault::FaultSite::new(
                    ids::WorkerId(1),
                    ids::SiteIndex(0),
                    fault::SiteKind::ExecutableQuery,
                )];
                artifacts.choices = choices;
                artifacts.final_step = ids::StepIndex(2);
            },
        )
    }

    #[tokio::test]
    async fn runner_skips_diverged_mutant_and_uses_effective_isolation() {
        let fault_cfg = policy::coverage::FaultMutationConfig::new()
            .with_faults(policy::coverage::FuzzFaults::up_to_per_run(
                crate::nz!(2),
                fault::FaultKind::SerializationFailure,
            ))
            .with_fault_policy(fault::FaultPolicy::strict());
        let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(11))
            .with_max_iterations(std::num::NonZeroUsize::new(20).unwrap())
            .with_initial_seeds(1)
            .with_fault(fault_cfg);

        let explorer = CoverageGuidedRunner::new(cfg);
        let mut seen_runs = 0usize;
        let mut saw_serialization_fault = false;
        let injected_divergence = Arc::new(AtomicBool::new(false));

        let outcome = explorer
            .run(
                |plan| {
                    seen_runs += 1;
                    let has_prefix = !plan.input().choice_prefix.is_empty();
                    let has_ser = plan
                        .input()
                        .faults
                        .iter()
                        .any(|f| f.kind == fault::FaultKind::SerializationFailure);
                    if has_ser {
                        saw_serialization_fault = true;
                    }
                    let injected = Arc::clone(&injected_divergence);

                    async move {
                        if has_prefix && !injected.swap(true, Ordering::SeqCst) {
                            return Ok::<_, &'static str>(FuzzRunOutcome::ChoiceDiverged);
                        }

                        Ok(FuzzRunOutcome::Completed(Box::new(stub_outcome(
                            fault::IsolationLevel::Serializable,
                            vec![
                                choice::ChoiceDecision::new(
                                    choice::ChoiceIndex(0),
                                    ids::WorkerId(1),
                                    choice::ChoiceDomain::new(2).unwrap(),
                                    choice::ChoiceValue(0),
                                )
                                .unwrap(),
                            ],
                        ))))
                    }
                },
                |_| sweep::InvariantStatus::Held,
            )
            .await
            .unwrap();

        assert!(matches!(outcome, FuzzOutcome::AllPassed { .. }));
        assert_eq!(seen_runs, 20);
        assert!(injected_divergence.load(Ordering::SeqCst));
        assert!(saw_serialization_fault);
    }
}
