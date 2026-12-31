//! Bounded exhaustive exploration combining `any()` choice trees with lock-driven DPOR.

use std::{
    future::{self, Future},
    path::{Path, PathBuf},
};

use pgsim_core::{choice, error as core_error, ids, policy::dpor, trace};

use crate::{diagnostics, shrink, sim, sweep};

/// Controls how bounded exhaustive exploration reacts when a DPOR execution emits
/// [`core_error::CoreError::ScheduleDiverged`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ExploreDivergence {
    /// Abort exploration immediately and return [`ExploreError::ScheduleDiverged`].
    #[default]
    FailFast,
    /// Record the branch as diverged without adding races from its truncated trace and continue
    /// exploring remaining DPOR branches.
    SkipAndContinue,
}

/// Error returned by [`BoundedExhaustiveRunner`] parameterized over caller error type `E`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ExploreError<E> {
    /// Execution diverged from its forced DPOR prefix under [`ExploreDivergence::FailFast`].
    #[error("schedule diverged; expected worker {expected:?}")]
    ScheduleDiverged {
        /// Worker expected by the forced prefix, if any.
        expected: Option<ids::WorkerId>,
    },
    /// Choice sequence diverged across DPOR schedules sharing a choice tape.
    #[error(transparent)]
    ChoiceDiverged(core_error::CoreError),
    /// Caller-supplied execution error aborting exploration.
    #[error(transparent)]
    Run(#[from] E),
}

/// Outcome of a single DPOR execution, carrying the owned [`dpor::DporPolicy`] directly without
/// interior mutability.
#[derive(Debug)]
#[non_exhaustive]
pub enum DporRunOutcome {
    /// Execution completed normally with its outcome and final policy state.
    Completed {
        /// Full simulation outcome.
        outcome: Box<sim::SimOutcome>,
        /// Owned DPOR policy recording every step and enabled set.
        policy: dpor::DporPolicy,
    },
    /// Execution stopped early on [`core_error::CoreError::SleepSetPruned`].
    SleepSetPruned {
        /// Owned DPOR policy recording the prefix steps before pruning.
        policy: dpor::DporPolicy,
    },
    /// Execution diverged from its forced DPOR prefix.
    ScheduleDiverged {
        /// Worker expected by the forced prefix, if any.
        expected: Option<ids::WorkerId>,
    },
}

/// Configuration combining choice-tree bounds and lock-driven DPOR bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct BoundedExhaustiveConfig {
    /// Depth and run-count bounds for the outer `any()` choice tree.
    pub choice_bounds: choice::ChoiceBounds,
    /// Preemption, step, and per-tape run bounds for the inner DPOR explorer.
    pub dpor: dpor::DporConfig,
    /// Reaction when a DPOR branch diverges from its forced prefix.
    pub divergence_policy: ExploreDivergence,
}

impl BoundedExhaustiveConfig {
    /// Creates a bounded exhaustive configuration from explicit choice and DPOR bounds.
    #[must_use]
    pub const fn new(choice_bounds: choice::ChoiceBounds, dpor: dpor::DporConfig) -> Self {
        Self {
            choice_bounds,
            dpor,
            divergence_policy: ExploreDivergence::FailFast,
        }
    }

    /// Configures how [`BoundedExhaustiveRunner`] handles `ScheduleDiverged` outcomes.
    #[must_use]
    pub const fn with_divergence_policy(mut self, policy: ExploreDivergence) -> Self {
        self.divergence_policy = policy;
        self
    }
}

/// Per-run choice tape and owned DPOR scheduling policy yielded by [`BoundedExhaustiveRunner`].
#[derive(Debug, Clone)]
pub struct RunPlan {
    choices: choice::ChoiceTape,
    policy: dpor::DporPolicy,
}

impl RunPlan {
    /// Creates a run plan from a choice tape and owned DPOR policy.
    #[must_use]
    pub const fn new(choices: choice::ChoiceTape, policy: dpor::DporPolicy) -> Self {
        Self { choices, policy }
    }

    /// Returns the choice tape supplying forced `any()` values for this run.
    #[must_use]
    pub const fn choices(&self) -> &choice::ChoiceTape {
        &self.choices
    }

    /// Returns the owned DPOR policy scheduling this run.
    #[must_use]
    pub const fn policy(&self) -> &dpor::DporPolicy {
        &self.policy
    }

    /// Consumes the plan and returns its choice tape and owned DPOR policy.
    #[must_use]
    pub fn into_parts(self) -> (choice::ChoiceTape, dpor::DporPolicy) {
        (self.choices, self.policy)
    }
}

/// Aggregated result returned by `Scenario::explore` and [`BoundedExhaustiveRunner`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExploreOutcome {
    /// Every explored choice tape and DPOR schedule satisfied the invariant.
    AllPassed {
        /// Total number of executions attempted across all choice tapes and schedules.
        runs_executed: usize,
        /// Total number of branches pruned by DPOR sleep sets.
        pruned_branches: usize,
        /// Total number of branches skipped after `ScheduleDiverged` under
        /// [`ExploreDivergence::SkipAndContinue`].
        diverged_branches: usize,
    },
    /// An execution violated the invariant; exploration stopped immediately.
    FailureFound {
        /// Zero-based index of the failing execution.
        run_index: usize,
        /// Recorded `any()` choice decisions emitted during the failing execution.
        choices: Vec<choice::ChoiceDecision>,
        /// Full outcome of the failing execution.
        outcome: Box<sim::SimOutcome>,
        /// Invariant violation message reported by the checker.
        reason: String,
        /// Minimized candidate report and trace when `auto_shrink()` ran after failure.
        shrunk: Option<Box<shrink::ShrinkOutcome>>,
        /// Saved `.trace` v1 file path when `save_trace()` wrote a failing trace.
        trace_path: Option<PathBuf>,
    },
}

impl ExploreOutcome {
    /// Returns `true` when every explored choice tape and DPOR schedule passed.
    #[must_use]
    pub const fn is_passed(&self) -> bool {
        matches!(self, Self::AllPassed { .. })
    }

    /// Returns `true` when exploration stopped on an invariant violation.
    #[must_use]
    pub const fn is_failed(&self) -> bool {
        !self.is_passed()
    }

    /// Returns the invariant violation message when exploration failed.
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

    /// Asserts that every explored schedule passed the invariant.
    #[track_caller]
    pub fn assert_passed(&self) {
        assert!(self.is_passed(), "{}", self.format_failure_report());
    }

    /// Formats a rich multi-line diagnostic report for failure variants.
    pub(crate) fn format_failure_report(&self) -> String {
        let Self::FailureFound {
            run_index,
            choices,
            outcome,
            reason,
            shrunk,
            trace_path,
        } = self
        else {
            return String::new();
        };

        let has_shrunk_trace = shrunk
            .as_deref()
            .filter(|s| s.reproduced() && s.final_size() < s.initial_size())
            .and_then(shrink::ShrinkOutcome::trace)
            .is_some();
        let seed = outcome.trace().seed();
        let choices_text = diagnostics::format_display_list(choices);
        let context_lines = if has_shrunk_trace {
            [
                format!("run_index={run_index} | initial_seed={seed}"),
                format!("initial_choices={choices_text}"),
            ]
        } else {
            [
                format!("run_index={run_index} | seed={seed}"),
                format!("choices={choices_text}"),
            ]
        };

        diagnostics::format_failure_report(&diagnostics::FailureReport {
            heading: "exploration failed",
            reason,
            context_lines: &context_lines,
            shrunk: shrunk.as_deref(),
            trace_path: trace_path.as_deref(),
            failing_trace: self.failing_trace(),
        })
    }

    /// Asserts that exploration discovered an invariant violation.
    #[track_caller]
    pub fn assert_failed(&self) {
        assert!(
            self.is_failed(),
            "expected exploration to fail, but all runs passed"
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

/// Nested explorer running an outer `choice::ChoiceTree` over `any()` choices and an inner
/// `dpor::DporExplorer` over lock-driven interleavings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoundedExhaustiveRunner {
    config: BoundedExhaustiveConfig,
}

impl BoundedExhaustiveRunner {
    /// Creates a bounded exhaustive runner configured with `config`.
    #[must_use]
    pub const fn new(config: BoundedExhaustiveConfig) -> Self {
        Self { config }
    }

    /// Returns the configured choice-tree and DPOR bounds.
    #[must_use]
    pub const fn config(&self) -> BoundedExhaustiveConfig {
        self.config
    }

    /// Explores choice tapes and DPOR schedules, stopping at the first invariant violation
    /// reported by a synchronous checker.
    ///
    /// # Errors
    ///
    /// Propagates any [`ExploreError`] from `run_once`, choice prefix divergence, or fail-fast
    /// schedule divergence.
    pub async fn run<RunFn, RunFut, CheckFn, E>(
        &self,
        run_once: RunFn,
        mut check: CheckFn,
    ) -> Result<ExploreOutcome, ExploreError<E>>
    where
        RunFn: FnMut(RunPlan) -> RunFut,
        RunFut: Future<Output = Result<DporRunOutcome, E>>,
        CheckFn: FnMut(&sim::SimOutcome) -> sweep::InvariantStatus,
    {
        self.run_async(run_once, |outcome| future::ready(check(outcome)))
            .await
    }

    /// Explores choice tapes and DPOR schedules, stopping at the first invariant violation
    /// reported by an async checker.
    ///
    /// # Errors
    ///
    /// Propagates any [`ExploreError`] from `run_once`, choice prefix divergence, or fail-fast
    /// schedule divergence.
    pub async fn run_async<RunFn, RunFut, CheckFn, CheckFut, E>(
        &self,
        run_once: RunFn,
        mut check: CheckFn,
    ) -> Result<ExploreOutcome, ExploreError<E>>
    where
        RunFn: FnMut(RunPlan) -> RunFut,
        RunFut: Future<Output = Result<DporRunOutcome, E>>,
        CheckFn: FnMut(&sim::SimOutcome) -> CheckFut,
        CheckFut: Future<Output = sweep::InvariantStatus>,
    {
        self.try_run_async(run_once, |outcome| {
            let fut = check(outcome);
            async move { Ok(fut.await) }
        })
        .await
    }

    /// Explores choice tapes and DPOR schedules, stopping at the first invariant violation or
    /// check error reported by a fallible async checker.
    ///
    /// # Errors
    ///
    /// Propagates any [`ExploreError`] from `run_once`, `check`, choice prefix divergence, or
    /// fail-fast schedule divergence.
    pub async fn try_run_async<RunFn, RunFut, CheckFn, CheckFut, E>(
        &self,
        mut run_once: RunFn,
        mut check: CheckFn,
    ) -> Result<ExploreOutcome, ExploreError<E>>
    where
        RunFn: FnMut(RunPlan) -> RunFut,
        RunFut: Future<Output = Result<DporRunOutcome, E>>,
        CheckFn: FnMut(&sim::SimOutcome) -> CheckFut,
        CheckFut: Future<Output = Result<sweep::InvariantStatus, E>>,
    {
        let mut choice_tree = choice::ChoiceTree::new(self.config.choice_bounds);
        let mut runs_executed = 0usize;
        let mut pruned_branches = 0usize;
        let mut diverged_branches = 0usize;

        while let Some(tape) = choice_tree.next_tape() {
            let mut dpor = dpor::DporExplorer::new(self.config.dpor);
            let mut observed_choices: Option<Vec<choice::ChoiceDecision>> = None;

            while let Some(dpor_policy) = dpor.next_run() {
                let plan = RunPlan::new(tape.clone(), dpor_policy);
                let run_index = runs_executed;

                runs_executed = runs_executed.saturating_add(1);

                match run_once(plan).await? {
                    DporRunOutcome::Completed { outcome, policy } => {
                        if let sweep::InvariantStatus::Violated(reason) = check(&outcome).await? {
                            return Ok(ExploreOutcome::FailureFound {
                                run_index,
                                choices: outcome.broker.choices.clone(),
                                outcome,
                                reason,
                                shrunk: None,
                                trace_path: None,
                            });
                        }

                        Self::merge_observed_choices(
                            &mut observed_choices,
                            &outcome.broker.choices,
                        )?;

                        let trace = policy.build_trace(&outcome.broker.step_accesses);
                        dpor.finish_run(trace);
                    }
                    DporRunOutcome::SleepSetPruned { policy } => {
                        let trace = policy.build_trace(&[]);
                        dpor.finish_run(trace);
                    }
                    DporRunOutcome::ScheduleDiverged { .. }
                        if self.config.divergence_policy == ExploreDivergence::SkipAndContinue =>
                    {
                        dpor.record_diverged_run();
                    }
                    DporRunOutcome::ScheduleDiverged { expected } => {
                        return Err(ExploreError::ScheduleDiverged { expected });
                    }
                }
            }

            pruned_branches = pruned_branches.saturating_add(dpor.pruned_branches());
            diverged_branches = diverged_branches.saturating_add(dpor.diverged_branches());

            if let Some(choices) = observed_choices {
                choice_tree.record_run(&tape.with_observed(choices));
            }
        }

        Ok(ExploreOutcome::AllPassed {
            runs_executed,
            pruned_branches,
            diverged_branches,
        })
    }

    fn merge_observed_choices<E>(
        current: &mut Option<Vec<choice::ChoiceDecision>>,
        candidate: &[choice::ChoiceDecision],
    ) -> Result<(), ExploreError<E>> {
        let Some(existing) = current else {
            *current = Some(candidate.to_vec());
            return Ok(());
        };

        for (lhs, rhs) in existing.iter().zip(candidate.iter()) {
            if lhs != rhs {
                return Err(ExploreError::ChoiceDiverged(
                    core_error::CoreError::ChoiceDiverged { index: lhs.index() },
                ));
            }
        }

        if candidate.len() > existing.len() {
            *existing = candidate.to_vec();
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use pgsim_core::{choice::ChoiceOracle as _, ids, policy::Policy as _};

    use super::*;
    use crate::test_support;

    fn nz(n: usize) -> std::num::NonZeroUsize {
        std::num::NonZeroUsize::new(n).unwrap()
    }

    fn ne(
        workers: impl IntoIterator<Item = ids::WorkerId>,
    ) -> pgsim_core::coordinator::NonEmptyWorkers {
        pgsim_core::coordinator::NonEmptyWorkers::new(workers).unwrap()
    }

    fn dependence_lock(
        oid: u32,
        mode: dpor::dependence::PgLockMode,
    ) -> dpor::dependence::AccessFootprint {
        dpor::dependence::AccessFootprint::from_locks([dpor::dependence::RelationLock {
            relation: dpor::dependence::RelationOid(oid),
            mode,
            grant: dpor::dependence::LockGrantState::Granted,
        }])
    }

    #[tokio::test]
    async fn runner_finds_hidden_choice_branch_failure() {
        let config = BoundedExhaustiveConfig::new(
            choice::ChoiceBounds::new(2, nz(16)),
            dpor::DporConfig::new(nz(4)),
        );
        let explorer = BoundedExhaustiveRunner::new(config);
        let w1 = ids::WorkerId(1);
        let d2 = choice::ChoiceDomain::new(2).unwrap();

        let outcome = explorer
            .run(
                |plan| async move {
                    let (mut tape, policy) = plan.into_parts();
                    let first = tape.choose(w1, d2).unwrap();
                    let second = tape.choose(w1, d2).unwrap();

                    assert!(first.get() < 2 && second.get() < 2);

                    Ok::<_, &'static str>(DporRunOutcome::Completed {
                        outcome: Box::new(test_support::stub_dpor_outcome(
                            tape.observed().to_vec(),
                            Vec::new(),
                        )),
                        policy,
                    })
                },
                |out| {
                    if out.broker.choices.len() == 2
                        && out.broker.choices[0].value() == choice::ChoiceValue(1)
                        && out.broker.choices[1].value() == choice::ChoiceValue(1)
                    {
                        sweep::InvariantStatus::Violated("hit (1, 1)".to_owned())
                    } else {
                        sweep::InvariantStatus::Held
                    }
                },
            )
            .await
            .unwrap();

        match outcome {
            ExploreOutcome::FailureFound {
                run_index,
                choices,
                reason,
                ..
            } => {
                assert_eq!(run_index, 3);
                assert_eq!(reason, "hit (1, 1)");
                assert_eq!(choices[0].value(), choice::ChoiceValue(1));
                assert_eq!(choices[1].value(), choice::ChoiceValue(1));
            }
            other => panic!("expected FailureFound, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn runner_counts_sleep_set_pruned_with_owned_policy() {
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let rel_a = dependence_lock(10, dpor::dependence::PgLockMode::RowExclusive);
        let rel_b = dependence_lock(20, dpor::dependence::PgLockMode::RowExclusive);

        let config = BoundedExhaustiveConfig::new(
            choice::ChoiceBounds::new(0, nz(4)),
            dpor::DporConfig::new(nz(16)),
        );
        let explorer = BoundedExhaustiveRunner::new(config);
        let mut run_idx = 0usize;

        let outcome = explorer
            .run(
                |plan| {
                    let current = run_idx;
                    run_idx += 1;
                    let rel_a = rel_a.clone();
                    let rel_b = rel_b.clone();
                    async move {
                        let (_tape, mut policy) = plan.into_parts();
                        let s0 = ids::StepIndex::ZERO;
                        let s1 = s0.next().unwrap();
                        let all = ne([w1, w2]);

                        if current == 0 {
                            let p0 = policy.pick(s0, &all, None).unwrap();
                            policy.on_step_access(s0, p0, &rel_a);
                            let p1 = policy.pick(s1, &all, Some(p0)).unwrap();
                            policy.on_step_access(s1, p1, &rel_a);
                            let s2 = s1.next().unwrap();
                            let p2 = policy.pick(s2, &ne([w2]), Some(p1)).unwrap();
                            policy.on_step_access(s2, p2, &rel_a);

                            Ok::<_, &'static str>(DporRunOutcome::Completed {
                                outcome: Box::new(test_support::stub_dpor_outcome(
                                    Vec::new(),
                                    vec![
                                        dpor::dependence::StepAccessRecord {
                                            step: s0,
                                            worker: p0,
                                            access: rel_a.clone(),
                                        },
                                        dpor::dependence::StepAccessRecord {
                                            step: s1,
                                            worker: p1,
                                            access: rel_a.clone(),
                                        },
                                        dpor::dependence::StepAccessRecord {
                                            step: s2,
                                            worker: p2,
                                            access: rel_a,
                                        },
                                    ],
                                )),
                                policy,
                            })
                        } else {
                            let p0 = policy.pick(s0, &all, None).unwrap();
                            policy.on_step_access(s0, p0, &rel_a);
                            let p1 = policy.pick(s1, &all, Some(p0)).unwrap();
                            policy.on_step_access(s1, p1, &rel_b);
                            let s2 = s1.next().unwrap();
                            let _ = policy.pick(s2, &ne([p0]), Some(p1)).unwrap_err();

                            Ok(DporRunOutcome::SleepSetPruned { policy })
                        }
                    }
                },
                |_out| sweep::InvariantStatus::Held,
            )
            .await
            .unwrap();

        match outcome {
            ExploreOutcome::AllPassed {
                runs_executed,
                pruned_branches,
                diverged_branches,
            } => {
                assert!(runs_executed >= 2);
                assert_eq!(pruned_branches, 1);
                assert_eq!(diverged_branches, 0);
            }
            other => panic!("expected AllPassed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn divergence_policy_fail_fast_vs_skip_and_continue() {
        let base_cfg = BoundedExhaustiveConfig::new(
            choice::ChoiceBounds::new(0, nz(4)),
            dpor::DporConfig::new(nz(8)),
        );

        let fail_fast = BoundedExhaustiveRunner::new(base_cfg)
            .run(
                |_plan| async {
                    Ok::<_, &'static str>(DporRunOutcome::ScheduleDiverged {
                        expected: Some(ids::WorkerId(2)),
                    })
                },
                |_| sweep::InvariantStatus::Held,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            fail_fast,
            ExploreError::ScheduleDiverged {
                expected: Some(ids::WorkerId(2))
            }
        ));

        let skipped = BoundedExhaustiveRunner::new(
            base_cfg.with_divergence_policy(ExploreDivergence::SkipAndContinue),
        )
        .run(
            |_plan| async {
                Ok::<_, &'static str>(DporRunOutcome::ScheduleDiverged {
                    expected: Some(ids::WorkerId(2)),
                })
            },
            |_| sweep::InvariantStatus::Held,
        )
        .await
        .unwrap();
        assert!(matches!(
            skipped,
            ExploreOutcome::AllPassed {
                diverged_branches: 1,
                ..
            }
        ));
    }
}
