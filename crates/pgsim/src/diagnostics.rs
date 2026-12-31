//! Rich human-readable diagnostics for `assert_passed()` across exploration outcomes.

use std::{
    fmt::Write as _,
    path::{Path, PathBuf},
};

use pgsim_core::{ids, trace};

use crate::{shrink, sim};

/// Maximum number of trace events shown in `assert_passed()` timeline previews.
const TIMELINE_PREVIEW_EVENTS: usize = 20;

/// Shared borrowed failure metadata projected from outcome enums (`ExploreOutcome`, `FuzzOutcome`,
/// and `SweepOutcome`).
pub(crate) struct FailureArtifactsRef<'a> {
    pub(crate) outcome: &'a sim::SimOutcome,
    pub(crate) reason: &'a str,
    pub(crate) shrunk: Option<&'a shrink::ShrinkOutcome>,
    pub(crate) trace_path: Option<&'a Path>,
}

impl<'a> FailureArtifactsRef<'a> {
    /// Returns the minimized trace when auto-shrink reduced the failure, or the initial trace.
    pub(crate) const fn failing_trace(&self) -> &'a trace::Trace {
        if let Some(shrunk) = self.shrunk
            && let Some(minimized) = shrunk.minimized_trace()
        {
            return minimized;
        }

        self.outcome.trace()
    }
}

/// Shared mutable slot for attaching post-failure auto-shrink and saved-trace metadata.
pub(crate) struct FailureArtifactsMut<'a> {
    pub(crate) shrunk: &'a mut Option<Box<shrink::ShrinkOutcome>>,
    pub(crate) trace_path: &'a mut Option<PathBuf>,
}

impl FailureArtifactsMut<'_> {
    pub(crate) fn attach(
        self,
        shrunk_outcome: Option<shrink::ShrinkOutcome>,
        saved_trace_path: Option<PathBuf>,
    ) {
        *self.shrunk = shrunk_outcome.map(Box::new);
        *self.trace_path = saved_trace_path;
    }
}

/// Shared failure-artifact projection unifying accessors across exploration, fuzz, and sweep
/// outcomes.
pub(crate) trait HasFailureArtifacts {
    fn failure_artifacts(&self) -> Option<FailureArtifactsRef<'_>>;
    fn failure_artifacts_mut(&mut self) -> Option<FailureArtifactsMut<'_>>;
}

/// Generates the shared outcome inspection, assertion, and artifact-attachment methods for an
/// outcome enum implementing [`HasFailureArtifacts`].
macro_rules! impl_outcome_artifact_accessors {
    (
        $ty:ty,
        passed_doc = $passed_doc:expr,
        failed_doc = $failed_doc:expr,
        reason_doc = $reason_doc:expr,
        assert_passed_doc = $assert_passed_doc:expr,
        assert_failed_doc = $assert_failed_doc:expr,
        assert_failed_msg = $assert_failed_msg:expr $(,)?
    ) => {
        impl $ty {
            #[doc = $passed_doc]
            #[must_use]
            pub const fn is_passed(&self) -> bool {
                matches!(self, Self::AllPassed { .. })
            }

            #[doc = $failed_doc]
            #[must_use]
            pub const fn is_failed(&self) -> bool {
                !self.is_passed()
            }

            #[doc = $reason_doc]
            #[must_use]
            pub fn failure_reason(&self) -> Option<&str> {
                crate::diagnostics::HasFailureArtifacts::failure_artifacts(self).map(|a| a.reason)
            }

            /// Returns the auto-shrink outcome when shrinking ran after a failure.
            #[must_use]
            pub fn shrunk(&self) -> Option<&crate::shrink::ShrinkOutcome> {
                crate::diagnostics::HasFailureArtifacts::failure_artifacts(self)
                    .and_then(|a| a.shrunk)
            }

            /// Returns the saved failing trace path, if `save_trace()` persisted one.
            #[must_use]
            pub fn trace_path(&self) -> Option<&std::path::Path> {
                crate::diagnostics::HasFailureArtifacts::failure_artifacts(self)
                    .and_then(|a| a.trace_path)
            }

            /// Returns the minimized trace when `auto_shrink()` produced a strictly smaller
            /// reproducing trace, or the initial failing trace otherwise.
            #[must_use]
            pub fn failing_trace(&self) -> Option<&pgsim_core::trace::Trace> {
                crate::diagnostics::HasFailureArtifacts::failure_artifacts(self)
                    .map(|a| a.failing_trace())
            }

            #[doc = $assert_passed_doc]
            #[track_caller]
            pub fn assert_passed(&self) {
                assert!(self.is_passed(), "{}", self.format_failure_report());
            }

            #[doc = $assert_failed_doc]
            #[track_caller]
            pub fn assert_failed(&self) {
                assert!(self.is_failed(), $assert_failed_msg);
            }

            /// Attaches post-failure auto-shrink and saved-trace metadata.
            pub(crate) fn attach_failure_artifacts(
                &mut self,
                shrunk_outcome: Option<crate::shrink::ShrinkOutcome>,
                saved_trace_path: Option<std::path::PathBuf>,
            ) {
                if let Some(slot) =
                    crate::diagnostics::HasFailureArtifacts::failure_artifacts_mut(self)
                {
                    slot.attach(shrunk_outcome, saved_trace_path);
                }
            }
        }
    };
}

pub(crate) use impl_outcome_artifact_accessors;

/// Borrowed failure details formatted into a single diagnostic assertion message.
pub(crate) struct FailureReport<'a> {
    /// Short outcome heading (for example, `"exploration failed"` or `"sweep failed"`).
    pub(crate) heading: &'static str,
    /// Shared failure metadata projected from the outcome.
    pub(crate) artifacts: FailureArtifactsRef<'a>,
    /// Optional run seed override (defaults to `artifacts.outcome.trace().seed()`).
    pub(crate) seed_override: Option<ids::Seed>,
    /// Optional preformatted key-value fields emitted on the primary context line alongside seed.
    pub(crate) primary_prefix: Option<String>,
    /// Optional extra key-value fields appended after seed on the primary context line.
    pub(crate) primary_suffix: Option<String>,
    /// Optional secondary context line (`(base_label, value)`), prefixed with `initial_` when
    /// auto-shrink produced a strictly smaller reproducing trace.
    pub(crate) secondary_field: Option<(&'static str, String)>,
    /// Optional primary field (`(base_label, value)`) prefixed with `initial_` when minimized.
    pub(crate) primary_initial_field: Option<(&'static str, String)>,
}

/// Renders a structured multi-line failure report without leaking connection credentials.
pub(crate) fn format_failure_report(report: &FailureReport<'_>) -> String {
    let mut out = String::new();
    let artifacts = &report.artifacts;
    let is_minimized = artifacts
        .shrunk
        .and_then(shrink::ShrinkOutcome::minimized_trace)
        .is_some();
    let seed = report
        .seed_override
        .unwrap_or_else(|| artifacts.outcome.trace().seed());
    let seed_label = if is_minimized { "initial_seed" } else { "seed" };

    let safe_reason = escape_terminal_text(artifacts.reason);
    let _ = writeln!(out, "{}: {safe_reason}", report.heading);

    let mut primary = String::new();
    if let Some((label, value)) = &report.primary_initial_field {
        let prefix = if is_minimized { "initial_" } else { "" };
        let _ = write!(primary, "{prefix}{label}={value} | ");
    }
    if let Some(prefix) = &report.primary_prefix {
        let _ = write!(primary, "{prefix} | ");
    }
    let _ = write!(primary, "{seed_label}={seed}");
    if let Some(suffix) = &report.primary_suffix {
        let _ = write!(primary, " | {suffix}");
    }
    let _ = writeln!(out, "  {}", escape_terminal_text(&primary));

    if let Some((label, value)) = &report.secondary_field {
        let prefix = if is_minimized { "initial_" } else { "" };
        let secondary = format!("{prefix}{label}={value}");
        let _ = writeln!(out, "  {}", escape_terminal_text(&secondary));
    }

    if let Some(shrunk) = artifacts.shrunk {
        match shrunk.reproduction() {
            shrink::ReproductionStatus::Reproduced => {
                let _ = writeln!(
                    out,
                    "  shrink: {} -> {} ({} evals)",
                    shrunk.initial_size(),
                    shrunk.final_size(),
                    shrunk.evaluations()
                );
            }
            shrink::ReproductionStatus::NotReproduced => {
                let _ = writeln!(
                    out,
                    "  shrink: not reproduced ({} evals)",
                    shrunk.evaluations()
                );
            }
        }
    }

    if let Some(path) = artifacts.trace_path {
        let raw_path = path.display().to_string();
        let safe_path = escape_terminal_text(&raw_path);
        let cli_path = if safe_path.starts_with('-') {
            format!("./{safe_path}")
        } else {
            safe_path.clone()
        };
        let quoted = quote_shell_arg(&cli_path);

        let _ = writeln!(out, "  trace saved: {safe_path}");
        let _ = writeln!(out, "  inspect: pgsim inspect --timeline {quoted}");
        let _ = writeln!(
            out,
            "  replay:  pgsim replay --upstream <DATABASE_URL> {quoted} -- <harness>  (or Scenario::replay in Rust)"
        );
    }

    let recorded = artifacts.failing_trace();
    let preview = if artifacts.trace_path.is_some() {
        recorded.render_timeline_preview_with_hint(TIMELINE_PREVIEW_EVENTS, None)
    } else {
        recorded.render_timeline_preview(TIMELINE_PREVIEW_EVENTS)
    };

    let _ = writeln!(out, "  timeline:");

    for line in preview.lines() {
        let _ = writeln!(out, "    {line}");
    }

    out
}

/// Formats a compact bracketed list of `Display` values for context lines.
pub(crate) fn format_display_list<T: std::fmt::Display>(items: &[T]) -> String {
    let mut out = String::from("[");

    for (idx, item) in items.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }

        let _ = write!(out, "{item}");
    }

    out.push(']');
    out
}

/// Escapes control, line-separator, directional, zero-width, and BOM characters for terminal-safe
/// diagnostic output while preserving printable punctuation.
fn escape_terminal_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());

    for ch in text.chars() {
        if trace::is_unsafe_terminal_char(ch) {
            let _ = write!(out, "{}", ch.escape_default());
        } else {
            out.push(ch);
        }
    }

    out
}

/// Returns a shell-safe POSIX argument string, quoting only when special characters appear.
fn quote_shell_arg(arg: &str) -> String {
    if !arg.is_empty()
        && arg.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'_' | b'-' | b':' | b'+' | b'=')
        })
    {
        return arg.to_owned();
    }

    let mut out = String::with_capacity(arg.len() + 2);
    out.push('\'');

    for ch in arg.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }

    out.push('\'');
    out
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use pgsim_core::{choice, fault, ids, policy, shrink as core_shrink, trace};

    use super::*;
    use crate::{explore, fuzz, sweep, test_support};

    fn sample_trace(mode: policy::ExplorationMode, event_count: usize) -> trace::Trace {
        let w1 = ids::WorkerId(1);
        let events = (0..event_count)
            .map(|i| trace::TraceEvent::Step {
                step: ids::StepIndex(i as u64),
                worker: w1,
                meta: None,
            })
            .collect();

        trace::Trace::new(
            ids::Seed(42),
            mode,
            vec![w1],
            vec![fault::ScheduledFault {
                worker: w1,
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::AmbiguousCommit,
            }],
            events,
        )
        .unwrap()
    }

    fn sample_shrunk(
        mode: policy::ExplorationMode,
        status: shrink::ReproductionStatus,
    ) -> shrink::ShrinkOutcome {
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let candidate = core_shrink::ShrinkCandidate::new(
            [w1, w2].into_iter().collect(),
            vec![fault::ScheduledFault {
                worker: w1,
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::AmbiguousCommit,
            }],
            Vec::new(),
        )
        .unwrap();
        let report = if status.is_reproduced() {
            core_shrink::ScenarioShrinker::run(candidate, |cand| {
                if cand.workers().contains(&w1) && !cand.faults().is_empty() {
                    core_shrink::TestOutcome::ReproducesFailure
                } else {
                    core_shrink::TestOutcome::PassedOrIrrelevant
                }
            })
        } else {
            core_shrink::ShrinkReport::not_reproduced(candidate, 11)
        };

        match status {
            shrink::ReproductionStatus::Reproduced => {
                shrink::ShrinkOutcome::reproduced_outcome(report, Some(sample_trace(mode, 25)))
            }
            shrink::ReproductionStatus::NotReproduced => {
                shrink::ShrinkOutcome::not_reproduced(report)
            }
        }
    }

    #[test]
    fn explore_report_contains_reason_context_shrink_path_and_truncated_timeline() {
        let outcome = test_support::stub_outcome(
            policy::ExplorationMode::BoundedExhaustive,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        let d2 = choice::ChoiceDomain::new(2).unwrap();
        let choice_dec = choice::ChoiceDecision::new(
            choice::ChoiceIndex(0),
            ids::WorkerId(1),
            d2,
            choice::ChoiceValue(1),
        )
        .unwrap();
        let explore_outcome = explore::ExploreOutcome::FailureFound {
            run_index: 3,
            choices: vec![choice_dec],
            outcome: Box::new(outcome),
            reason: "lost update: expected 20, got 10".to_owned(),
            shrunk: Some(Box::new(sample_shrunk(
                policy::ExplorationMode::BoundedExhaustive,
                shrink::ReproductionStatus::Reproduced,
            ))),
            trace_path: Some(PathBuf::from("/tmp/my trace.trace")),
        };

        let report = explore_outcome.format_failure_report();
        assert!(report.contains("exploration failed: lost update: expected 20, got 10"));
        assert!(report.contains("run_index=3"));
        assert!(report.contains("initial_seed=1"));
        assert!(report.contains("initial_choices=[#0 w1 1/2]"));
        assert!(report.contains("shrink: 3 -> 2 ("));
        assert!(report.contains("evals)"));
        assert!(report.contains("trace saved: /tmp/my trace.trace"));
        assert!(report.contains("pgsim inspect --timeline '/tmp/my trace.trace'"));
        assert!(
            report.contains(
                "pgsim replay --upstream <DATABASE_URL> '/tmp/my trace.trace' -- <harness>"
            )
        );
        assert!(report.contains("... (5 more events)"));
        assert!(!report.contains("<trace>"));
    }

    #[test]
    fn report_escapes_terminal_controls_and_prefixes_leading_dash_paths() {
        let outcome = test_support::stub_outcome(
            policy::ExplorationMode::BoundedExhaustive,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        let explore_outcome = explore::ExploreOutcome::FailureFound {
            run_index: 0,
            choices: Vec::new(),
            outcome: Box::new(outcome),
            reason: "bad\nline\x1b[31m\u{202e}spoof".to_owned(),
            shrunk: None,
            trace_path: Some(PathBuf::from("-fail\n\u{200e}.trace")),
        };

        let report = explore_outcome.format_failure_report();
        assert!(report.contains("bad\\nline\\u{1b}[31m\\u{202e}spoof"));
        assert!(!report.contains('\u{1b}'));
        assert!(!report.contains('\u{202e}'));
        assert!(!report.contains('\u{200e}'));
        assert!(report.contains("pgsim inspect --timeline './-fail\\n\\u{200e}.trace'"));
        assert!(report.contains(
            "pgsim replay --upstream <DATABASE_URL> './-fail\\n\\u{200e}.trace' -- <harness>"
        ));
    }

    #[test]
    fn sweep_report_distinguishes_baseline_and_single_fault_failure() {
        let outcome = test_support::stub_outcome(
            policy::ExplorationMode::ExhaustiveFaults,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        let baseline = sweep::SweepOutcome::BaselineFailed {
            outcome: Box::new(outcome.clone()),
            reason: "broken baseline".to_owned(),
            shrunk: None,
            trace_path: None,
        };
        let baseline_report = baseline.format_failure_report();
        assert!(baseline_report.contains("sweep baseline failed: broken baseline"));
        assert!(baseline_report.contains("seed=1"));

        let single = sweep::SweepOutcome::FailureFound {
            fault: fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(2),
                kind: fault::FaultKind::AmbiguousCommit,
            },
            outcome: Box::new(outcome.clone()),
            reason: "duplicate charge".to_owned(),
            faults_tested: 4,
            shrunk: Some(Box::new(sample_shrunk(
                policy::ExplorationMode::ExhaustiveFaults,
                shrink::ReproductionStatus::NotReproduced,
            ))),
            trace_path: Some(PathBuf::from("/tmp/fail.trace")),
        };
        let single_report = single.format_failure_report();
        assert!(single_report.contains("sweep failed: duplicate charge"));
        assert!(single_report.contains("fault=w1:2:ambiguous_commit"));
        assert!(single_report.contains("faults_tested=4"));
        assert!(single_report.contains("seed=1"));
        assert!(single_report.contains("shrink: not reproduced (11 evals)"));
        assert!(single_report.contains("pgsim inspect --timeline /tmp/fail.trace"));

        let shrunk_single = sweep::SweepOutcome::FailureFound {
            fault: fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(2),
                kind: fault::FaultKind::AmbiguousCommit,
            },
            outcome: Box::new(outcome),
            reason: "duplicate charge".to_owned(),
            faults_tested: 4,
            shrunk: Some(Box::new(sample_shrunk(
                policy::ExplorationMode::ExhaustiveFaults,
                shrink::ReproductionStatus::Reproduced,
            ))),
            trace_path: Some(PathBuf::from("/tmp/fail.trace")),
        };
        let shrunk_report = shrunk_single.format_failure_report();
        assert!(shrunk_report.contains("sweep failed: duplicate charge"));
        assert!(shrunk_report.contains("initial_fault=w1:2:ambiguous_commit"));
        assert!(shrunk_report.contains("initial_seed=1"));
        assert!(shrunk_report.contains("shrink: 3 -> 2 ("));
    }

    #[test]
    fn fuzz_report_contains_input_summary_and_coverage() {
        let outcome = test_support::stub_outcome(
            policy::ExplorationMode::CoverageGuided,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        let input = policy::coverage::EvolutionInput::new(
            ids::Seed(99),
            ids::PreemptionBound(1),
            ids::YieldBudget::new(2).unwrap(),
            vec![fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::DeadlockDetected,
            }],
            Vec::new(),
            std::collections::BTreeMap::new(),
        );
        let fuzz_outcome = fuzz::FuzzOutcome::FailureFound {
            run_index: 7,
            input,
            outcome: Box::new(outcome),
            reason: "invariant violated".to_owned(),
            coverage_features: 19,
            shrunk: None,
            trace_path: Some(PathBuf::from("/tmp/fuzz.trace")),
        };

        let report = fuzz_outcome.format_failure_report();
        assert!(report.contains("fuzz run failed: invariant violated"));
        assert!(report.contains("run_index=7"));
        assert!(report.contains("seed=99"));
        assert!(report.contains("coverage_features=19"));
        assert!(report.contains("faults=[w1:0:deadlock_detected]"));
        assert!(report.contains("pgsim inspect --timeline /tmp/fuzz.trace"));
    }
}
