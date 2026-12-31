//! Rich human-readable diagnostics for `assert_passed()` across exploration outcomes.

use std::{fmt::Write as _, path::Path};

use pgsim_core::trace;

use crate::shrink;

/// Maximum number of trace events shown in `assert_passed()` timeline previews.
const TIMELINE_PREVIEW_EVENTS: usize = 20;

/// Borrowed failure details formatted into a single diagnostic assertion message.
pub(crate) struct FailureReport<'a> {
    /// Short outcome heading (for example, `"exploration failed"` or `"sweep failed"`).
    pub(crate) heading: &'static str,
    /// Invariant violation message reported by the checker.
    pub(crate) reason: &'a str,
    /// Preformatted key-value summary lines describing the failing run inputs.
    pub(crate) context_lines: &'a [String],
    /// Auto-shrink outcome attached to the failure, if shrinking ran.
    pub(crate) shrunk: Option<&'a shrink::ShrinkOutcome>,
    /// Path to the saved `.trace` v1 file, if persisted.
    pub(crate) trace_path: Option<&'a Path>,
    /// Minimized (or initial) failing trace to preview, if available.
    pub(crate) failing_trace: Option<&'a trace::Trace>,
}

/// Renders a structured multi-line failure report without leaking connection credentials.
pub(crate) fn format_failure_report(report: &FailureReport<'_>) -> String {
    let mut out = String::new();

    let safe_reason = escape_terminal_text(report.reason);
    let _ = writeln!(out, "{}: {safe_reason}", report.heading);

    for line in report.context_lines {
        let safe_line = escape_terminal_text(line);
        let _ = writeln!(out, "  {safe_line}");
    }

    if let Some(shrunk) = report.shrunk {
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

    if let Some(path) = report.trace_path {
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

    if let Some(recorded) = report.failing_trace {
        let preview = if report.trace_path.is_some() {
            recorded.render_timeline_preview_with_hint(TIMELINE_PREVIEW_EVENTS, None)
        } else {
            recorded.render_timeline_preview(TIMELINE_PREVIEW_EVENTS)
        };

        let _ = writeln!(out, "  timeline:");

        for line in preview.lines() {
            let _ = writeln!(out, "    {line}");
        }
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
        );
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

        let trace = matches!(status, shrink::ReproductionStatus::Reproduced)
            .then(|| sample_trace(mode, 25));

        shrink::ShrinkOutcome::new(status, report, trace)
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
