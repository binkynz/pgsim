//! Human-readable sans-IO trace summaries and deterministic execution timelines.

use std::fmt::{self, Write as _};

use crate::{ids, policy, trace};

/// Minimum character width reserved for the event-kind column in rendered timelines.
const EVENT_KIND_WIDTH: usize = 10;

/// Estimated byte size of the two-line timeline header for output buffer pre-allocation.
const ESTIMATED_HEADER_BYTES: usize = 160;

/// Estimated byte size of a single rendered timeline event line for output buffer pre-allocation.
const ESTIMATED_EVENT_BYTES: usize = 64;

/// Hint appended to truncated timeline previews directing users to the full CLI timeline.
const TRUNCATED_HINT: &str = "run `pgsim inspect --timeline <trace>` for full output";

/// Deterministic summary statistics derived from a recorded [`trace::Trace`].
///
/// `preemption_count` counts worker switches between consecutive [`trace::TraceEvent::Step`]
/// events (matching [`crate::shrink::ShrinkCandidate::from_trace`]), **not** DPOR enabled-set
/// preemptions, because `.trace` v1 does not record runnable/enabled sets.
///
/// `fault_count` counts [`trace::TraceEvent::FaultInjected`] events observed in the trace;
/// compare with [`trace::Trace::faults`] to inspect scheduled faults.
///
/// The seven event-variant counts (`step_count`, `fault_count`, `checkpoint_count`,
/// `wakeup_count`, `deadlock_count`, `choice_count`, and `teardown_count`) partition
/// [`trace::Trace::events`] and sum to `trace.events().len()`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TraceSummary {
    /// Seed used for the recorded run.
    pub seed: ids::Seed,
    /// Exploration mode used for the recorded run.
    pub mode: policy::ExplorationMode,
    /// Registered workers in trace order.
    pub workers: Vec<ids::WorkerId>,
    /// Number of [`trace::TraceEvent::Step`] events recorded.
    pub step_count: usize,
    /// Number of worker switches between consecutive [`trace::TraceEvent::Step`] events.
    pub preemption_count: usize,
    /// Number of [`trace::TraceEvent::FaultInjected`] events recorded.
    pub fault_count: usize,
    /// Number of [`trace::TraceEvent::Checkpoint`] events recorded.
    pub checkpoint_count: usize,
    /// Number of [`trace::TraceEvent::WakeupObserved`] events recorded.
    pub wakeup_count: usize,
    /// Number of [`trace::TraceEvent::DeadlockObserved`] events recorded.
    pub deadlock_count: usize,
    /// Number of [`trace::TraceEvent::ChoiceMade`] events recorded.
    pub choice_count: usize,
    /// Number of [`trace::TraceEvent::TeardownCompleted`] events recorded.
    pub teardown_count: usize,
}

impl trace::Trace {
    /// Computes deterministic summary statistics for this trace.
    #[must_use]
    pub fn summary(&self) -> TraceSummary {
        let mut step_count = 0usize;
        let mut preemption_count = 0usize;
        let mut fault_count = 0usize;
        let mut checkpoint_count = 0usize;
        let mut wakeup_count = 0usize;
        let mut deadlock_count = 0usize;
        let mut choice_count = 0usize;
        let mut teardown_count = 0usize;
        let mut prev_step_worker: Option<ids::WorkerId> = None;

        for event in self.events() {
            match event {
                trace::TraceEvent::Step { worker, .. } => {
                    step_count = step_count.saturating_add(1);

                    if let Some(prev) = prev_step_worker
                        && prev != *worker
                    {
                        preemption_count = preemption_count.saturating_add(1);
                    }

                    prev_step_worker = Some(*worker);
                }
                trace::TraceEvent::Checkpoint { .. } => {
                    checkpoint_count = checkpoint_count.saturating_add(1);
                }
                trace::TraceEvent::FaultInjected { .. } => {
                    fault_count = fault_count.saturating_add(1);
                }
                trace::TraceEvent::WakeupObserved { .. } => {
                    wakeup_count = wakeup_count.saturating_add(1);
                }
                trace::TraceEvent::DeadlockObserved { .. } => {
                    deadlock_count = deadlock_count.saturating_add(1);
                }
                trace::TraceEvent::ChoiceMade { .. } => {
                    choice_count = choice_count.saturating_add(1);
                }
                trace::TraceEvent::TeardownCompleted { .. } => {
                    teardown_count = teardown_count.saturating_add(1);
                }
            }
        }

        TraceSummary {
            seed: self.seed(),
            mode: self.mode(),
            workers: self.workers().to_vec(),
            step_count,
            preemption_count,
            fault_count,
            checkpoint_count,
            wakeup_count,
            deadlock_count,
            choice_count,
            teardown_count,
        }
    }

    /// Renders the full trace as a deterministic, terminal-safe, human-readable timeline ending
    /// with a trailing newline.
    #[must_use]
    pub fn render_timeline(&self) -> String {
        self.render_timeline_preview_with_hint(self.events().len(), None)
    }

    /// Renders the trace header and up to `max_events` events as a deterministic timeline ending
    /// with a trailing newline.
    ///
    /// Always emits the header and summary lines. When `self.events().len() > max_events`
    /// (including `max_events == 0`), appends a truncation marker naming the omitted event count
    /// and a generic `pgsim inspect --timeline <trace>` hint.
    #[must_use]
    pub fn render_timeline_preview(&self, max_events: usize) -> String {
        self.render_timeline_preview_with_hint(max_events, Some(TRUNCATED_HINT))
    }

    /// Renders the trace header and up to `max_events` events as a deterministic timeline ending
    /// with a trailing newline, using `truncated_hint` when events are omitted.
    #[must_use]
    pub fn render_timeline_preview_with_hint(
        &self,
        max_events: usize,
        truncated_hint: Option<&str>,
    ) -> String {
        let summary = self.summary();
        let events = self.events();
        let shown = events.len().min(max_events);
        let estimated_bytes =
            ESTIMATED_HEADER_BYTES.saturating_add(shown.saturating_mul(ESTIMATED_EVENT_BYTES));
        let mut out = String::with_capacity(estimated_bytes);

        write_header(&mut out, self, &summary);

        if events.is_empty() {
            let _ = writeln!(out, "(no events)");

            return out;
        }

        let step_width = compute_step_width(&events[..shown]);
        let worker_width = compute_worker_width(self.workers(), &events[..shown]);

        for event in &events[..shown] {
            write_event(&mut out, event, step_width, worker_width);
        }

        if events.len() > max_events {
            let omitted = events.len() - max_events;
            let noun = if omitted == 1 { "event" } else { "events" };

            match truncated_hint {
                Some(hint) => {
                    let _ = writeln!(out, "... ({omitted} more {noun}; {hint})");
                }
                None => {
                    let _ = writeln!(out, "... ({omitted} more {noun})");
                }
            }
        }

        out
    }
}

/// Writes the two-line timeline header summarizing metadata, faults, and counts.
fn write_header(out: &mut String, recorded: &trace::Trace, summary: &TraceSummary) {
    let _ = write!(
        out,
        "trace v{} | seed={} | mode={} | workers=",
        recorded.format_version(),
        summary.seed,
        summary.mode
    );
    write_list(out, &summary.workers);
    let _ = write!(out, " | faults=");
    write_list(out, recorded.faults());
    let _ = writeln!(out);

    let _ = writeln!(
        out,
        "summary: steps={} | preemptions={} | faults={} | checkpoints={} | wakeups={} | deadlocks={} | choices={} | teardowns={}",
        summary.step_count,
        summary.preemption_count,
        summary.fault_count,
        summary.checkpoint_count,
        summary.wakeup_count,
        summary.deadlock_count,
        summary.choice_count,
        summary.teardown_count,
    );
}

/// Formats a single [`trace::TraceEvent`] line using the recorded `step` index.
fn write_event(
    out: &mut String,
    event: &trace::TraceEvent,
    step_width: usize,
    worker_width: usize,
) {
    write_event_prefix(out, event, step_width, worker_width);

    match event {
        trace::TraceEvent::Step { meta, .. } => {
            let _ = write!(out, "{:<EVENT_KIND_WIDTH$}", "step");

            if let Some(metadata) = meta {
                write_step_metadata(out, metadata);
            }

            let _ = writeln!(out);
        }
        trace::TraceEvent::Checkpoint { label, .. } => {
            let _ = write!(out, "{:<EVENT_KIND_WIDTH$} label=\"", "checkpoint");
            write_escaped_label(out, label.as_str());
            let _ = writeln!(out, "\"");
        }
        trace::TraceEvent::FaultInjected {
            site_index, kind, ..
        } => {
            let _ = writeln!(
                out,
                "{:<EVENT_KIND_WIDTH$} site={site_index} kind={kind}",
                "fault"
            );
        }
        trace::TraceEvent::WakeupObserved { .. } => {
            let _ = writeln!(out, "wakeup");
        }
        trace::TraceEvent::DeadlockObserved { cycle, .. } => {
            let _ = writeln!(out, "{:<EVENT_KIND_WIDTH$} cycle={cycle}", "deadlock");
        }
        trace::TraceEvent::TeardownCompleted { .. } => {
            let _ = writeln!(out, "teardown");
        }
        trace::TraceEvent::ChoiceMade { decision, .. } => {
            let _ = writeln!(
                out,
                "{:<EVENT_KIND_WIDTH$} #{} value={}/{}",
                "choice",
                decision.index(),
                decision.value(),
                decision.domain(),
            );
        }
    }
}

/// Writes the left-aligned `step=<n> <worker> ` prefix without allocating intermediate strings.
fn write_event_prefix(
    out: &mut String,
    event: &trace::TraceEvent,
    step_width: usize,
    worker_width: usize,
) {
    let step = event_step(event).get();
    let step_digits = decimal_digits(step);
    let _ = write!(out, "step={step}");
    write_spaces(out, step_width.saturating_sub(step_digits) + 1);

    let worker_len = match event_worker(event) {
        Some(worker) => {
            let _ = write!(out, "{worker}");
            1 + decimal_digits(u64::from(worker.0))
        }
        None => {
            out.push('-');
            1
        }
    };
    write_spaces(out, worker_width.saturating_sub(worker_len) + 1);
}

/// Appends `count` ASCII space characters to `out`.
fn write_spaces(out: &mut String, count: usize) {
    for _ in 0..count {
        out.push(' ');
    }
}

/// Appends non-empty [`trace::StepMetadata`] fields to an active step line.
fn write_step_metadata(out: &mut String, meta: &trace::StepMetadata) {
    if !meta.commands.is_empty() {
        let _ = write!(out, " cmds=");
        write_list(out, &meta.commands);
    }

    if let Some(status) = meta.tx_status {
        let _ = write!(out, " tx={status}");
    }

    if let Some(code) = meta.sqlstate {
        let _ = write!(out, " sqlstate={code}");
    }

    if let Some(fp) = meta.sql_fingerprint {
        let _ = write!(out, " fp={fp}");
    }

    if !meta.blocked_by.is_empty() {
        let _ = write!(out, " blocked_by=");
        write_list(out, &meta.blocked_by);
    }
}

/// Writes a bracketed comma-separated list of `Display` values (`[a,b]`, or `[]` if empty).
fn write_list<T: fmt::Display>(out: &mut String, items: &[T]) {
    let _ = write!(out, "[");

    for (idx, item) in items.iter().enumerate() {
        if idx > 0 {
            let _ = write!(out, ",");
        }

        let _ = write!(out, "{item}");
    }

    let _ = write!(out, "]");
}

/// Escapes quotes, backslashes, control characters (including Unicode C1), line separators,
/// directional marks/overrides/isolates, zero-width characters, and BOM for terminal-safe
/// checkpoint rendering.
fn write_escaped_label(out: &mut String, label: &str) {
    for ch in label.chars() {
        if ch == '"' || ch == '\\' || is_unsafe_terminal_char(ch) {
            let _ = write!(out, "{}", ch.escape_default());
        } else {
            out.push(ch);
        }
    }
}

/// Returns `true` for control (ASCII C0/DEL and Unicode C1), line/paragraph separator
/// (`U+2028`/`U+2029`), Unicode directional formatting (`U+061C`, `U+200E`/`U+200F`,
/// `U+202A..=U+202E`, `U+2066..=U+2069`), zero-width (`U+200B..=U+200D`), and BOM (`U+FEFF`)
/// code points that can spoof or corrupt terminal output.
#[must_use]
pub fn is_unsafe_terminal_char(ch: char) -> bool {
    ch.is_control()
        || matches!(
            ch,
            '\u{061c}'
                | '\u{200b}'..='\u{200f}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
                | '\u{feff}'
        )
}

/// Computes decimal digit width of the largest displayed [`ids::StepIndex`].
fn compute_step_width(events: &[trace::TraceEvent]) -> usize {
    events
        .iter()
        .map(|event| event_step(event).get())
        .max()
        .map_or(1, decimal_digits)
}

/// Computes column width for rendered worker labels (`w<id>` or `-`).
fn compute_worker_width(workers: &[ids::WorkerId], events: &[trace::TraceEvent]) -> usize {
    let max_worker = workers
        .iter()
        .map(|w| w.0)
        .chain(events.iter().filter_map(event_worker).map(|w| w.0))
        .max();

    max_worker.map_or(1, |id| 1 + decimal_digits(u64::from(id)))
}

/// Returns the decimal digit count of `value` (with `0` having width `1`).
const fn decimal_digits(mut value: u64) -> usize {
    let mut digits = 1usize;

    while value >= 10 {
        value /= 10;
        digits += 1;
    }

    digits
}

/// Extracts the recorded [`ids::StepIndex`] from any [`trace::TraceEvent`].
const fn event_step(event: &trace::TraceEvent) -> ids::StepIndex {
    match event {
        trace::TraceEvent::Step { step, .. }
        | trace::TraceEvent::Checkpoint { step, .. }
        | trace::TraceEvent::FaultInjected { step, .. }
        | trace::TraceEvent::WakeupObserved { step, .. }
        | trace::TraceEvent::DeadlockObserved { step, .. }
        | trace::TraceEvent::TeardownCompleted { step, .. }
        | trace::TraceEvent::ChoiceMade { step, .. } => *step,
    }
}

/// Extracts the acting [`ids::WorkerId`] when an event belongs to a single worker.
const fn event_worker(event: &trace::TraceEvent) -> Option<ids::WorkerId> {
    match event {
        trace::TraceEvent::Step { worker, .. }
        | trace::TraceEvent::Checkpoint { worker, .. }
        | trace::TraceEvent::FaultInjected { worker, .. }
        | trace::TraceEvent::WakeupObserved { worker, .. }
        | trace::TraceEvent::TeardownCompleted { worker, .. } => Some(*worker),
        trace::TraceEvent::ChoiceMade { decision, .. } => Some(decision.worker()),
        trace::TraceEvent::DeadlockObserved { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use pgwire_core::{backend, sqlstate};

    use super::*;
    use crate::{choice, fault, lock_graph, observer};

    #[test]
    fn empty_trace_renders_header_and_no_events_marker() {
        let recorded = trace::Trace::new(
            ids::Seed(0),
            policy::ExplorationMode::Pct,
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .unwrap();

        let summary = recorded.summary();
        assert_eq!(summary.seed, ids::Seed(0));
        assert_eq!(summary.mode, policy::ExplorationMode::Pct);
        assert!(summary.workers.is_empty());
        assert_eq!(summary.step_count, 0);
        assert_eq!(summary.preemption_count, 0);
        assert_eq!(summary.fault_count, 0);
        assert_eq!(summary.checkpoint_count, 0);
        assert_eq!(summary.wakeup_count, 0);
        assert_eq!(summary.deadlock_count, 0);
        assert_eq!(summary.choice_count, 0);
        assert_eq!(summary.teardown_count, 0);

        let rendered = recorded.render_timeline();
        assert_eq!(
            rendered,
            "trace v1 | seed=0 | mode=pct | workers=[] | faults=[]\n\
             summary: steps=0 | preemptions=0 | faults=0 | checkpoints=0 | wakeups=0 | deadlocks=0 | choices=0 | teardowns=0\n\
             (no events)\n"
        );
        assert_eq!(recorded.render_timeline_preview(0), rendered);
    }

    #[test]
    fn summary_counts_preemptions_only_across_consecutive_step_events() {
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let label = trace::CheckpointLabel::new("mid").unwrap();
        let recorded = trace::Trace::new(
            ids::Seed(7),
            policy::ExplorationMode::BoundedExhaustive,
            vec![w1, w2],
            vec![fault::ScheduledFault {
                worker: w2,
                site_index: ids::SiteIndex(1),
                kind: fault::FaultKind::AmbiguousCommit,
            }],
            vec![
                trace::TraceEvent::Step {
                    step: ids::StepIndex(0),
                    worker: w1,
                    meta: None,
                },
                // Non-step events by w2 must not count as a preemption switch.
                trace::TraceEvent::WakeupObserved {
                    step: ids::StepIndex(1),
                    worker: w2,
                },
                trace::TraceEvent::Checkpoint {
                    step: ids::StepIndex(1),
                    worker: w2,
                    label,
                },
                trace::TraceEvent::Step {
                    step: ids::StepIndex(2),
                    worker: w1,
                    meta: None,
                },
                trace::TraceEvent::Step {
                    step: ids::StepIndex(3),
                    worker: w2,
                    meta: None,
                },
                trace::TraceEvent::Step {
                    step: ids::StepIndex(4),
                    worker: w1,
                    meta: None,
                },
            ],
        )
        .unwrap();

        let summary = recorded.summary();
        assert_eq!(summary.step_count, 4);
        assert_eq!(summary.preemption_count, 2);
        assert_eq!(summary.fault_count, 0);
        assert_eq!(summary.checkpoint_count, 1);
        assert_eq!(summary.wakeup_count, 1);
    }

    #[test]
    fn render_timeline_includes_all_event_variants_and_escapes_unicode_controls() {
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(12);
        let mut meta = trace::StepMetadata::new();
        meta.commands = vec![
            observer::CommandBucket::Begin,
            observer::CommandBucket::Insert(observer::RowCountBucket::One),
        ];
        meta.tx_status = Some(backend::TransactionStatus::InTransaction);
        meta.sqlstate = Some(sqlstate::SqlState::DEADLOCK_DETECTED);
        meta.sql_fingerprint = Some(trace::SqlFingerprint(0x00ab_cdef_0123_4567));
        meta.blocked_by = vec![w2];

        let label = trace::CheckpointLabel::new(
            "a\u{0085}b\u{202e}c\u{061c}\u{200e}\u{200f}\u{200b}\u{feff}d\"e\\f",
        )
        .unwrap();
        let cycle = lock_graph::WaitCycle::new(vec![w1, w2]).unwrap();
        let self_cycle = lock_graph::WaitCycle::new(vec![w1]).unwrap();
        let decision = choice::ChoiceDecision::new(
            choice::ChoiceIndex(0),
            w1,
            choice::ChoiceDomain::new(3).unwrap(),
            choice::ChoiceValue(2),
        )
        .unwrap();

        let recorded = trace::Trace::new(
            ids::Seed(42),
            policy::ExplorationMode::ExhaustiveFaults,
            vec![w1, w2],
            vec![fault::ScheduledFault {
                worker: w1,
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::DeadlockDetected,
            }],
            vec![
                trace::TraceEvent::Step {
                    step: ids::StepIndex(10),
                    worker: w1,
                    meta: Some(meta),
                },
                trace::TraceEvent::Checkpoint {
                    step: ids::StepIndex(2),
                    worker: w1,
                    label,
                },
                trace::TraceEvent::FaultInjected {
                    step: ids::StepIndex(3),
                    worker: w1,
                    site_index: ids::SiteIndex(0),
                    kind: fault::FaultKind::DeadlockDetected,
                },
                trace::TraceEvent::WakeupObserved {
                    step: ids::StepIndex(4),
                    worker: w2,
                },
                trace::TraceEvent::DeadlockObserved {
                    step: ids::StepIndex(5),
                    cycle,
                },
                trace::TraceEvent::DeadlockObserved {
                    step: ids::StepIndex(6),
                    cycle: self_cycle,
                },
                trace::TraceEvent::ChoiceMade {
                    step: ids::StepIndex(7),
                    decision,
                },
                trace::TraceEvent::TeardownCompleted {
                    step: ids::StepIndex(8),
                    worker: w1,
                },
            ],
        )
        .unwrap();

        let summary = recorded.summary();
        assert_eq!(summary.step_count, 1);
        assert_eq!(summary.fault_count, 1);
        assert_eq!(summary.checkpoint_count, 1);
        assert_eq!(summary.wakeup_count, 1);
        assert_eq!(summary.deadlock_count, 2);
        assert_eq!(summary.choice_count, 1);
        assert_eq!(summary.teardown_count, 1);
        assert_eq!(
            summary.step_count
                + summary.fault_count
                + summary.checkpoint_count
                + summary.wakeup_count
                + summary.deadlock_count
                + summary.choice_count
                + summary.teardown_count,
            recorded.events().len()
        );

        let rendered = recorded.render_timeline();
        assert!(rendered.contains("seed=42 | mode=exhaustive_faults | workers=[w1,w12]"));
        assert!(rendered.contains("faults=[w1:0:deadlock_detected]"));
        assert!(rendered.contains("step=10 w1  step       cmds=[begin,insert(one)] tx=in_transaction sqlstate=40P01 fp=00abcdef01234567 blocked_by=[w12]"));
        assert!(rendered.contains(
            "label=\"a\\u{85}b\\u{202e}c\\u{61c}\\u{200e}\\u{200f}\\u{200b}\\u{feff}d\\\"e\\\\f\""
        ));
        assert!(!rendered.contains('\u{0085}'));
        assert!(!rendered.contains('\u{202e}'));
        assert!(!rendered.contains('\u{061c}'));
        assert!(!rendered.contains('\u{200e}'));
        assert!(!rendered.contains('\u{200f}'));
        assert!(!rendered.contains('\u{200b}'));
        assert!(!rendered.contains('\u{feff}'));
        assert!(rendered.contains("site=0 kind=deadlock_detected"));
        assert!(rendered.contains("wakeup"));
        assert!(rendered.contains("cycle=w1 -> w12 -> w1"));
        assert!(rendered.contains("cycle=w1 -> w1"));
        assert!(rendered.contains("#0 value=2/3"));
        assert!(rendered.contains("teardown"));
        assert!(rendered.ends_with('\n'));
    }

    #[test]
    fn preview_truncates_cleanly_including_zero_limit() {
        let w1 = ids::WorkerId(1);
        let events = vec![
            trace::TraceEvent::Step {
                step: ids::StepIndex(0),
                worker: w1,
                meta: None,
            },
            trace::TraceEvent::WakeupObserved {
                step: ids::StepIndex(1),
                worker: w1,
            },
            trace::TraceEvent::TeardownCompleted {
                step: ids::StepIndex(2),
                worker: w1,
            },
        ];
        let recorded = trace::Trace::new(
            ids::Seed(9),
            policy::ExplorationMode::Scripted,
            vec![w1],
            Vec::new(),
            events,
        )
        .unwrap();

        let p0 = recorded.render_timeline_preview(0);
        assert!(p0.contains("... (3 more events;"));
        assert!(!p0.contains("step=0"));

        let p2 = recorded.render_timeline_preview(2);
        assert!(p2.contains("step=0"));
        assert!(p2.contains("step=1"));
        assert!(!p2.contains("step=2"));
        assert!(p2.contains("... (1 more event;"));

        let p2_no_hint = recorded.render_timeline_preview_with_hint(2, None);
        assert!(p2_no_hint.contains("... (1 more event)\n"));
        assert!(!p2_no_hint.contains("<trace>"));

        let p3 = recorded.render_timeline_preview(3);
        assert_eq!(p3, recorded.render_timeline());
        assert!(!p3.contains("more event"));

        let p99 = recorded.render_timeline_preview(99);
        assert_eq!(p99, recorded.render_timeline());
    }
}
