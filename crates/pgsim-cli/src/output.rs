//! Canonical JSON / NDJSON schema v1 envelopes and typed DTOs for all `pgsim` subcommands.

use std::{
    io::{self, IsTerminal, Write},
    net::SocketAddr,
    time::Duration,
};

use pgsim::core::{choice, fault, ids, lock_graph, policy, shrink, trace};
use pgsim_proxy::{config as proxy_config, pg_control};
use serde::{Deserialize, Serialize};

/// Canonical CLI JSON/NDJSON envelope schema version.
pub(crate) const CLI_SCHEMA_VERSION: u32 = 1;

/// Formatting mode selected via global `--pretty` / `--compact` flags (or stdout TTY detection).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonFormatting {
    /// Indented multi-line JSON (default when stdout is a terminal).
    Pretty,
    /// Single-line compact JSON (default when stdout is piped).
    Compact,
}

impl JsonFormatting {
    /// Resolves formatting from global `--pretty` and `--compact` flags, defaulting to `Pretty`
    /// on interactive terminals and `Compact` when piped.
    pub(crate) fn resolve(pretty: bool, compact: bool) -> Self {
        if pretty {
            Self::Pretty
        } else if compact {
            Self::Compact
        } else if io::stdout().is_terminal() {
            Self::Pretty
        } else {
            Self::Compact
        }
    }

    /// Writes `value` to stdout using this formatting mode and flushes immediately.
    pub(crate) fn write<T: Serialize>(self, value: &T) -> io::Result<()> {
        let encoded = match self {
            Self::Pretty => serde_json::to_string_pretty(value),
            Self::Compact => serde_json::to_string(value),
        }
        .map_err(io::Error::other)?;
        let mut stdout = io::stdout();

        writeln!(stdout, "{encoded}")?;
        stdout.flush()
    }

    /// Writes a single compact NDJSON line to stdout and flushes immediately.
    pub(crate) fn write_ndjson_line<T: Serialize>(value: &T) -> io::Result<()> {
        let encoded = serde_json::to_string(value).map_err(io::Error::other)?;
        let mut stdout = io::stdout();

        writeln!(stdout, "{encoded}")?;
        stdout.flush()
    }
}

/// Converts a [`Duration`] into whole milliseconds saturating at `u64::MAX`.
pub(crate) fn duration_ms(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

/// Standard envelope wrapping every non-streaming subcommand JSON response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CommandEnvelope<T> {
    /// Envelope schema version (always [`CLI_SCHEMA_VERSION`]).
    pub(crate) schema_version: u32,
    /// Subcommand name (`doctor`, `inspect`, `diff`, `sweep`, `shrink`, `explore`, `fuzz`).
    pub(crate) command: String,
    /// Canonical outcome label for this subcommand.
    pub(crate) outcome: String,
    /// Wall-clock command duration in milliseconds.
    pub(crate) duration_ms: u64,
    /// Subcommand-specific payload flattened into the envelope object.
    #[serde(flatten)]
    pub(crate) payload: T,
}

impl<T> CommandEnvelope<T> {
    /// Constructs a v1 command envelope with the given outcome, elapsed time, and payload.
    pub(crate) fn new(
        command: impl Into<String>,
        outcome: impl Into<String>,
        elapsed: Duration,
        payload: T,
    ) -> Self {
        Self {
            schema_version: CLI_SCHEMA_VERSION,
            command: command.into(),
            outcome: outcome.into(),
            duration_ms: duration_ms(elapsed),
            payload,
        }
    }
}

/// Structured error body emitted inside fatal CLI error envelopes and NDJSON `error` events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ErrorDetailJson {
    /// Stable `snake_case` error code.
    pub(crate) code: String,
    /// Human-readable error message.
    pub(crate) message: String,
}

/// Fatal error envelope emitted on stdout when a non-streaming command returns `Err(CliError)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ErrorEnvelopeJson {
    /// Envelope schema version (always [`CLI_SCHEMA_VERSION`]).
    pub(crate) schema_version: u32,
    /// Subcommand name that failed.
    pub(crate) command: String,
    /// Always `"error"`.
    pub(crate) outcome: String,
    /// Structured error details.
    pub(crate) error: ErrorDetailJson,
}

impl ErrorEnvelopeJson {
    /// Builds a v1 error envelope for `command`.
    pub(crate) fn new(
        command: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            schema_version: CLI_SCHEMA_VERSION,
            command: command.into(),
            outcome: "error".to_owned(),
            error: ErrorDetailJson {
                code: code.into(),
                message: message.into(),
            },
        }
    }
}

/// Suggested follow-up commands emitted in failure JSON envelopes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct NextCommandsJson {
    /// Command to inspect the saved `.trace` v1 file.
    pub(crate) inspect: String,
    /// Command to replay the saved `.trace` v1 file.
    pub(crate) replay: String,
    /// Command to minimize the saved `.trace` v1 file.
    pub(crate) shrink: String,
}

impl NextCommandsJson {
    /// Builds follow-up commands pointing at `trace_path` with redacted upstream credentials.
    pub(crate) fn for_trace(trace_path: &str, upstream: &proxy_config::UpstreamEndpoint) -> Self {
        let redacted = upstream.redacted_url();

        Self {
            inspect: format!("pgsim inspect {trace_path}"),
            replay: format!("pgsim replay {trace_path} --upstream {redacted}"),
            shrink: format!("pgsim shrink {trace_path} --upstream {redacted} -- <cmd>"),
        }
    }
}

/// Detailed metadata for the fault site that triggered a failing sweep run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TriggeredFaultJson {
    /// Worker identifier targeted by the fault.
    pub(crate) worker: ids::WorkerId,
    /// Zero-based per-worker site index targeted by the fault.
    pub(crate) site_index: ids::SiteIndex,
    /// Fault class that was injected.
    pub(crate) kind: fault::FaultKind,
    /// Wire boundary site kind observed at this site, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) site_kind: Option<fault::SiteKind>,
    /// Redacted SQL fingerprint attributed to this site, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sql_fingerprint: Option<trace::SqlFingerprint>,
    /// Effective isolation level active at this site, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) isolation: Option<fault::IsolationLevel>,
}

impl TriggeredFaultJson {
    /// Builds triggered-fault metadata by joining `scheduled` with `observed_sites`.
    pub(crate) fn from_scheduled(
        scheduled: &fault::ScheduledFault,
        observed_sites: &[fault::FaultSite],
    ) -> Self {
        let matched = observed_sites
            .iter()
            .find(|site| site.worker == scheduled.worker && site.index == scheduled.site_index);

        Self {
            worker: scheduled.worker,
            site_index: scheduled.site_index,
            kind: scheduled.kind,
            site_kind: matched.map(|site| site.kind),
            sql_fingerprint: matched.and_then(|site| site.sql_fingerprint),
            isolation: matched.and_then(|site| site.isolation),
        }
    }
}

/// Bounded child output and exit details attached to failing external harness envelopes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct HarnessDiagnosticsJson {
    /// Trailing UTF-8 output captured from the harness child's stdout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) harness_stdout_tail: Option<String>,
    /// Trailing UTF-8 output captured from the harness child's stderr.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) harness_stderr_tail: Option<String>,
    /// Exit code reported by the harness child process (when exited normally).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) harness_exit_code: Option<i32>,
}

/// Canonical status label for a [`pg_control::DoctorStatus`] value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DoctorStatusLabel {
    /// Preflight check passed.
    Pass,
    /// Preflight check emitted a warning.
    Warn,
    /// Preflight check failed.
    Fail,
    /// Unrecognized future status variant.
    Unknown,
}

impl DoctorStatusLabel {
    /// Maps a [`pg_control::DoctorStatus`] into its canonical label variant.
    pub(crate) const fn from_status(status: pg_control::DoctorStatus) -> Self {
        match status {
            pg_control::DoctorStatus::Pass => Self::Pass,
            pg_control::DoctorStatus::Warn => Self::Warn,
            pg_control::DoctorStatus::Fail => Self::Fail,
            _ => Self::Unknown,
        }
    }

    /// Returns the lowercase JSON status string (`pass`, `warn`, `fail`, `unknown`).
    pub(crate) const fn as_lower(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Warn => "warn",
            Self::Fail => "fail",
            Self::Unknown => "unknown",
        }
    }
}

/// JSON representation of a single `doctor` preflight check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DoctorCheckJson {
    /// Short identifier of the preflight check.
    pub(crate) name: String,
    /// Lowercase status string (`pass`, `warn`, `fail`, or `unknown`).
    pub(crate) status: String,
    /// Human-readable check diagnostic detail.
    pub(crate) detail: String,
}

/// JSON payload for `pgsim doctor`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DoctorOutputJson {
    /// Whether all required preflight checks passed without failures.
    pub(crate) healthy: bool,
    /// Server default transaction isolation level detected by `doctor`.
    pub(crate) detected_isolation: fault::IsolationLevel,
    /// Individual preflight check results.
    pub(crate) checks: Vec<DoctorCheckJson>,
}

impl DoctorOutputJson {
    /// Builds a JSON report DTO from a [`pg_control::DoctorReport`].
    pub(crate) fn from_report(report: &pg_control::DoctorReport) -> Self {
        let checks = report
            .checks
            .iter()
            .map(|check| DoctorCheckJson {
                name: check.name.clone(),
                status: DoctorStatusLabel::from_status(check.status)
                    .as_lower()
                    .to_owned(),
                detail: check.detail.clone(),
            })
            .collect();

        Self {
            healthy: report.is_healthy(),
            detected_isolation: report.detected_isolation,
            checks,
        }
    }
}

/// JSON payload for `pgsim inspect`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InspectOutputJson {
    /// Trace schema format version (currently `1`).
    pub(crate) format_version: u32,
    /// Deterministic seed recorded in the trace.
    pub(crate) seed: ids::Seed,
    /// Exploration mode recorded in the trace.
    pub(crate) mode: policy::ExplorationMode,
    /// Worker identifiers recorded in the trace.
    pub(crate) workers: Vec<ids::WorkerId>,
    /// Scheduled faults recorded in the trace.
    pub(crate) faults: Vec<fault::ScheduledFault>,
    /// Ordered trace events recorded during execution.
    pub(crate) events: Vec<trace::TraceEvent>,
}

impl InspectOutputJson {
    /// Builds a JSON DTO from a validated trace.
    pub(crate) fn from_trace(recorded: &trace::Trace) -> Self {
        Self {
            format_version: recorded.format_version(),
            seed: recorded.seed(),
            mode: recorded.mode(),
            workers: recorded.workers().to_vec(),
            faults: recorded.faults().to_vec(),
            events: recorded.events().to_vec(),
        }
    }
}

/// JSON payload for `pgsim diff`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DiffOutputJson {
    /// Full structured trace diff matching [`trace::TraceDiff`].
    pub(crate) diff: trace::TraceDiff,
}

/// NDJSON lifecycle event wrapper emitted by `pgsim proxy` and `pgsim replay`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ServerEventEnvelopeJson {
    /// Envelope schema version (always [`CLI_SCHEMA_VERSION`]).
    pub(crate) schema_version: u32,
    /// Flattened event payload containing `"event"` (`ready`, `completed`, or `error`).
    #[serde(flatten)]
    pub(crate) body: ServerEventJson,
}

impl ServerEventEnvelopeJson {
    /// Wraps a streaming server event with [`CLI_SCHEMA_VERSION`].
    pub(crate) const fn new(body: ServerEventJson) -> Self {
        Self {
            schema_version: CLI_SCHEMA_VERSION,
            body,
        }
    }
}

/// NDJSON lifecycle events emitted by `pgsim proxy` and `pgsim replay`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub(crate) enum ServerEventJson {
    /// Listeners are bound and ready to accept worker and Control RPC connections.
    Ready {
        /// Control RPC protocol version supported by this proxy.
        protocol_version: u32,
        /// `pgsim` CLI/proxy version string.
        pgsim_version: String,
        /// Bound local TCP address of the PostgreSQL proxy listener.
        proxy_listen: SocketAddr,
        /// Bound local TCP address of the NDJSON Control RPC listener.
        rpc_listen: SocketAddr,
    },
    /// Server shutdown completed with the recorded trace and run summary.
    Completed {
        /// Validated redacted simulation trace.
        trace: trace::Trace,
        /// Candidate fault sites observed during execution.
        observed_sites: Vec<fault::FaultSite>,
        /// Scheduled faults that fired during execution.
        faults_fired: Vec<fault::ScheduledFault>,
        /// Wait-for deadlock cycles detected among managed workers.
        deadlocks: Vec<lock_graph::WaitCycle>,
        /// Deterministic `any()` choice decisions recorded during execution.
        choices: Vec<choice::ChoiceDecision>,
        /// Number of distinct coverage features collected during execution.
        coverage_features: usize,
        /// Total server runtime duration in milliseconds.
        duration_ms: u64,
    },
    /// Server failed with a fatal error.
    Error {
        /// Structured error detail.
        error: ErrorDetailJson,
    },
}

/// JSON payload for `pgsim sweep`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SweepOutputJson {
    /// Sweep outcome label (`all_passed`, `baseline_failed`, or `failure_found`).
    pub(crate) status: String,
    /// Number of single-fault runs executed after the baseline.
    pub(crate) faults_tested: usize,
    /// Invariant failure message when the baseline or a fault run failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<String>,
    /// Single fault that triggered failure, when `status == "failure_found"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) fault: Option<fault::ScheduledFault>,
    /// Enriched details for the triggered fault site, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) triggered_fault: Option<TriggeredFaultJson>,
    /// Path where the failing `.trace` v1 file was written, if `--trace-out` was set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_out: Option<String>,
    /// Count of candidate fault sites observed during the reported run.
    pub(crate) observed_site_count: usize,
    /// Scheduled faults that fired during the reported run.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Wait-for deadlock cycles detected during the reported run.
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Number of distinct coverage features collected during the reported run.
    pub(crate) coverage_features: usize,
    /// Child harness stdout/stderr tails and exit code on failure.
    #[serde(flatten)]
    pub(crate) harness: HarnessDiagnosticsJson,
    /// Suggested follow-up commands when a failing trace was saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
}

/// JSON payload for `pgsim shrink`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ShrinkOutputJson {
    /// Whether the initial failing trace reproduced and shrinking completed.
    pub(crate) reproduced: bool,
    /// Size of the initial candidate before shrinking.
    pub(crate) initial_size: usize,
    /// Size of the minimized candidate after shrinking (equals `initial_size` if not reproduced).
    pub(crate) final_size: usize,
    /// Total number of harness evaluations executed during shrinking.
    pub(crate) evaluations: usize,
    /// Active worker IDs retained in the minimal reproducing scenario.
    pub(crate) workers: Vec<ids::WorkerId>,
    /// Scheduled faults retained in the minimal reproducing scenario.
    pub(crate) faults: Vec<fault::ScheduledFault>,
    /// Preemption points retained in the minimal reproducing scenario.
    pub(crate) preemptions: Vec<shrink::PreemptionPoint>,
    /// Choice decisions retained in the minimal reproducing scenario.
    pub(crate) choices: Vec<choice::ChoiceDecision>,
    /// Path where the minimal `.trace` v1 file was written, if `--trace-out` was set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_out: Option<String>,
    /// Suggested follow-up commands when a minimized trace was saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
}

/// JSON payload for `pgsim explore`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ExploreOutputJson {
    /// Exploration outcome label (`all_passed` or `failure_found`).
    pub(crate) status: String,
    /// Number of executions attempted across choice tapes and DPOR schedules.
    pub(crate) runs_executed: usize,
    /// Number of branches pruned by DPOR sleep sets (`Some` on `all_passed`, `None` on
    /// `failure_found`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pruned_branches: Option<usize>,
    /// Number of branches skipped after `ScheduleDiverged` (`Some` on `all_passed`, `None` on
    /// `failure_found`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) diverged_branches: Option<usize>,
    /// Zero-based index of the failing execution, when `status == "failure_found"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) run_index: Option<usize>,
    /// Invariant failure message when `status == "failure_found"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<String>,
    /// Choice decisions recorded during the failing execution.
    pub(crate) choices: Vec<choice::ChoiceDecision>,
    /// Path where the failing `.trace` v1 file was written, if `--trace-out` was set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_out: Option<String>,
    /// Count of candidate fault sites observed during the failing execution.
    pub(crate) observed_site_count: usize,
    /// Wait-for deadlock cycles detected during the failing execution.
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Number of distinct coverage features collected during the failing execution.
    pub(crate) coverage_features: usize,
    /// Child harness stdout/stderr tails and exit code on failure.
    #[serde(flatten)]
    pub(crate) harness: HarnessDiagnosticsJson,
    /// Suggested follow-up commands when a failing trace was saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
}

/// JSON payload for `pgsim fuzz`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FuzzOutputJson {
    /// Fuzzing outcome label (`all_passed` or `failure_found`).
    pub(crate) status: String,
    /// Number of completed (non-diverged) iterations.
    pub(crate) runs_executed: usize,
    /// Total harness executions started, including skipped `ChoiceDiverged` mutants.
    pub(crate) runs_attempted: usize,
    /// Number of interesting inputs retained in the corpus (reported on `all_passed`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) corpus_size: Option<usize>,
    /// Total distinct coverage features discovered across all runs.
    pub(crate) total_features: usize,
    /// Zero-based index of the failing iteration, when `status == "failure_found"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) run_index: Option<usize>,
    /// Invariant failure message when `status == "failure_found"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<String>,
    /// Genome that triggered the failure, when `status == "failure_found"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) input: Option<policy::coverage::EvolutionInput>,
    /// Path where the failing `.trace` v1 file was written, if `--trace-out` was set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_out: Option<String>,
    /// Count of candidate fault sites observed during the failing execution.
    pub(crate) observed_site_count: usize,
    /// Scheduled faults that fired during the failing execution.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Wait-for deadlock cycles detected during the failing execution.
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Choice decisions recorded during the failing execution.
    pub(crate) choices: Vec<choice::ChoiceDecision>,
    /// Child harness stdout/stderr tails and exit code on failure.
    #[serde(flatten)]
    pub(crate) harness: HarnessDiagnosticsJson,
    /// Suggested follow-up commands when a failing trace was saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_commands_redacts_upstream_password() {
        let ep = proxy_config::UpstreamEndpoint::parse(
            "postgres://alice:super-secret@127.0.0.1:5432/app?sslmode=disable",
        )
        .unwrap();
        let next = NextCommandsJson::for_trace("fail.trace", &ep);

        assert!(!next.replay.contains("super-secret"));
        assert!(!next.shrink.contains("super-secret"));
        assert!(next.replay.contains("alice:***@127.0.0.1:5432/app"));
        assert!(next.shrink.contains("alice:***@127.0.0.1:5432/app"));
        assert_eq!(next.inspect, "pgsim inspect fail.trace");
    }
}
