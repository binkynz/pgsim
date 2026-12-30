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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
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
    #[allow(dead_code)]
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
    /// Canonical lowercase status (`pass`, `warn`, `fail`, or `unknown`).
    pub(crate) status: DoctorStatusLabel,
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
                status: DoctorStatusLabel::from_status(check.status),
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

/// Coupled path and follow-up commands emitted only when a failing or minimal `.trace` v1 file
/// was persisted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SavedTraceJson {
    /// Path where the failing or minimal `.trace` v1 file was written.
    pub(crate) trace_out: String,
    /// Suggested follow-up commands for the saved trace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
}

impl SavedTraceJson {
    /// Pairs `trace_out` with redacted follow-up commands when a trace path was written.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn from_optional(
        trace_out: Option<String>,
        upstream: &proxy_config::UpstreamEndpoint,
    ) -> Option<Self> {
        trace_out.map(|path| {
            let next_commands = Some(NextCommandsJson::for_trace(&path, upstream));
            Self {
                trace_out: path,
                next_commands,
            }
        })
    }

    fn from_parts(
        trace_out: Option<String>,
        next_commands: Option<NextCommandsJson>,
        context: &str,
    ) -> Result<Option<Self>, String> {
        match (trace_out, next_commands) {
            (Some(trace_out), next_commands) => Ok(Some(Self {
                trace_out,
                next_commands,
            })),
            (None, None) => Ok(None),
            (None, Some(_)) => Err(format!("next_commands requires trace_out in {context}")),
        }
    }

    fn into_parts(saved_trace: Option<Self>) -> (Option<String>, Option<NextCommandsJson>) {
        match saved_trace {
            Some(saved) => (Some(saved.trace_out), saved.next_commands),
            None => (None, None),
        }
    }
}

/// JSON payload for `pgsim sweep`, encoded as a `status`-tagged enum so mutually exclusive
/// outcome fields are unrepresentable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "SweepOutputWire", into = "SweepOutputWire")]
pub(crate) enum SweepOutputJson {
    /// The clean baseline and every generated single-fault run passed.
    AllPassed {
        /// Number of single-fault runs executed after the baseline.
        faults_tested: usize,
        /// Count of candidate fault sites observed during the baseline run.
        observed_site_count: usize,
        /// Scheduled faults that fired during the baseline run.
        faults_fired: Vec<fault::ScheduledFault>,
        /// Wait-for deadlock cycles detected during the baseline run.
        deadlocks: Vec<lock_graph::WaitCycle>,
        /// Number of distinct coverage features collected during the baseline run.
        coverage_features: usize,
    },
    /// The clean baseline run violated the invariant before any fault was injected.
    BaselineFailed {
        /// Number of single-fault runs executed after the baseline (always `0`).
        faults_tested: usize,
        /// Invariant failure message reported for the baseline run.
        reason: String,
        /// Count of candidate fault sites observed during the baseline run.
        observed_site_count: usize,
        /// Scheduled faults that fired during the baseline run.
        faults_fired: Vec<fault::ScheduledFault>,
        /// Wait-for deadlock cycles detected during the baseline run.
        deadlocks: Vec<lock_graph::WaitCycle>,
        /// Number of distinct coverage features collected during the baseline run.
        coverage_features: usize,
        /// Child harness stdout/stderr tails and exit code on failure.
        harness: HarnessDiagnosticsJson,
        /// Optional saved failing trace path and follow-up commands.
        saved_trace: Option<SavedTraceJson>,
    },
    /// A single-fault run violated the invariant.
    FailureFound {
        /// Number of single-fault runs executed up to and including this failure.
        faults_tested: usize,
        /// Invariant failure message reported for the failing run.
        reason: String,
        /// Single fault that triggered failure.
        fault: fault::ScheduledFault,
        /// Enriched details for the triggered fault site, when available.
        triggered_fault: Option<TriggeredFaultJson>,
        /// Count of candidate fault sites observed during the failing run.
        observed_site_count: usize,
        /// Scheduled faults that fired during the failing run.
        faults_fired: Vec<fault::ScheduledFault>,
        /// Wait-for deadlock cycles detected during the failing run.
        deadlocks: Vec<lock_graph::WaitCycle>,
        /// Number of distinct coverage features collected during the failing run.
        coverage_features: usize,
        /// Child harness stdout/stderr tails and exit code on failure.
        harness: HarnessDiagnosticsJson,
        /// Optional saved failing trace path and follow-up commands.
        saved_trace: Option<SavedTraceJson>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum SweepOutputWire {
    AllPassed {
        faults_tested: usize,
        observed_site_count: usize,
        faults_fired: Vec<fault::ScheduledFault>,
        deadlocks: Vec<lock_graph::WaitCycle>,
        coverage_features: usize,
    },
    BaselineFailed {
        faults_tested: usize,
        reason: String,
        observed_site_count: usize,
        faults_fired: Vec<fault::ScheduledFault>,
        deadlocks: Vec<lock_graph::WaitCycle>,
        coverage_features: usize,
        #[serde(flatten)]
        harness: HarnessDiagnosticsJson,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trace_out: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_commands: Option<NextCommandsJson>,
    },
    FailureFound {
        faults_tested: usize,
        reason: String,
        fault: fault::ScheduledFault,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        triggered_fault: Option<TriggeredFaultJson>,
        observed_site_count: usize,
        faults_fired: Vec<fault::ScheduledFault>,
        deadlocks: Vec<lock_graph::WaitCycle>,
        coverage_features: usize,
        #[serde(flatten)]
        harness: HarnessDiagnosticsJson,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trace_out: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_commands: Option<NextCommandsJson>,
    },
}

impl From<SweepOutputJson> for SweepOutputWire {
    fn from(output: SweepOutputJson) -> Self {
        match output {
            SweepOutputJson::AllPassed {
                faults_tested,
                observed_site_count,
                faults_fired,
                deadlocks,
                coverage_features,
            } => Self::AllPassed {
                faults_tested,
                observed_site_count,
                faults_fired,
                deadlocks,
                coverage_features,
            },
            SweepOutputJson::BaselineFailed {
                faults_tested,
                reason,
                observed_site_count,
                faults_fired,
                deadlocks,
                coverage_features,
                harness,
                saved_trace,
            } => {
                let (trace_out, next_commands) = SavedTraceJson::into_parts(saved_trace);
                Self::BaselineFailed {
                    faults_tested,
                    reason,
                    observed_site_count,
                    faults_fired,
                    deadlocks,
                    coverage_features,
                    harness,
                    trace_out,
                    next_commands,
                }
            }
            SweepOutputJson::FailureFound {
                faults_tested,
                reason,
                fault,
                triggered_fault,
                observed_site_count,
                faults_fired,
                deadlocks,
                coverage_features,
                harness,
                saved_trace,
            } => {
                let (trace_out, next_commands) = SavedTraceJson::into_parts(saved_trace);
                Self::FailureFound {
                    faults_tested,
                    reason,
                    fault,
                    triggered_fault,
                    observed_site_count,
                    faults_fired,
                    deadlocks,
                    coverage_features,
                    harness,
                    trace_out,
                    next_commands,
                }
            }
        }
    }
}

impl TryFrom<SweepOutputWire> for SweepOutputJson {
    type Error = String;

    fn try_from(wire: SweepOutputWire) -> Result<Self, Self::Error> {
        match wire {
            SweepOutputWire::AllPassed {
                faults_tested,
                observed_site_count,
                faults_fired,
                deadlocks,
                coverage_features,
            } => Ok(Self::AllPassed {
                faults_tested,
                observed_site_count,
                faults_fired,
                deadlocks,
                coverage_features,
            }),
            SweepOutputWire::BaselineFailed {
                faults_tested,
                reason,
                observed_site_count,
                faults_fired,
                deadlocks,
                coverage_features,
                harness,
                trace_out,
                next_commands,
            } => Ok(Self::BaselineFailed {
                faults_tested,
                reason,
                observed_site_count,
                faults_fired,
                deadlocks,
                coverage_features,
                harness,
                saved_trace: SavedTraceJson::from_parts(trace_out, next_commands, "sweep output")?,
            }),
            SweepOutputWire::FailureFound {
                faults_tested,
                reason,
                fault,
                triggered_fault,
                observed_site_count,
                faults_fired,
                deadlocks,
                coverage_features,
                harness,
                trace_out,
                next_commands,
            } => Ok(Self::FailureFound {
                faults_tested,
                reason,
                fault,
                triggered_fault,
                observed_site_count,
                faults_fired,
                deadlocks,
                coverage_features,
                harness,
                saved_trace: SavedTraceJson::from_parts(trace_out, next_commands, "sweep output")?,
            }),
        }
    }
}

impl SweepOutputJson {
    /// Returns the canonical `snake_case` status string matching the JSON `"status"` tag.
    pub(crate) const fn status_label(&self) -> &'static str {
        match self {
            Self::AllPassed { .. } => "all_passed",
            Self::BaselineFailed { .. } => "baseline_failed",
            Self::FailureFound { .. } => "failure_found",
        }
    }
}

/// JSON payload for `pgsim shrink`, encoded on the wire with a boolean `"reproduced"` field
/// matching `cli-output.v1.schema.json` while keeping non-reproducing states empty by construction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ShrinkOutputJson {
    /// The initial failing trace reproduced and delta debugging completed.
    Reproduced {
        /// Size of the initial candidate before shrinking.
        initial_size: usize,
        /// Size of the minimized candidate after shrinking.
        final_size: usize,
        /// Total number of harness evaluations executed during shrinking.
        evaluations: usize,
        /// Active worker IDs retained in the minimal reproducing scenario.
        workers: Vec<ids::WorkerId>,
        /// Scheduled faults retained in the minimal reproducing scenario.
        faults: Vec<fault::ScheduledFault>,
        /// Preemption points retained in the minimal reproducing scenario.
        preemptions: Vec<shrink::PreemptionPoint>,
        /// Choice decisions retained in the minimal reproducing scenario.
        choices: Vec<choice::ChoiceDecision>,
        /// Optional saved minimized trace path and follow-up commands.
        saved_trace: Option<SavedTraceJson>,
    },
    /// The initial failing trace did not reproduce under the current harness.
    NotReproduced {
        /// Size of the initial candidate before shrinking.
        initial_size: usize,
        /// Total number of harness evaluations executed during shrinking.
        evaluations: usize,
    },
}

impl ShrinkOutputJson {
    /// Returns the canonical envelope outcome string (`reproduced` or `not_reproduced`).
    pub(crate) const fn outcome_label(&self) -> &'static str {
        match self {
            Self::Reproduced { .. } => "reproduced",
            Self::NotReproduced { .. } => "not_reproduced",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ShrinkOutputWire {
    reproduced: bool,
    initial_size: usize,
    final_size: usize,
    evaluations: usize,
    workers: Vec<ids::WorkerId>,
    faults: Vec<fault::ScheduledFault>,
    preemptions: Vec<shrink::PreemptionPoint>,
    choices: Vec<choice::ChoiceDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trace_out: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    next_commands: Option<NextCommandsJson>,
}

impl Serialize for ShrinkOutputJson {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let wire = match self {
            Self::Reproduced {
                initial_size,
                final_size,
                evaluations,
                workers,
                faults,
                preemptions,
                choices,
                saved_trace,
            } => ShrinkOutputWire {
                reproduced: true,
                initial_size: *initial_size,
                final_size: *final_size,
                evaluations: *evaluations,
                workers: workers.clone(),
                faults: faults.clone(),
                preemptions: preemptions.clone(),
                choices: choices.clone(),
                trace_out: saved_trace.as_ref().map(|s| s.trace_out.clone()),
                next_commands: saved_trace.as_ref().and_then(|s| s.next_commands.clone()),
            },
            Self::NotReproduced {
                initial_size,
                evaluations,
            } => ShrinkOutputWire {
                reproduced: false,
                initial_size: *initial_size,
                final_size: *initial_size,
                evaluations: *evaluations,
                workers: Vec::new(),
                faults: Vec::new(),
                preemptions: Vec::new(),
                choices: Vec::new(),
                trace_out: None,
                next_commands: None,
            },
        };

        wire.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ShrinkOutputJson {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = ShrinkOutputWire::deserialize(deserializer)?;

        if wire.reproduced {
            let saved_trace =
                SavedTraceJson::from_parts(wire.trace_out, wire.next_commands, "shrink output")
                    .map_err(serde::de::Error::custom)?;

            return Ok(Self::Reproduced {
                initial_size: wire.initial_size,
                final_size: wire.final_size,
                evaluations: wire.evaluations,
                workers: wire.workers,
                faults: wire.faults,
                preemptions: wire.preemptions,
                choices: wire.choices,
                saved_trace,
            });
        }

        if wire.final_size != wire.initial_size
            || !wire.workers.is_empty()
            || !wire.faults.is_empty()
            || !wire.preemptions.is_empty()
            || !wire.choices.is_empty()
            || wire.trace_out.is_some()
            || wire.next_commands.is_some()
        {
            return Err(serde::de::Error::custom(
                "not_reproduced shrink output must have final_size == initial_size and empty candidate/trace fields",
            ));
        }

        Ok(Self::NotReproduced {
            initial_size: wire.initial_size,
            evaluations: wire.evaluations,
        })
    }
}

/// JSON payload for `pgsim explore`, encoded as a `status`-tagged enum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "ExploreOutputWire", into = "ExploreOutputWire")]
pub(crate) enum ExploreOutputJson {
    /// Every explored choice tape and DPOR schedule passed.
    AllPassed {
        /// Number of executions attempted across choice tapes and DPOR schedules.
        runs_executed: usize,
        /// Number of branches pruned by DPOR sleep sets.
        pruned_branches: usize,
        /// Number of branches skipped after `ScheduleDiverged`.
        diverged_branches: usize,
        /// Choice decisions recorded (empty on `all_passed`).
        choices: Vec<choice::ChoiceDecision>,
        /// Count of candidate fault sites observed (0 on `all_passed`).
        observed_site_count: usize,
        /// Wait-for deadlock cycles detected (empty on `all_passed`).
        deadlocks: Vec<lock_graph::WaitCycle>,
        /// Number of distinct coverage features collected (0 on `all_passed`).
        coverage_features: usize,
    },
    /// Exploration stopped on an invariant violation.
    FailureFound {
        /// Number of executions attempted up to and including this failure.
        runs_executed: usize,
        /// Zero-based index of the failing execution.
        run_index: usize,
        /// Invariant failure message reported for the failing execution.
        reason: String,
        /// Choice decisions recorded during the failing execution.
        choices: Vec<choice::ChoiceDecision>,
        /// Count of candidate fault sites observed during the failing execution.
        observed_site_count: usize,
        /// Wait-for deadlock cycles detected during the failing execution.
        deadlocks: Vec<lock_graph::WaitCycle>,
        /// Number of distinct coverage features collected during the failing execution.
        coverage_features: usize,
        /// Child harness stdout/stderr tails and exit code on failure.
        harness: HarnessDiagnosticsJson,
        /// Optional saved failing trace path and follow-up commands.
        saved_trace: Option<SavedTraceJson>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum ExploreOutputWire {
    AllPassed {
        runs_executed: usize,
        pruned_branches: usize,
        diverged_branches: usize,
        choices: Vec<choice::ChoiceDecision>,
        observed_site_count: usize,
        deadlocks: Vec<lock_graph::WaitCycle>,
        coverage_features: usize,
    },
    FailureFound {
        runs_executed: usize,
        run_index: usize,
        reason: String,
        choices: Vec<choice::ChoiceDecision>,
        observed_site_count: usize,
        deadlocks: Vec<lock_graph::WaitCycle>,
        coverage_features: usize,
        #[serde(flatten)]
        harness: HarnessDiagnosticsJson,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trace_out: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_commands: Option<NextCommandsJson>,
    },
}

impl From<ExploreOutputJson> for ExploreOutputWire {
    fn from(output: ExploreOutputJson) -> Self {
        match output {
            ExploreOutputJson::AllPassed {
                runs_executed,
                pruned_branches,
                diverged_branches,
                choices,
                observed_site_count,
                deadlocks,
                coverage_features,
            } => Self::AllPassed {
                runs_executed,
                pruned_branches,
                diverged_branches,
                choices,
                observed_site_count,
                deadlocks,
                coverage_features,
            },
            ExploreOutputJson::FailureFound {
                runs_executed,
                run_index,
                reason,
                choices,
                observed_site_count,
                deadlocks,
                coverage_features,
                harness,
                saved_trace,
            } => {
                let (trace_out, next_commands) = SavedTraceJson::into_parts(saved_trace);
                Self::FailureFound {
                    runs_executed,
                    run_index,
                    reason,
                    choices,
                    observed_site_count,
                    deadlocks,
                    coverage_features,
                    harness,
                    trace_out,
                    next_commands,
                }
            }
        }
    }
}

impl TryFrom<ExploreOutputWire> for ExploreOutputJson {
    type Error = String;

    fn try_from(wire: ExploreOutputWire) -> Result<Self, Self::Error> {
        match wire {
            ExploreOutputWire::AllPassed {
                runs_executed,
                pruned_branches,
                diverged_branches,
                choices,
                observed_site_count,
                deadlocks,
                coverage_features,
            } => Ok(Self::AllPassed {
                runs_executed,
                pruned_branches,
                diverged_branches,
                choices,
                observed_site_count,
                deadlocks,
                coverage_features,
            }),
            ExploreOutputWire::FailureFound {
                runs_executed,
                run_index,
                reason,
                choices,
                observed_site_count,
                deadlocks,
                coverage_features,
                harness,
                trace_out,
                next_commands,
            } => Ok(Self::FailureFound {
                runs_executed,
                run_index,
                reason,
                choices,
                observed_site_count,
                deadlocks,
                coverage_features,
                harness,
                saved_trace: SavedTraceJson::from_parts(
                    trace_out,
                    next_commands,
                    "explore output",
                )?,
            }),
        }
    }
}

impl ExploreOutputJson {
    /// Returns the canonical `snake_case` status string matching the JSON `"status"` tag.
    pub(crate) const fn status_label(&self) -> &'static str {
        match self {
            Self::AllPassed { .. } => "all_passed",
            Self::FailureFound { .. } => "failure_found",
        }
    }
}

/// JSON payload for `pgsim fuzz`, encoded as a `status`-tagged enum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "FuzzOutputWire", into = "FuzzOutputWire")]
pub(crate) enum FuzzOutputJson {
    /// All executed fuzz iterations satisfied the invariant.
    AllPassed {
        /// Number of completed (non-diverged) iterations.
        runs_executed: usize,
        /// Total harness executions started, including skipped `ChoiceDiverged` mutants.
        runs_attempted: usize,
        /// Number of interesting inputs retained in the corpus.
        corpus_size: usize,
        /// Total distinct coverage features discovered across all runs.
        total_features: usize,
        /// Count of candidate fault sites observed (0 on `all_passed`).
        observed_site_count: usize,
        /// Scheduled faults that fired (empty on `all_passed`).
        faults_fired: Vec<fault::ScheduledFault>,
        /// Wait-for deadlock cycles detected (empty on `all_passed`).
        deadlocks: Vec<lock_graph::WaitCycle>,
        /// Choice decisions recorded (empty on `all_passed`).
        choices: Vec<choice::ChoiceDecision>,
    },
    /// Fuzzing stopped on an invariant violation.
    FailureFound {
        /// Number of completed (non-diverged) iterations up to and including this failure.
        runs_executed: usize,
        /// Total harness executions started, including skipped `ChoiceDiverged` mutants.
        runs_attempted: usize,
        /// Total distinct coverage features discovered across all runs.
        total_features: usize,
        /// Zero-based index of the failing iteration.
        run_index: usize,
        /// Invariant failure message reported for the failing iteration.
        reason: String,
        /// Genome that triggered the failure.
        input: Box<policy::coverage::EvolutionInput>,
        /// Count of candidate fault sites observed during the failing execution.
        observed_site_count: usize,
        /// Scheduled faults that fired during the failing execution.
        faults_fired: Vec<fault::ScheduledFault>,
        /// Wait-for deadlock cycles detected during the failing execution.
        deadlocks: Vec<lock_graph::WaitCycle>,
        /// Choice decisions recorded during the failing execution.
        choices: Vec<choice::ChoiceDecision>,
        /// Child harness stdout/stderr tails and exit code on failure.
        harness: HarnessDiagnosticsJson,
        /// Optional saved failing trace path and follow-up commands.
        saved_trace: Option<SavedTraceJson>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum FuzzOutputWire {
    AllPassed {
        runs_executed: usize,
        runs_attempted: usize,
        corpus_size: usize,
        total_features: usize,
        observed_site_count: usize,
        faults_fired: Vec<fault::ScheduledFault>,
        deadlocks: Vec<lock_graph::WaitCycle>,
        choices: Vec<choice::ChoiceDecision>,
    },
    FailureFound {
        runs_executed: usize,
        runs_attempted: usize,
        total_features: usize,
        run_index: usize,
        reason: String,
        input: Box<policy::coverage::EvolutionInput>,
        observed_site_count: usize,
        faults_fired: Vec<fault::ScheduledFault>,
        deadlocks: Vec<lock_graph::WaitCycle>,
        choices: Vec<choice::ChoiceDecision>,
        #[serde(flatten)]
        harness: HarnessDiagnosticsJson,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trace_out: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_commands: Option<NextCommandsJson>,
    },
}

impl From<FuzzOutputJson> for FuzzOutputWire {
    fn from(output: FuzzOutputJson) -> Self {
        match output {
            FuzzOutputJson::AllPassed {
                runs_executed,
                runs_attempted,
                corpus_size,
                total_features,
                observed_site_count,
                faults_fired,
                deadlocks,
                choices,
            } => Self::AllPassed {
                runs_executed,
                runs_attempted,
                corpus_size,
                total_features,
                observed_site_count,
                faults_fired,
                deadlocks,
                choices,
            },
            FuzzOutputJson::FailureFound {
                runs_executed,
                runs_attempted,
                total_features,
                run_index,
                reason,
                input,
                observed_site_count,
                faults_fired,
                deadlocks,
                choices,
                harness,
                saved_trace,
            } => {
                let (trace_out, next_commands) = SavedTraceJson::into_parts(saved_trace);
                Self::FailureFound {
                    runs_executed,
                    runs_attempted,
                    total_features,
                    run_index,
                    reason,
                    input,
                    observed_site_count,
                    faults_fired,
                    deadlocks,
                    choices,
                    harness,
                    trace_out,
                    next_commands,
                }
            }
        }
    }
}

impl TryFrom<FuzzOutputWire> for FuzzOutputJson {
    type Error = String;

    fn try_from(wire: FuzzOutputWire) -> Result<Self, Self::Error> {
        match wire {
            FuzzOutputWire::AllPassed {
                runs_executed,
                runs_attempted,
                corpus_size,
                total_features,
                observed_site_count,
                faults_fired,
                deadlocks,
                choices,
            } => Ok(Self::AllPassed {
                runs_executed,
                runs_attempted,
                corpus_size,
                total_features,
                observed_site_count,
                faults_fired,
                deadlocks,
                choices,
            }),
            FuzzOutputWire::FailureFound {
                runs_executed,
                runs_attempted,
                total_features,
                run_index,
                reason,
                input,
                observed_site_count,
                faults_fired,
                deadlocks,
                choices,
                harness,
                trace_out,
                next_commands,
            } => Ok(Self::FailureFound {
                runs_executed,
                runs_attempted,
                total_features,
                run_index,
                reason,
                input,
                observed_site_count,
                faults_fired,
                deadlocks,
                choices,
                harness,
                saved_trace: SavedTraceJson::from_parts(trace_out, next_commands, "fuzz output")?,
            }),
        }
    }
}

impl FuzzOutputJson {
    /// Returns the canonical `snake_case` status string matching the JSON `"status"` tag.
    pub(crate) const fn status_label(&self) -> &'static str {
        match self {
            Self::AllPassed { .. } => "all_passed",
            Self::FailureFound { .. } => "failure_found",
        }
    }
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

    #[test]
    fn shrink_output_rejects_illegal_not_reproduced_wire_fields() {
        let bad_json = serde_json::json!({
            "reproduced": false,
            "initial_size": 5,
            "final_size": 3,
            "evaluations": 1,
            "workers": [],
            "faults": [],
            "preemptions": [],
            "choices": []
        });
        assert!(serde_json::from_value::<ShrinkOutputJson>(bad_json).is_err());

        let bad_trace = serde_json::json!({
            "reproduced": false,
            "initial_size": 5,
            "final_size": 5,
            "evaluations": 1,
            "workers": [],
            "faults": [],
            "preemptions": [],
            "choices": [],
            "trace_out": "should_not_exist.trace"
        });
        assert!(serde_json::from_value::<ShrinkOutputJson>(bad_trace).is_err());

        let ok_not_repro = ShrinkOutputJson::NotReproduced {
            initial_size: 5,
            evaluations: 1,
        };
        let encoded = serde_json::to_value(&ok_not_repro).unwrap();
        assert_eq!(encoded["reproduced"], false);
        assert_eq!(encoded["final_size"], 5);
        assert!(encoded.get("trace_out").is_none());
        assert_eq!(
            serde_json::from_value::<ShrinkOutputJson>(encoded).unwrap(),
            ok_not_repro
        );
    }

    #[test]
    fn doctor_status_label_rejects_unknown_string() {
        let bad = serde_json::json!({
            "name": "conn",
            "status": "maybe",
            "detail": "bad"
        });
        assert!(serde_json::from_value::<DoctorCheckJson>(bad).is_err());
    }

    #[test]
    fn internally_tagged_outputs_round_trip_with_and_without_saved_trace() {
        let no_trace = ExploreOutputJson::FailureFound {
            runs_executed: 2,
            run_index: 1,
            reason: "boom".to_owned(),
            choices: Vec::new(),
            observed_site_count: 1,
            deadlocks: Vec::new(),
            coverage_features: 2,
            harness: HarnessDiagnosticsJson::default(),
            saved_trace: None,
        };
        let val = serde_json::to_value(&no_trace).unwrap();
        assert_eq!(val["status"], "failure_found");
        assert!(val.get("trace_out").is_none());
        assert!(val.get("pruned_branches").is_none());
        assert_eq!(
            serde_json::from_value::<ExploreOutputJson>(val).unwrap(),
            no_trace
        );

        let with_trace = SweepOutputJson::AllPassed {
            faults_tested: 3,
            observed_site_count: 4,
            faults_fired: Vec::new(),
            deadlocks: Vec::new(),
            coverage_features: 5,
        };
        let val = serde_json::to_value(&with_trace).unwrap();
        assert_eq!(val["status"], "all_passed");
        assert!(val.get("reason").is_none());
        assert!(val.get("fault").is_none());
        assert_eq!(
            serde_json::from_value::<SweepOutputJson>(val).unwrap(),
            with_trace
        );
    }

    #[test]
    fn saved_trace_wire_rejects_orphan_wrong_type_and_malformed_next_commands() {
        let valid_next = serde_json::json!({
            "inspect": "pgsim inspect fail.trace",
            "replay": "pgsim replay fail.trace --upstream postgres://u@127.0.0.1:5432/db",
            "shrink": "pgsim shrink fail.trace --upstream postgres://u@127.0.0.1:5432/db"
        });
        let bad_next = serde_json::json!({ "inspect": 123 });
        let sample_input = serde_json::json!({
            "seed": 1,
            "max_preemptions": 1,
            "yield_budget": 1,
            "faults": [],
            "choice_prefix": [],
            "preemption_overrides": {}
        });
        let sample_fault = serde_json::json!({
            "worker": 1,
            "site_index": 0,
            "kind": "disconnect"
        });

        // SweepOutputJson::BaselineFailed
        let mut sweep_base = serde_json::json!({
            "status": "baseline_failed",
            "faults_tested": 0,
            "reason": "boom",
            "observed_site_count": 0,
            "faults_fired": [],
            "deadlocks": [],
            "coverage_features": 0,
            "next_commands": valid_next
        });
        assert!(serde_json::from_value::<SweepOutputJson>(sweep_base.clone()).is_err());
        sweep_base["trace_out"] = serde_json::json!(123);
        assert!(serde_json::from_value::<SweepOutputJson>(sweep_base.clone()).is_err());
        sweep_base["trace_out"] = serde_json::json!("fail.trace");
        sweep_base["next_commands"] = bad_next.clone();
        assert!(serde_json::from_value::<SweepOutputJson>(sweep_base).is_err());

        // SweepOutputJson::FailureFound
        let mut sweep_fail = serde_json::json!({
            "status": "failure_found",
            "faults_tested": 1,
            "reason": "boom",
            "fault": sample_fault,
            "observed_site_count": 1,
            "faults_fired": [],
            "deadlocks": [],
            "coverage_features": 1,
            "next_commands": valid_next
        });
        assert!(serde_json::from_value::<SweepOutputJson>(sweep_fail.clone()).is_err());
        sweep_fail["trace_out"] = serde_json::json!(123);
        assert!(serde_json::from_value::<SweepOutputJson>(sweep_fail.clone()).is_err());
        sweep_fail["trace_out"] = serde_json::json!("fail.trace");
        sweep_fail["next_commands"] = bad_next.clone();
        assert!(serde_json::from_value::<SweepOutputJson>(sweep_fail).is_err());

        // ExploreOutputJson::FailureFound
        let mut explore_fail = serde_json::json!({
            "status": "failure_found",
            "runs_executed": 1,
            "run_index": 0,
            "reason": "boom",
            "choices": [],
            "observed_site_count": 0,
            "deadlocks": [],
            "coverage_features": 0,
            "next_commands": valid_next
        });
        assert!(serde_json::from_value::<ExploreOutputJson>(explore_fail.clone()).is_err());
        explore_fail["trace_out"] = serde_json::json!(123);
        assert!(serde_json::from_value::<ExploreOutputJson>(explore_fail.clone()).is_err());
        explore_fail["trace_out"] = serde_json::json!("fail.trace");
        explore_fail["next_commands"] = bad_next.clone();
        assert!(serde_json::from_value::<ExploreOutputJson>(explore_fail).is_err());

        // FuzzOutputJson::FailureFound
        let mut fuzz_fail = serde_json::json!({
            "status": "failure_found",
            "runs_executed": 1,
            "runs_attempted": 1,
            "total_features": 0,
            "run_index": 0,
            "reason": "boom",
            "input": sample_input,
            "observed_site_count": 0,
            "faults_fired": [],
            "deadlocks": [],
            "choices": [],
            "next_commands": valid_next
        });
        assert!(serde_json::from_value::<FuzzOutputJson>(fuzz_fail.clone()).is_err());
        fuzz_fail["trace_out"] = serde_json::json!(123);
        assert!(serde_json::from_value::<FuzzOutputJson>(fuzz_fail.clone()).is_err());
        fuzz_fail["trace_out"] = serde_json::json!("fail.trace");
        fuzz_fail["next_commands"] = bad_next;
        assert!(serde_json::from_value::<FuzzOutputJson>(fuzz_fail.clone()).is_err());

        // Valid trace_out + next_commands round-trips cleanly.
        fuzz_fail["next_commands"] = valid_next;
        let decoded = serde_json::from_value::<FuzzOutputJson>(fuzz_fail).unwrap();
        let reencoded = serde_json::to_value(&decoded).unwrap();
        assert_eq!(reencoded["trace_out"], "fail.trace");
        assert_eq!(
            serde_json::from_value::<FuzzOutputJson>(reencoded).unwrap(),
            decoded
        );
    }
}
