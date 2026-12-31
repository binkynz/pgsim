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

#[cfg(feature = "schema")]
fn schema_version_const(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "integer",
        "const": CLI_SCHEMA_VERSION
    })
}

#[cfg(feature = "schema")]
fn const_str_schema(value: &str) -> schemars::Schema {
    schemars::json_schema!({
        "type": "string",
        "const": value
    })
}

#[cfg(feature = "schema")]
fn strip_null_type(prop_schema: &mut serde_json::Value) {
    let Some(obj) = prop_schema.as_object_mut() else {
        return;
    };

    if let Some(types) = obj
        .get_mut("type")
        .and_then(serde_json::Value::as_array_mut)
    {
        types.retain(|t| t.as_str() != Some("null"));
        if types.len() == 1
            && let Some(single) = types.pop()
        {
            obj.insert("type".to_owned(), single);
        }
        return;
    }

    if let Some(any_of) = obj
        .get_mut("anyOf")
        .and_then(serde_json::Value::as_array_mut)
    {
        any_of
            .retain(|entry| entry.get("type").and_then(serde_json::Value::as_str) != Some("null"));
        if any_of.len() == 1
            && let Some(serde_json::Value::Object(single)) = any_of.pop()
        {
            obj.remove("anyOf");
            for (k, v) in single {
                obj.entry(k).or_insert(v);
            }
        }
    }
}

#[cfg(feature = "schema")]
fn require_trace_out_for_next_commands(schema: &mut schemars::Schema) {
    let dependent = serde_json::json!({
        "next_commands": ["trace_out"]
    });

    if let Some(obj) = schema.as_object_mut() {
        obj.insert("dependentRequired".to_owned(), dependent);
        if let Some(props) = obj
            .get_mut("properties")
            .and_then(serde_json::Value::as_object_mut)
        {
            for field in ["trace_out", "next_commands"] {
                if let Some(prop_schema) = props.get_mut(field) {
                    strip_null_type(prop_schema);
                }
            }
        }
    }
}

/// Quotes a shell token with POSIX single quotes when it is empty or contains whitespace or
/// shell metacharacters.
fn shell_quote(arg: &str) -> String {
    let is_safe = !arg.is_empty()
        && arg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_./:@%+=,-".contains(&b));

    if is_safe {
        return arg.to_owned();
    }

    let mut quoted = String::with_capacity(arg.len() + 2);
    quoted.push('\'');
    for ch in arg.chars() {
        if ch == '\'' {
            quoted.push_str("'\\''");
        } else {
            quoted.push(ch);
        }
    }
    quoted.push('\'');

    quoted
}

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

/// Standard nested envelope wrapping every non-streaming subcommand JSON response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CommandEnvelope<T> {
    /// Envelope schema version (always [`CLI_SCHEMA_VERSION`]).
    pub(crate) schema_version: u32,
    /// Subcommand name (`doctor`, `inspect`, `diff`, `replay`, `sweep`, `shrink`, `explore`,
    /// `fuzz`).
    pub(crate) command: String,
    /// Canonical outcome label for this subcommand.
    pub(crate) outcome: String,
    /// Wall-clock command duration in milliseconds.
    pub(crate) duration_ms: u64,
    /// Subcommand-specific payload nested under `"data"`.
    pub(crate) data: T,
}

impl<T> CommandEnvelope<T> {
    /// Constructs a v1 command envelope with the given outcome, elapsed time, and payload.
    pub(crate) fn new(
        command: impl Into<String>,
        outcome: impl Into<String>,
        elapsed: Duration,
        data: T,
    ) -> Self {
        Self {
            schema_version: CLI_SCHEMA_VERSION,
            command: command.into(),
            outcome: outcome.into(),
            duration_ms: duration_ms(elapsed),
            data,
        }
    }
}

/// Structured error body emitted inside fatal CLI error envelopes and NDJSON `error` events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ErrorDetailJson {
    /// Stable `snake_case` error code.
    pub(crate) code: String,
    /// Human-readable error message.
    pub(crate) message: String,
}

/// Fatal error envelope emitted on stdout when a non-streaming command returns `Err(CliError)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ErrorEnvelopeJson {
    /// Envelope schema version (always [`CLI_SCHEMA_VERSION`]).
    #[cfg_attr(feature = "schema", schemars(schema_with = "schema_version_const"))]
    pub(crate) schema_version: u32,
    /// Subcommand name that failed.
    pub(crate) command: String,
    /// Always `"error"`.
    #[cfg_attr(feature = "schema", schemars(schema_with = "error_outcome_schema"))]
    pub(crate) outcome: String,
    /// Structured error details.
    pub(crate) error: ErrorDetailJson,
}

#[cfg(feature = "schema")]
fn error_outcome_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    const_str_schema("error")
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
        let cli_path = if trace_path.starts_with('-') {
            format!("./{trace_path}")
        } else {
            trace_path.to_owned()
        };
        let quoted_path = shell_quote(&cli_path);
        let redacted = shell_quote(&upstream.redacted_url());

        Self {
            inspect: format!("pgsim inspect {quoted_path}"),
            replay: format!("pgsim replay {quoted_path} --upstream {redacted} -- <cmd>"),
            shrink: format!("pgsim shrink {quoted_path} --upstream {redacted} -- <cmd>"),
        }
    }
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

    /// Splits an optional [`SavedTraceJson`] into `(trace_out, next_commands)` payload fields.
    pub(crate) fn into_parts(
        saved_trace: Option<Self>,
    ) -> (Option<String>, Option<NextCommandsJson>) {
        match saved_trace {
            Some(saved) => (Some(saved.trace_out), saved.next_commands),
            None => (None, None),
        }
    }
}

/// Minimized failure summary attached when `--auto-shrink` runs on a failing command result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub(crate) enum ShrunkSummaryJson {
    /// The failing trace reproduced and delta debugging completed.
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
    },
    /// The failing trace did not reproduce during auto-shrinking.
    NotReproduced {
        /// Size of the initial candidate before shrinking.
        initial_size: usize,
        /// Total number of harness evaluations executed during shrinking.
        evaluations: usize,
    },
}

/// Detailed metadata for the fault site that triggered a failing sweep run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
}

/// JSON representation of a single `doctor` preflight check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct DoctorCheckJson {
    /// Short identifier of the preflight check.
    pub(crate) name: String,
    /// Canonical lowercase status (`pass`, `warn`, `fail`, or `unknown`).
    pub(crate) status: DoctorStatusLabel,
    /// Human-readable check diagnostic detail.
    pub(crate) detail: String,
}

/// Nested `"data"` payload for `pgsim doctor`.
///
/// The outer envelope `"outcome"` (`"healthy"` or `"unhealthy"`) is the single source of truth.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct DoctorOutputJson {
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
            detected_isolation: report.detected_isolation,
            checks,
        }
    }
}

/// Nested `"data"` payload for `pgsim diff`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct DiffOutputJson {
    /// Full structured trace diff matching [`trace::TraceDiff`].
    pub(crate) diff: trace::TraceDiff,
}

/// NDJSON lifecycle event wrapper emitted by `pgsim proxy` and sidecar `pgsim replay`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ServerEventEnvelopeJson {
    /// Envelope schema version (always [`CLI_SCHEMA_VERSION`]).
    #[cfg_attr(feature = "schema", schemars(schema_with = "schema_version_const"))]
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

/// NDJSON lifecycle events emitted by `pgsim proxy` and sidecar `pgsim replay`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

/// Nested `"data"` payload for one-shot `pgsim replay -- <cmd>` when outcome is `"passed"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ReplayPassedData {
    /// Count of candidate fault sites observed during replay.
    pub(crate) observed_site_count: usize,
    /// Scheduled faults that fired during replay.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Wait-for deadlock cycles detected during replay.
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Deterministic `any()` choice decisions recorded during replay.
    pub(crate) choices: Vec<choice::ChoiceDecision>,
    /// Number of distinct coverage features collected during replay.
    pub(crate) coverage_features: usize,
}

/// Nested `"data"` payload for one-shot `pgsim replay -- <cmd>` when outcome is `"failed"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(transform = require_trace_out_for_next_commands)
)]
pub(crate) struct ReplayFailedData {
    /// Invariant failure message reported for the replayed run.
    pub(crate) reason: String,
    /// Count of candidate fault sites observed during replay.
    pub(crate) observed_site_count: usize,
    /// Scheduled faults that fired during replay.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Wait-for deadlock cycles detected during replay.
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Deterministic `any()` choice decisions recorded during replay.
    pub(crate) choices: Vec<choice::ChoiceDecision>,
    /// Number of distinct coverage features collected during replay.
    pub(crate) coverage_features: usize,
    /// Child harness stdout/stderr tails and exit code on failure.
    #[serde(flatten)]
    pub(crate) harness: HarnessDiagnosticsJson,
    /// Optional path to the persisted failing `.trace` v1 file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_out: Option<String>,
    /// Optional suggested follow-up commands for `trace_out`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
}

/// Nested `"data"` payload for `pgsim sweep` when outcome is `"all_passed"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct SweepAllPassedData {
    /// Number of single-fault runs executed after the baseline.
    pub(crate) faults_tested: usize,
    /// Count of candidate fault sites observed during the baseline run.
    pub(crate) observed_site_count: usize,
    /// Scheduled faults that fired during the baseline run.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Wait-for deadlock cycles detected during the baseline run.
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Number of distinct coverage features collected during the baseline run.
    pub(crate) coverage_features: usize,
}

/// Nested `"data"` payload for `pgsim sweep` when outcome is `"baseline_failed"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(transform = require_trace_out_for_next_commands)
)]
pub(crate) struct SweepBaselineFailedData {
    /// Number of single-fault runs executed after the baseline (always `0`).
    pub(crate) faults_tested: usize,
    /// Invariant failure message reported for the baseline run.
    pub(crate) reason: String,
    /// Count of candidate fault sites observed during the baseline run.
    pub(crate) observed_site_count: usize,
    /// Scheduled faults that fired during the baseline run.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Wait-for deadlock cycles detected during the baseline run.
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Number of distinct coverage features collected during the baseline run.
    pub(crate) coverage_features: usize,
    /// Child harness stdout/stderr tails and exit code on failure.
    #[serde(flatten)]
    pub(crate) harness: HarnessDiagnosticsJson,
    /// Optional path to the persisted failing (or auto-shrunk) `.trace` v1 file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_out: Option<String>,
    /// Optional suggested follow-up commands for `trace_out`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
    /// Optional auto-shrink summary attached when `--auto-shrink` ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) shrunk: Option<ShrunkSummaryJson>,
}

/// Nested `"data"` payload for `pgsim sweep` when outcome is `"failure_found"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(transform = require_trace_out_for_next_commands)
)]
pub(crate) struct SweepFailureFoundData {
    /// Number of single-fault runs executed up to and including this failure.
    pub(crate) faults_tested: usize,
    /// Invariant failure message reported for the failing run.
    pub(crate) reason: String,
    /// Single fault that triggered failure.
    pub(crate) fault: fault::ScheduledFault,
    /// Enriched details for the triggered fault site, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) triggered_fault: Option<TriggeredFaultJson>,
    /// Count of candidate fault sites observed during the failing run.
    pub(crate) observed_site_count: usize,
    /// Scheduled faults that fired during the failing run.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Wait-for deadlock cycles detected during the failing run.
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Number of distinct coverage features collected during the failing run.
    pub(crate) coverage_features: usize,
    /// Child harness stdout/stderr tails and exit code on failure.
    #[serde(flatten)]
    pub(crate) harness: HarnessDiagnosticsJson,
    /// Optional path to the persisted failing (or auto-shrunk) `.trace` v1 file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_out: Option<String>,
    /// Optional suggested follow-up commands for `trace_out`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
    /// Optional auto-shrink summary attached when `--auto-shrink` ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) shrunk: Option<ShrunkSummaryJson>,
}

/// Nested `"data"` payload for `pgsim shrink` when outcome is `"reproduced"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(transform = require_trace_out_for_next_commands)
)]
pub(crate) struct ShrinkReproducedData {
    /// Size of the initial candidate before shrinking.
    pub(crate) initial_size: usize,
    /// Size of the minimized candidate after shrinking.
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
    /// Optional path to the persisted minimal `.trace` v1 file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_out: Option<String>,
    /// Optional suggested follow-up commands for `trace_out`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
}

/// Nested `"data"` payload for `pgsim shrink` when outcome is `"not_reproduced"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ShrinkNotReproducedData {
    /// Size of the initial candidate before shrinking.
    pub(crate) initial_size: usize,
    /// Total number of harness evaluations executed during shrinking.
    pub(crate) evaluations: usize,
}

/// Nested `"data"` payload for `pgsim explore` when outcome is `"all_passed"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ExploreAllPassedData {
    /// Number of executions attempted across choice tapes and DPOR schedules.
    pub(crate) runs_executed: usize,
    /// Number of branches pruned by DPOR sleep sets.
    pub(crate) pruned_branches: usize,
    /// Number of branches skipped after `ScheduleDiverged`.
    pub(crate) diverged_branches: usize,
    /// Choice decisions recorded (empty on `all_passed`).
    pub(crate) choices: Vec<choice::ChoiceDecision>,
    /// Count of candidate fault sites observed (0 on `all_passed`).
    pub(crate) observed_site_count: usize,
    /// Wait-for deadlock cycles detected (empty on `all_passed`).
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Number of distinct coverage features collected (0 on `all_passed`).
    pub(crate) coverage_features: usize,
}

/// Nested `"data"` payload for `pgsim explore` when outcome is `"failure_found"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(transform = require_trace_out_for_next_commands)
)]
pub(crate) struct ExploreFailureFoundData {
    /// Number of executions attempted up to and including this failure.
    pub(crate) runs_executed: usize,
    /// Zero-based index of the failing execution.
    pub(crate) run_index: usize,
    /// Invariant failure message reported for the failing execution.
    pub(crate) reason: String,
    /// Choice decisions recorded during the failing execution.
    pub(crate) choices: Vec<choice::ChoiceDecision>,
    /// Count of candidate fault sites observed during the failing execution.
    pub(crate) observed_site_count: usize,
    /// Wait-for deadlock cycles detected during the failing execution.
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Number of distinct coverage features collected during the failing execution.
    pub(crate) coverage_features: usize,
    /// Child harness stdout/stderr tails and exit code on failure.
    #[serde(flatten)]
    pub(crate) harness: HarnessDiagnosticsJson,
    /// Optional path to the persisted failing (or auto-shrunk) `.trace` v1 file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_out: Option<String>,
    /// Optional suggested follow-up commands for `trace_out`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
    /// Optional auto-shrink summary attached when `--auto-shrink` ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) shrunk: Option<ShrunkSummaryJson>,
}

/// Nested `"data"` payload for `pgsim fuzz` when outcome is `"all_passed"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct FuzzAllPassedData {
    /// Number of completed (non-diverged) iterations.
    pub(crate) runs_executed: usize,
    /// Total harness executions started, including skipped `ChoiceDiverged` mutants.
    pub(crate) runs_attempted: usize,
    /// Number of interesting inputs retained in the corpus.
    pub(crate) corpus_size: usize,
    /// Total distinct coverage features discovered across all runs.
    pub(crate) coverage_features: usize,
    /// Count of candidate fault sites observed (0 on `all_passed`).
    pub(crate) observed_site_count: usize,
    /// Scheduled faults that fired (empty on `all_passed`).
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Wait-for deadlock cycles detected (empty on `all_passed`).
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Choice decisions recorded (empty on `all_passed`).
    pub(crate) choices: Vec<choice::ChoiceDecision>,
}

/// Nested `"data"` payload for `pgsim fuzz` when outcome is `"failure_found"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(transform = require_trace_out_for_next_commands)
)]
pub(crate) struct FuzzFailureFoundData {
    /// Number of completed (non-diverged) iterations up to and including this failure.
    pub(crate) runs_executed: usize,
    /// Total harness executions started, including skipped `ChoiceDiverged` mutants.
    pub(crate) runs_attempted: usize,
    /// Total distinct coverage features discovered across all runs.
    pub(crate) coverage_features: usize,
    /// Zero-based index of the failing iteration.
    pub(crate) run_index: usize,
    /// Invariant failure message reported for the failing iteration.
    pub(crate) reason: String,
    /// Genome that triggered the failure.
    pub(crate) input: Box<policy::coverage::EvolutionInput>,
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
    /// Optional path to the persisted failing (or auto-shrunk) `.trace` v1 file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_out: Option<String>,
    /// Optional suggested follow-up commands for `trace_out`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_commands: Option<NextCommandsJson>,
    /// Optional auto-shrink summary attached when `--auto-shrink` ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) shrunk: Option<ShrunkSummaryJson>,
}

#[cfg(feature = "schema")]
macro_rules! cli_envelope_schema_type {
    ($name:ident, $cmd:literal, $cmd_fn:ident, $cmd_fn_str:literal, $outcome:literal, $outcome_fn:ident, $outcome_fn_str:literal, $data:ty) => {
        #[allow(dead_code)]
        fn $cmd_fn(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
            const_str_schema($cmd)
        }

        #[allow(dead_code)]
        fn $outcome_fn(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
            const_str_schema($outcome)
        }

        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
        #[allow(dead_code)]
        pub(crate) struct $name {
            #[schemars(schema_with = "schema_version_const")]
            pub(crate) schema_version: u32,
            #[schemars(schema_with = $cmd_fn_str)]
            pub(crate) command: String,
            #[schemars(schema_with = $outcome_fn_str)]
            pub(crate) outcome: String,
            pub(crate) duration_ms: u64,
            pub(crate) data: $data,
        }
    };
}

#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    DoctorHealthyEnvelopeSchema,
    "doctor",
    doctor_cmd_schema_a,
    "doctor_cmd_schema_a",
    "healthy",
    doctor_healthy_outcome_schema,
    "doctor_healthy_outcome_schema",
    DoctorOutputJson
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    DoctorUnhealthyEnvelopeSchema,
    "doctor",
    doctor_cmd_schema_b,
    "doctor_cmd_schema_b",
    "unhealthy",
    doctor_unhealthy_outcome_schema,
    "doctor_unhealthy_outcome_schema",
    DoctorOutputJson
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    InspectEnvelopeSchema,
    "inspect",
    inspect_cmd_schema,
    "inspect_cmd_schema",
    "ok",
    inspect_ok_outcome_schema,
    "inspect_ok_outcome_schema",
    trace::Trace
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    DiffIdenticalEnvelopeSchema,
    "diff",
    diff_cmd_schema_a,
    "diff_cmd_schema_a",
    "identical",
    diff_identical_outcome_schema,
    "diff_identical_outcome_schema",
    DiffOutputJson
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    DiffDifferentEnvelopeSchema,
    "diff",
    diff_cmd_schema_b,
    "diff_cmd_schema_b",
    "different",
    diff_different_outcome_schema,
    "diff_different_outcome_schema",
    DiffOutputJson
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    ReplayPassedEnvelopeSchema,
    "replay",
    replay_cmd_schema_a,
    "replay_cmd_schema_a",
    "passed",
    replay_passed_outcome_schema,
    "replay_passed_outcome_schema",
    ReplayPassedData
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    ReplayFailedEnvelopeSchema,
    "replay",
    replay_cmd_schema_b,
    "replay_cmd_schema_b",
    "failed",
    replay_failed_outcome_schema,
    "replay_failed_outcome_schema",
    ReplayFailedData
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    SweepAllPassedEnvelopeSchema,
    "sweep",
    sweep_cmd_schema_a,
    "sweep_cmd_schema_a",
    "all_passed",
    sweep_all_passed_outcome_schema,
    "sweep_all_passed_outcome_schema",
    SweepAllPassedData
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    SweepBaselineFailedEnvelopeSchema,
    "sweep",
    sweep_cmd_schema_b,
    "sweep_cmd_schema_b",
    "baseline_failed",
    sweep_baseline_failed_outcome_schema,
    "sweep_baseline_failed_outcome_schema",
    SweepBaselineFailedData
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    SweepFailureFoundEnvelopeSchema,
    "sweep",
    sweep_cmd_schema_c,
    "sweep_cmd_schema_c",
    "failure_found",
    sweep_failure_found_outcome_schema,
    "sweep_failure_found_outcome_schema",
    SweepFailureFoundData
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    ShrinkReproducedEnvelopeSchema,
    "shrink",
    shrink_cmd_schema_a,
    "shrink_cmd_schema_a",
    "reproduced",
    shrink_reproduced_outcome_schema,
    "shrink_reproduced_outcome_schema",
    ShrinkReproducedData
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    ShrinkNotReproducedEnvelopeSchema,
    "shrink",
    shrink_cmd_schema_b,
    "shrink_cmd_schema_b",
    "not_reproduced",
    shrink_not_reproduced_outcome_schema,
    "shrink_not_reproduced_outcome_schema",
    ShrinkNotReproducedData
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    ExploreAllPassedEnvelopeSchema,
    "explore",
    explore_cmd_schema_a,
    "explore_cmd_schema_a",
    "all_passed",
    explore_all_passed_outcome_schema,
    "explore_all_passed_outcome_schema",
    ExploreAllPassedData
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    ExploreFailureFoundEnvelopeSchema,
    "explore",
    explore_cmd_schema_b,
    "explore_cmd_schema_b",
    "failure_found",
    explore_failure_found_outcome_schema,
    "explore_failure_found_outcome_schema",
    ExploreFailureFoundData
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    FuzzAllPassedEnvelopeSchema,
    "fuzz",
    fuzz_cmd_schema_a,
    "fuzz_cmd_schema_a",
    "all_passed",
    fuzz_all_passed_outcome_schema,
    "fuzz_all_passed_outcome_schema",
    FuzzAllPassedData
);
#[cfg(feature = "schema")]
cli_envelope_schema_type!(
    FuzzFailureFoundEnvelopeSchema,
    "fuzz",
    fuzz_cmd_schema_b,
    "fuzz_cmd_schema_b",
    "failure_found",
    fuzz_failure_found_outcome_schema,
    "fuzz_failure_found_outcome_schema",
    FuzzFailureFoundData
);

/// Root schema union covering every CLI JSON envelope and streaming NDJSON event.
#[cfg(feature = "schema")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
#[allow(dead_code)]
pub(crate) enum CliOutputSchema {
    /// `pgsim doctor` healthy envelope.
    DoctorHealthy(DoctorHealthyEnvelopeSchema),
    /// `pgsim doctor` unhealthy envelope.
    DoctorUnhealthy(DoctorUnhealthyEnvelopeSchema),
    /// `pgsim inspect` envelope (`data` is `.trace` v1 directly).
    Inspect(InspectEnvelopeSchema),
    /// `pgsim diff` identical envelope.
    DiffIdentical(DiffIdenticalEnvelopeSchema),
    /// `pgsim diff` different envelope.
    DiffDifferent(DiffDifferentEnvelopeSchema),
    /// One-shot `pgsim replay -- <cmd>` passed envelope.
    ReplayPassed(ReplayPassedEnvelopeSchema),
    /// One-shot `pgsim replay -- <cmd>` failed envelope.
    ReplayFailed(ReplayFailedEnvelopeSchema),
    /// `pgsim sweep` all-passed envelope.
    SweepAllPassed(SweepAllPassedEnvelopeSchema),
    /// `pgsim sweep` baseline-failed envelope.
    SweepBaselineFailed(SweepBaselineFailedEnvelopeSchema),
    /// `pgsim sweep` failure-found envelope.
    SweepFailureFound(SweepFailureFoundEnvelopeSchema),
    /// `pgsim shrink` reproduced envelope.
    ShrinkReproduced(ShrinkReproducedEnvelopeSchema),
    /// `pgsim shrink` not-reproduced envelope.
    ShrinkNotReproduced(ShrinkNotReproducedEnvelopeSchema),
    /// `pgsim explore` all-passed envelope.
    ExploreAllPassed(ExploreAllPassedEnvelopeSchema),
    /// `pgsim explore` failure-found envelope.
    ExploreFailureFound(ExploreFailureFoundEnvelopeSchema),
    /// `pgsim fuzz` all-passed envelope.
    FuzzAllPassed(FuzzAllPassedEnvelopeSchema),
    /// `pgsim fuzz` failure-found envelope.
    FuzzFailureFound(FuzzFailureFoundEnvelopeSchema),
    /// Non-streaming fatal error envelope.
    Error(ErrorEnvelopeJson),
    /// Streaming NDJSON event emitted by `pgsim proxy` or sidecar `pgsim replay`.
    ServerEvent(ServerEventEnvelopeJson),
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
        assert!(
            next.replay
                .contains("'postgres://alice:***@127.0.0.1:5432/app?sslmode=disable' -- <cmd>")
        );
    }

    #[test]
    fn next_commands_shell_quotes_spaces_and_metacharacters() {
        let ep = proxy_config::UpstreamEndpoint::parse(
            "postgres://alice:secret@127.0.0.1:5432/app?sslmode=disable&application_name=a",
        )
        .unwrap();
        let next = NextCommandsJson::for_trace("dir/my fail's.trace", &ep);

        assert_eq!(next.inspect, "pgsim inspect 'dir/my fail'\\''s.trace'");
        assert!(next.replay.contains("'dir/my fail'\\''s.trace'"));
        assert!(next.replay.contains(
            "'postgres://alice:***@127.0.0.1:5432/app?sslmode=disable&application_name=a'"
        ));
    }

    #[test]
    fn next_commands_prefixes_leading_dash_trace_path() {
        let ep = proxy_config::UpstreamEndpoint::parse(
            "postgres://alice:secret@127.0.0.1:5432/app?sslmode=disable",
        )
        .unwrap();
        let next = NextCommandsJson::for_trace("-fail.trace", &ep);

        assert_eq!(next.inspect, "pgsim inspect ./-fail.trace");
        assert_eq!(
            next.replay,
            "pgsim replay ./-fail.trace --upstream 'postgres://alice:***@127.0.0.1:5432/app?sslmode=disable' -- <cmd>"
        );
        assert_eq!(
            next.shrink,
            "pgsim shrink ./-fail.trace --upstream 'postgres://alice:***@127.0.0.1:5432/app?sslmode=disable' -- <cmd>"
        );
    }

    #[test]
    fn command_envelope_nests_data_without_duplicate_tags() {
        let doctor = CommandEnvelope::new(
            "doctor",
            "healthy",
            Duration::from_millis(12),
            DoctorOutputJson {
                detected_isolation: fault::IsolationLevel::RepeatableRead,
                checks: vec![DoctorCheckJson {
                    name: "connection".to_owned(),
                    status: DoctorStatusLabel::Pass,
                    detail: "ok".to_owned(),
                }],
            },
        );
        let val = serde_json::to_value(&doctor).unwrap();

        assert_eq!(val["schema_version"], 1);
        assert_eq!(val["command"], "doctor");
        assert_eq!(val["outcome"], "healthy");
        assert_eq!(val["duration_ms"], 12);
        assert!(val.get("detected_isolation").is_none());
        assert!(val["data"].get("healthy").is_none());
        assert_eq!(val["data"]["detected_isolation"], "repeatable_read");
    }

    #[test]
    fn shrunk_summary_round_trips_both_variants() {
        let repro = ShrunkSummaryJson::Reproduced {
            initial_size: 4,
            final_size: 2,
            evaluations: 6,
            workers: vec![ids::WorkerId(1)],
            faults: vec![fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::Disconnect,
            }],
            preemptions: Vec::new(),
            choices: Vec::new(),
        };
        let encoded = serde_json::to_value(&repro).unwrap();
        assert_eq!(encoded["outcome"], "reproduced");
        assert_eq!(
            serde_json::from_value::<ShrunkSummaryJson>(encoded).unwrap(),
            repro
        );

        let not_repro = ShrunkSummaryJson::NotReproduced {
            initial_size: 4,
            evaluations: 1,
        };
        let encoded = serde_json::to_value(&not_repro).unwrap();
        assert_eq!(encoded["outcome"], "not_reproduced");
        assert!(encoded.get("final_size").is_none());
        assert_eq!(
            serde_json::from_value::<ShrunkSummaryJson>(encoded).unwrap(),
            not_repro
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
}
