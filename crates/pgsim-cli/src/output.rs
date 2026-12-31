//! Canonical JSON / NDJSON schema v1 envelopes and typed DTOs for all `pgsim` subcommands.

use std::{
    io::{self, IsTerminal, Write},
    time::Duration,
};

use pgsim::core::{choice, fault, ids, lock_graph, shrink, trace};
use pgsim_proxy::config as proxy_config;
use serde::{Deserialize, Serialize};

mod commands;
pub(crate) use commands::*;

#[cfg(feature = "schema")]
mod schema;
#[cfg(feature = "schema")]
#[allow(unused_imports)]
pub(crate) use schema::CliOutputSchema;

/// Canonical CLI JSON/NDJSON envelope schema version.
pub(crate) const CLI_SCHEMA_VERSION: u32 = 1;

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
    /// Subcommand name (`doctor`, `inspect`, `diff`, `replay`, `verify`, `sweep`, `shrink`,
    /// `explore`, `fuzz`).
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
    #[cfg_attr(
        feature = "schema",
        schemars(schema_with = "schema::schema_version_const")
    )]
    pub(crate) schema_version: u32,
    /// Subcommand name that failed.
    pub(crate) command: String,
    /// Always `"error"`.
    #[cfg_attr(
        feature = "schema",
        schemars(schema_with = "schema::error_outcome_schema")
    )]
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
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(transform = schema::require_trace_out_for_next_commands)
)]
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
}

/// Broker summary metrics shared by every simulation command DTO.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct RunMetricsJson {
    /// Count of candidate fault sites observed during execution.
    pub(crate) observed_site_count: usize,
    /// Wait-for deadlock cycles detected during execution.
    pub(crate) deadlocks: Vec<lock_graph::WaitCycle>,
    /// Number of distinct coverage features collected during execution.
    pub(crate) coverage_features: usize,
}

/// Full broker summary counters and recorded outcomes flattened into `replay`, `verify`, and
/// `fuzz` DTOs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct RunSummaryJson {
    /// Shared site, deadlock, and coverage metrics.
    #[serde(flatten)]
    pub(crate) metrics: RunMetricsJson,
    /// Scheduled faults that fired during execution.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Deterministic `any()` choice decisions recorded during execution.
    pub(crate) choices: Vec<choice::ChoiceDecision>,
}

impl RunSummaryJson {
    /// Consumes a [`pgsim::BrokerOutcome`] into its summary DTO without cloning vectors.
    pub(crate) fn into_from_broker(broker: pgsim::BrokerOutcome) -> Self {
        Self {
            metrics: RunMetricsJson {
                observed_site_count: broker.observed_sites.len(),
                deadlocks: broker.deadlocks,
                coverage_features: broker.coverage.len(),
            },
            faults_fired: broker.faults_fired,
            choices: broker.choices,
        }
    }
}

/// Shared candidate fields for reproduced shrink summaries and `pgsim shrink` payloads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ShrunkCandidateJson {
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
}

/// Shared fields for non-reproduced shrink summaries and `pgsim shrink` payloads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ShrunkNotReproducedJson {
    /// Size of the initial candidate before shrinking.
    pub(crate) initial_size: usize,
    /// Total number of harness evaluations executed during shrinking.
    pub(crate) evaluations: usize,
}

/// Shared failure reason, child harness diagnostics, and optional saved trace metadata flattened
/// into failure command DTOs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct FailureTailJson {
    /// Invariant failure message reported for the failing run.
    pub(crate) reason: String,
    /// Child harness stdout/stderr tails and exit code on failure.
    #[serde(flatten)]
    pub(crate) harness: HarnessDiagnosticsJson,
    /// Coupled path and follow-up commands for the persisted failing (or auto-shrunk) trace.
    #[serde(flatten)]
    pub(crate) saved_trace: Option<SavedTraceJson>,
}

/// Minimized failure summary attached when `--auto-shrink` runs on a failing command result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub(crate) enum ShrunkSummaryJson {
    /// The failing trace reproduced and delta debugging completed.
    Reproduced(ShrunkCandidateJson),
    /// The failing trace did not reproduce during auto-shrinking.
    NotReproduced(ShrunkNotReproducedJson),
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
        let repro = ShrunkSummaryJson::Reproduced(ShrunkCandidateJson {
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
        });
        let encoded = serde_json::to_value(&repro).unwrap();
        assert_eq!(encoded["outcome"], "reproduced");
        assert_eq!(
            serde_json::from_value::<ShrunkSummaryJson>(encoded).unwrap(),
            repro
        );

        let not_repro = ShrunkSummaryJson::NotReproduced(ShrunkNotReproducedJson {
            initial_size: 4,
            evaluations: 1,
        });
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
