//! Per-subcommand JSON response and streaming NDJSON event DTOs.

use std::net::SocketAddr;

use pgsim::core::{choice, fault, lock_graph, policy, trace};
use pgsim_proxy::pg_control;
use serde::{Deserialize, Serialize};

use super::CLI_SCHEMA_VERSION;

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
    #[cfg_attr(
        feature = "schema",
        schemars(schema_with = "super::schema::schema_version_const")
    )]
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
        error: super::ErrorDetailJson,
    },
}

/// Nested `"data"` payload for one-shot `pgsim replay -- <cmd>` when outcome is `"passed"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ReplayPassedData {
    /// Broker run summary for the replayed execution.
    #[serde(flatten)]
    pub(crate) summary: super::RunSummaryJson,
}

/// Nested `"data"` payload for one-shot `pgsim replay -- <cmd>` when outcome is `"failed"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ReplayFailedData {
    /// Broker run summary for the replayed execution.
    #[serde(flatten)]
    pub(crate) summary: super::RunSummaryJson,
    /// Shared failure reason, harness diagnostics, and saved-trace metadata.
    #[serde(flatten)]
    pub(crate) failure: super::FailureTailJson,
}

/// Tagged per-trace status and reason pairing inside [`VerifyTraceResultJson`], preventing
/// `Passed` with a reason or `Failed`/`Diverged`/`Error` without one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "status", rename_all = "snake_case")]
pub(crate) enum VerifyTraceOutcomeJson {
    /// Trace replayed and harness exited cleanly.
    Passed,
    /// Trace replayed and harness exited non-zero (invariant failure).
    Failed {
        /// Invariant failure message.
        reason: String,
    },
    /// Execution diverged from the recorded trace under strict divergence policy.
    Diverged {
        /// Divergence diagnostic message.
        reason: String,
    },
    /// An infrastructure or runtime error prevented trace replay from completing.
    Error {
        /// Runtime or infrastructure error message.
        reason: String,
    },
}

/// Per-trace replay summary inside [`VerifyDataJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct VerifyTraceResultJson {
    /// Trace filename (sorted suite key).
    pub(crate) name: String,
    /// Filesystem path of the replayed `.trace` v1 file.
    pub(crate) path: String,
    /// Coupled outcome status and diagnostic reason for this trace.
    #[serde(flatten)]
    pub(crate) outcome: VerifyTraceOutcomeJson,
    /// Elapsed wall-clock duration in milliseconds for this trace.
    pub(crate) duration_ms: u64,
    /// Broker run summary recorded during replay.
    #[serde(flatten)]
    pub(crate) summary: super::RunSummaryJson,
    /// Child harness stdout/stderr tails and exit code on failure.
    #[serde(flatten)]
    pub(crate) harness: super::HarnessDiagnosticsJson,
}

impl VerifyTraceResultJson {
    /// Builds a per-trace result for a replay divergence where no broker outcome was produced.
    pub(crate) fn diverged(
        entry: &pgsim::suite::TraceSuiteEntry,
        duration_ms: u64,
        reason: String,
    ) -> Self {
        Self::without_broker(
            entry,
            duration_ms,
            VerifyTraceOutcomeJson::Diverged { reason },
        )
    }

    /// Builds a per-trace result for a runtime error where no broker outcome was produced.
    pub(crate) fn error(
        entry: &pgsim::suite::TraceSuiteEntry,
        duration_ms: u64,
        reason: String,
    ) -> Self {
        Self::without_broker(entry, duration_ms, VerifyTraceOutcomeJson::Error { reason })
    }

    fn without_broker(
        entry: &pgsim::suite::TraceSuiteEntry,
        duration_ms: u64,
        outcome: VerifyTraceOutcomeJson,
    ) -> Self {
        Self {
            name: entry.name().to_owned(),
            path: entry.path().display().to_string(),
            outcome,
            duration_ms,
            summary: super::RunSummaryJson::default(),
            harness: super::HarnessDiagnosticsJson::default(),
        }
    }

    /// Builds a per-trace result from a completed simulation outcome and optional harness
    /// diagnostics.
    pub(crate) fn from_run(
        entry: &pgsim::suite::TraceSuiteEntry,
        duration_ms: u64,
        outcome: VerifyTraceOutcomeJson,
        broker: pgsim::BrokerOutcome,
        harness: super::HarnessDiagnosticsJson,
    ) -> Self {
        Self {
            name: entry.name().to_owned(),
            path: entry.path().display().to_string(),
            outcome,
            duration_ms,
            summary: super::RunSummaryJson::into_from_broker(broker),
            harness,
        }
    }
}

/// Nested `"data"` payload for `pgsim verify`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct VerifyDataJson {
    /// Total number of traces replayed (before completion or `--fail-fast` stop).
    pub(crate) traces_replayed: usize,
    /// Number of traces with status `passed`.
    pub(crate) passed_count: usize,
    /// Number of traces with status `failed`, `diverged`, or `error`.
    pub(crate) failed_count: usize,
    /// Ordered per-trace replay results.
    pub(crate) results: Vec<VerifyTraceResultJson>,
}

/// Nested `"data"` payload for `pgsim sweep` when outcome is `"all_passed"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct SweepAllPassedData {
    /// Number of single-fault runs executed after the baseline.
    pub(crate) faults_tested: usize,
    /// Shared site, deadlock, and coverage metrics for the baseline run.
    #[serde(flatten)]
    pub(crate) metrics: super::RunMetricsJson,
    /// Scheduled faults that fired during the baseline run.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
}

/// Nested `"data"` payload for `pgsim sweep` when outcome is `"baseline_failed"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct SweepBaselineFailedData {
    /// Number of single-fault runs executed after the baseline (always `0`).
    pub(crate) faults_tested: usize,
    /// Shared site, deadlock, and coverage metrics for the baseline run.
    #[serde(flatten)]
    pub(crate) metrics: super::RunMetricsJson,
    /// Scheduled faults that fired during the baseline run.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Shared failure reason, harness diagnostics, and saved-trace metadata.
    #[serde(flatten)]
    pub(crate) failure: super::FailureTailJson,
    /// Optional auto-shrink summary attached when `--auto-shrink` ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) shrunk: Option<super::ShrunkSummaryJson>,
}

/// Nested `"data"` payload for `pgsim sweep` when outcome is `"failure_found"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct SweepFailureFoundData {
    /// Number of single-fault runs executed up to and including this failure.
    pub(crate) faults_tested: usize,
    /// Single fault that triggered failure.
    pub(crate) fault: fault::ScheduledFault,
    /// Enriched details for the triggered fault site, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) triggered_fault: Option<super::TriggeredFaultJson>,
    /// Shared site, deadlock, and coverage metrics for the failing run.
    #[serde(flatten)]
    pub(crate) metrics: super::RunMetricsJson,
    /// Scheduled faults that fired during the failing run.
    pub(crate) faults_fired: Vec<fault::ScheduledFault>,
    /// Shared failure reason, harness diagnostics, and saved-trace metadata.
    #[serde(flatten)]
    pub(crate) failure: super::FailureTailJson,
    /// Optional auto-shrink summary attached when `--auto-shrink` ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) shrunk: Option<super::ShrunkSummaryJson>,
}

/// Nested `"data"` payload for `pgsim shrink` when outcome is `"reproduced"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ShrinkReproducedData {
    /// Minimized candidate sizes, evaluations, and retained elements.
    #[serde(flatten)]
    pub(crate) candidate: super::ShrunkCandidateJson,
    /// Coupled path and follow-up commands for the persisted minimal `.trace` v1 file.
    #[serde(flatten)]
    pub(crate) saved_trace: Option<super::SavedTraceJson>,
}

/// Nested `"data"` payload for `pgsim shrink` when outcome is `"not_reproduced"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ShrinkNotReproducedData {
    /// Non-reproduced shrink attempt counts.
    #[serde(flatten)]
    pub(crate) attempt: super::ShrunkNotReproducedJson,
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
    /// Shared site, deadlock, and coverage metrics (zeroed on `all_passed`).
    #[serde(flatten)]
    pub(crate) metrics: super::RunMetricsJson,
}

/// Nested `"data"` payload for `pgsim explore` when outcome is `"failure_found"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ExploreFailureFoundData {
    /// Number of executions attempted up to and including this failure.
    pub(crate) runs_executed: usize,
    /// Zero-based index of the failing execution.
    pub(crate) run_index: usize,
    /// Choice decisions recorded during the failing execution.
    pub(crate) choices: Vec<choice::ChoiceDecision>,
    /// Shared site, deadlock, and coverage metrics for the failing execution.
    #[serde(flatten)]
    pub(crate) metrics: super::RunMetricsJson,
    /// Shared failure reason, harness diagnostics, and saved-trace metadata.
    #[serde(flatten)]
    pub(crate) failure: super::FailureTailJson,
    /// Optional auto-shrink summary attached when `--auto-shrink` ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) shrunk: Option<super::ShrunkSummaryJson>,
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
    /// Broker run summary (only `coverage_features` is populated on `all_passed`).
    #[serde(flatten)]
    pub(crate) summary: super::RunSummaryJson,
}

/// Nested `"data"` payload for `pgsim fuzz` when outcome is `"failure_found"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct FuzzFailureFoundData {
    /// Number of completed (non-diverged) iterations up to and including this failure.
    pub(crate) runs_executed: usize,
    /// Total harness executions started, including skipped `ChoiceDiverged` mutants.
    pub(crate) runs_attempted: usize,
    /// Zero-based index of the failing iteration.
    pub(crate) run_index: usize,
    /// Genome that triggered the failure.
    pub(crate) input: Box<policy::coverage::EvolutionInput>,
    /// Broker run summary for the failing execution (with total coverage across runs).
    #[serde(flatten)]
    pub(crate) summary: super::RunSummaryJson,
    /// Shared failure reason, harness diagnostics, and saved-trace metadata.
    #[serde(flatten)]
    pub(crate) failure: super::FailureTailJson,
    /// Optional auto-shrink summary attached when `--auto-shrink` ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) shrunk: Option<super::ShrunkSummaryJson>,
}
