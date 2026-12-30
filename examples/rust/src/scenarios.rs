//! Five canonical PostgreSQL concurrency and fault-recovery scenarios driven by `pgsim`.

use std::{error::Error, fmt, str::FromStr};

use pgsim::{error as sim_error, explore, sweep};

mod ambiguous_commit;
mod failover_readonly;
mod lost_update;
mod timeout_recovery;
mod write_skew;

/// Execution mode selecting either the buggy or fixed implementation of a scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Mode {
    /// Run the intentionally buggy implementation that exhibits the PostgreSQL anomaly.
    Buggy,
    /// Run the fixed implementation that preserves the scenario invariant.
    Fixed,
}

impl Mode {
    /// Returns the canonical lowercase CLI name (`buggy` or `fixed`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Buggy => "buggy",
            Self::Fixed => "fixed",
        }
    }
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Mode {
    type Err = ScenarioError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "buggy" => Ok(Self::Buggy),
            "fixed" => Ok(Self::Fixed),
            _ => Err(ScenarioError::InvalidArgument(format!(
                "unknown mode `{value}` (expected `buggy` or `fixed`)"
            ))),
        }
    }
}

/// Identifier for each of the five canonical PostgreSQL scenarios.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ScenarioKind {
    /// Read-modify-write lost update under `READ COMMITTED`.
    LostUpdate,
    /// Disjoint-row write skew under `REPEATABLE READ`.
    WriteSkew,
    /// Duplicate write on TCP RST after commit (`FaultKind::AmbiguousCommit`).
    AmbiguousCommit,
    /// Mid-transaction `57014` (`query_canceled`) recovery (`FaultKind::StatementTimeout`).
    TimeoutRecovery,
    /// Primary failover `25006` (`read_only_sql_transaction`) handling.
    FailoverReadonly,
}

impl ScenarioKind {
    /// All five canonical scenarios in numbered order.
    pub const ALL: [Self; 5] = [
        Self::LostUpdate,
        Self::WriteSkew,
        Self::AmbiguousCommit,
        Self::TimeoutRecovery,
        Self::FailoverReadonly,
    ];

    /// Returns the canonical numbered CLI identifier for this scenario.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LostUpdate => "01-lost-update",
            Self::WriteSkew => "02-write-skew",
            Self::AmbiguousCommit => "03-ambiguous-commit",
            Self::TimeoutRecovery => "04-timeout-recovery",
            Self::FailoverReadonly => "05-failover-readonly",
        }
    }
}

impl fmt::Display for ScenarioKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ScenarioKind {
    type Err = ScenarioError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "01-lost-update" => Ok(Self::LostUpdate),
            "02-write-skew" => Ok(Self::WriteSkew),
            "03-ambiguous-commit" => Ok(Self::AmbiguousCommit),
            "04-timeout-recovery" => Ok(Self::TimeoutRecovery),
            "05-failover-readonly" => Ok(Self::FailoverReadonly),
            _ => Err(ScenarioError::InvalidArgument(format!(
                "unknown scenario `{value}`"
            ))),
        }
    }
}

/// Outcome returned after executing a scenario in either [`Mode::Buggy`] or [`Mode::Fixed`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ScenarioOutcome {
    /// The scenario reproduced an invariant violation or SQLSTATE failure.
    Reproduced {
        /// Scenario that ran.
        scenario: ScenarioKind,
        /// Human-readable description of the observed anomaly.
        detail: String,
    },
    /// Every explored schedule or fault run satisfied the scenario invariant.
    Passed {
        /// Scenario that ran.
        scenario: ScenarioKind,
        /// Human-readable summary of the passing verification.
        detail: String,
    },
}

impl ScenarioOutcome {
    /// Returns the scenario that produced this outcome.
    #[must_use]
    pub const fn scenario(&self) -> ScenarioKind {
        match self {
            Self::Reproduced { scenario, .. } | Self::Passed { scenario, .. } => *scenario,
        }
    }

    /// Returns the human-readable detail message.
    #[must_use]
    pub fn detail(&self) -> &str {
        match self {
            Self::Reproduced { detail, .. } | Self::Passed { detail, .. } => detail.as_str(),
        }
    }
}

impl fmt::Display for ScenarioOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reproduced { scenario, detail } => write!(f, "[REPRODUCED] {scenario}: {detail}"),
            Self::Passed { scenario, detail } => write!(f, "[PASSED] {scenario}: {detail}"),
        }
    }
}

/// Error returned when parsing scenario arguments or driving PostgreSQL via `pgsim`.
#[derive(Debug)]
#[non_exhaustive]
pub enum ScenarioError {
    /// Invalid CLI flag or unknown scenario/mode name.
    InvalidArgument(String),
    /// Error from `pgsim` simulation or exploration.
    Simulation(String),
    /// Error from `pgsim-testdb` or `tokio-postgres`.
    Database(String),
}

impl fmt::Display for ScenarioError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(msg) => f.write_str(msg),
            Self::Simulation(msg) => write!(f, "simulation error: {msg}"),
            Self::Database(msg) => write!(f, "database error: {msg}"),
        }
    }
}

impl Error for ScenarioError {}

impl From<sim_error::SimError> for ScenarioError {
    fn from(err: sim_error::SimError) -> Self {
        Self::Simulation(err.to_string())
    }
}

impl From<pgsim_testdb::TestPostgresError> for ScenarioError {
    fn from(err: pgsim_testdb::TestPostgresError) -> Self {
        Self::Database(err.to_string())
    }
}

impl From<tokio_postgres::Error> for ScenarioError {
    fn from(err: tokio_postgres::Error) -> Self {
        Self::Database(err.to_string())
    }
}

/// Executes `scenario` in `mode` against the isolated PostgreSQL database `db`.
///
/// # Errors
///
/// Returns [`ScenarioError`] if setup, proxy startup, or DPOR exploration fails unexpectedly.
pub async fn run_scenario(
    db: &pgsim_testdb::TestDb,
    scenario: ScenarioKind,
    mode: Mode,
) -> Result<ScenarioOutcome, ScenarioError> {
    match scenario {
        ScenarioKind::LostUpdate => match mode {
            Mode::Buggy => lost_update::buggy(db).await,
            Mode::Fixed => lost_update::fixed(db).await,
        },
        ScenarioKind::WriteSkew => match mode {
            Mode::Buggy => write_skew::buggy(db).await,
            Mode::Fixed => write_skew::fixed(db).await,
        },
        ScenarioKind::AmbiguousCommit => match mode {
            Mode::Buggy => ambiguous_commit::buggy(db).await,
            Mode::Fixed => ambiguous_commit::fixed(db).await,
        },
        ScenarioKind::TimeoutRecovery => match mode {
            Mode::Buggy => timeout_recovery::buggy(db).await,
            Mode::Fixed => timeout_recovery::fixed(db).await,
        },
        ScenarioKind::FailoverReadonly => match mode {
            Mode::Buggy => failover_readonly::buggy(db).await,
            Mode::Fixed => failover_readonly::fixed(db).await,
        },
    }
}

pub(super) fn sqlstate_code(err: &tokio_postgres::Error) -> Option<&str> {
    err.code().map(tokio_postgres::error::SqlState::code)
}

pub(super) fn explore_outcome(
    scenario: ScenarioKind,
    outcome: explore::BoundedExhaustiveOutcome,
    pass_label: &str,
) -> Result<ScenarioOutcome, ScenarioError> {
    match outcome {
        explore::BoundedExhaustiveOutcome::FailureFound { reason, .. } => {
            Ok(ScenarioOutcome::Reproduced {
                scenario,
                detail: reason,
            })
        }
        explore::BoundedExhaustiveOutcome::AllPassed { runs_executed, .. } => {
            Ok(ScenarioOutcome::Passed {
                scenario,
                detail: format!("{pass_label} across {runs_executed} explored schedules"),
            })
        }
        other => Err(ScenarioError::Simulation(format!(
            "unexpected explore outcome: {other:?}"
        ))),
    }
}

pub(super) fn sweep_outcome(
    scenario: ScenarioKind,
    outcome: sweep::SweepOutcome,
    pass_label: &str,
) -> Result<ScenarioOutcome, ScenarioError> {
    match outcome {
        sweep::SweepOutcome::FailureFound { reason, .. } => Ok(ScenarioOutcome::Reproduced {
            scenario,
            detail: reason,
        }),
        sweep::SweepOutcome::BaselineFailed { reason, .. } => Err(ScenarioError::Simulation(
            format!("unexpected baseline failure: {reason}"),
        )),
        sweep::SweepOutcome::AllPassed { faults_tested, .. } => Ok(ScenarioOutcome::Passed {
            scenario,
            detail: format!("{pass_label} across {faults_tested} fault run(s)"),
        }),
        other => Err(ScenarioError::Simulation(format!(
            "unexpected sweep outcome: {other:?}"
        ))),
    }
}
