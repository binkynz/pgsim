//! Five canonical PostgreSQL concurrency and fault-recovery scenarios driven by `pgsim`.

use std::{error::Error, fmt, num::NonZeroUsize, str::FromStr, sync::Arc, time::Duration};

use pgsim::{
    core::{choice, policy::dpor, trace},
    error as sim_error, explore,
    prelude::*,
    sweep,
    wire::sqlstate,
};
use tokio::sync::Notify;
use tokio_postgres::SimpleQueryMessage;

const LOST_UPDATE_SEED: Seed = Seed(101);
const WRITE_SKEW_SEED: Seed = Seed(202);
const AMBIGUOUS_COMMIT_SEED: Seed = Seed(303);
const TIMEOUT_RECOVERY_SEED: Seed = Seed(404);
const FAILOVER_READONLY_SEED: Seed = Seed(505);

const GATE_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(2);
const MAX_RETRY_ATTEMPTS: usize = 5;
const EXPECTED_BALANCE: i64 = 20;
const EXPECTED_TIMEOUT_ROWS: i64 = 2;
const EXPECTED_FAILOVER_ROWS: i64 = 1;
const EXPECTED_LEDGER_ROWS: i64 = 1;

const DPOR_MAX_RUNS: usize = 16;
const DPOR_MAX_STEPS: usize = 64;
const DPOR_MAX_CHOICES: usize = 4;

const LOST_UPDATE_SETUP_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS ex_lu_accounts (id int PRIMARY KEY, balance int NOT NULL); \
    CREATE TABLE IF NOT EXISTS ex_lu_gate (id int PRIMARY KEY, v int NOT NULL);";

const LOST_UPDATE_RESET_SQL: &str = "\
    TRUNCATE TABLE ex_lu_accounts, ex_lu_gate; \
    INSERT INTO ex_lu_accounts VALUES (1, 0); \
    INSERT INTO ex_lu_gate VALUES (1, 0);";

const WRITE_SKEW_SETUP_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS ex_ws_doctors (id int PRIMARY KEY, on_call boolean NOT NULL); \
    CREATE TABLE IF NOT EXISTS ex_ws_gate (id int PRIMARY KEY, v int NOT NULL);";

const WRITE_SKEW_RESET_SQL: &str = "\
    TRUNCATE TABLE ex_ws_doctors, ex_ws_gate; \
    INSERT INTO ex_ws_doctors VALUES (1, true), (2, true); \
    INSERT INTO ex_ws_gate VALUES (1, 0);";

const AMBIGUOUS_COMMIT_BUGGY_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_ac_ledger; \
    CREATE TABLE ex_ac_ledger ( \
        id bigserial PRIMARY KEY, \
        idempotency_key text NOT NULL, \
        amount int NOT NULL \
    );";

const AMBIGUOUS_COMMIT_FIXED_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_ac_ledger; \
    CREATE TABLE ex_ac_ledger ( \
        id bigserial PRIMARY KEY, \
        idempotency_key text NOT NULL UNIQUE, \
        amount int NOT NULL \
    );";

const AMBIGUOUS_COMMIT_BUGGY_INSERT_SQL: &str =
    "INSERT INTO ex_ac_ledger (idempotency_key, amount) VALUES ('order-1', 100)";

const AMBIGUOUS_COMMIT_FIXED_INSERT_SQL: &str = "\
    INSERT INTO ex_ac_ledger (idempotency_key, amount) VALUES ('order-1', 100) \
    ON CONFLICT (idempotency_key) DO NOTHING";

const TIMEOUT_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_to_items; \
    CREATE TABLE ex_to_items (id int PRIMARY KEY, note text NOT NULL);";

const TIMEOUT_INSERT_FIRST_SQL: &str = "INSERT INTO ex_to_items (id, note) VALUES (1, 'first')";

const TIMEOUT_INSERT_SECOND_SQL: &str = "INSERT INTO ex_to_items (id, note) VALUES (2, 'second')";

const FAILOVER_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_ro_items; \
    CREATE TABLE ex_ro_items (id int PRIMARY KEY, note text NOT NULL);";

const FAILOVER_INSERT_SQL: &str = "INSERT INTO ex_ro_items (id, note) VALUES (1, 'write')";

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

impl From<explore::ExploreError<sim_error::SimError>> for ScenarioError {
    fn from(err: explore::ExploreError<sim_error::SimError>) -> Self {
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
        ScenarioKind::LostUpdate => run_lost_update(db, mode).await,
        ScenarioKind::WriteSkew => run_write_skew(db, mode).await,
        ScenarioKind::AmbiguousCommit => run_ambiguous_commit(db, mode).await,
        ScenarioKind::TimeoutRecovery => run_timeout_recovery(db, mode).await,
        ScenarioKind::FailoverReadonly => run_failover_readonly(db, mode).await,
    }
}

fn sqlstate_code(err: &tokio_postgres::Error) -> Option<&str> {
    err.code().map(tokio_postgres::error::SqlState::code)
}

fn first_i64(messages: &[SimpleQueryMessage]) -> Result<i64, String> {
    messages
        .iter()
        .find_map(|msg| match msg {
            SimpleQueryMessage::Row(row) => row.get(0).and_then(|val| val.parse::<i64>().ok()),
            _ => None,
        })
        .ok_or_else(|| "expected single integer row".to_owned())
}

fn dpor_config() -> Result<explore::BoundedExhaustiveConfig, ScenarioError> {
    let max_choices = NonZeroUsize::new(DPOR_MAX_CHOICES)
        .ok_or_else(|| ScenarioError::Simulation("DPOR_MAX_CHOICES must be non-zero".to_owned()))?;
    let max_runs = NonZeroUsize::new(DPOR_MAX_RUNS)
        .ok_or_else(|| ScenarioError::Simulation("DPOR_MAX_RUNS must be non-zero".to_owned()))?;
    let max_steps = NonZeroUsize::new(DPOR_MAX_STEPS)
        .ok_or_else(|| ScenarioError::Simulation("DPOR_MAX_STEPS must be non-zero".to_owned()))?;

    Ok(explore::BoundedExhaustiveConfig::new(
        choice::ChoiceBounds::new(0, max_choices),
        dpor::DporConfig::new(max_runs).with_max_steps(max_steps),
    ))
}

async fn wait_for_gate_lock(url: &str, app_name: &str) -> Result<(), String> {
    let probe = pgsim_testdb::TestDb::connect_url(url)
        .await
        .map_err(|err| err.to_string())?;
    let deadline = tokio::time::Instant::now() + GATE_WAIT_TIMEOUT;

    loop {
        let waiting: bool = probe
            .query_one(
                "SELECT EXISTS( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE application_name = $1 \
                       AND state = 'active' \
                       AND wait_event_type = 'Lock' \
                 )",
                &[&app_name],
            )
            .await
            .map_err(|err| err.to_string())?
            .get(0);

        if waiting {
            return Ok(());
        }

        if tokio::time::Instant::now() >= deadline {
            return Err(format!("timed out waiting for {app_name} lock wait"));
        }

        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_queued(worker: &WorkerHandle, required: &[WorkerId]) -> Result<(), String> {
    let deadline = tokio::time::Instant::now() + GATE_WAIT_TIMEOUT;

    loop {
        let status = worker.status().await.map_err(|err| err.to_string())?;
        let ready = required
            .iter()
            .all(|id| status.queued_waiters.get(id).copied().unwrap_or(0) >= 1);

        if ready {
            return Ok(());
        }

        if tokio::time::Instant::now() >= deadline {
            return Err(format!("timed out waiting for queued workers {required:?}"));
        }

        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn query_i64(db: &pgsim_testdb::TestDb, sql: &str) -> Result<i64, String> {
    let client = db.connect().await.map_err(|err| err.to_string())?;
    let row = client
        .query_one(sql, &[])
        .await
        .map_err(|err| err.to_string())?;

    Ok(row.get(0))
}

fn build_gated_dpor_scenario<FOp, FOpFut>(
    base_url: &str,
    seed: Seed,
    gate_table: &'static str,
    reset_sql: &'static str,
    worker_op: FOp,
) -> Result<Scenario, ScenarioError>
where
    FOp: Fn(WorkerId, tokio_postgres::Client) -> FOpFut + Clone + Send + Sync + 'static,
    FOpFut: std::future::Future<Output = Result<(), String>> + Send + 'static,
{
    let started = Arc::new(Notify::new());
    let started_w2 = Arc::clone(&started);
    let url_w1 = base_url.to_owned();
    let url_w2 = base_url.to_owned();
    let op_w1 = worker_op.clone();
    let op_w2 = worker_op;

    let scenario = Scenario::try_new(base_url)?
        .seed(seed)
        .reset_sql(reset_sql)
        .worker(WorkerId(1), move |worker| {
            let url = url_w1.clone();
            let started = Arc::clone(&started);
            let op = op_w1.clone();
            async move {
                let conn_url = worker.connection_url(&url).map_err(|err| err.to_string())?;
                let c1_tx = pgsim_testdb::TestDb::connect_url(&conn_url)
                    .await
                    .map_err(|err| err.to_string())?;
                let c1_gate = pgsim_testdb::TestDb::connect_url(&conn_url)
                    .await
                    .map_err(|err| err.to_string())?;
                let gate = pgsim_testdb::TestDb::connect_url(&url)
                    .await
                    .map_err(|err| err.to_string())?;

                let lock_sql =
                    format!("BEGIN; SELECT id FROM {gate_table} WHERE id = 1 FOR UPDATE;");
                gate.batch_execute(&lock_sql)
                    .await
                    .map_err(|err| err.to_string())?;

                let hold_sql = format!(
                    "BEGIN; SELECT id FROM {gate_table} WHERE id = 1; \
                     UPDATE {gate_table} SET v = 1 WHERE id = 1;"
                );
                let hold = tokio::spawn(async move {
                    let res = c1_gate.simple_query(&hold_sql).await;
                    (c1_gate, res)
                });

                wait_for_gate_lock(&url, worker.application_name()).await?;
                started.notify_one();

                let tx_task = tokio::spawn(async move { op(WorkerId(1), c1_tx).await });

                wait_for_queued(&worker, &[WorkerId(1), WorkerId(2)]).await?;
                gate.batch_execute("COMMIT;")
                    .await
                    .map_err(|err| err.to_string())?;
                drop(gate);

                let tx_res = tx_task.await.map_err(|err| err.to_string())?;
                let (c1_gate, hold_res) = hold.await.map_err(|err| err.to_string())?;
                hold_res.map_err(|err| err.to_string())?;
                let _ = c1_gate.simple_query("COMMIT;").await;
                let _ = worker.done().await;

                tx_res
            }
        })
        .worker(WorkerId(2), move |worker| {
            let url = url_w2.clone();
            let started = Arc::clone(&started_w2);
            let op = op_w2.clone();
            async move {
                let conn_url = worker.connection_url(&url).map_err(|err| err.to_string())?;
                let client = pgsim_testdb::TestDb::connect_url(&conn_url)
                    .await
                    .map_err(|err| err.to_string())?;

                started.notified().await;

                let res = op(WorkerId(2), client).await;
                let _ = worker.done().await;

                res
            }
        });

    Ok(scenario)
}

async fn run_lost_update(
    db: &pgsim_testdb::TestDb,
    mode: Mode,
) -> Result<ScenarioOutcome, ScenarioError> {
    let init = db.connect().await?;
    init.batch_execute(LOST_UPDATE_SETUP_SQL).await?;
    drop(init);

    let lock_clause = match mode {
        Mode::Buggy => "",
        Mode::Fixed => " FOR UPDATE",
    };
    let scenario = build_gated_dpor_scenario(
        db.database_url(),
        LOST_UPDATE_SEED,
        "ex_lu_gate",
        LOST_UPDATE_RESET_SQL,
        move |_worker, client| async move {
            let read_sql =
                format!("BEGIN; SELECT balance FROM ex_lu_accounts WHERE id = 1{lock_clause};");
            let rows = client
                .simple_query(&read_sql)
                .await
                .map_err(|err| err.to_string())?;
            let next = first_i64(&rows)? + 10;
            let write_sql =
                format!("UPDATE ex_lu_accounts SET balance = {next} WHERE id = 1; COMMIT;");

            client
                .simple_query(&write_sql)
                .await
                .map_err(|err| err.to_string())?;

            Ok(())
        },
    )?;
    let check_db = db.clone();

    let outcome = scenario
        .explore(dpor_config()?)
        .run(move |sim_outcome| {
            let db = check_db.clone();
            async move {
                if let Some((worker, err)) = sim_outcome.failed_workers().next() {
                    return InvariantStatus::Violated(format!("{worker} failed: {err}"));
                }

                let balance = match query_i64(
                    &db,
                    "SELECT balance::bigint FROM ex_lu_accounts WHERE id = 1",
                )
                .await
                {
                    Ok(val) => val,
                    Err(err) => return InvariantStatus::Violated(err),
                };

                if balance == EXPECTED_BALANCE {
                    InvariantStatus::Held
                } else {
                    InvariantStatus::Violated(format!(
                        "lost update: expected balance {EXPECTED_BALANCE}, got {balance}"
                    ))
                }
            }
        })
        .await?;

    match outcome {
        explore::BoundedExhaustiveOutcome::FailureFound { reason, .. } => {
            Ok(ScenarioOutcome::Reproduced {
                scenario: ScenarioKind::LostUpdate,
                detail: reason,
            })
        }
        explore::BoundedExhaustiveOutcome::AllPassed { runs_executed, .. } => {
            Ok(ScenarioOutcome::Passed {
                scenario: ScenarioKind::LostUpdate,
                detail: format!("balance preserved across {runs_executed} explored schedules"),
            })
        }
        other => Err(ScenarioError::Simulation(format!(
            "unexpected explore outcome: {other:?}"
        ))),
    }
}

async fn try_go_off_call(
    client: &tokio_postgres::Client,
    doctor_id: i32,
    mode: Mode,
) -> Result<(), String> {
    let (isolation_sql, attempts, retry_40001) = match mode {
        Mode::Buggy => ("REPEATABLE READ", 1, false),
        Mode::Fixed => ("SERIALIZABLE", MAX_RETRY_ATTEMPTS, true),
    };
    let serialization_code = sqlstate::SqlState::SERIALIZATION_FAILURE.as_str();

    for _ in 0..attempts {
        let begin_sql = format!(
            "BEGIN ISOLATION LEVEL {isolation_sql}; \
             SELECT count(*) FILTER (WHERE on_call) FROM ex_ws_doctors;"
        );
        let rows = match client.simple_query(&begin_sql).await {
            Ok(rows) => rows,
            Err(err) if retry_40001 && sqlstate_code(&err) == Some(serialization_code) => {
                let _ = client.simple_query("ROLLBACK").await;
                continue;
            }
            Err(err) => return Err(err.to_string()),
        };

        if first_i64(&rows)? < 2 {
            let _ = client.simple_query("ROLLBACK").await;
            return Ok(());
        }

        let update_sql =
            format!("UPDATE ex_ws_doctors SET on_call = false WHERE id = {doctor_id};");
        if let Err(err) = client.simple_query(&update_sql).await {
            let _ = client.simple_query("ROLLBACK").await;
            if retry_40001 && sqlstate_code(&err) == Some(serialization_code) {
                continue;
            }

            return Err(err.to_string());
        }

        match client.simple_query("COMMIT;").await {
            Ok(_) => return Ok(()),
            Err(err) if retry_40001 && sqlstate_code(&err) == Some(serialization_code) => {
                let _ = client.simple_query("ROLLBACK").await;
            }
            Err(err) => return Err(err.to_string()),
        }
    }

    Err("exhausted 40001 retries".to_owned())
}

async fn run_write_skew(
    db: &pgsim_testdb::TestDb,
    mode: Mode,
) -> Result<ScenarioOutcome, ScenarioError> {
    let init = db.connect().await?;
    init.batch_execute(WRITE_SKEW_SETUP_SQL).await?;
    drop(init);

    let scenario = build_gated_dpor_scenario(
        db.database_url(),
        WRITE_SKEW_SEED,
        "ex_ws_gate",
        WRITE_SKEW_RESET_SQL,
        move |worker, client| async move {
            let doctor_id = i32::try_from(worker.0).map_err(|err| err.to_string())?;

            try_go_off_call(&client, doctor_id, mode).await
        },
    )?;
    let check_db = db.clone();

    let outcome = scenario
        .explore(dpor_config()?)
        .run(move |sim_outcome| {
            let db = check_db.clone();
            async move {
                if let Some((worker, err)) = sim_outcome.failed_workers().next() {
                    return InvariantStatus::Violated(format!("{worker} failed: {err}"));
                }

                let on_call = match query_i64(
                    &db,
                    "SELECT count(*) FILTER (WHERE on_call) FROM ex_ws_doctors",
                )
                .await
                {
                    Ok(val) => val,
                    Err(err) => return InvariantStatus::Violated(err),
                };

                if on_call >= 1 {
                    InvariantStatus::Held
                } else {
                    InvariantStatus::Violated(format!(
                        "write skew: expected at least 1 on-call doctor, got {on_call}"
                    ))
                }
            }
        })
        .await?;

    match outcome {
        explore::BoundedExhaustiveOutcome::FailureFound { reason, .. } => {
            Ok(ScenarioOutcome::Reproduced {
                scenario: ScenarioKind::WriteSkew,
                detail: reason,
            })
        }
        explore::BoundedExhaustiveOutcome::AllPassed { runs_executed, .. } => {
            Ok(ScenarioOutcome::Passed {
                scenario: ScenarioKind::WriteSkew,
                detail: format!("on_call >= 1 across {runs_executed} explored schedules"),
            })
        }
        other => Err(ScenarioError::Simulation(format!(
            "unexpected explore outcome: {other:?}"
        ))),
    }
}

async fn run_ambiguous_commit(
    db: &pgsim_testdb::TestDb,
    mode: Mode,
) -> Result<ScenarioOutcome, ScenarioError> {
    let (reset_sql, insert_sql) = match mode {
        Mode::Buggy => (
            AMBIGUOUS_COMMIT_BUGGY_RESET_SQL,
            AMBIGUOUS_COMMIT_BUGGY_INSERT_SQL,
        ),
        Mode::Fixed => (
            AMBIGUOUS_COMMIT_FIXED_RESET_SQL,
            AMBIGUOUS_COMMIT_FIXED_INSERT_SQL,
        ),
    };
    let base_url = db.database_url().to_owned();
    let worker_url = base_url.clone();
    let check_db = db.clone();

    let scenario = Scenario::try_new(&base_url)?
        .seed(AMBIGUOUS_COMMIT_SEED)
        .reset_sql(reset_sql)
        .worker(WorkerId(1), move |worker| {
            let url = worker_url.clone();
            async move {
                let conn_url = worker.connection_url(&url).map_err(|err| err.to_string())?;
                let first = pgsim_testdb::TestDb::connect_url(&conn_url)
                    .await
                    .map_err(|err| err.to_string())?;

                first
                    .simple_query("BEGIN")
                    .await
                    .map_err(|err| err.to_string())?;
                first
                    .simple_query(insert_sql)
                    .await
                    .map_err(|err| err.to_string())?;

                match first.simple_query("COMMIT").await {
                    Ok(_) => {}
                    Err(err)
                        if err.is_closed()
                            || std::error::Error::source(&err)
                                .is_some_and(|src| src.is::<std::io::Error>()) =>
                    {
                        drop(first);

                        let retry = pgsim_testdb::TestDb::connect_url(&conn_url)
                            .await
                            .map_err(|err| err.to_string())?;
                        let retry_sql = format!("BEGIN; {insert_sql}; COMMIT;");

                        retry
                            .batch_execute(&retry_sql)
                            .await
                            .map_err(|err| err.to_string())?;
                    }
                    Err(err) => return Err(err.to_string()),
                }

                let _ = worker.done().await;

                Ok::<_, String>(())
            }
        });

    let outcome = scenario
        .sweep()
        .faults([FaultKind::AmbiguousCommit])
        .run(move |sim_outcome| {
            let db = check_db.clone();
            async move {
                if let Some((worker, err)) = sim_outcome.failed_workers().next() {
                    return InvariantStatus::Violated(format!("{worker} failed: {err}"));
                }

                let rows = match query_i64(&db, "SELECT count(*) FROM ex_ac_ledger").await {
                    Ok(val) => val,
                    Err(err) => return InvariantStatus::Violated(err),
                };

                if rows == EXPECTED_LEDGER_ROWS {
                    InvariantStatus::Held
                } else {
                    InvariantStatus::Violated(format!(
                        "ambiguous commit duplicate: expected {EXPECTED_LEDGER_ROWS} row, got {rows}"
                    ))
                }
            }
        })
        .await?;

    match outcome.sweep {
        sweep::SweepOutcome::FailureFound { reason, .. } => Ok(ScenarioOutcome::Reproduced {
            scenario: ScenarioKind::AmbiguousCommit,
            detail: reason,
        }),
        sweep::SweepOutcome::BaselineFailed { reason, .. } => Err(ScenarioError::Simulation(
            format!("unexpected baseline failure: {reason}"),
        )),
        sweep::SweepOutcome::AllPassed { faults_tested, .. } => Ok(ScenarioOutcome::Passed {
            scenario: ScenarioKind::AmbiguousCommit,
            detail: format!("single ledger row preserved across {faults_tested} fault run(s)"),
        }),
        other => Err(ScenarioError::Simulation(format!(
            "unexpected sweep outcome: {other:?}"
        ))),
    }
}

async fn run_timeout_recovery(
    db: &pgsim_testdb::TestDb,
    mode: Mode,
) -> Result<ScenarioOutcome, ScenarioError> {
    let base_url = db.database_url().to_owned();
    let worker_url = base_url.clone();
    let target_fp = trace::SqlFingerprint::from_sql(TIMEOUT_INSERT_FIRST_SQL);
    let timeout_code = sqlstate::SqlState::QUERY_CANCELED.as_str();

    let scenario = Scenario::try_new(&base_url)?
        .seed(TIMEOUT_RECOVERY_SEED)
        .reset_sql(TIMEOUT_RESET_SQL)
        .worker(WorkerId(1), move |worker| {
            let url = worker_url.clone();
            async move {
                let conn_url = worker.connection_url(&url).map_err(|err| err.to_string())?;
                let client = pgsim_testdb::TestDb::connect_url(&conn_url)
                    .await
                    .map_err(|err| err.to_string())?;

                let res = match mode {
                    Mode::Buggy => {
                        let _ = client.simple_query("BEGIN").await;
                        // Bug: ignore 57014 without ROLLBACK and continue in the aborted block.
                        let _ = client.execute(TIMEOUT_INSERT_FIRST_SQL, &[]).await;
                        let second = client
                            .execute(TIMEOUT_INSERT_SECOND_SQL, &[])
                            .await
                            .map(|_| ())
                            .map_err(|err| {
                                format!(
                                    "sqlstate={}: {err}",
                                    sqlstate_code(&err).unwrap_or("unknown")
                                )
                            });
                        let end_sql = if second.is_ok() { "COMMIT" } else { "ROLLBACK" };
                        let _ = client.simple_query(end_sql).await;

                        second
                    }
                    Mode::Fixed => {
                        let mut done = Err("exhausted 57014 retries".to_owned());

                        for _ in 0..MAX_RETRY_ATTEMPTS {
                            let step_res = async {
                                client.simple_query("BEGIN").await?;
                                client.execute(TIMEOUT_INSERT_FIRST_SQL, &[]).await?;
                                client.execute(TIMEOUT_INSERT_SECOND_SQL, &[]).await?;
                                client.simple_query("COMMIT").await?;
                                Ok::<_, tokio_postgres::Error>(())
                            }
                            .await;

                            match step_res {
                                Ok(()) => {
                                    done = Ok(());
                                    break;
                                }
                                Err(err) => {
                                    let code = sqlstate_code(&err);
                                    let _ = client.simple_query("ROLLBACK").await;

                                    if code == Some(timeout_code) {
                                        continue;
                                    }

                                    done = Err(format!(
                                        "sqlstate={}: {err}",
                                        code.unwrap_or("unknown")
                                    ));
                                    break;
                                }
                            }
                        }

                        done
                    }
                };

                let _ = worker.done().await;

                res
            }
        });

    let rules = vec![
        FaultRule::new(FaultKind::StatementTimeout)
            .with_worker(WorkerId(1))
            .with_site_kind(SiteKind::ExecutableQuery)
            .with_fingerprint(target_fp),
    ];
    let sim_outcome = scenario.run_with_rules_unchecked(rules).await?;
    let rows = query_i64(db, "SELECT count(*) FROM ex_to_items")
        .await
        .map_err(ScenarioError::Database)?;

    if let Some((worker, err)) = sim_outcome.failed_workers().next() {
        return Ok(ScenarioOutcome::Reproduced {
            scenario: ScenarioKind::TimeoutRecovery,
            detail: format!("{worker} failed after injected 57014 (rows={rows}): {err}"),
        });
    }

    if rows == EXPECTED_TIMEOUT_ROWS {
        Ok(ScenarioOutcome::Passed {
            scenario: ScenarioKind::TimeoutRecovery,
            detail: format!("rolled back and retried 57014 cleanly (rows={rows})"),
        })
    } else {
        Ok(ScenarioOutcome::Reproduced {
            scenario: ScenarioKind::TimeoutRecovery,
            detail: format!("expected {EXPECTED_TIMEOUT_ROWS} rows, got {rows}"),
        })
    }
}

async fn run_failover_readonly(
    db: &pgsim_testdb::TestDb,
    mode: Mode,
) -> Result<ScenarioOutcome, ScenarioError> {
    let base_url = db.database_url().to_owned();
    let worker_url = base_url.clone();
    let target_fp = trace::SqlFingerprint::from_sql(FAILOVER_INSERT_SQL);
    let readonly_code = sqlstate::SqlState::READ_ONLY_SQL_TRANSACTION.as_str();

    let scenario = Scenario::try_new(&base_url)?
        .seed(FAILOVER_READONLY_SEED)
        .reset_sql(FAILOVER_RESET_SQL)
        .worker(WorkerId(1), move |worker| {
            let url = worker_url.clone();
            async move {
                let conn_url = worker.connection_url(&url).map_err(|err| err.to_string())?;
                let client = pgsim_testdb::TestDb::connect_url(&conn_url)
                    .await
                    .map_err(|err| err.to_string())?;
                let (attempts, retry_25006) = match mode {
                    Mode::Buggy => (1, false),
                    Mode::Fixed => (MAX_RETRY_ATTEMPTS, true),
                };

                let mut res = Err("exhausted 25006 retries".to_owned());

                for _ in 0..attempts {
                    let step_res = async {
                        client.simple_query("BEGIN").await?;
                        client.execute(FAILOVER_INSERT_SQL, &[]).await?;
                        client.simple_query("COMMIT").await?;
                        Ok::<_, tokio_postgres::Error>(())
                    }
                    .await;

                    match step_res {
                        Ok(()) => {
                            res = Ok(());
                            break;
                        }
                        Err(err) => {
                            let code = sqlstate_code(&err);
                            let _ = client.simple_query("ROLLBACK").await;

                            if retry_25006 && code == Some(readonly_code) {
                                continue;
                            }

                            res = Err(format!("sqlstate={}: {err}", code.unwrap_or("unknown")));
                            break;
                        }
                    }
                }

                let _ = worker.done().await;

                res
            }
        });

    let rules = vec![
        FaultRule::new(FaultKind::ReadOnlyTransaction)
            .with_worker(WorkerId(1))
            .with_site_kind(SiteKind::ExecutableQuery)
            .with_fingerprint(target_fp),
    ];
    let sim_outcome = scenario.run_with_rules_unchecked(rules).await?;
    let rows = query_i64(db, "SELECT count(*) FROM ex_ro_items")
        .await
        .map_err(ScenarioError::Database)?;

    if let Some((worker, err)) = sim_outcome.failed_workers().next() {
        return Ok(ScenarioOutcome::Reproduced {
            scenario: ScenarioKind::FailoverReadonly,
            detail: format!("{worker} failed on injected 25006 (rows={rows}): {err}"),
        });
    }

    if rows == EXPECTED_FAILOVER_ROWS {
        Ok(ScenarioOutcome::Passed {
            scenario: ScenarioKind::FailoverReadonly,
            detail: format!("rolled back and retried 25006 cleanly (rows={rows})"),
        })
    } else {
        Ok(ScenarioOutcome::Reproduced {
            scenario: ScenarioKind::FailoverReadonly,
            detail: format!("expected {EXPECTED_FAILOVER_ROWS} rows, got {rows}"),
        })
    }
}
