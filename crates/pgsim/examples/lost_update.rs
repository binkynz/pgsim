//! Minimal example catching a `READ COMMITTED` lost update with `Scenario::explore`.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim --example lost_update
//! ```

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use pgsim::{
    core::{choice, policy::dpor},
    error, explore,
    prelude::*,
};
use tokio::sync::Notify;
use tokio_postgres::SimpleQueryMessage;

const SEED: Seed = Seed(101);
const GATE_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(2);
const EXPECTED_BALANCE: i64 = 20;

const SETUP_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS ex_lu_accounts (id int PRIMARY KEY, balance int NOT NULL); \
    CREATE TABLE IF NOT EXISTS ex_lu_gate (id int PRIMARY KEY, v int NOT NULL);";

const RESET_SQL: &str = "\
    TRUNCATE TABLE ex_lu_accounts, ex_lu_gate; \
    INSERT INTO ex_lu_accounts VALUES (1, 0); \
    INSERT INTO ex_lu_gate VALUES (1, 0);";

#[derive(Clone, Copy)]
enum LockMode {
    Unlocked,
    ForUpdate,
}

impl LockMode {
    const fn clause(self) -> &'static str {
        match self {
            Self::Unlocked => "",
            Self::ForUpdate => " FOR UPDATE",
        }
    }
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

async fn deposit_ten(client: &tokio_postgres::Client, lock_mode: LockMode) -> Result<(), String> {
    let read_sql = format!(
        "BEGIN; SELECT balance FROM ex_lu_accounts WHERE id = 1{};",
        lock_mode.clause()
    );
    let rows = client
        .simple_query(&read_sql)
        .await
        .map_err(|err| err.to_string())?;
    let next_balance = first_i64(&rows)? + 10;
    let write_sql =
        format!("UPDATE ex_lu_accounts SET balance = {next_balance} WHERE id = 1; COMMIT;");

    client
        .simple_query(&write_sql)
        .await
        .map_err(|err| err.to_string())?;

    Ok(())
}

async fn run_variant(
    db: &pgsim_testdb::TestDb,
    lock_mode: LockMode,
) -> Result<explore::BoundedExhaustiveOutcome, explore::ExploreError<error::SimError>> {
    let base_url = db.database_url().to_owned();
    let started = Arc::new(Notify::new());
    let started_w2 = Arc::clone(&started);
    let url_w1 = base_url.clone();
    let url_w2 = base_url.clone();

    let scenario = Scenario::try_new(&base_url)?
        .seed(SEED)
        .reset_sql(RESET_SQL)
        .worker(WorkerId(1), move |worker| {
            let url = url_w1.clone();
            let started = Arc::clone(&started);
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

                gate.batch_execute("BEGIN; SELECT id FROM ex_lu_gate WHERE id = 1 FOR UPDATE;")
                    .await
                    .map_err(|err| err.to_string())?;

                let hold = tokio::spawn(async move {
                    let res = c1_gate
                        .simple_query(
                            "BEGIN; SELECT id FROM ex_lu_gate WHERE id = 1; \
                             UPDATE ex_lu_gate SET v = 1 WHERE id = 1;",
                        )
                        .await;
                    (c1_gate, res)
                });

                wait_for_gate_lock(&url, worker.application_name()).await?;
                started.notify_one();

                let tx_task = tokio::spawn(async move { deposit_ten(&c1_tx, lock_mode).await });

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
            async move {
                let conn_url = worker.connection_url(&url).map_err(|err| err.to_string())?;
                let client = pgsim_testdb::TestDb::connect_url(&conn_url)
                    .await
                    .map_err(|err| err.to_string())?;

                started.notified().await;

                let res = deposit_ten(&client, lock_mode).await;
                let _ = worker.done().await;

                res
            }
        });

    let max_runs = NonZeroUsize::new(16).ok_or_else(|| {
        error::SimError::Core(pgsim::core::error::CoreError::TraceCodec(
            "non-zero constant".to_owned(),
        ))
    })?;
    let max_steps = NonZeroUsize::new(64).ok_or_else(|| {
        error::SimError::Core(pgsim::core::error::CoreError::TraceCodec(
            "non-zero constant".to_owned(),
        ))
    })?;
    let max_choices = NonZeroUsize::new(4).ok_or_else(|| {
        error::SimError::Core(pgsim::core::error::CoreError::TraceCodec(
            "non-zero constant".to_owned(),
        ))
    })?;
    let config = explore::BoundedExhaustiveConfig::new(
        choice::ChoiceBounds::new(0, max_choices),
        dpor::DporConfig::new(max_runs).with_max_steps(max_steps),
    );
    let check_db = db.clone();

    scenario
        .explore(config)
        .run(move |outcome| {
            let db = check_db.clone();
            async move {
                if let Some((worker, err)) = outcome.failed_workers().next() {
                    return InvariantStatus::Violated(format!("{worker} failed: {err}"));
                }

                let client = match db.connect().await {
                    Ok(client) => client,
                    Err(err) => return InvariantStatus::Violated(err.to_string()),
                };
                let balance: i64 = match client
                    .query_one(
                        "SELECT balance::bigint FROM ex_lu_accounts WHERE id = 1",
                        &[],
                    )
                    .await
                {
                    Ok(row) => row.get(0),
                    Err(err) => return InvariantStatus::Violated(err.to_string()),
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
        .await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pg = pgsim_testdb::TestPostgres::start().await?;
    let db = pg.handle();

    let result: Result<(), Box<dyn std::error::Error>> = async {
        let init = db.connect().await?;
        init.batch_execute(SETUP_SQL).await?;
        drop(init);

        let buggy = run_variant(&db, LockMode::Unlocked).await?;
        match buggy {
            explore::BoundedExhaustiveOutcome::FailureFound { reason, .. } => {
                println!("buggy (READ COMMITTED, unlocked): caught -> {reason}");
            }
            other => {
                return Err(format!("expected lost update failure, got {other:?}").into());
            }
        }

        let fixed = run_variant(&db, LockMode::ForUpdate).await?;
        match fixed {
            explore::BoundedExhaustiveOutcome::AllPassed { runs_executed, .. } => {
                println!("fixed (SELECT ... FOR UPDATE): passed ({runs_executed} runs)");
            }
            other => {
                return Err(format!("expected FOR UPDATE to pass, got {other:?}").into());
            }
        }

        Ok(())
    }
    .await;

    let shutdown = pg.shutdown().await;
    result?;
    shutdown?;

    Ok(())
}
