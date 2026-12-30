//! Minimal example catching `REPEATABLE READ` write skew with `Scenario::explore`.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim --example write_skew
//! ```

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use pgsim::{
    core::{choice, policy::dpor},
    error, explore,
    prelude::*,
    wire::sqlstate,
};
use tokio::sync::Notify;
use tokio_postgres::SimpleQueryMessage;

const SEED: Seed = Seed(202);
const GATE_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(2);
const MAX_RETRIES: usize = 5;

const SETUP_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS ex_ws_doctors (id int PRIMARY KEY, on_call boolean NOT NULL); \
    CREATE TABLE IF NOT EXISTS ex_ws_gate (id int PRIMARY KEY, v int NOT NULL);";

const RESET_SQL: &str = "\
    TRUNCATE TABLE ex_ws_doctors, ex_ws_gate; \
    INSERT INTO ex_ws_doctors VALUES (1, true), (2, true); \
    INSERT INTO ex_ws_gate VALUES (1, 0);";

#[derive(Clone, Copy)]
enum Strategy {
    RepeatableReadNoRetry,
    SerializableWithRetry,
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

async fn try_go_off_call(
    client: &tokio_postgres::Client,
    doctor_id: i32,
    strategy: Strategy,
) -> Result<(), String> {
    let (isolation_sql, attempts, retry_40001) = match strategy {
        Strategy::RepeatableReadNoRetry => ("REPEATABLE READ", 1, false),
        Strategy::SerializableWithRetry => ("SERIALIZABLE", MAX_RETRIES, true),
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

async fn run_variant(
    db: &pgsim_testdb::TestDb,
    strategy: Strategy,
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

                gate.batch_execute("BEGIN; SELECT id FROM ex_ws_gate WHERE id = 1 FOR UPDATE;")
                    .await
                    .map_err(|err| err.to_string())?;

                let hold = tokio::spawn(async move {
                    let res = c1_gate
                        .simple_query(
                            "BEGIN; SELECT id FROM ex_ws_gate WHERE id = 1; \
                             UPDATE ex_ws_gate SET v = 1 WHERE id = 1;",
                        )
                        .await;
                    (c1_gate, res)
                });

                wait_for_gate_lock(&url, worker.application_name()).await?;
                started.notify_one();

                let tx_task =
                    tokio::spawn(async move { try_go_off_call(&c1_tx, 1, strategy).await });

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

                let res = try_go_off_call(&client, 2, strategy).await;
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
                let on_call: i64 = match client
                    .query_one(
                        "SELECT count(*) FILTER (WHERE on_call) FROM ex_ws_doctors",
                        &[],
                    )
                    .await
                {
                    Ok(row) => row.get(0),
                    Err(err) => return InvariantStatus::Violated(err.to_string()),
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

        let buggy = run_variant(&db, Strategy::RepeatableReadNoRetry).await?;
        match buggy {
            explore::BoundedExhaustiveOutcome::FailureFound { reason, .. } => {
                println!("buggy (REPEATABLE READ): caught -> {reason}");
            }
            other => {
                return Err(format!("expected write skew failure, got {other:?}").into());
            }
        }

        let fixed = run_variant(&db, Strategy::SerializableWithRetry).await?;
        match fixed {
            explore::BoundedExhaustiveOutcome::AllPassed { runs_executed, .. } => {
                println!("fixed (SERIALIZABLE + 40001 retry): passed ({runs_executed} runs)");
            }
            other => {
                return Err(format!("expected SERIALIZABLE + retry to pass, got {other:?}").into());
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
