//! End-to-end showcase of the 6-step pgsim developer loop:
//! Catch -> Shrink -> Save -> Inspect -> Replay -> Fix & Re-verify.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim-examples --example catch_shrink_replay
//! ```

use std::{fs, path::PathBuf, process};

use pgsim::{BoxResult, core::trace::TraceEvent, prelude::*, trace_io};

const SEED: Seed = Seed(404);

const BUGGY_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_csr_ledger; \
    CREATE TABLE ex_csr_ledger (id bigserial PRIMARY KEY, idempotency_key text NOT NULL, amount int NOT NULL);";

const FIXED_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_csr_ledger; \
    CREATE TABLE ex_csr_ledger (id bigserial PRIMARY KEY, idempotency_key text NOT NULL UNIQUE, amount int NOT NULL);";

const BUGGY_INSERT_SQL: &str =
    "INSERT INTO ex_csr_ledger (idempotency_key, amount) VALUES ('order-42', 100)";

const FIXED_INSERT_SQL: &str = "\
    INSERT INTO ex_csr_ledger (idempotency_key, amount) VALUES ('order-42', 100) \
    ON CONFLICT (idempotency_key) DO NOTHING";

struct TempTraceGuard(PathBuf);

impl Drop for TempTraceGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn is_connection_reset(err: &tokio_postgres::Error) -> bool {
    err.is_closed()
        || std::error::Error::source(err).is_some_and(|src| {
            let io_err: Option<&std::io::Error> = src.downcast_ref();
            io_err.is_some()
        })
}

fn build_scenario(
    db: &pgsim_testdb::TestDb,
    reset_sql: &'static str,
    insert_sql: &'static str,
) -> Result<Scenario, SimError> {
    Ok(Scenario::connect(db.database_url())?
        .seed(SEED)
        .reset_sql(reset_sql)
        .worker(move |worker| async move {
            let client = worker.connect().await?;
            worker.checkpoint("begin_charge").await?;
            client.simple_query("BEGIN").await?;
            client.simple_query(insert_sql).await?;

            match client.simple_query("COMMIT").await {
                Ok(_) => Ok(()),
                Err(err) if is_connection_reset(&err) => {
                    worker.checkpoint("retry_after_rst").await?;
                    drop(client);
                    let retry = worker.connect().await?;
                    retry.simple_query("BEGIN").await?;
                    retry.simple_query(insert_sql).await?;
                    retry.simple_query("COMMIT").await?;
                    Ok(())
                }
                Err(err) => Err(err.into()),
            }
        })
        // Unrelated noise worker: shrinking drops it completely from the reproducer.
        .worker(|worker| async move {
            let client = worker.connect().await?;
            worker.checkpoint("noise_ping").await?;
            client.simple_query("SELECT 1").await?;
            Ok(())
        }))
}

async fn count_ledger_rows(database_url: &str) -> BoxResult<i64> {
    let (client, connection) = tokio_postgres::connect(database_url, tokio_postgres::NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });

    let count: i64 = client
        .query_one("SELECT count(*) FROM ex_csr_ledger", &[])
        .await?
        .get(0);
    Ok(count)
}

async fn run_example(db: pgsim_testdb::TestDb) -> BoxResult<()> {
    let trace_path =
        std::env::temp_dir().join(format!("pgsim_catch_shrink_replay_{}.trace", process::id()));
    let _cleanup = TempTraceGuard(trace_path.clone());

    let buggy = build_scenario(&db, BUGGY_RESET_SQL, BUGGY_INSERT_SQL)?;

    // Step 1: Catch + Auto-Shrink + Save
    let sweep = buggy
        .sweep()
        .faults(FaultKind::AmbiguousCommit)
        .auto_shrink()
        .save_trace(&trace_path)
        .check(|ctx| async move {
            let rows: i64 = ctx
                .query_scalar("SELECT count(*) FROM ex_csr_ledger")
                .await?;

            ctx.ensure_eq(rows, 1, "duplicate charge after ambiguous commit")
        })
        .await?;
    sweep.assert_failed();

    let shrunk = sweep
        .shrunk()
        .ok_or("expected auto_shrink() to populate a shrink report")?;
    if shrunk.final_size() >= shrunk.initial_size() {
        return Err(format!(
            "expected auto_shrink() to reduce trace size: {} -> {}",
            shrunk.initial_size(),
            shrunk.final_size()
        )
        .into());
    }
    println!(
        "1. Catch + shrink + save: size {} -> {} ({} evals), saved to {}",
        shrunk.initial_size(),
        shrunk.final_size(),
        shrunk.evaluations(),
        trace_path.display()
    );

    // Step 2: Inspect saved redacted trace
    let trace = trace_io::load_trace(&trace_path)?;
    if trace.workers().contains(&WorkerId(2)) {
        return Err(format!(
            "expected shrinking to drop noise worker 2, got workers {:?}",
            trace.workers()
        )
        .into());
    }
    let steps = trace
        .events()
        .iter()
        .filter(|event| matches!(event, TraceEvent::Step { .. }))
        .count();
    let checkpoints: Vec<&str> = trace
        .events()
        .iter()
        .filter_map(|event| match event {
            TraceEvent::Checkpoint { label, .. } => Some(label.as_str()),
            _ => None,
        })
        .collect();
    println!(
        "2. Inspect trace: seed={}, workers={:?}, faults={}, steps={}, checkpoints={checkpoints:?}",
        trace.seed(),
        trace.workers(),
        trace.faults().len(),
        steps
    );

    // Step 3: Replay bug in 1 shot without searching
    let _ = buggy.replay(&trace).await?;
    let buggy_rows = count_ledger_rows(db.database_url()).await?;
    if buggy_rows != 2 {
        return Err(format!("expected buggy replay to write 2 rows, got {buggy_rows}").into());
    }
    println!("3. Replay buggy scenario: reproduced duplicate write ({buggy_rows} rows) on run #1");

    // Step 4: Fix & Re-verify using the exact same saved trace
    let fixed = build_scenario(&db, FIXED_RESET_SQL, FIXED_INSERT_SQL)?;
    let _ = fixed
        .replay(&trace)
        .divergence(ReplayDivergence::Fallback)
        .await?;
    let fixed_rows = count_ledger_rows(db.database_url()).await?;
    if fixed_rows != 1 {
        return Err(format!("expected fixed replay to write 1 row, got {fixed_rows}").into());
    }
    println!("4. Re-verify fixed scenario: invariant holds ({fixed_rows} row) on saved trace");

    Ok(())
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(run_example).await?
}
