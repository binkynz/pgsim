//! Minimal example catching `REPEATABLE READ` write skew with `Scenario::explore`.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim-examples --example write_skew
//! ```

use pgsim::{BoxResult, prelude::*, wire::sqlstate};

const SEED: Seed = Seed(202);
const MAX_RETRIES: usize = 5;

const SETUP_SQL: &str =
    "CREATE TABLE IF NOT EXISTS ex_ws_doctors (id int PRIMARY KEY, on_call boolean NOT NULL);";

const RESET_SQL: &str = "\
    TRUNCATE TABLE ex_ws_doctors; \
    INSERT INTO ex_ws_doctors VALUES (1, true), (2, true);";

#[derive(Clone, Copy)]
enum Strategy {
    RepeatableRead,
    SerializableRetry,
}

async fn attempt_go_off_call(
    client: &tokio_postgres::Client,
    doctor_id: i32,
    begin_sql: &str,
) -> Result<(), tokio_postgres::Error> {
    client.simple_query(begin_sql).await?;
    let on_call: i64 = client
        .query_one(
            "SELECT count(*) FILTER (WHERE on_call) FROM ex_ws_doctors",
            &[],
        )
        .await?
        .get(0);
    if on_call < 2 {
        client.simple_query("ROLLBACK").await?;
        return Ok(());
    }

    client
        .execute(
            "UPDATE ex_ws_doctors SET on_call = false WHERE id = $1",
            &[&doctor_id],
        )
        .await?;
    client.simple_query("COMMIT").await?;
    Ok(())
}

async fn try_go_off_call(
    client: &tokio_postgres::Client,
    doctor_id: i32,
    strategy: Strategy,
) -> BoxResult<()> {
    let (begin_sql, attempts, retry_40001) = match strategy {
        Strategy::RepeatableRead => ("BEGIN ISOLATION LEVEL REPEATABLE READ", 1, false),
        Strategy::SerializableRetry => ("BEGIN ISOLATION LEVEL SERIALIZABLE", MAX_RETRIES, true),
    };
    let serialization_code = sqlstate::SqlState::SERIALIZATION_FAILURE.as_str();

    for _ in 0..attempts {
        match attempt_go_off_call(client, doctor_id, begin_sql).await {
            Ok(()) => return Ok(()),
            Err(err)
                if retry_40001
                    && err.code().map(tokio_postgres::error::SqlState::code)
                        == Some(serialization_code) =>
            {
                let _ = client.simple_query("ROLLBACK").await;
            }
            Err(err) => {
                let _ = client.simple_query("ROLLBACK").await;
                return Err(err.into());
            }
        }
    }

    Err("exhausted 40001 retries".into())
}

async fn run_variant(
    db: &pgsim_testdb::TestDb,
    strategy: Strategy,
) -> Result<ExploreOutcome, SimError> {
    Scenario::connect(db.database_url())?
        .seed(SEED)
        .setup_sql(SETUP_SQL)
        .reset_sql(RESET_SQL)
        .workers(nz!(2), move |worker| async move {
            let client = worker.connect().await?;
            // `.workers(nz!(2), ...)` assigns 1-based WorkerIds (1 and 2), matching doctor IDs.
            let doctor_id = i32::try_from(worker.id().0)?;

            try_go_off_call(&client, doctor_id, strategy).await?;
            Ok(())
        })
        .explore()
        .max_dpor_runs(nz!(16))
        .check(|ctx| async move {
            let on_call: i64 = ctx
                .query_scalar("SELECT count(*) FILTER (WHERE on_call) FROM ex_ws_doctors")
                .await?;

            ctx.ensure_at_least(on_call, 1, "write skew")
        })
        .await
}

async fn run_example(db: pgsim_testdb::TestDb) -> BoxResult<()> {
    let buggy = run_variant(&db, Strategy::RepeatableRead).await?;
    buggy.assert_failed();
    if let ExploreOutcome::FailureFound { reason, .. } = buggy {
        println!("buggy (REPEATABLE READ): caught -> {reason}");
    }

    let fixed = run_variant(&db, Strategy::SerializableRetry).await?;
    fixed.assert_passed();
    if let ExploreOutcome::AllPassed { runs_executed, .. } = fixed {
        println!("fixed (SERIALIZABLE + 40001 retry): passed ({runs_executed} runs)");
    }

    Ok(())
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(run_example).await?
}
