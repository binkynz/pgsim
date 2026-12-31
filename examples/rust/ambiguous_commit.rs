//! Minimal example catching duplicate writes after an ambiguous commit TCP RST.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim-examples --example ambiguous_commit
//! ```

use pgsim::{BoxResult, prelude::*};

const SEED: Seed = Seed(303);

const BUGGY_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_ac_ledger; \
    CREATE TABLE ex_ac_ledger (id bigserial PRIMARY KEY, idempotency_key text NOT NULL, amount int NOT NULL);";

const FIXED_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_ac_ledger; \
    CREATE TABLE ex_ac_ledger (id bigserial PRIMARY KEY, idempotency_key text NOT NULL UNIQUE, amount int NOT NULL);";

const BUGGY_INSERT_SQL: &str =
    "INSERT INTO ex_ac_ledger (idempotency_key, amount) VALUES ('order-1', 100)";

const FIXED_INSERT_SQL: &str = "\
    INSERT INTO ex_ac_ledger (idempotency_key, amount) VALUES ('order-1', 100) \
    ON CONFLICT (idempotency_key) DO NOTHING";

/// Treats `SO_LINGER(0)` TCP `RST` disconnects (which `tokio-postgres` surfaces as a closed
/// error or wrapping a `std::io::Error` source) as ambiguous commit failures.
fn is_connection_reset(err: &tokio_postgres::Error) -> bool {
    err.is_closed()
        || std::error::Error::source(err).is_some_and(|src| {
            let io_err: Option<&std::io::Error> = src.downcast_ref();
            io_err.is_some()
        })
}

async fn run_variant(
    db: &pgsim_testdb::TestDb,
    reset_sql: &'static str,
    insert_sql: &'static str,
) -> Result<SweepOutcome, SimError> {
    Scenario::connect(db.database_url())?
        .seed(SEED)
        .reset_sql(reset_sql)
        .worker(move |worker| async move {
            let client = worker.connect().await?;
            client.simple_query("BEGIN").await?;
            client.simple_query(insert_sql).await?;

            match client.simple_query("COMMIT").await {
                Ok(_) => Ok(()),
                Err(err) if is_connection_reset(&err) => {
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
        .sweep()
        .faults(FaultKind::AmbiguousCommit)
        .check(|ctx| async move {
            let rows: i64 = ctx
                .query_scalar("SELECT count(*) FROM ex_ac_ledger")
                .await?;

            ctx.ensure_eq(rows, 1, "ambiguous commit duplicate")
        })
        .await
}

async fn run_example(db: pgsim_testdb::TestDb) -> BoxResult<()> {
    let buggy = run_variant(&db, BUGGY_RESET_SQL, BUGGY_INSERT_SQL).await?;
    buggy.assert_failed();
    if let SweepOutcome::FailureFound { reason, .. } = buggy {
        println!("buggy (blind retry): caught -> {reason}");
    }

    let fixed = run_variant(&db, FIXED_RESET_SQL, FIXED_INSERT_SQL).await?;
    fixed.assert_passed();
    if let SweepOutcome::AllPassed { faults_tested, .. } = fixed {
        println!("fixed (ON CONFLICT DO NOTHING): passed ({faults_tested} fault tested)");
    }

    Ok(())
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(run_example).await?
}
