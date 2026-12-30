//! Minimal example catching duplicate writes after an ambiguous commit TCP RST.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim --example ambiguous_commit
//! ```

use pgsim::{error, prelude::*, sweep};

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

fn is_connection_reset(err: &tokio_postgres::Error) -> bool {
    err.is_closed() || std::error::Error::source(err).is_some_and(|src| src.is::<std::io::Error>())
}

async fn run_variant(
    db: &pgsim_testdb::TestDb,
    reset_sql: &'static str,
    insert_sql: &'static str,
) -> Result<sweep::SweepOutcome, error::SimError> {
    let outcome = Scenario::try_new(db.database_url())?
        .seed(SEED)
        .reset_sql(reset_sql)
        .add_worker(move |worker| async move {
            let client = worker.connect().await?;
            client.simple_query("BEGIN").await?;
            client.simple_query(insert_sql).await?;

            match client.simple_query("COMMIT").await {
                Ok(_) => Ok::<_, error::SimError>(()),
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
        .faults([FaultKind::AmbiguousCommit])
        .check(|ctx| async move {
            let rows: i64 = ctx
                .query_scalar("SELECT count(*) FROM ex_ac_ledger")
                .await?;

            if rows == 1 {
                Ok::<_, error::SimError>(InvariantStatus::ok())
            } else {
                Ok(ctx.violated(format!(
                    "ambiguous commit duplicate: expected 1 ledger row, got {rows}"
                )))
            }
        })
        .await?;

    Ok(outcome.sweep)
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        match run_variant(&db, BUGGY_RESET_SQL, BUGGY_INSERT_SQL).await? {
            sweep::SweepOutcome::FailureFound { reason, .. } => {
                println!("buggy (blind retry): caught -> {reason}");
            }
            other => return Err(format!("expected duplicate failure, got {other:?}").into()),
        }

        match run_variant(&db, FIXED_RESET_SQL, FIXED_INSERT_SQL).await? {
            sweep::SweepOutcome::AllPassed { faults_tested, .. } => {
                println!("fixed (ON CONFLICT DO NOTHING): passed ({faults_tested} fault tested)");
            }
            other => return Err(format!("expected idempotent retry to pass, got {other:?}").into()),
        }

        Ok::<_, BoxError>(())
    })
    .await?
}
