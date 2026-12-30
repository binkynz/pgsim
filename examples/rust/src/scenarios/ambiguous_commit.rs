//! Scenario 03: Duplicate writes after a TCP RST following `COMMIT`.

use pgsim::{error as sim_error, prelude::*};

use super::{ScenarioError, ScenarioKind, ScenarioOutcome, sweep_outcome};

const SEED: Seed = Seed(303);
const EXPECTED_LEDGER_ROWS: i64 = 1;

const BUGGY_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_ac_ledger; \
    CREATE TABLE ex_ac_ledger ( \
        id bigserial PRIMARY KEY, \
        idempotency_key text NOT NULL, \
        amount int NOT NULL \
    );";

const FIXED_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_ac_ledger; \
    CREATE TABLE ex_ac_ledger ( \
        id bigserial PRIMARY KEY, \
        idempotency_key text NOT NULL UNIQUE, \
        amount int NOT NULL \
    );";

const BUGGY_INSERT_SQL: &str =
    "INSERT INTO ex_ac_ledger (idempotency_key, amount) VALUES ('order-1', 100)";

const FIXED_INSERT_SQL: &str = "\
    INSERT INTO ex_ac_ledger (idempotency_key, amount) VALUES ('order-1', 100) \
    ON CONFLICT (idempotency_key) DO NOTHING";

pub(super) async fn buggy(db: &pgsim_testdb::TestDb) -> Result<ScenarioOutcome, ScenarioError> {
    sweep_insert(db, BUGGY_RESET_SQL, BUGGY_INSERT_SQL).await
}

pub(super) async fn fixed(db: &pgsim_testdb::TestDb) -> Result<ScenarioOutcome, ScenarioError> {
    sweep_insert(db, FIXED_RESET_SQL, FIXED_INSERT_SQL).await
}

fn is_connection_reset(err: &tokio_postgres::Error) -> bool {
    err.is_closed() || std::error::Error::source(err).is_some_and(|src| src.is::<std::io::Error>())
}

async fn sweep_insert(
    db: &pgsim_testdb::TestDb,
    reset_sql: &'static str,
    insert_sql: &'static str,
) -> Result<ScenarioOutcome, ScenarioError> {
    let outcome = Scenario::try_new(db.database_url())?
        .seed(SEED)
        .reset_sql(reset_sql)
        .add_worker(move |worker| async move {
            let client = worker.connect().await?;
            client.simple_query("BEGIN").await?;
            client.simple_query(insert_sql).await?;

            match client.simple_query("COMMIT").await {
                Ok(_) => Ok::<_, sim_error::SimError>(()),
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

            if rows == EXPECTED_LEDGER_ROWS {
                Ok::<_, sim_error::SimError>(InvariantStatus::ok())
            } else {
                Ok(ctx.violated(format!(
                    "ambiguous commit duplicate: expected {EXPECTED_LEDGER_ROWS} row, got {rows}"
                )))
            }
        })
        .await?;

    sweep_outcome(
        ScenarioKind::AmbiguousCommit,
        outcome.sweep,
        "single ledger row preserved",
    )
}
