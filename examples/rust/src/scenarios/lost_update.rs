//! Scenario 01: `READ COMMITTED` read-modify-write lost update.

use pgsim::{error as sim_error, explore, prelude::*};

use super::{ScenarioError, ScenarioKind, ScenarioOutcome, explore_outcome};

const SEED: Seed = Seed(101);
const EXPECTED_BALANCE: i64 = 20;

const SETUP_SQL: &str =
    "CREATE TABLE IF NOT EXISTS ex_lu_accounts (id int PRIMARY KEY, balance int NOT NULL);";

const RESET_SQL: &str = "\
    TRUNCATE TABLE ex_lu_accounts; \
    INSERT INTO ex_lu_accounts VALUES (1, 0);";

pub(super) async fn buggy(db: &pgsim_testdb::TestDb) -> Result<ScenarioOutcome, ScenarioError> {
    let outcome = explore_deposits(db, "SELECT balance FROM ex_lu_accounts WHERE id = 1").await?;

    explore_outcome(ScenarioKind::LostUpdate, outcome, "balance preserved")
}

pub(super) async fn fixed(db: &pgsim_testdb::TestDb) -> Result<ScenarioOutcome, ScenarioError> {
    let outcome = explore_deposits(
        db,
        "SELECT balance FROM ex_lu_accounts WHERE id = 1 FOR UPDATE",
    )
    .await?;

    explore_outcome(ScenarioKind::LostUpdate, outcome, "balance preserved")
}

async fn explore_deposits(
    db: &pgsim_testdb::TestDb,
    read_sql: &'static str,
) -> Result<explore::BoundedExhaustiveOutcome, ScenarioError> {
    let init = db.connect().await?;
    init.batch_execute(SETUP_SQL).await?;
    drop(init);

    let outcome = Scenario::try_new(db.database_url())?
        .seed(SEED)
        .reset_sql(RESET_SQL)
        .workers(2, move |worker| async move {
            let client = worker.connect().await?;

            client.simple_query("BEGIN").await?;
            let balance: i32 = client.query_one(read_sql, &[]).await?.get(0);
            client
                .execute(
                    "UPDATE ex_lu_accounts SET balance = $1 WHERE id = 1",
                    &[&(balance + 10)],
                )
                .await?;
            client.simple_query("COMMIT").await?;

            Ok::<_, sim_error::SimError>(())
        })
        .explore()
        .max_runs(16)
        .check(|ctx| async move {
            let balance: i64 = ctx
                .query_scalar("SELECT balance::bigint FROM ex_lu_accounts WHERE id = 1")
                .await?;

            if balance == EXPECTED_BALANCE {
                Ok::<_, sim_error::SimError>(InvariantStatus::ok())
            } else {
                Ok(ctx.violated(format!(
                    "lost update: expected balance {EXPECTED_BALANCE}, got {balance}"
                )))
            }
        })
        .await?;

    Ok(outcome.explore)
}
