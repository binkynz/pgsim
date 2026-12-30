//! Minimal example catching a `READ COMMITTED` lost update with `Scenario::explore`.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim --example lost_update
//! ```

use pgsim::{error, explore, prelude::*};

const SEED: Seed = Seed(101);
const EXPECTED_BALANCE: i64 = 20;

const SETUP_SQL: &str =
    "CREATE TABLE IF NOT EXISTS ex_lu_accounts (id int PRIMARY KEY, balance int NOT NULL);";

const RESET_SQL: &str = "\
    TRUNCATE TABLE ex_lu_accounts; \
    INSERT INTO ex_lu_accounts VALUES (1, 0);";

#[derive(Clone, Copy)]
enum LockMode {
    Unlocked,
    ForUpdate,
}

async fn run_variant(
    db: &pgsim_testdb::TestDb,
    lock_mode: LockMode,
) -> Result<explore::BoundedExhaustiveOutcome, error::SimError> {
    let lock_clause = match lock_mode {
        LockMode::Unlocked => "",
        LockMode::ForUpdate => " FOR UPDATE",
    };

    let outcome = Scenario::try_new(db.database_url())?
        .seed(SEED)
        .reset_sql(RESET_SQL)
        .workers(2, move |worker| async move {
            let client = worker.connect().await?;
            let read_sql = format!("SELECT balance FROM ex_lu_accounts WHERE id = 1{lock_clause}");

            client.simple_query("BEGIN").await?;
            let balance: i32 = client.query_one(&read_sql, &[]).await?.get(0);
            client
                .execute(
                    "UPDATE ex_lu_accounts SET balance = $1 WHERE id = 1",
                    &[&(balance + 10)],
                )
                .await?;
            client.simple_query("COMMIT").await?;

            Ok::<_, error::SimError>(())
        })
        .explore()
        .max_runs(16)
        .check(|ctx| async move {
            let balance: i64 = ctx
                .query_scalar("SELECT balance::bigint FROM ex_lu_accounts WHERE id = 1")
                .await?;

            if balance == EXPECTED_BALANCE {
                Ok::<_, error::SimError>(InvariantStatus::ok())
            } else {
                Ok(ctx.violated(format!(
                    "lost update: expected balance {EXPECTED_BALANCE}, got {balance}"
                )))
            }
        })
        .await?;

    Ok(outcome.explore)
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let init = db.connect().await?;
        init.batch_execute(SETUP_SQL).await?;
        drop(init);

        match run_variant(&db, LockMode::Unlocked).await? {
            explore::BoundedExhaustiveOutcome::FailureFound { reason, .. } => {
                println!("buggy (READ COMMITTED, unlocked): caught -> {reason}");
            }
            other => return Err(format!("expected lost update failure, got {other:?}").into()),
        }

        match run_variant(&db, LockMode::ForUpdate).await? {
            explore::BoundedExhaustiveOutcome::AllPassed { runs_executed, .. } => {
                println!("fixed (SELECT ... FOR UPDATE): passed ({runs_executed} runs)");
            }
            other => return Err(format!("expected FOR UPDATE to pass, got {other:?}").into()),
        }

        Ok::<_, BoxError>(())
    })
    .await?
}
