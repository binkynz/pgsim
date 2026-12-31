//! Minimal example catching a `READ COMMITTED` lost update with `Scenario::explore`.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim-examples --example lost_update
//! ```

use pgsim::{BoxResult, prelude::*};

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
) -> Result<ExploreOutcome, SimError> {
    let lock_clause = match lock_mode {
        LockMode::Unlocked => "",
        LockMode::ForUpdate => " FOR UPDATE",
    };

    Scenario::connect(db.database_url())?
        .seed(SEED)
        .setup_sql(SETUP_SQL)
        .reset_sql(RESET_SQL)
        .workers(nz!(2), move |worker| async move {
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

            Ok(())
        })
        .explore()
        .max_dpor_runs(nz!(16))
        .check(|ctx| async move {
            let balance: i64 = ctx
                .query_scalar("SELECT balance::bigint FROM ex_lu_accounts WHERE id = 1")
                .await?;

            ctx.ensure_eq(balance, EXPECTED_BALANCE, "lost update")
        })
        .await
}

async fn run_example(db: pgsim_testdb::TestDb) -> BoxResult<()> {
    let buggy = run_variant(&db, LockMode::Unlocked).await?;
    buggy.assert_failed();
    if let ExploreOutcome::FailureFound { reason, .. } = buggy {
        println!("buggy (READ COMMITTED, unlocked): caught -> {reason}");
    }

    let fixed = run_variant(&db, LockMode::ForUpdate).await?;
    fixed.assert_passed();
    if let ExploreOutcome::AllPassed { runs_executed, .. } = fixed {
        println!("fixed (SELECT ... FOR UPDATE): passed ({runs_executed} runs)");
    }

    Ok(())
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(run_example).await?
}
