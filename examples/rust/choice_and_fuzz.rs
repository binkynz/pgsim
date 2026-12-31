//! Example combining deterministic `any_choice` exploration with coverage-guided fuzzing.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim-examples --example choice_and_fuzz
//! ```

use pgsim::{BoxResult, prelude::*, wire::sqlstate};

const CHOICE_SEED: Seed = Seed(505);
const FUZZ_SEED: Seed = Seed(606);
const MAX_RETRIES: usize = 5;

const CHOICE_SETUP_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS ex_cf_orders (id int PRIMARY KEY, charges int NOT NULL);";

const CHOICE_RESET_SQL: &str = "\
    TRUNCATE TABLE ex_cf_orders; \
    INSERT INTO ex_cf_orders VALUES (1, 0);";

const FUZZ_SETUP_SQL: &str =
    "CREATE TABLE IF NOT EXISTS ex_cf_events (id bigserial PRIMARY KEY, name text NOT NULL);";

const FUZZ_RESET_SQL: &str = "TRUNCATE TABLE ex_cf_events;";

#[derive(Debug, Clone, Copy)]
enum ChargeMode {
    Once,
    DoubleCharge,
}

#[derive(Debug, Clone, Copy)]
enum RetryMode {
    FailOnError,
    RollbackAndRetry,
}

fn is_retryable_pg_error(err: &tokio_postgres::Error) -> bool {
    let timeout = sqlstate::SqlState::QUERY_CANCELED.as_str();
    let deadlock = sqlstate::SqlState::DEADLOCK_DETECTED.as_str();

    matches!(
        err.code().map(tokio_postgres::error::SqlState::code),
        Some(code) if code == timeout || code == deadlock
    )
}

async fn run_choice_part(db: &pgsim_testdb::TestDb) -> BoxResult<()> {
    let explored = Scenario::connect(db.database_url())?
        .seed(CHOICE_SEED)
        .setup_sql(CHOICE_SETUP_SQL)
        .reset_sql(CHOICE_RESET_SQL)
        .worker(|worker| async move {
            let client = worker.connect().await?;
            let mode = *worker
                .any_choice(&[ChargeMode::Once, ChargeMode::DoubleCharge])
                .await?;
            let delta: i32 = match mode {
                ChargeMode::Once => 1,
                ChargeMode::DoubleCharge => 2,
            };

            client
                .execute(
                    "UPDATE ex_cf_orders SET charges = charges + $1 WHERE id = 1",
                    &[&delta],
                )
                .await?;
            Ok(())
        })
        .explore()
        .choices(ChoiceBounds::new(1, nz!(8)))
        .max_dpor_runs(nz!(8))
        .check(|ctx| async move {
            let charges: i64 = ctx
                .query_scalar("SELECT charges::bigint FROM ex_cf_orders WHERE id = 1")
                .await?;

            ctx.ensure_eq(charges, 1, "order charged exactly once")
        })
        .await?;
    explored.assert_failed();

    if let ExploreOutcome::FailureFound {
        choices, reason, ..
    } = explored
    {
        let chosen = choices
            .first()
            .and_then(|decision| match decision.value().get() {
                0 => Some(ChargeMode::Once),
                1 => Some(ChargeMode::DoubleCharge),
                _ => None,
            });
        println!("Part A (any_choice explore): caught -> {reason} (choice={chosen:?})");
    }

    Ok(())
}

async fn attempt_insert(client: &tokio_postgres::Client) -> Result<(), tokio_postgres::Error> {
    client.simple_query("BEGIN").await?;
    client
        .simple_query("INSERT INTO ex_cf_events (name) VALUES ('signup')")
        .await?;
    client.simple_query("COMMIT").await?;
    Ok(())
}

async fn run_fuzz_variant(
    db: &pgsim_testdb::TestDb,
    retry_mode: RetryMode,
) -> Result<FuzzOutcome, SimError> {
    Scenario::connect(db.database_url())?
        .seed(FUZZ_SEED)
        .setup_sql(FUZZ_SETUP_SQL)
        .reset_sql(FUZZ_RESET_SQL)
        .worker(move |worker| async move {
            let client = worker.connect().await?;
            let attempts = match retry_mode {
                RetryMode::FailOnError => 1,
                RetryMode::RollbackAndRetry => MAX_RETRIES,
            };

            for _ in 0..attempts {
                match attempt_insert(&client).await {
                    Ok(()) => return Ok(()),
                    Err(err)
                        if matches!(retry_mode, RetryMode::RollbackAndRetry)
                            && is_retryable_pg_error(&err) =>
                    {
                        let _ = client.simple_query("ROLLBACK").await;
                    }
                    Err(err) => {
                        let _ = client.simple_query("ROLLBACK").await;
                        return Err(err.into());
                    }
                }
            }

            Err("exhausted retryable fault attempts".into())
        })
        .fuzz()
        .max_iterations(nz!(24))
        .faults(FuzzFaults::up_to_per_run(
            nz!(2),
            FaultKind::StatementTimeout | FaultKind::DeadlockDetected,
        ))
        .check(|ctx| async move {
            let rows: i64 = ctx
                .query_scalar("SELECT count(*) FROM ex_cf_events")
                .await?;

            ctx.ensure_eq(rows, 1, "event inserted once")
        })
        .await
}

async fn run_fuzz_part(db: &pgsim_testdb::TestDb) -> BoxResult<()> {
    let buggy = run_fuzz_variant(db, RetryMode::FailOnError).await?;
    buggy.assert_failed();
    if let FuzzOutcome::FailureFound {
        run_index,
        coverage_features,
        reason,
        ..
    } = buggy
    {
        println!(
            "Part B (fuzz buggy): caught on run #{run_index} ({coverage_features} features) -> {reason}"
        );
    }

    let fixed = run_fuzz_variant(db, RetryMode::RollbackAndRetry).await?;
    fixed.assert_passed();
    if let FuzzOutcome::AllPassed {
        runs_executed,
        coverage_features,
        ..
    } = fixed
    {
        println!(
            "Part B (fuzz fixed): passed {runs_executed} iterations ({coverage_features} features)"
        );
    }

    Ok(())
}

async fn run_example(db: pgsim_testdb::TestDb) -> BoxResult<()> {
    run_choice_part(&db).await?;
    run_fuzz_part(&db).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(run_example).await?
}
