//! Minimal example catching duplicate writes after an ambiguous commit TCP RST.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim --example ambiguous_commit
//! ```

use pgsim::{prelude::*, sweep};

const SEED: Seed = Seed(303);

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

#[derive(Clone, Copy)]
enum RetryMode {
    BlindRetry,
    IdempotentRetry,
}

impl RetryMode {
    const fn reset_sql(self) -> &'static str {
        match self {
            Self::BlindRetry => BUGGY_RESET_SQL,
            Self::IdempotentRetry => FIXED_RESET_SQL,
        }
    }

    const fn insert_sql(self) -> &'static str {
        match self {
            Self::BlindRetry => BUGGY_INSERT_SQL,
            Self::IdempotentRetry => FIXED_INSERT_SQL,
        }
    }
}

async fn run_variant(
    db: &pgsim_testdb::TestDb,
    mode: RetryMode,
) -> Result<sweep::SweepOutcome, Box<dyn std::error::Error>> {
    let base_url = db.database_url().to_owned();
    let check_db = db.clone();
    let worker_url = base_url.clone();

    let scenario = Scenario::try_new(&base_url)?
        .seed(SEED)
        .reset_sql(mode.reset_sql())
        .worker(WorkerId(1), move |worker| {
            let url = worker_url.clone();
            async move {
                let conn_url = worker.connection_url(&url).map_err(|err| err.to_string())?;
                let first = pgsim_testdb::TestDb::connect_url(&conn_url)
                    .await
                    .map_err(|err| err.to_string())?;

                first
                    .simple_query("BEGIN")
                    .await
                    .map_err(|err| err.to_string())?;
                first
                    .simple_query(mode.insert_sql())
                    .await
                    .map_err(|err| err.to_string())?;

                match first.simple_query("COMMIT").await {
                    Ok(_) => {}
                    Err(err)
                        if err.is_closed()
                            || std::error::Error::source(&err)
                                .is_some_and(|src| src.is::<std::io::Error>()) =>
                    {
                        drop(first);

                        let retry = pgsim_testdb::TestDb::connect_url(&conn_url)
                            .await
                            .map_err(|err| err.to_string())?;
                        let retry_sql = format!("BEGIN; {}; COMMIT;", mode.insert_sql());

                        retry
                            .batch_execute(&retry_sql)
                            .await
                            .map_err(|err| err.to_string())?;
                    }
                    Err(err) => return Err(err.to_string()),
                }

                let _ = worker.done().await;

                Ok::<_, String>(())
            }
        });

    let outcome = scenario
        .sweep()
        .faults([FaultKind::AmbiguousCommit])
        .run(move |sim_outcome| {
            let db = check_db.clone();
            async move {
                if let Some((worker, err)) = sim_outcome.failed_workers().next() {
                    return InvariantStatus::Violated(format!("{worker} failed: {err}"));
                }

                let client = match db.connect().await {
                    Ok(client) => client,
                    Err(err) => return InvariantStatus::Violated(err.to_string()),
                };
                let rows: i64 = match client
                    .query_one("SELECT count(*) FROM ex_ac_ledger", &[])
                    .await
                {
                    Ok(row) => row.get(0),
                    Err(err) => return InvariantStatus::Violated(err.to_string()),
                };

                if rows == 1 {
                    InvariantStatus::Held
                } else {
                    InvariantStatus::Violated(format!(
                        "ambiguous commit duplicate: expected 1 ledger row, got {rows}"
                    ))
                }
            }
        })
        .await?;

    Ok(outcome.sweep)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pg = pgsim_testdb::TestPostgres::start().await?;
    let db = pg.handle();

    let result: Result<(), Box<dyn std::error::Error>> = async {
        let buggy = run_variant(&db, RetryMode::BlindRetry).await?;
        match buggy {
            sweep::SweepOutcome::FailureFound { reason, .. } => {
                println!("buggy (blind retry): caught -> {reason}");
            }
            other => {
                return Err(format!("expected duplicate ledger failure, got {other:?}").into());
            }
        }

        let fixed = run_variant(&db, RetryMode::IdempotentRetry).await?;
        match fixed {
            sweep::SweepOutcome::AllPassed { faults_tested, .. } => {
                println!("fixed (ON CONFLICT DO NOTHING): passed ({faults_tested} fault tested)");
            }
            other => {
                return Err(format!("expected idempotent retry to pass, got {other:?}").into());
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
