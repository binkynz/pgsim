//! Scenario 04: Mid-transaction `57014` (`query_canceled`) recovery.

use pgsim::{error as sim_error, prelude::*, wire::sqlstate};

use super::{ScenarioError, ScenarioKind, ScenarioOutcome, sqlstate_code, sweep_outcome};

const SEED: Seed = Seed(404);
const MAX_RETRY_ATTEMPTS: usize = 5;
const EXPECTED_ROWS: i64 = 2;

const RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_to_items; \
    CREATE TABLE ex_to_items (id int PRIMARY KEY, note text NOT NULL);";

const INSERT_FIRST_SQL: &str = "INSERT INTO ex_to_items (id, note) VALUES (1, 'first')";

const INSERT_SECOND_SQL: &str = "INSERT INTO ex_to_items (id, note) VALUES (2, 'second')";

pub(super) async fn buggy(db: &pgsim_testdb::TestDb) -> Result<ScenarioOutcome, ScenarioError> {
    let scenario = Scenario::try_new(db.database_url())?
        .seed(SEED)
        .reset_sql(RESET_SQL)
        .add_worker(|worker| async move {
            let client = worker.connect().await?;

            let _ = client.simple_query("BEGIN").await;
            // Bug: ignore 57014 without ROLLBACK and continue inside the aborted block.
            let _ = client.execute(INSERT_FIRST_SQL, &[]).await;
            let second = client.execute(INSERT_SECOND_SQL, &[]).await;
            let end_sql = if second.is_ok() { "COMMIT" } else { "ROLLBACK" };
            let _ = client.simple_query(end_sql).await;

            second.map(|_| ()).map_err(|err| {
                BoxError::from(format!(
                    "sqlstate={}: {err}",
                    sqlstate_code(&err).unwrap_or("unknown")
                ))
            })
        });

    sweep_rows(scenario).await
}

pub(super) async fn fixed(db: &pgsim_testdb::TestDb) -> Result<ScenarioOutcome, ScenarioError> {
    let timeout_code = sqlstate::SqlState::QUERY_CANCELED.as_str();
    let scenario = Scenario::try_new(db.database_url())?
        .seed(SEED)
        .reset_sql(RESET_SQL)
        .add_worker(move |worker| async move {
            let client = worker.connect().await?;

            for _ in 0..MAX_RETRY_ATTEMPTS {
                let step = async {
                    client.simple_query("BEGIN").await?;
                    client.execute(INSERT_FIRST_SQL, &[]).await?;
                    client.execute(INSERT_SECOND_SQL, &[]).await?;
                    client.simple_query("COMMIT").await?;
                    Ok::<_, tokio_postgres::Error>(())
                }
                .await;

                match step {
                    Ok(()) => return Ok::<_, BoxError>(()),
                    Err(err) => {
                        let code = sqlstate_code(&err);
                        let _ = client.simple_query("ROLLBACK").await;

                        if code == Some(timeout_code) {
                            continue;
                        }

                        return Err(format!("sqlstate={}: {err}", code.unwrap_or("unknown")).into());
                    }
                }
            }

            Err("exhausted 57014 retries".into())
        });

    sweep_rows(scenario).await
}

async fn sweep_rows(scenario: Scenario) -> Result<ScenarioOutcome, ScenarioError> {
    let outcome = scenario
        .sweep()
        .faults([FaultKind::StatementTimeout])
        .check(|ctx| async move {
            let rows: i64 = ctx.query_scalar("SELECT count(*) FROM ex_to_items").await?;

            if rows == EXPECTED_ROWS {
                Ok::<_, sim_error::SimError>(InvariantStatus::ok())
            } else {
                Ok(ctx.violated(format!("expected {EXPECTED_ROWS} rows, got {rows}")))
            }
        })
        .await?;

    sweep_outcome(
        ScenarioKind::TimeoutRecovery,
        outcome.sweep,
        "rolled back and retried 57014 cleanly",
    )
}
