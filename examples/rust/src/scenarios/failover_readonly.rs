//! Scenario 05: Primary failover `25006` (`read_only_sql_transaction`) handling.

use pgsim::{error as sim_error, prelude::*, wire::sqlstate};

use super::{ScenarioError, ScenarioKind, ScenarioOutcome, sqlstate_code, sweep_outcome};

const SEED: Seed = Seed(505);
const MAX_RETRY_ATTEMPTS: usize = 5;
const EXPECTED_ROWS: i64 = 1;

const RESET_SQL: &str = "\
    DROP TABLE IF EXISTS ex_ro_items; \
    CREATE TABLE ex_ro_items (id int PRIMARY KEY, note text NOT NULL);";

const INSERT_SQL: &str = "INSERT INTO ex_ro_items (id, note) VALUES (1, 'write')";

pub(super) async fn buggy(db: &pgsim_testdb::TestDb) -> Result<ScenarioOutcome, ScenarioError> {
    let scenario = Scenario::try_new(db.database_url())?
        .seed(SEED)
        .reset_sql(RESET_SQL)
        .add_worker(|worker| async move {
            let client = worker.connect().await?;

            client.simple_query("BEGIN").await?;
            let res = client.execute(INSERT_SQL, &[]).await;
            match res {
                Ok(_) => {
                    client.simple_query("COMMIT").await?;
                    Ok::<_, BoxError>(())
                }
                Err(err) => {
                    let _ = client.simple_query("ROLLBACK").await;
                    Err(format!(
                        "sqlstate={}: {err}",
                        sqlstate_code(&err).unwrap_or("unknown")
                    )
                    .into())
                }
            }
        });

    sweep_rows(scenario).await
}

pub(super) async fn fixed(db: &pgsim_testdb::TestDb) -> Result<ScenarioOutcome, ScenarioError> {
    let readonly_code = sqlstate::SqlState::READ_ONLY_SQL_TRANSACTION.as_str();
    let scenario = Scenario::try_new(db.database_url())?
        .seed(SEED)
        .reset_sql(RESET_SQL)
        .add_worker(move |worker| async move {
            let client = worker.connect().await?;

            for _ in 0..MAX_RETRY_ATTEMPTS {
                let step = async {
                    client.simple_query("BEGIN").await?;
                    client.execute(INSERT_SQL, &[]).await?;
                    client.simple_query("COMMIT").await?;
                    Ok::<_, tokio_postgres::Error>(())
                }
                .await;

                match step {
                    Ok(()) => return Ok::<_, BoxError>(()),
                    Err(err) => {
                        let code = sqlstate_code(&err);
                        let _ = client.simple_query("ROLLBACK").await;

                        if code == Some(readonly_code) {
                            continue;
                        }

                        return Err(format!("sqlstate={}: {err}", code.unwrap_or("unknown")).into());
                    }
                }
            }

            Err("exhausted 25006 retries".into())
        });

    sweep_rows(scenario).await
}

async fn sweep_rows(scenario: Scenario) -> Result<ScenarioOutcome, ScenarioError> {
    let outcome = scenario
        .sweep()
        .faults([FaultKind::ReadOnlyTransaction])
        .check(|ctx| async move {
            let rows: i64 = ctx.query_scalar("SELECT count(*) FROM ex_ro_items").await?;

            if rows == EXPECTED_ROWS {
                Ok::<_, sim_error::SimError>(InvariantStatus::ok())
            } else {
                Ok(ctx.violated(format!("expected {EXPECTED_ROWS} rows, got {rows}")))
            }
        })
        .await?;

    sweep_outcome(
        ScenarioKind::FailoverReadonly,
        outcome.sweep,
        "rolled back and retried 25006 cleanly",
    )
}
