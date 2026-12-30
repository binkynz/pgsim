//! Scenario 02: `REPEATABLE READ` disjoint-row write skew.

use pgsim::{error as sim_error, explore, prelude::*, wire::sqlstate};

use super::{ScenarioError, ScenarioKind, ScenarioOutcome, explore_outcome, sqlstate_code};

const SEED: Seed = Seed(202);
const MAX_RETRY_ATTEMPTS: usize = 5;

const SETUP_SQL: &str =
    "CREATE TABLE IF NOT EXISTS ex_ws_doctors (id int PRIMARY KEY, on_call boolean NOT NULL);";

const RESET_SQL: &str = "\
    TRUNCATE TABLE ex_ws_doctors; \
    INSERT INTO ex_ws_doctors VALUES (1, true), (2, true);";

const COUNT_ON_CALL_SQL: &str = "SELECT count(*) FILTER (WHERE on_call) FROM ex_ws_doctors";

const SET_OFF_CALL_SQL: &str = "UPDATE ex_ws_doctors SET on_call = false WHERE id = $1";

pub(super) async fn buggy(db: &pgsim_testdb::TestDb) -> Result<ScenarioOutcome, ScenarioError> {
    let init = db.connect().await?;
    init.batch_execute(SETUP_SQL).await?;
    drop(init);

    let scenario = Scenario::try_new(db.database_url())?
        .seed(SEED)
        .reset_sql(RESET_SQL)
        .workers(2, |worker| async move {
            let client = worker.connect().await?;
            let doctor_id = i32::try_from(worker.id().0)?;

            client
                .simple_query("BEGIN ISOLATION LEVEL REPEATABLE READ")
                .await?;
            let on_call: i64 = client.query_one(COUNT_ON_CALL_SQL, &[]).await?.get(0);
            if on_call < 2 {
                client.simple_query("ROLLBACK").await?;
                return Ok::<_, BoxError>(());
            }

            client.execute(SET_OFF_CALL_SQL, &[&doctor_id]).await?;
            client.simple_query("COMMIT").await?;

            Ok(())
        });

    explore_outcome(
        ScenarioKind::WriteSkew,
        check_on_call(scenario).await?,
        "on_call >= 1",
    )
}

pub(super) async fn fixed(db: &pgsim_testdb::TestDb) -> Result<ScenarioOutcome, ScenarioError> {
    let init = db.connect().await?;
    init.batch_execute(SETUP_SQL).await?;
    drop(init);

    let serialization_code = sqlstate::SqlState::SERIALIZATION_FAILURE.as_str();
    let scenario = Scenario::try_new(db.database_url())?
        .seed(SEED)
        .reset_sql(RESET_SQL)
        .workers(2, move |worker| async move {
            let client = worker.connect().await?;
            let doctor_id = i32::try_from(worker.id().0)?;

            for _ in 0..MAX_RETRY_ATTEMPTS {
                let step = async {
                    client
                        .simple_query("BEGIN ISOLATION LEVEL SERIALIZABLE")
                        .await?;
                    let on_call: i64 = client.query_one(COUNT_ON_CALL_SQL, &[]).await?.get(0);
                    if on_call < 2 {
                        client.simple_query("ROLLBACK").await?;
                        return Ok::<_, tokio_postgres::Error>(());
                    }

                    client.execute(SET_OFF_CALL_SQL, &[&doctor_id]).await?;
                    client.simple_query("COMMIT").await?;
                    Ok(())
                }
                .await;

                match step {
                    Ok(()) => return Ok::<_, BoxError>(()),
                    Err(err) if sqlstate_code(&err) == Some(serialization_code) => {
                        let _ = client.simple_query("ROLLBACK").await;
                    }
                    Err(err) => {
                        let _ = client.simple_query("ROLLBACK").await;
                        return Err(err.into());
                    }
                }
            }

            Err("exhausted 40001 retries".into())
        });

    explore_outcome(
        ScenarioKind::WriteSkew,
        check_on_call(scenario).await?,
        "on_call >= 1",
    )
}

async fn check_on_call(
    scenario: Scenario,
) -> Result<explore::BoundedExhaustiveOutcome, ScenarioError> {
    let outcome = scenario
        .explore()
        .max_runs(16)
        .check(|ctx| async move {
            let on_call: i64 = ctx.query_scalar(COUNT_ON_CALL_SQL).await?;

            if on_call >= 1 {
                Ok::<_, sim_error::SimError>(InvariantStatus::ok())
            } else {
                Ok(ctx.violated(format!(
                    "write skew: expected at least 1 on-call doctor, got {on_call}"
                )))
            }
        })
        .await?;

    Ok(outcome.explore)
}
