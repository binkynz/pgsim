//! Minimal example catching a lost update across pooled connections using
//! `AttributionMode::DynamicSession` and `WorkerHandle::bind_tx_sql`.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim-examples --example pooled_http_race
//! ```

use std::sync::Arc;

use pgsim::{BoxResult, UpstreamEndpoint, prelude::*};
use tokio::sync::Mutex;

const SEED: Seed = Seed(107);
const EXPECTED_BALANCE: i64 = 20;

const SETUP_SQL: &str =
    "CREATE TABLE IF NOT EXISTS ex_pool_accounts (id int PRIMARY KEY, balance int NOT NULL);";

const RESET_SQL: &str = "\
    TRUNCATE TABLE ex_pool_accounts; \
    INSERT INTO ex_pool_accounts VALUES (1, 0);";

#[derive(Clone, Copy)]
enum LockMode {
    Unlocked,
    ForUpdate,
}

#[derive(Clone)]
struct ConnectionPool {
    url: String,
    idle: Arc<Mutex<Vec<tokio_postgres::Client>>>,
}

impl ConnectionPool {
    fn new(url: String) -> Self {
        Self {
            url,
            idle: Arc::new(Mutex::new(Vec::new())),
        }
    }

    async fn acquire(&self) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
        if let Some(client) = self.idle.lock().await.pop() {
            return Ok(client);
        }

        let (client, connection) =
            tokio_postgres::connect(&self.url, tokio_postgres::NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });

        Ok(client)
    }

    async fn release(&self, client: tokio_postgres::Client) {
        self.idle.lock().await.push(client);
    }
}

async fn run_variant(
    db: &pgsim_testdb::TestDb,
    lock_mode: LockMode,
) -> Result<ExploreOutcome, SimError> {
    let lock_clause = match lock_mode {
        LockMode::Unlocked => "",
        LockMode::ForUpdate => " FOR UPDATE",
    };
    let shared_pool: Arc<Mutex<Option<(std::net::SocketAddr, ConnectionPool)>>> =
        Arc::new(Mutex::new(None));

    Scenario::connect(db.database_url())?
        .seed(SEED)
        .attribution(AttributionMode::DynamicSession)
        .setup_sql(SETUP_SQL)
        .reset_sql(RESET_SQL)
        .workers(nz!(2), move |worker| {
            let shared_pool = Arc::clone(&shared_pool);
            async move {
                let pool = {
                    let mut guard = shared_pool.lock().await;
                    let proxy_addr = worker.proxy_addr();
                    match guard.as_ref() {
                        Some((addr, existing)) if *addr == proxy_addr => existing.clone(),
                        _ => {
                            let pool_url = UpstreamEndpoint::parse(worker.url())?
                                .with_application_name("http-app-pool")
                                .to_string();
                            let created = ConnectionPool::new(pool_url);
                            *guard = Some((proxy_addr, created.clone()));
                            created
                        }
                    }
                };
                let client = pool.acquire().await?;
                let read_sql =
                    format!("SELECT balance FROM ex_pool_accounts WHERE id = 1{lock_clause}");

                // Issue bind_tx_sql() as its own statement right after BEGIN so PostgreSQL emits
                // ParameterStatus("application_name", ...) before queries run and resets on COMMIT.
                client.simple_query("BEGIN").await?;
                client.simple_query(&worker.bind_tx_sql()).await?;
                let balance: i32 = client.query_one(&read_sql, &[]).await?.get(0);
                client
                    .execute(
                        "UPDATE ex_pool_accounts SET balance = $1 WHERE id = 1",
                        &[&(balance + 10)],
                    )
                    .await?;
                client.simple_query("COMMIT").await?;
                pool.release(client).await;

                Ok(())
            }
        })
        .explore()
        .max_dpor_runs(nz!(16))
        .check(|ctx| async move {
            let balance: i64 = ctx
                .query_scalar("SELECT balance::bigint FROM ex_pool_accounts WHERE id = 1")
                .await?;

            ctx.ensure_eq(balance, EXPECTED_BALANCE, "pooled lost update")
        })
        .await
}

async fn run_example(db: pgsim_testdb::TestDb) -> BoxResult<()> {
    let buggy = run_variant(&db, LockMode::Unlocked).await?;
    buggy.assert_failed();
    if let ExploreOutcome::FailureFound { reason, .. } = buggy {
        println!("buggy (pooled DynamicSession, unlocked): caught -> {reason}");
    }

    let fixed = run_variant(&db, LockMode::ForUpdate).await?;
    fixed.assert_passed();
    if let ExploreOutcome::AllPassed { runs_executed, .. } = fixed {
        println!("fixed (pooled DynamicSession, FOR UPDATE): passed ({runs_executed} runs)");
    }

    Ok(())
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(run_example).await?
}
