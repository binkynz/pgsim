//! Virtual-clock lease-expiry showcase (zero real `sleep()` calls):
//! 1. Uses `ClockPolicy::Virtual` and `worker.advance_clock(...)` to simulate a worker pausing past
//!    its 10-second lease TTL instantaneously.
//! 2. `explore()` catches the stale lease-holder write deterministically.
//! 3. Re-runs the same trace with fencing-token enforcement and verifies the race is gone.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim-examples --example lease_expiry
//! ```

use pgsim::{BoxResult, ClockDelta, ClockPolicy, SimTimestamp, VirtualClockConfig, prelude::*};

const LEASE_TTL_SECS: u64 = 10;
const STALL_PAST_TTL_SECS: u64 = 15;
const SEED: Seed = Seed(701);

const SETUP_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS ex_leases (\
        name text PRIMARY KEY, \
        owner text NOT NULL, \
        fence bigint NOT NULL, \
        expires_at timestamptz NOT NULL\
    ); \
    CREATE TABLE IF NOT EXISTS ex_lease_log (\
        id serial PRIMARY KEY, \
        owner text NOT NULL, \
        fence bigint NOT NULL\
    );";

const RESET_SQL: &str = "TRUNCATE TABLE ex_leases, ex_lease_log;";

#[derive(Clone, Copy)]
enum WriteStrategy {
    /// Writes blindly after resuming, ignoring whether another owner took a newer fencing token.
    Unfenced,
    /// Writes only if the caller's fencing token still matches the current lease row.
    Fenced,
}

fn build_scenario(
    db: &pgsim_testdb::TestDb,
    strategy: WriteStrategy,
) -> Result<Scenario, SimError> {
    let initial = SimTimestamp::DEFAULT;
    let clock_cfg = VirtualClockConfig::new(initial, ClockDelta::ZERO);

    let scenario = Scenario::connect(db.database_url())?
        .seed(SEED)
        .clock(ClockPolicy::Virtual(clock_cfg))
        .setup_sql(SETUP_SQL)
        .reset_sql(RESET_SQL)
        .worker(move |worker| async move {
            let client = worker.connect().await?;
            let owner = worker.application_name().to_owned();

            let row = client
                .query_one(
                    "INSERT INTO ex_leases (name, owner, fence, expires_at) \
                     VALUES ('leader', $1, 1, NOW() + make_interval(secs => $2)) \
                     ON CONFLICT (name) DO UPDATE \
                       SET owner = EXCLUDED.owner, \
                           fence = ex_leases.fence + 1, \
                           expires_at = EXCLUDED.expires_at \
                       WHERE ex_leases.expires_at <= NOW() \
                     RETURNING fence",
                    &[&owner, &(LEASE_TTL_SECS as f64)],
                )
                .await?;
            let fence: i64 = row.get(0);

            // Simulate a GC pause / network stall past the lease TTL using virtual time.
            worker
                .advance_clock(ClockDelta::from_secs(STALL_PAST_TTL_SECS)?)
                .await?;

            write_with_strategy(&client, strategy, &owner, fence).await?;

            Ok(())
        })
        .worker(move |worker| async move {
            let client = worker.connect().await?;
            let owner = worker.application_name().to_owned();

            let maybe = client
                .query_opt(
                    "UPDATE ex_leases \
                     SET owner = $1, \
                         fence = fence + 1, \
                         expires_at = NOW() + make_interval(secs => $2) \
                     WHERE name = 'leader' AND expires_at <= NOW() \
                     RETURNING fence",
                    &[&owner, &(LEASE_TTL_SECS as f64)],
                )
                .await?;

            if let Some(row) = maybe {
                let fence: i64 = row.get(0);
                write_with_strategy(&client, strategy, &owner, fence).await?;
            }

            Ok(())
        });

    Ok(scenario)
}

async fn write_with_strategy(
    client: &tokio_postgres::Client,
    strategy: WriteStrategy,
    owner: &str,
    fence: i64,
) -> Result<(), tokio_postgres::Error> {
    match strategy {
        WriteStrategy::Unfenced => {
            client
                .execute(
                    "INSERT INTO ex_lease_log (owner, fence) VALUES ($1, $2)",
                    &[&owner, &fence],
                )
                .await?;
        }
        WriteStrategy::Fenced => {
            client
                .execute(
                    "INSERT INTO ex_lease_log (owner, fence) \
                     SELECT $1, $2 \
                     WHERE EXISTS (\
                         SELECT 1 FROM ex_leases \
                         WHERE name = 'leader' AND owner = $1 AND fence = $2\
                     )",
                    &[&owner, &fence],
                )
                .await?;
        }
    }

    Ok(())
}

async fn check_monotonic_fences(ctx: CheckContext) -> CheckResult {
    let client = ctx.connect().await?;
    let rows = client
        .query("SELECT fence FROM ex_lease_log ORDER BY id", &[])
        .await?;
    let fences: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();

    for pair in fences.windows(2) {
        if pair[0] > pair[1] {
            return ctx.fail(format!(
                "stale lease holder wrote out-of-order fence sequence: {fences:?}"
            ));
        }
    }

    Ok(())
}

async fn run_example(db: pgsim_testdb::TestDb) -> BoxResult<()> {
    let buggy = build_scenario(&db, WriteStrategy::Unfenced)?;
    let explored = buggy
        .explore()
        .choices(ChoiceBounds::default())
        .max_dpor_runs(nz!(16))
        .check(check_monotonic_fences)
        .await?;

    let failing_trace = match explored {
        ExploreOutcome::FailureFound {
            run_index,
            outcome,
            reason,
            ..
        } => {
            println!("caught stale lease write on virtual-time run #{run_index}: {reason}");
            outcome.broker.trace
        }
        other => {
            return Err(format!("expected ExploreOutcome::FailureFound, got {other:?}").into());
        }
    };

    println!(
        "recorded virtual clock config: {:?}, clock_advance events: {}",
        failing_trace.clock(),
        failing_trace.summary().clock_advance_count
    );

    let fixed = build_scenario(&db, WriteStrategy::Fenced)?;
    let replay = fixed
        .replay(&failing_trace)
        .divergence(ReplayDivergence::Fallback)
        .await?;

    let client = db.connect().await?;
    let rows = client
        .query("SELECT fence FROM ex_lease_log ORDER BY id", &[])
        .await?;
    let fences: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();

    if !fences.windows(2).all(|pair| pair[0] <= pair[1]) {
        return Err(format!("fenced strategy must prevent stale writes: {fences:?}").into());
    }

    println!(
        "fixed replay verified with monotonic fences {fences:?} ({} clock advances)",
        replay.broker.trace.summary().clock_advance_count
    );

    Ok(())
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(run_example).await?
}
