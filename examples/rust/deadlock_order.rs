//! Deadlock-ordering showcase:
//! 1. `explore()` catches an `A->B` vs `B->A` lock-ordering deadlock and auto-shrinks it.
//! 2. Saves the minimized trace into a temporary trace directory.
//! 3. Prints the redacted Markdown summary (`Trace::render_markdown_summary`).
//! 4. Re-verifies the ordered-lock fix via `Scenario::replay_dir(...)`.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim-examples --example deadlock_order
//! ```

use std::{
    fs, io,
    path::{Path, PathBuf},
    process,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use pgsim::{BoxResult, prelude::*, trace_io};
use tokio_postgres::error::SqlState;

const SEED: Seed = Seed(501);
const MAX_TEMP_DIR_ATTEMPTS: usize = 64;

const SETUP_SQL: &str =
    "CREATE TABLE IF NOT EXISTS ex_dl_accounts (id int PRIMARY KEY, balance int NOT NULL);";

const RESET_SQL: &str = "\
    TRUNCATE TABLE ex_dl_accounts; \
    INSERT INTO ex_dl_accounts VALUES (1, 100), (2, 100);";

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy)]
enum LockOrder {
    /// Worker 1 locks row 1 then row 2; Worker 2 locks row 2 then row 1.
    Inverted,
    /// Both workers acquire row locks in ascending ID order (row 1 then row 2).
    Ordered,
}

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn create(prefix: &str) -> io::Result<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());

        for _ in 0..MAX_TEMP_DIR_ATTEMPTS {
            let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir =
                std::env::temp_dir().join(format!("{prefix}_{}_{nanos}_{seq}", process::id()));

            match fs::create_dir(&dir) {
                Ok(()) => return Ok(Self(dir)),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }

        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "exhausted unique temporary directory names",
        ))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn no_deadlocks(ctx: CheckContext, msg: &'static str) -> CheckResult {
    if ctx.outcome().broker.deadlocks.is_empty() {
        Ok(())
    } else {
        ctx.fail(msg)
    }
}

fn build_scenario(db: &pgsim_testdb::TestDb, order: LockOrder) -> Result<Scenario, SimError> {
    let worker_pair = match order {
        LockOrder::Inverted => ((1_i32, 2_i32), (2_i32, 1_i32)),
        LockOrder::Ordered => ((1_i32, 2_i32), (1_i32, 2_i32)),
    };

    let make_worker = |(first, second): (i32, i32)| {
        move |worker: WorkerHandle| async move {
            let client = worker.connect().await?;

            client.simple_query("BEGIN").await?;
            client
                .simple_query(&format!(
                    "UPDATE ex_dl_accounts SET balance = balance - 10 WHERE id = {first}"
                ))
                .await?;

            if let Err(err) = client
                .simple_query(&format!(
                    "UPDATE ex_dl_accounts SET balance = balance + 10 WHERE id = {second}"
                ))
                .await
            {
                if err.code() != Some(&SqlState::T_R_DEADLOCK_DETECTED) {
                    return Err(err.into());
                }

                client.simple_query("ROLLBACK").await?;
                return Ok(());
            }

            client.simple_query("COMMIT").await?;
            Ok(())
        }
    };

    Scenario::connect(db.database_url())?
        .seed(SEED)
        .setup_sql(SETUP_SQL)
        .reset_sql(RESET_SQL)
        .worker_at(1_u32, make_worker(worker_pair.0))?
        .worker_at(2_u32, make_worker(worker_pair.1))
}

async fn run_example(db: pgsim_testdb::TestDb) -> BoxResult<()> {
    let trace_dir = TempDirGuard::create("pgsim_deadlock_order")?;
    let trace_path = trace_dir.path().join("01-deadlock.trace");

    let buggy = build_scenario(&db, LockOrder::Inverted)?;
    let outcome = buggy
        .explore()
        .max_dpor_runs(nz!(8))
        .max_steps(nz!(64))
        .auto_shrink()
        .save_trace(&trace_path)
        .check(
            |ctx| async move { no_deadlocks(ctx, "observed A->B vs B->A lock-ordering deadlock") },
        )
        .await?;
    outcome.assert_failed();

    let recorded = trace_io::load_trace(&trace_path)?;
    print!(
        "{}",
        recorded.render_markdown_summary(Some("01-deadlock.trace"))
    );

    let buggy_verify = buggy
        .replay_dir(trace_dir.path())
        .divergence(ReplayDivergence::Fallback)
        .check(|ctx| async move { no_deadlocks(ctx, "reproduced lock-ordering deadlock") })
        .await?;

    let reproduced_name = match &buggy_verify {
        SuiteOutcome::Failed { failures, .. } => failures
            .iter()
            .find(|failure| {
                matches!(
                    failure.kind(),
                    TraceFailureKind::InvariantViolated { reason }
                        if reason.to_ascii_lowercase().contains("deadlock")
                )
            })
            .map(TraceFailure::name)
            .ok_or_else(|| {
                format!(
                    "expected buggy replay_dir to report deadlock invariant violation, got: {buggy_verify:?}"
                )
            })?,
        other => {
            return Err(format!(
                "expected buggy scenario to fail with deadlock under replay_dir, got: {other:?}"
            )
            .into());
        }
    };

    println!("buggy replay_dir: reproduced deadlock ({reproduced_name})");

    let fixed = build_scenario(&db, LockOrder::Ordered)?;
    let fixed_verify = fixed
        .replay_dir(trace_dir.path())
        .divergence(ReplayDivergence::Fallback)
        .check(|ctx| async move {
            no_deadlocks(ctx, "unexpected deadlock in ordered-lock implementation")
        })
        .await?;
    fixed_verify.assert_passed();
    println!("fixed replay_dir (ordered row locks): passed cleanly");

    Ok(())
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(run_example).await?
}
