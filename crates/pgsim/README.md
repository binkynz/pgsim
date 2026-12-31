# pgsim

Public Rust SDK for deterministic simulation testing and bounded model checking against **real PostgreSQL**.

Define a multi-worker PostgreSQL workload once with `Scenario`, then run targeted fault rules, exhaustive single-fault sweeps, lock-driven DPOR exploration, wire-coverage-guided fuzzing, automatic trace shrinking, and deterministic replay against a real server.

## API Overview

- **Typestate `scenario::Scenario`:** `Scenario::connect(url)` returns `Scenario<Empty>`; registering at least one worker via `.worker()`, `.workers(nz!(n), ...)`, or `.worker_at(id, ...)` transitions to `Scenario<Ready>`. Reuse one definition across `.run()`, `.explore()`, `.sweep()`, `.fuzz()`, `.replay(&trace)`, and `.shrink(&trace)`.
- **One-shot setup & trace I/O:** `.setup_sql(...)` runs once per mode invocation (not cached across separate mode calls on the same `Scenario`); `pgsim::trace_io` provides `load_trace` / `save_trace` (and async variants).
- **Proof-carrying types:** `FaultSet` (`FaultKind::AmbiguousCommit | FaultKind::Disconnect`), `SweepLimit` (`Exhaustive`, `Sample`), `SiteFilter`, `FuzzFaults` (`Disabled`, `Enabled`), and `nz!(n)` compile-time `NonZeroUsize`.
- **Single verdict model:** `.check(|ctx| ...)` closures on `ScenarioExplore`, `ScenarioSweep`, `ScenarioFuzz`, and `ScenarioShrink` receive `CheckContext` and return `CheckResult` (`Ok(())` or `Err(CheckError::Violated(_))` via `.fail(...)`, `.ensure_eq(...)`, `.ensure_ne(...)`, `.ensure_at_least(...)`, `.ensure_at_most(...)`, `.ensure_in_range(...)`). Query helpers include `query_one`, `query_opt`, `query_all`, `query_scalar`, `query_scalar_with`, `query_scalar_opt`, and `query_scalar_opt_with`.
- **Unified outcomes & advanced plumbing:** `ExploreOutcome`, `SweepOutcome`, and `FuzzOutcome` carry optional shrunk results and saved trace paths, with `.assert_passed()` / `.assert_failed()`. `ShrinkOutcome` carries the delta-debugging `ShrinkReport` and optional minimized `Trace`. Low-level runners (`SimBuilder`, `SweepRunner`, `BoundedExhaustiveRunner`, `CoverageGuidedRunner`, `shrink_run`) live under `pgsim::advanced`.

## Driver & Pooling Notes

- Prefer `max_connections(1)` per logical `WorkerId` where feasible, because `SimBroker` serializes database steps per worker; put distinct concurrent actors on separate `WorkerId`s so DPOR and PCT can interleave them.
- Integration tests cover both `tokio-postgres` and `sqlx` (`0.8`). Note that downstream `sqlx 0.9.1` has an upstream bug with `statement_cache_capacity(0)` (`26000`) when parameter type patching runs after prepare.

## Example

```rust,no_run
use pgsim::prelude::*;

async fn demo(database_url: &str) -> pgsim::BoxResult<()> {
    let scenario = Scenario::connect(database_url)?
        .seed(42u64)
        .setup_sql("CREATE TABLE IF NOT EXISTS accounts (id int PRIMARY KEY, balance int NOT NULL);")
        .reset_sql("TRUNCATE accounts;")
        .workers(nz!(2), |worker| async move {
            let client = worker.connect().await?;
            worker.checkpoint("before_transfer").await?;
            client.simple_query("SELECT 1").await?;
            Ok(())
        });

    let _outcome = scenario
        .run()
        .faults([FaultRule::new(FaultKind::DeadlockDetected).with_worker(1u32)])
        .await?;

    let explored = scenario
        .explore()
        .max_dpor_runs(nz!(16))
        .check(|ctx| async move {
            let total: i64 = ctx
                .query_scalar("SELECT coalesce(sum(balance), 0)::bigint FROM accounts")
                .await?;
            ctx.ensure_eq(total, 0, "total balance")
        })
        .await?;
    explored.assert_passed();

    let sweep = scenario
        .sweep()
        .faults(FaultKind::AmbiguousCommit | FaultKind::DeadlockDetected)
        .target(SiteFilter::all().workers([1u32]))
        .limit(SweepLimit::uniform(nz!(8)))
        .auto_shrink()
        .save_trace("failing.trace")
        .check(|_ctx| async { Ok(()) })
        .await?;
    sweep.assert_passed();

    Ok(())
}
```
