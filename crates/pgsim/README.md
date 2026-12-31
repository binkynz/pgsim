# pgsim

Rust SDK for deterministic simulation testing against **real PostgreSQL**.

Instead of mocking SQL, `pgsim` runs your real PostgreSQL driver through a local proxy so you can test rare concurrency interleavings, inject realistic database and network failures, shrink failing runs, and replay them deterministically.

## How It Works

1. **Define a `Scenario` once:** Point it at PostgreSQL, supply setup/reset SQL, and register one or more concurrent workers.
2. **Choose a testing mode:** Reuse the same scenario with `.explore()` (concurrency schedules and choices), `.sweep()` (single-fault matrix), `.fuzz()` (coverage-guided search), `.shrink(&trace)`, or `.replay(&trace)`.
3. **Assert an invariant:** Pass a `.check(|ctx| ...)` closure using helpers like `query_scalar` and `ensure_eq`.
4. **Keep the reproducer:** Chain `.auto_shrink()` and `.save_trace("failing.trace")` to save a minimal redacted reproducer, then call `outcome.assert_passed()`.

Optional features on `Scenario` and `Worker` let you bind pooled connections dynamically (`AttributionMode`), run under a virtual SQL clock (`ClockPolicy::Virtual`), enable upstream/client TLS (behind the `tls` feature), and model outbound side-effect calls (`worker.external_step(...)`).

> **Tip:** Give each concurrent actor its own `WorkerId` and keep pools at one connection per worker when possible so the scheduler can cleanly interleave them.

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

    let explored = scenario
        .explore()
        .max_dpor_runs(nz!(16))
        .auto_shrink()
        .save_trace("failing.trace")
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
        .limit(SweepLimit::uniform(nz!(8)))
        .check(|_ctx| async { Ok(()) })
        .await?;
    sweep.assert_passed();

    Ok(())
}
```

For lower-level runners and configuration types, see `pgsim::advanced` and the crate API docs on docs.rs. Runnable end-to-end examples live in [examples/README.md](../../examples/README.md).
