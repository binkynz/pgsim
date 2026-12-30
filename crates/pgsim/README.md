# pgsim

Public Rust SDK for deterministic simulation testing and bounded model checking against **real PostgreSQL**.

Define a multi-worker PostgreSQL workload once with `Scenario`, then run targeted fault rules, exhaustive single-fault sweeps, lock-driven DPOR exploration, wire-coverage-guided fuzzing, automatic trace shrinking, and deterministic replay against a real server.

## API Overview

- **High-level `scenario::Scenario`:** Reuses one worker definition across `run()`, `run_with_rules()`, `sweep()` (with `.auto_shrink()` and `.save_trace()`), `explore()` (auto-enables `LockObservationMode::WaitAndRelationLocks`), `fuzz()`, `shrink()`, and `replay_file()`.
- **Low-level runners:** `sweep::SweepRunner` (`SweepFilter`, `SamplingStrategy`, `SqlFingerprint` targeting), `shrink::run`, `explore::BoundedExhaustiveRunner` (`DivergencePolicy`, `diverged_branches`), and `fuzz::CoverageGuidedRunner`.
- **Prelude & re-exports:** `pgsim::prelude::*` exports everyday types (`Scenario`, `CheckResult`, `SimError`, `ScenarioSweepOutcome`, `ScenarioExploreOutcome`, `ScenarioFuzzOutcome`, `ScenarioShrinkOutcome`, `FaultRule`, `RuleFaultInjector`, `SamplingStrategy`, `CheckpointLabel`, `SqlFingerprint`, `Trace`, `ShrinkReport`, `SimBuilder`, `WorkerHandle`, `InvariantStatus`). `pgwire-core` is re-exported as `pgsim::wire`, `pgsim-core` as `pgsim::core`, and curated `pgsim-proxy` config/report/outcome types are re-exported at the crate root.

## Driver & Pooling Notes

- Prefer `max_connections(1)` per logical `WorkerId` where feasible, because `SimBroker` serializes database steps per worker; put distinct concurrent actors on separate `WorkerId`s so DPOR and PCT can interleave them.
- Integration tests cover both `tokio-postgres` and `sqlx` (`0.8`). Note that downstream `sqlx 0.9.1` has an upstream bug with `statement_cache_capacity(0)` (`26000`) when parameter type patching runs after prepare.

## Example

```rust,no_run
use pgsim::prelude::*;

async fn demo(database_url: &str) -> BoxResult<()> {
    let scenario = Scenario::try_new(database_url)?
        .seed(Seed(42))
        .reset_sql("TRUNCATE accounts;")
        .workers(2, |worker| async move {
            let client = worker.connect().await?;
            worker.checkpoint("before_transfer").await?;
            client.simple_query("SELECT 1").await?;
            Ok::<(), pgsim::error::SimError>(())
        });

    let _outcome = scenario
        .run_with_rules(vec![
            FaultRule::new(FaultKind::DeadlockDetected).with_worker(WorkerId(1)),
        ])
        .await?;

    let _explored = scenario
        .explore()
        .max_runs(16)
        .check(|ctx| async move {
            let total: i64 = ctx
                .query_scalar("SELECT coalesce(sum(balance), 0)::bigint FROM accounts")
                .await?;
            if total == 0 {
                ctx.pass()
            } else {
                ctx.fail(format!("unexpected total balance: {total}"))
            }
        })
        .await?;

    let _sweep = scenario
        .sweep()
        .faults([FaultKind::AmbiguousCommit, FaultKind::DeadlockDetected])
        .auto_shrink()
        .save_trace("failing.trace")
        .check(|_ctx| async { InvariantStatus::ok() })
        .await?;
    Ok(())
}
```
