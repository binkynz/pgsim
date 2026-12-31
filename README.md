# pgsim

Deterministic simulation testing and bounded model checking for applications backed by **real PostgreSQL**—not a mock or in-memory substitute.

`pgsim` sits on the PostgreSQL wire protocol between your test workers and PostgreSQL. It controls the exact interleaving of concurrent queries, injects realistic database and network faults, shrinks failing executions to minimal reproducers, and replays failures deterministically from redacted trace files.

> **Status:** `0.1.0-dev` (pre-release development). APIs, CLI schemas, and `.trace` formats may change before `0.1.0`.

## What Bugs It Catches

- **Concurrency anomalies** — lost updates, write skew, and lock-ordering deadlocks via lock-driven dynamic partial-order reduction (DPOR) and bounded-preemption scheduling (PCT).
- **Ambiguous commits** — TCP `RST` delivered immediately after `COMMIT` succeeds on the server, catching non-idempotent retry bugs.
- **Database and failover faults** — serialization failures (`40001`), deadlocks (`40P01`), lock timeouts (`55P03`), statement timeouts (`57014`), read-only failover (`25006`), and abrupt disconnects.
- **Nondeterministic workload paths** — bounded `any()` choice trees and wire-coverage-guided evolutionary fuzzing.
- **Time-dependent bugs** — deterministic virtual SQL clock (`ClockPolicy::Virtual` / `--clock-initial-us` / `--clock-step-us`) catching lease-expiry and TTL races with zero `sleep()` calls. (`NOW()` and `clock_timestamp()` virtualize via `search_path`; SQL-standard `CURRENT_TIMESTAMP` binds directly to `pg_catalog.now()` in PostgreSQL's grammar.)
- **Cross-service side-effect bugs** — `worker.external_step(...)` and `ExternalFaultPlan` / `--external-fault` modeling external APIs (e.g., Stripe, webhooks) with DPOR effect dependence and `timeout`, `unavailable`, and `ambiguous_outcome` injection.

## The 6-Step Developer Loop

```text
Catch ──► Shrink ──► Save ──► Replay ──► Fix ──► Re-verify
```

1. **Catch:** Run `explore()`, `sweep()`, or `fuzz()` against real PostgreSQL with your standard driver (`tokio-postgres`, `sqlx`, `psycopg`, `pg`, `pgx`).
2. **Shrink:** Minimize the failing execution via 4-stage `ddmin` (`faults -> preemptions -> choices -> workers`) with `.auto_shrink()` / `--auto-shrink`.
3. **Save:** Write a redacted `.trace` v1 file (omitting raw SQL, auth payloads, and parameter values) with `.save_trace(path)` / `--trace-out`.
4. **Replay:** Reproduce the exact failure on run #1 without searching via `scenario.replay(&trace)` or `pgsim replay`.
5. **Fix:** Add row locking, `SERIALIZABLE` retry, idempotency keys, or error recovery in your application.
6. **Re-verify:** Replay the saved trace against the fixed code (`ReplayDivergence::Fallback` when query shapes change) to confirm the saved counterexample no longer reproduces (follow with `explore()`/`sweep()`/`fuzz()` to re-check other schedules).

Run the full loop live:

```sh
cargo run -p pgsim-examples --example catch_shrink_replay
```

## Quickstart (Rust)

```rust,no_run
use pgsim::prelude::*;

async fn check_transfers(database_url: &str) -> pgsim::BoxResult<()> {
    let scenario = Scenario::connect(database_url)?
        .seed(Seed(42))
        .setup_sql("CREATE TABLE IF NOT EXISTS accounts (id int PRIMARY KEY, balance int NOT NULL);")
        .reset_sql("TRUNCATE accounts; INSERT INTO accounts VALUES (1, 0);")
        .workers(nz!(2), |worker| async move {
            let client = worker.connect().await?;
            client.simple_query("BEGIN").await?;
            let bal: i32 = client
                .query_one("SELECT balance FROM accounts WHERE id = 1 FOR UPDATE", &[])
                .await?
                .get(0);
            client
                .execute("UPDATE accounts SET balance = $1 WHERE id = 1", &[&(bal + 10)])
                .await?;
            client.simple_query("COMMIT").await?;
            Ok(())
        });

    let outcome = scenario
        .explore()
        .max_dpor_runs(nz!(16))
        .auto_shrink()
        .save_trace("failing.trace")
        .check(|ctx| async move {
            let bal: i64 = ctx
                .query_scalar("SELECT balance::bigint FROM accounts WHERE id = 1")
                .await?;
            ctx.ensure_eq(bal, 20, "lost update")
        })
        .await?;

    outcome.assert_passed();
    Ok(())
}
```

Run the workspace tests (4-tier discovery: `PGSIM_TEST_DATABASE_URL` / `DATABASE_URL` -> local `pg-up` -> native `initdb` -> Docker with `--features testcontainers`):

```sh
cargo test --workspace --all-features
```

## CLI Subcommands

All subcommands emit structured JSON (`schema_version: 1`, pretty on TTY / compact when piped; override with `--pretty` or `--compact`), except `inspect --timeline` and `inspect --markdown`, which emit plain text on success (and JSON envelopes on error; `--pretty`/`--compact` apply only to JSON output), and streaming `proxy` / sidecar `replay` (without `-- <cmd>`), which emit NDJSON events. Commands that accept `--upstream` fall back to `DATABASE_URL`; `--setup-sql` runs once before `--reset-sql`; proxy-launching commands also accept `--attribution explicit|dynamic_session|auto_assign` and feature-gated TLS flags (`--upstream-tls`, `--upstream-ca-cert`, `--client-tls-cert`, `--client-tls-key`; `doctor` accepts upstream TLS flags).

| Command | Purpose |
| --- | --- |
| `explore` | Explore bounded `any()` choice trees and lock-driven DPOR schedules (`--auto-shrink`, `--divergence fail_fast\|skip_and_continue`). |
| `sweep` | Run a clean baseline followed by single-fault sweeps (`--auto-shrink`). |
| `fuzz` | Run wire-coverage-guided evolutionary fuzzing over schedules, choices, and faults (`--auto-shrink`). |
| `shrink` | Minimize a failing `.trace` v1 file via 4-stage `ddmin`. |
| `replay` | Replay a saved `.trace` v1 file deterministically (one-shot `-- <cmd>` or streaming sidecar; `--divergence strict\|fallback`). |
| `verify` | Replay every `.trace` v1 file in a directory in deterministic filename order (`--fail-fast`, `--divergence strict\|fallback`). |
| `proxy` | Run the simulation proxy and Control RPC sidecar directly. |
| `inspect` | Validate and print a redacted `.trace` v1 file under `data` (or `--timeline` / `--markdown` text). |
| `diff` | Structurally compare two `.trace` v1 files and report the first divergence. |
| `doctor` | Check PostgreSQL settings and `pg_stat_activity` visibility. |

See [crates/pgsim-cli/README.md](crates/pgsim-cli/README.md) for flags, fault syntax, and exit codes.

## SDKs & Examples

- **Rust:** [crates/pgsim/README.md](crates/pgsim/README.md) (`Scenario`, `FaultRule`, `CheckContext`, `ShrinkOutcome`, `prelude`)
- **Python:** [sdks/python/README.md](sdks/python/README.md) (sync + `asyncio`, zero dependencies, optional `psycopg`)
- **TypeScript:** [sdks/typescript/README.md](sdks/typescript/README.md) (ESM + `.d.ts`, zero dependencies, optional `pg`)
- **Go:** [sdks/go/README.md](sdks/go/README.md) (Go 1.22+, zero dependencies, `pgx`-compatible)
- **Examples:** [examples/README.md](examples/README.md) (Rust showcase examples in `examples/rust/` + polyglot suites in `examples/{python,typescript,go}/`)

## Workspace Crates

| Crate | Role |
| --- | --- |
| [`pgwire-core`](crates/pgwire-core/README.md) | Sans-IO PostgreSQL v3.0/v3.2 envelope codec and typestate session tracker. |
| [`pgsim-core`](crates/pgsim-core/README.md) | Sans-IO scheduler, `ChoiceTree`, DPOR, coverage, fault plans, `ddmin` shrinker, `.trace` v1 codec. |
| [`pgsim-proxy`](crates/pgsim-proxy/README.md) | Tokio wire proxy, `SO_LINGER` RST, lock-wait observer, Control RPC, teardown barrier. |
| [`pgsim`](crates/pgsim/README.md) | Public Rust SDK (`Scenario`, runners, `prelude`, re-exports). |
| [`pgsim-cli`](crates/pgsim-cli/README.md) | Standalone `pgsim` CLI binary for Rust and polyglot test suites. |
| [`pgsim-testdb`](crates/pgsim-testdb/README.md) | Zero-zombie ephemeral PostgreSQL harness (optional `testcontainers` feature). |

Dependency DAG: `pgwire-core -> pgsim-core -> pgsim-proxy -> pgsim -> pgsim-cli` (`pgsim-testdb` for tests).

## Verification & Project Docs

- Kani bounded proofs (`verification/kani`), Stateright state-space models (`verification/stateright`), and a PostgreSQL 16–18 CI matrix.
- Generated JSON Schemas and conformance vectors live in [spec/README.md](spec/README.md) ([spec/protocol.md](spec/protocol.md)).
- See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), [CHANGELOG.md](CHANGELOG.md), and [AGENTS.md](AGENTS.md).
