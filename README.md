# pgsim

[![CI](https://github.com/binkynz/pgsim/actions/workflows/ci.yml/badge.svg)](https://github.com/binkynz/pgsim/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/pgsim.svg)](https://crates.io/crates/pgsim)
[![docs.rs](https://docs.rs/pgsim/badge.svg)](https://docs.rs/pgsim)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-MIT)

Deterministic simulation testing for applications backed by **real PostgreSQL**, not a mock or in-memory substitute.

```text
Your App / Tests  <──>  pgsim Proxy  <──>  Real PostgreSQL
                        (schedule,
                         faults,
                         trace)
```

`pgsim` sits on the PostgreSQL wire protocol between your concurrent workers and a real database server. Because it sees every query boundary and lock wait as it happens, it can pause workers to force rare interleavings, inject realistic database and network failures, shrink a failing run to a tiny reproducer, and replay that exact bug from a redacted trace file.

> **Status:** `0.1.0` (initial release). Public APIs, CLI output schemas, and trace formats may still evolve before `1.0`.

## What Bugs It Catches

- **Concurrency races:** Lost updates, write skew, and lock-ordering deadlocks discovered by systematically exploring lock-dependent schedules.
- **Ambiguous commits:** Connection resets delivered right after `COMMIT` succeeds on the server, exposing duplicate writes on retry.
- **Database and failover errors:** Serialization failures (`40001`), deadlocks (`40P01`), lock/statement timeouts (`55P03`, `57014`), read-only failovers (`25006`), and abrupt disconnects.
- **Branching workload inputs:** Bounded choice trees and coverage-guided fuzzing over schedules, inputs, and faults.
- **Time and TTL bugs:** A deterministic virtual SQL clock lets you test lease expiries and timeouts with zero `sleep()` calls. (Covers `NOW()` and `clock_timestamp()`; PostgreSQL's `CURRENT_TIMESTAMP` still reads wall clock.)
- **External side-effect failures:** Model outbound calls (payments, webhooks, queues) alongside SQL steps to inject timeouts, outages, and ambiguous outcomes.

## How the Workflow Fits Together

1. **Catch:** Run `explore`, `sweep`, or `fuzz` against real PostgreSQL using your normal driver (`tokio-postgres`, `sqlx`, `psycopg`, `pg`, or `pgx`).
2. **Shrink:** Automatically drop unnecessary faults, preemptions, choices, and workers until you have the smallest failing case.
3. **Save & Replay:** Save a redacted `.trace` file (no passwords, auth payloads, or raw query parameters) and replay the exact failure on run #1 without re-searching.
4. **Fix & Verify:** Fix your application, then replay the trace (and keep it in CI with `pgsim verify`) to make sure the bug stays gone.

Run the whole loop live:

```sh
cargo run -p pgsim-examples --example catch_shrink_replay
```

## Quickstart (Rust)

```sh
cargo add --dev pgsim
# Standalone CLI (for Python, TypeScript, Go, or CI):
cargo install pgsim-cli
```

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

Run the workspace test suite (automatically finds `DATABASE_URL`, a local `pg-up` server, native `initdb`, or Docker with `--features testcontainers`):

```sh
cargo test --workspace --all-features
```

## CLI & Language SDKs

| Interface | Guide | Notes |
| --- | --- | --- |
| CLI | [crates/pgsim-cli/README.md](crates/pgsim-cli/README.md) | Standalone binary for any language or CI pipeline |
| Rust | [crates/pgsim/README.md](crates/pgsim/README.md) | Define a `Scenario` once, run every testing mode |
| Python | [sdks/python/README.md](sdks/python/README.md) | Zero-dep sync + `asyncio`, optional `psycopg` |
| TypeScript | [sdks/typescript/README.md](sdks/typescript/README.md) | Zero-dep ESM + `.d.ts`, optional `pg` |
| Go | [sdks/go/README.md](sdks/go/README.md) | Zero-dep Go 1.22+, `pgx`-compatible |
| Examples | [examples/README.md](examples/README.md) | 9 Rust showcase examples and 5 polyglot scenarios |

## Workspace Crates

| Crate | Purpose |
| --- | --- |
| [`pgwire-core`](crates/pgwire-core/README.md) | Sans-IO PostgreSQL wire-protocol framing and session state tracking. |
| [`pgsim-core`](crates/pgsim-core/README.md) | Sans-IO simulation engine: scheduling, faults, virtual clock, tracing, and shrinking. |
| [`pgsim-proxy`](crates/pgsim-proxy/README.md) | Tokio proxy bridging real drivers and real PostgreSQL with lock observation and teardown. |
| [`pgsim`](crates/pgsim/README.md) | Public Rust SDK wrapping the proxy and simulation engine. |
| [`pgsim-cli`](crates/pgsim-cli/README.md) | Standalone `pgsim` binary with structured JSON/NDJSON output. |
| [`pgsim-testdb`](crates/pgsim-testdb/README.md) | Zero-zombie ephemeral PostgreSQL fixture for integration tests. |

## Verification & Specs

- Core protocol and scheduler invariants are checked with Kani (`verification/kani`), Stateright (`verification/stateright`), and a PostgreSQL 16–18 CI matrix.
- Wire contracts, JSON Schemas, and golden test vectors live in [spec/README.md](spec/README.md) ([spec/protocol.md](spec/protocol.md)).
- See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), [CHANGELOG.md](CHANGELOG.md), and [AGENTS.md](AGENTS.md).

## License

Dual-licensed under [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option.
