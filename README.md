# pgsim

Deterministic simulation testing and bounded model checking for applications backed by **real PostgreSQL**—not a mock or in-memory substitute.

`pgsim` sits on the PostgreSQL wire protocol between your test workers and PostgreSQL. It controls the exact interleaving of concurrent queries, injects realistic database and network faults, shrinks failing executions to minimal reproducers, and replays failures deterministically from redacted trace files.

> **Status:** `0.1.0-dev` (pre-release development). APIs, CLI schemas, and `.trace` formats may change before `0.1.0`.

## What Bugs It Catches

- **Concurrency anomalies** — lost updates, write skew, and lock-ordering deadlocks via lock-driven dynamic partial-order reduction (DPOR) and bounded-preemption scheduling (PCT).
- **Ambiguous commits** — TCP `RST` delivered immediately after `COMMIT` succeeds on the server, catching non-idempotent retry bugs.
- **Database and failover faults** — serialization failures (`40001`), deadlocks (`40P01`), lock timeouts (`55P03`), statement timeouts (`57014`), read-only failover (`25006`), and abrupt disconnects.
- **Nondeterministic workload paths** — bounded `any()` choice trees and wire-coverage-guided evolutionary fuzzing.

## How It Works

```text
Workers (Rust / Python / TypeScript / Go drivers)
        │  standard PostgreSQL wire protocol (v3.0 / v3.2)
        ▼
  pgsim proxy ◄── NDJSON Control RPC (register, checkpoint, any, done)
        │  scheduled steps, fault injection, pg_blocking_pids / pg_locks
        ▼
  Real PostgreSQL (16–18)
```

1. **Connect normally:** Workers use their standard PostgreSQL driver (`tokio-postgres`, `sqlx`, `psycopg`, `pg`, `pgx`) pointed at `pgsim` and register over NDJSON Control RPC.
2. **Schedule & observe:** `pgsim` frames wire traffic into deterministic steps and queries `pg_blocking_pids()` / `pg_locks` so blocked transactions never stall the scheduler and lock footprints prune redundant interleavings.
3. **Record, shrink, replay:** On invariant failure, `pgsim` writes a redacted `.trace` v1 file (omitting raw SQL, auth payloads, and parameter values), minimizes it via 4-stage `ddmin` (`faults -> preemptions -> choices -> workers`), and replays it identically.
4. **Reset cleanly:** Between runs, `pgsim` runs `pg_terminate_backend` until `pg_stat_activity` clears, then executes optional `reset_sql`.

## CLI Subcommands

All subcommands emit structured JSON (`schema_version: 1`, pretty on TTY / compact when piped; `--pretty` and `--compact` override, and `--json` is accepted for compatibility). `proxy` and `replay` stream NDJSON events.

| Command | Purpose |
| --- | --- |
| `explore` | Explore bounded `any()` choice trees and lock-driven DPOR schedules (`--divergence fail_fast\|skip_and_continue`). |
| `sweep` | Run a clean baseline followed by single-fault sweeps against a harness. |
| `fuzz` | Run wire-coverage-guided evolutionary fuzzing over schedules, choices, and faults. |
| `shrink` | Minimize a failing `.trace` v1 file via 4-stage `ddmin`. |
| `replay` | Replay a saved `.trace` v1 file deterministically (including `any()` choice oracles under `--divergence strict\|fallback`). |
| `proxy` | Run the simulation proxy and Control RPC sidecar directly. |
| `inspect` | Validate and print a redacted `.trace` v1 file as JSON. |
| `diff` | Structurally compare two `.trace` v1 files and report the first divergence. |
| `doctor` | Check PostgreSQL settings and `pg_stat_activity` visibility. |

See [crates/pgsim-cli/README.md](crates/pgsim-cli/README.md) for flags, fault syntax, and exit codes.

## Quickstart

Run the full workspace test suite:

```sh
cargo test --workspace --all-features
```

`pgsim-testdb` automatically selects a PostgreSQL instance in order: `PGSIM_TEST_DATABASE_URL`/`DATABASE_URL` -> local `pg-up` -> native `initdb` -> Docker (with `--features testcontainers`).

Run a canonical concurrency bug and its fix against real PostgreSQL:

```sh
cargo run --manifest-path examples/rust/Cargo.toml -- --scenario 01-lost-update --mode buggy
cargo run --manifest-path examples/rust/Cargo.toml -- --scenario 01-lost-update --mode fixed
```

## SDKs & Examples

- **Rust:** [crates/pgsim/README.md](crates/pgsim/README.md) (`Scenario`, `FaultRule`, `CheckContext`, `ScenarioShrinkOutcome`, runners, and re-exports)
- **Python:** [sdks/python/README.md](sdks/python/README.md) (sync + `asyncio`, zero dependencies, `explore`/`sweep`/`fuzz`/`shrink` runners, optional `psycopg`)
- **TypeScript:** [sdks/typescript/README.md](sdks/typescript/README.md) (ESM + `.d.ts`, zero dependencies, `explore`/`sweep`/`fuzz`/`shrink` runners, optional `pg`)
- **Go:** [sdks/go/README.md](sdks/go/README.md) (Go 1.22+, zero dependencies, `Explore`/`Sweep`/`Fuzz`/`Shrink` runners, `pgx`-compatible)
- **Examples:** [examples/README.md](examples/README.md) (lost update, write skew, ambiguous commit, timeout recovery, read-only failover)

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
- Protocol schemas and conformance vectors live in `spec/` (JSON v1 uses `snake_case` enums and 16-char lowercase hex `sql_fingerprint` values).
- See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), [CHANGELOG.md](CHANGELOG.md), and [AGENTS.md](AGENTS.md).
