# Changelog

All notable changes to this project will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Sans-IO PostgreSQL v3.0/v3.2 wire-protocol envelope codec and typestate session tracker (`pgwire-core`) with zero-copy framing, mixed simple/extended pipelining support, and `DataRow`/TLS MITM boundaries.
- Sans-IO deterministic simulation engine (`pgsim-core`) with PCT scheduling, bounded `any()` choice trees, lock-driven DPOR (relation and advisory lock footprints), wire-coverage-guided evolutionary fuzzing, wait-for cycle detection, fault rules/plans (`AmbiguousCommit`, `40001`, `40P01`, `55P03`, `57014`, `25006`, `Disconnect`), redacted `.trace` v1 codec, structural `Trace::diff`, and 4-stage `ddmin` shrinking.
- Tokio wire-protocol proxy (`pgsim-proxy`) with FIFO pipelined unit tracking, redacted `SqlFingerprint` caching, dynamic per-transaction isolation and savepoint tracking, `SO_LINGER(0)` TCP `RST` injection, `pg_blocking_pids()` / `pg_locks` observation, forced-prefix arrival grace timers, NDJSON Control RPC v1 (`hello`, `register`, `checkpoint`, `parked`, `unparked`, `done`, `choose`, `status`, `shutdown`), and synchronous `pg_terminate_backend` teardown barriers.
- Public Rust SDK (`pgsim`) with `Scenario`, `FaultRule`, `RuleFaultInjector`, `SweepRunner`, `BoundedExhaustiveRunner`, `CoverageGuidedRunner`, shrink/replay helpers, `pgsim::prelude::*`, and `tokio-postgres` / `sqlx` test coverage.
- Standalone `pgsim` CLI (`pgsim-cli`) with structured JSON/NDJSON v1 output across `doctor`, `proxy`, `replay`, `inspect`, `diff`, `sweep`, `shrink`, `explore`, and `fuzz`.
- Zero-zombie ephemeral PostgreSQL test harness (`pgsim-testdb`) with 4-tier discovery, advisory-lock leases, startup reaping, `DROP DATABASE ... WITH (FORCE)`, and optional `testcontainers` support.
- Zero-dependency Python (sync + `asyncio`), TypeScript (ESM + `.d.ts`), and Go SDKs under `sdks/` backed by canonical JSON Schemas and conformance vectors under `spec/`.
- Five canonical concurrency and fault-recovery examples (`01-lost-update`, `02-write-skew`, `03-ambiguous-commit`, `04-timeout-recovery`, `05-failover-readonly`) across Rust, Python, TypeScript, and Go, organized as per-scenario modules with separate buggy and fixed implementations.
- Broker step-arrival quiescence (`ProxyConfig::step_arrival_timeout`, `DEFAULT_STEP_ARRIVAL_TIMEOUT`) for multi-worker DPOR exploration and same-worker reconnect support across disconnect/RST (`Coordinator::mark_teardown_parked`, transitioning `Terminating -> Parked`).
- Transaction-control query classification (`TxControlSite`, `TxControlFilter::Skip` default on `SweepFilter`, `FaultRule::on_sql`, `SweepFilter::{with_sql, with_sql_list, skip_tx_control, include_tx_control}`, and `pgsim sweep --include-tx-control` CLI opt-in).
- Ergonomic Rust SDK APIs: default-on `tokio-postgres` feature with `WorkerHandle::url()`/`connect()`, `CheckContext::{connect, query_one, query_scalar, query_scalar_with, ok, pass, fail, violated}`, `CheckResult`, `IntoInvariant`, `WorkerErrorHandling`, `SimError::InvalidConfig` (rejecting `0` in `max_*` setters), argument-free `Scenario::explore()`/`fuzz()` fluent builders with `auto_shrink()` parity (`ScenarioExploreOutcome`, `ScenarioFuzzOutcome`, `ScenarioShrinkOutcome`), `Scenario::{shrink_check, replay_trace_checked, replay_file_checked}`, and `Scenario::{add_worker, workers}`.
- `pgsim explore --divergence` (`fail_fast` / `skip_and_continue`) and `pgsim replay` choice oracle replay (`ScriptedChoices` for `--divergence strict`, `FallbackChoices` for `--divergence fallback`).
- Polyglot SDK ergonomics and parity across Python, TypeScript, and Go: pre-bound `worker.url` / `w.URL()`, sequential worker pre-registration in `run_workers`, auto-numbered `run(...)`, typed `explore`/`sweep`/`fuzz`/`shrink` CLI runners with strict `cli-output.v1.schema.json` validation, and direct `string` labels in Go `Checkpoint`.
- Polyglot SDK test toolchain (`python3` with `psycopg`, `nodejs_22`, and `go`) in the Nix `devShell`.
- Formal verification suites (`verification/kani`, `verification/stateright`), PostgreSQL 16–18 CI matrix, determinism/DAG/literal/version-sync guardrails (`ci/`), and Nix devShells.

### Changed

- Standardized CLI JSON and `.trace` v1 enums to `snake_case` across Rust DTOs, schemas (`spec/schemas/cli-output.v1.schema.json`, `spec/schemas/trace.v1.schema.json`), and polyglot SDKs, and serialized `SqlFingerprint` as a 16-character lowercase hex string (`^[0-9a-f]{16}$`).
- `CheckContext` query helpers (`query_one`, `query_scalar`, `query_scalar_with`) lazily cache and reuse a single direct `NoTls` upstream connection shared across clones (reconnecting if closed), while `CheckContext::connect` continues to open a fresh connection.
