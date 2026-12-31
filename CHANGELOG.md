# Changelog

All notable changes to this project will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Sans-IO PostgreSQL v3.0/v3.2 wire-protocol envelope codec and typestate session tracker (`pgwire-core`) with zero-copy framing, mixed simple/extended pipelining support, and `DataRow`/TLS MITM boundaries.
- Sans-IO deterministic simulation engine (`pgsim-core`) with PCT scheduling, bounded `any()` choice trees, lock-driven DPOR (relation and advisory lock footprints), wire-coverage-guided evolutionary fuzzing, wait-for cycle detection, fault rules/plans (`AmbiguousCommit`, `40001`, `40P01`, `55P03`, `57014`, `25006`, `Disconnect`), redacted `.trace` v1 codec, structural `Trace::diff`, and 4-stage `ddmin` shrinking.
- Tokio wire-protocol proxy (`pgsim-proxy`) with FIFO pipelined unit tracking, redacted `SqlFingerprint` caching, dynamic per-transaction isolation and savepoint tracking, `SO_LINGER(0)` TCP `RST` injection, `pg_blocking_pids()` / `pg_locks` observation, arrival grace timers, NDJSON Control RPC v1 (`hello`, `register`, `checkpoint`, `parked`, `unparked`, `done`, `choose`, `status`, `shutdown`), and synchronous `pg_terminate_backend` teardown barriers.
- Public Rust SDK (`pgsim`) with typestate `Scenario`, `FaultRule`, `CheckContext` helpers (`ensure_eq`, `ensure_ne`, `ensure_at_least`, `fail`), `FaultSet` bitset, `FuzzFaults`, `nz!`, fluent `run`/`explore`/`sweep`/`fuzz`/`shrink`/`replay` builders with `auto_shrink()` and `save_trace()`, `pgsim::trace_io`, `pgsim::prelude::*`, `pgsim::advanced`, and `tokio-postgres` / `sqlx` test coverage.
- Standalone `pgsim` CLI (`pgsim-cli`) emitting structured JSON/NDJSON v1 output across `doctor`, `proxy`, `replay`, `inspect`, `diff`, `sweep`, `shrink`, `explore`, and `fuzz`, with `DATABASE_URL` fallback for `--upstream` and `--auto-shrink` support.
- Zero-zombie ephemeral PostgreSQL test harness (`pgsim-testdb`) with 4-tier discovery, advisory-lock leases, startup reaping, `DROP DATABASE ... WITH (FORCE)`, and optional `testcontainers` support.
- Zero-dependency Python (sync + `asyncio`), TypeScript (ESM + `.d.ts`), and Go SDKs under `sdks/`.
- Generated JSON Schemas (`schemars`, regenerated via `PGSIM_UPDATE_SCHEMAS=1`), `spec/constants.json`, `spec/protocol.md`, and golden conformance vectors under `spec/vectors/`.
- Five standalone Rust showcase examples under `examples/rust/` (`pgsim-examples`: `lost_update`, `write_skew`, `ambiguous_commit`, `catch_shrink_replay`, `choice_and_fuzz`) plus five canonical polyglot scenarios under `examples/{python,typescript,go}/`.
- Formal verification suites (`verification/kani`, `verification/stateright`), PostgreSQL 16–18 CI matrix, determinism/DAG/literal/version-sync guardrails (`ci/`), and Nix devShells.

### Changed

- **0.1.0-dev API, wire, spec & example consolidation:**
  - Standardized CLI JSON and `.trace` v1 enums to `snake_case`, replaced `env.v1.json` with `spec/constants.json`, removed `--json` (output is always structured JSON, pretty on TTY / compact when piped), renamed `coverage_features` consistently across commands, nested non-streaming payloads under `data` with `outcome` on the outer envelope, and serialized `SqlFingerprint` as 16-character lowercase hex.
  - Simplified `pgsim` public API with typestate `Scenario<Empty>`/`Scenario<Ready>`, `CheckResult`, `WorkerErrors`, unified outcome types (`ExploreOutcome`, `SweepOutcome`, `FuzzOutcome`, `ShrinkOutcome`), `ReplayDivergence`, `FaultSet` / `SweepLimit` / `FuzzFaults` proof-carrying types, and `pgsim::advanced` for low-level runners.
  - Consolidated the Rust showcase examples into the root `examples/rust/` workspace crate (`pgsim-examples`) alongside `examples/{python,typescript,go}/` and removed `crates/pgsim/examples/`.
  - `CheckContext` query helpers (`query_one`, `query_scalar`, `query_scalar_with`) lazily cache and reuse a single direct `NoTls` upstream connection shared across clones (reconnecting if closed), while `CheckContext::connect` opens a fresh connection.
