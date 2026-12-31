# Changelog

All notable changes to this project will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-31

Initial public release of `pgsim` — deterministic simulation testing for applications backed by real PostgreSQL.

### Added

- **Wire & core engine (`pgwire-core`, `pgsim-core`):** Sans-IO, zero-`unsafe` PostgreSQL v3.0/v3.2 envelope codec and typestate session tracker (mixed simple/extended pipelining, `SslPolicy` negotiation, `SCRAM-SHA-256-PLUS` detection); deterministic simulation scheduler with PCT, lock-driven DPOR (relation, advisory, and external-effect footprints), bounded `any()` choice trees, coverage-guided evolutionary fuzzing, fault rules/plans (`AmbiguousCommit`, `40001`, `40P01`, `55P03`, `57014`, `25006`, `Disconnect`), redacted `.trace` v1 codec, structural `Trace::diff`, text and Markdown timeline rendering, and 4-stage `ddmin` shrinking.
- **Simulation proxy (`pgsim-proxy`):** Tokio proxy with FIFO pipelined unit tracking, redacted `SqlFingerprint` caching, dynamic isolation/savepoint tracking, `SO_LINGER(0)` TCP `RST` injection, `pg_blocking_pids()` / `pg_locks` observation, arrival grace timers, NDJSON Control RPC v1, and synchronous `pg_terminate_backend` teardown barriers.
- **CI trace regression suites:** Proof-carrying `TraceSuite` / `NonEmpty<T>`, `Scenario::{replay_suite, replay_dir}`, `pgsim verify`, `pgsim inspect --markdown`, `.github/actions/verify-traces`, `@pgsim/sdk/test`, `pgsim.pytest_helpers`, `pgsim.ReplayDir`, and the `deadlock_order` example.
- **Connection-pool attribution:** `AttributionMode::{Explicit, DynamicSession, AutoAssign}`, `DisconnectPolicy`, `ProxyTimings`, safe post-unit `application_name` rebinding, `--attribution`, `bind_tx_sql` / `bind_session_sql` across all SDKs, and the `pooled_http_race` example.
- **Deterministic virtual SQL clock:** Sans-IO `SimTimestamp`, `ClockDelta`, `VirtualClockConfig`, `ClockPolicy::Virtual`, `SimClock`, `pgsim_clock.{now, clock_timestamp}` (note: SQL-standard `CURRENT_TIMESTAMP` bypasses `search_path`), RPC `clock_now` / `advance_clock`, `--clock-initial-us` / `--clock-step-us`, Kani proof coverage, and the `lease_expiry` example.
- **Feature-gated TLS:** Optional `tls` feature in `pgsim-proxy` and `pgsim` (default on `pgsim-cli`) providing `UpstreamTls`, `ClientTls`, `TlsPolicy`, zero-`unsafe` `SO_LINGER(0)` RST over TLS, upstream control-plane TLS, and CLI `--upstream-tls` / `--upstream-ca-cert` / `--client-tls-cert` / `--client-tls-key`.
- **Cross-service external effect boundaries:** `ExternalStep`, `ExternalFault` (`timeout`, `unavailable`, `ambiguous_outcome`), `ScheduledExternalFault`, `ExternalFaultPlan`, DPOR `external_effects` dependence, RPC `external_step`, `--external-fault`, and the `outbox_payment` example.
- **Public Rust SDK & CLI (`pgsim`, `pgsim-cli`, `pgsim-testdb`):** Typestate `Scenario`, `CheckContext` helpers, `FaultSet` / `SweepLimit` / `FuzzFaults` / `nz!`, unified outcome types, `pgsim::prelude::*` and `pgsim::advanced`, zero-zombie 4-tier ephemeral PostgreSQL fixture (`pgsim-testdb`, optional `testcontainers`), and standalone `pgsim` CLI (`doctor`, `proxy`, `replay`, `verify`, `inspect`, `diff`, `sweep`, `shrink`, `explore`, `fuzz`) with structured JSON/NDJSON v1 output.
- **Polyglot SDKs & specs (`sdks/`, `spec/`):** Zero-dependency Python (sync + `asyncio`), TypeScript (ESM + `.d.ts`), and Go 1.22+ SDKs with full `--external-fault`, TLS, virtual-clock, and attribution parsing parity; generated JSON Schemas (`schemars`), `spec/constants.json`, `spec/protocol.md`, and golden conformance vectors.
- **Examples & verification (`examples/`, `verification/`):** Nine Rust showcase examples (`pgsim-examples`) and five canonical polyglot scenarios across Python, TypeScript, and Go; Kani bounded proofs, Stateright state-space checks, PostgreSQL 16–18 CI matrix, determinism/DAG/literal/version-sync guardrails, and Nix devShells.

### Changed

- Hardened crate and SDK boundaries with parse-don't-validate invariants: moved proxy-specific handshake errors out of `pgwire-core::error::ProtocolEvent` into `pgsim-proxy::error::HandshakeViolation`, consolidated `Session`'s `ActiveExchange` state machine (checking state before pipeline depth on extended messages), wired typed `CoreError::{EmptyAdvisoryLockModes, DuplicateAdvisoryLockKey}`, split `pgsim-cli` output modules and extracted `HarnessBaseArgs` / `ResolvedProxyBase`, added proof-carrying `ValidatedWorkers` / `SelectedReplayWorkers`, encapsulated Go `ExternalFaultSpec` fields, and parsed full `--external-fault` specs across Python, TypeScript, and Go.
- Rewrote all root, crate, SDK, example, and spec READMEs to be concise and explanatory.
- Kept `default = ["tls"]` on `pgsim-cli` and updated CI duplicate-dependency checks to enforce zero duplicates without default features and allow only upstream `getrandom` (`ring 0.17` vs `rand 0.10`) under default features.
