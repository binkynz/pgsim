# pgsim

Guide for contributors and coding agents working on `pgsim`.

## Build, Lint, Test

```sh
cargo +nightly fmt --all --check
bash ci/literals.sh
bash ci/dag.sh
bash ci/version-sync.sh
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo deny check
```

Inside `nix develop`, run `cargo fmt --all -- --check` (uses nightly `rustfmt` directly); under `rustup`, use `cargo +nightly fmt --all --check`.

## Imports

Import the module, not the leaf type, for workspace crates and internal modules. Types from `std` and third-party crates are imported directly. Separate groups with a blank line matching `group_imports = "StdExternalCrate"`:

1. `std`
2. external and workspace crates
3. `crate` / `super`

## Whitespace

Blank line between logical steps inside a function: after a guard clause, between 'get' and 'use', before a return block.

## Docs & Comments

- Every crate has `//!` docs and a `README.md` checked by `#[cfg(doctest)]`.
- Every public item has `///` docs (`missing_docs = "warn"`). State guarantees and failure modes, not implementation steps.
- Code docs state guarantees directly rather than citing internal design-doc numbers; cite external specs or papers where helpful.

## Modules

- Always use `{mod}.rs` + `{mod}/` instead of `mod.rs` (`clippy::mod_module_files = "deny"` plus a check in `ci/dag.sh` covering `crates/` and `verification/`).

## Constants

- Name every protocol limit, timeout, and SQLSTATE as a `const` with a `///` explaining its value.
- `ci/literals.sh` rejects bare `Duration::from_*` literals outside `const` items and `#[cfg(test)]`.

## Types & Errors

- No `unsafe` (`unsafe_code = "forbid"`).
- No `unwrap`, `expect`, or `panic!` outside tests (`clippy.toml` allows them in test modules). Compile-time `const`-context `panic!` inside proof-carrying constants (e.g., `FaultSet::ALL`) and `nz!` is permitted because it can never execute at runtime.
- No bare `bool` fields or parameters in public APIs; use two-variant enums.
- Wrap IDs, seeds, and indices in newtypes (`Seed`, `WorkerId`, `StepIndex`).
- Mark public enums and config structs `#[non_exhaustive]`.
- Use `thiserror` with one focused error enum per crate or operation.

## Determinism & DAG Guardrails

- `pgwire-core` and `pgsim-core` are strictly sans-IO and deterministic.
- Per-crate `clippy.toml` files ban `HashMap`, `HashSet`, `Instant`, `SystemTime`, and `std::thread::sleep` in `*_core`.
- `ci/dag.sh` enforces zero async/network/OS-RNG dependencies in `*_core` and a strict downward workspace DAG.

## Tests

- Clean up only processes and databases you started; never kill by pattern (`pkill -f`).
- Unit tests live in `#[cfg(test)] mod tests`. Integration tests under `tests/` begin with `#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]`.

## Architectural Invariants

- **Explicit harness contract:** Workers register via RPC, tag `application_name=pgsim:<id>`; servers disable autovacuum/parallelism, `deadlock_timeout=30ms`.
- **`pgwire-core` boundary:** Sans-IO v3.0/v3.2 codec (`bytes`, `thiserror`); supports `SslPolicy` negotiation without TLS crates, `DataRow` decode, or SCRAM-PLUS. TLS termination (`UpstreamTls` / `ClientTls`) stays feature-gated in `pgsim-proxy`.
- **Locks & teardown:** `pg_blocking_pids` + `pg_locks`; cascade-drain wakeups; `pg_terminate_backend` until `pg_stat_activity` clears.
- **Fault injection:** Tx state from `ReadyForQuery`; RST post-`CommandComplete`; SQLSTATE via `DO` on `Query`/`Execute`.
- **Exploration & redaction:** Sweep, DPOR, PCT/coverage, replay; 4-stage `ddmin`; redacted `.trace` v1; clocks unvirtualized.
- **Zero-zombie `pgsim-testdb`:** 4-tier discovery, `Weak<SharedServer>`, advisory-lock leases, `owner.lock` reaping, `DROP DATABASE ... WITH (FORCE)`.

## Repository Layout

```text
crates/
  pgwire-core/    sans-IO PG v3.0/v3.2 envelope codec and state types
  pgsim-core/     sans-IO scheduler, DPOR, faults, shrinker, trace codec
  pgsim-proxy/    Tokio proxy shell, SO_LINGER RST, pg_blocking_pids observer
  pgsim/          public Rust test SDK
  pgsim-cli/      CLI binary (`pgsim`)
  pgsim-testdb/   publishable zero-zombie ephemeral PostgreSQL harness
sdks/
  python/         zero-dep Python 3.10+ SDK (sync + asyncio)
  typescript/     zero-dep TypeScript ESM SDK
  go/             zero-dep Go 1.22+ SDK
spec/             JSON Schemas (schemars `schema` feature; `PGSIM_UPDATE_SCHEMAS=1`), constants, protocol.md, and vectors
examples/         standalone Rust showcase crate (rust/, `pgsim-examples`) and canonical polyglot scenarios (python/, typescript/, go/)
ci/               dag.sh, literals.sh, version-sync.sh
verification/
  kani/           Kani bounded model-checking harnesses (`pgsim-kani`)
  stateright/     Stateright exhaustive state-space checks (`pgsim-stateright`)
```
