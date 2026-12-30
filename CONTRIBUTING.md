# Contributing

`pgsim` enforces `#![forbid(unsafe_code)]`, strictly sans-IO deterministic core crates (`pgwire-core`, `pgsim-core`), a downward workspace dependency DAG, named timeout/limit constants, and lockstep versions across crates and SDKs.

## Before Opening a PR

```sh
cargo +nightly fmt --all --check
bash ci/literals.sh && bash ci/dag.sh && bash ci/version-sync.sh
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo deny check
```

Inside `nix develop`, use `cargo fmt --all -- --check`.

When modifying SDKs or protocol specs under `spec/`, also run the corresponding test suite in [sdks/python/README.md](sdks/python/README.md), [sdks/typescript/README.md](sdks/typescript/README.md), or [sdks/go/README.md](sdks/go/README.md). See [AGENTS.md](AGENTS.md) for coding conventions and architectural invariants.
