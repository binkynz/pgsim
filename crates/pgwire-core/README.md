# pgwire-core

Sans-IO PostgreSQL v3.0/v3.2 wire-protocol envelope codec and typestate session tracker.

`pgsim` uses `pgwire-core` to detect query boundaries, mixed simple/extended pipelines, server-authoritative transaction states, and commit sites directly from wire traffic—without performing I/O or decoding application payloads.

## Guarantees & Boundaries

- `#![forbid(unsafe_code)]`, zero-copy borrowed views, and validated newtypes for lengths and protocol bounds.
- Zero async, network, wall-clock, or OS-RNG dependencies (enforced by `ci/dag.sh` and `clippy.toml`).
- Typestate session progression (`Handshake -> Authenticating -> Session`) supporting mixed simple and extended pipelining.
- Envelope framing and session metadata only: no full `DataRow` value decoding, and TLS or `SCRAM-SHA-256-PLUS` MITM is out of scope.

## Modules

`backend`, `cancel`, `command_tag`, `error`, `frame`, `frontend`, `handshake`, `limits`, `session`, `sqlstate`, `version`, and `wire`.
