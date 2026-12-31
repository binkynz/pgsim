# pgsim-proxy

Tokio proxy connecting standard PostgreSQL drivers to a real PostgreSQL server under `pgsim-core` control.

`pgsim-proxy` sits between your test workers and PostgreSQL, turning ordinary wire traffic into observable, schedulable simulation steps. No patched database or custom driver required.

## What It Does

- **Bridges real traffic:** Tracks simple and extended query pipelines, per-transaction isolation levels, savepoints, and redacted SQL fingerprints without altering application queries.
- **Injects real faults:** Sends server-side SQL errors on query boundaries and real TCP `RST` packets (including immediately after `COMMIT` succeeds) to expose retry and failover bugs.
- **Observes real locks:** Polls `pg_blocking_pids()` and `pg_locks` so DPOR can explore interleavings that actually contend on the same tables or advisory locks.
- **Supports modern setups:** Handles dynamic connection-pool attribution, virtual SQL clock routing, feature-gated upstream/client TLS (`tls` feature), and an NDJSON Control RPC server for polyglot SDKs.
- **Cleans up & protects secrets:** Terminates lingering backends on teardown and redacts passwords from debug output, errors, and logs (connection env vars keep credentials verbatim so drivers can connect).

> **Tip:** Prefer one connection per logical `WorkerId` where feasible, since the broker serializes database steps per worker.
