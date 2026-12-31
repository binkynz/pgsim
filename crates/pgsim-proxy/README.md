# pgsim-proxy

Tokio I/O shell connecting worker database clients to a real PostgreSQL instance under `pgsim-core` control.

`pgsim-proxy` turns raw TCP connections from standard PostgreSQL drivers into deterministic, observable simulation steps without modifying the database server or client libraries.

## What It Provides

- **Wire framing & metadata:** Managed `ProxyRuntime` with FIFO unit tracking for mixed simple/extended pipelining, redacted `SqlFingerprint` caching, and dynamic per-transaction SQL isolation and savepoint tracking.
- **Fault execution:** `SO_LINGER(0)` TCP `RST` emission via `socket2` (including post-`CommandComplete` ambiguous commits) and SQLSTATE error injection on `Query`/`Execute` boundaries.
- **Real lock observation:** `pg_blocking_pids()` lock-wait polling and single-query `pg_locks` (`step_locks`) relation/advisory snapshots feeding DPOR.
- **Control & lifecycle:** NDJSON Control RPC v1 server/client (idle connections wait indefinitely for the first byte, then apply a 30s `DEFAULT_RPC_IO_TIMEOUT` line-completion deadline plus 30s write/client timeouts and 2-byte `\r\n` allowance), forced-prefix arrival grace timers (`prefix_arrival_timeout`), and synchronous `pg_terminate_backend` + `pg_stat_activity` teardown barriers.
- **Credential redaction:** `Debug`, error, and diagnostic URL formatting redacts `UserInfo` and `password`/`sslpassword` query parameters (including malformed URLs); harness env vars (`PGSIM_UPSTREAM_URL`, `PGSIM_PROXY_URL`) retain credentials verbatim so clients can connect to PostgreSQL.

Prefer `max_connections(1)` per logical `WorkerId` where feasible, since `SimBroker` serializes database steps per worker.

## Public Modules

`config`, `error`, `transport`, `pg_control`, `rpc`, `broker`, and `runtime` (connection driver and TCP listener are crate-internal).
