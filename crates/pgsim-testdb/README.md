# pgsim-testdb

Zero-zombie ephemeral PostgreSQL harness, `TestProxy`, and `TempTraceFile` for Rust integration tests.

Gives each test its own isolated database without leaking background PostgreSQL servers or orphaned databases when tests panic or crash.

- **4-tier discovery:** `PGSIM_TEST_DATABASE_URL` / `DATABASE_URL` -> local `pg-up` (`127.0.0.1:${PGSIM_PG_PORT:-54319}`) -> ephemeral native `initdb` -> Docker PG 18 (behind optional `testcontainers` feature; `PGSIM_TEST_REUSE_DOCKER=1|true` opts into reuse).
- **Backend filter:** Set `PGSIM_TEST_BACKEND=local|native|docker` to restrict backend selection.
- **Lease-based cleanup:** `TestPostgres::start` / `with_db` hold advisory-lock leases (`application_name=pgsim-test-lease`) on isolated databases and execute `DROP DATABASE IF EXISTS ... WITH (FORCE)` on shutdown or drop. Unowned `pgsim_test_*` databases are reaped on startup against persistent servers.
- **Fixture cleanup:** `TestProxy` and `TempTraceFile` terminate tasks and delete temporary `.trace` files on drop.
