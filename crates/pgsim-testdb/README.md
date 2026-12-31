# pgsim-testdb

Zero-zombie ephemeral PostgreSQL fixture for Rust integration tests.

Each test gets its own isolated database without leaking background Postgres processes or orphaned databases, even when a test panics or exits abruptly.

## How It Works

- **Automatic discovery:** Checks `PGSIM_TEST_DATABASE_URL` / `DATABASE_URL`, then a local `pg-up` instance, then a temporary native `initdb` cluster, and finally Docker (behind the optional `testcontainers` feature). Set `PGSIM_TEST_BACKEND=local|native|docker` to pin one.
- **Isolation & cleanup:** Acquires advisory-lock leases per test database, reaps unowned leftovers on persistent servers, and drops each database with `WITH (FORCE)` on shutdown or drop.
- **Test helpers:** `TestProxy` and `TempTraceFile` clean up background proxy tasks and temporary trace files automatically when dropped.
