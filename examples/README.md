# pgsim Examples

Five real-world PostgreSQL concurrency and fault-recovery bugs, each implemented in Rust, Python, TypeScript, and Go. Every scenario provides a `--mode buggy` variant that `pgsim` catches deterministically and a `--mode fixed` variant that passes.

## Scenarios

| Scenario | Mode | Bug (`--mode buggy`) | Fix (`--mode fixed`) |
| --- | --- | --- | --- |
| `01-lost-update` | `explore` | Read-modify-write balance without row lock | `SELECT ... FOR UPDATE` |
| `02-write-skew` | `explore` | `REPEATABLE READ` on-call check without locking | Py/TS/Go: `READ COMMITTED` + `ORDER BY doctor_id FOR UPDATE`; Rust: `SERIALIZABLE` + `40001` retry |
| `03-ambiguous-commit` | `sweep` (`ambiguous_commit`) | Naive retry after post-`COMMIT` RST duplicates ledger row | Idempotency key with `ON CONFLICT DO NOTHING` (`payments` table in Py/TS/Go; `UNIQUE` on `ex_ac_ledger.idempotency_key` in Rust) |
| `04-timeout-recovery` | `sweep` (`statement_timeout`) | Ignores `57014` on first write, causing `25P02` (`in_failed_sql_transaction`) | `ROLLBACK` + bounded retry |
| `05-failover-readonly` | `sweep` (`read_only_transaction`) | Unhandled `25006` on stale replica connection | Py/TS/Go: `ROLLBACK`, reconnect, + idempotent retry; Rust: `ROLLBACK` + retry |

`pgsim explore` automatically synchronizes worker arrivals before dispatching non-strict steps in `WaitAndRelationLocks` mode, so no out-of-band lock gate table is needed. `pgsim sweep` skips pure transaction-control statements (`BEGIN`/`COMMIT`/`ROLLBACK`) by default so faults such as `statement_timeout` and `read_only_transaction` hit real application queries (pass `--include-tx-control` to opt in).

## Layout

Each language organizes the five scenarios into per-scenario modules behind a single CLI runner:

- **Rust:** `examples/rust/src/scenarios/{lost_update,write_skew,ambiguous_commit,timeout_recovery,failover_readonly}.rs` (CLI `examples/rust`)
- **Python:** `s01_lost_update.py`..`s05_failover_readonly.py` (CLI `examples/python/scenarios.py`)
- **TypeScript:** `01_lost_update.ts`..`05_failover_readonly.ts` (CLI `examples/typescript/scenarios.ts`)
- **Go:** `lost_update.go`..`failover_readonly.go` (CLI `examples/go/cmd/harness`)

Minimal standalone Rust SDK examples also live under `crates/pgsim/examples/` (`lost_update.rs`, `write_skew.rs`, `ambiguous_commit.rs`).

## Run Commands

Obtain `RESET_SQL` from each language's helper (`reset_sql_for_scenario` / `resetSqlForScenario` / `ResetSQLForScenario`), for example:

```sh
RESET_SQL="CREATE TABLE IF NOT EXISTS accounts (id INT PRIMARY KEY, balance INT NOT NULL); TRUNCATE TABLE accounts; INSERT INTO accounts (id, balance) VALUES (1, 100);"
```

- **Rust SDK examples:** `cargo run -p pgsim --example lost_update` (also `write_skew`, `ambiguous_commit`)
- **Rust harness:** `cargo run --manifest-path examples/rust/Cargo.toml -- --scenario 01-lost-update --mode buggy`
- **Python (`explore`):** `pgsim explore --upstream "$DATABASE_URL" --reset-sql "$RESET_SQL" -- python3 examples/python/scenarios.py --scenario 01-lost-update --mode buggy`
- **TypeScript (`explore`):** `pgsim explore --upstream "$DATABASE_URL" --reset-sql "$RESET_SQL" -- node --experimental-strip-types examples/typescript/scenarios.ts --scenario 01-lost-update --mode buggy`
- **Go (`explore`):** `pgsim explore --upstream "$DATABASE_URL" --reset-sql "$RESET_SQL" -- go -C examples/go run ./cmd/harness -scenario 01-lost-update -mode buggy`
- **Fault sweep (`sweep`):** `pgsim sweep --upstream "$DATABASE_URL" --fault-kind statement_timeout --reset-sql "$TIMEOUT_RESET_SQL" -- python3 examples/python/scenarios.py --scenario 04-timeout-recovery --mode buggy`
- **Fault sweep including tx control:** `pgsim sweep --include-tx-control --upstream "$DATABASE_URL" --fault-kind statement_timeout --reset-sql "$TIMEOUT_RESET_SQL" -- python3 examples/python/scenarios.py --scenario 04-timeout-recovery --mode buggy`
- **Single-fault proxy (`proxy`):** `pgsim proxy --upstream "$DATABASE_URL" --fault 1:3:ambiguous_commit --reset-sql "$AC_RESET_SQL"`

## Test Suites

Rust conformance tests run directly against an ephemeral PostgreSQL managed by `pgsim-testdb`. Python, TypeScript, and Go offline tests run without a database, and their live conformance tests enable automatically when `PGSIM_BIN`, `PGSIM_TEST_DATABASE_URL`, and the language driver (`psycopg` / `pg` / `pgx`) are available:

```sh
cargo test --manifest-path examples/rust/Cargo.toml
python3 -B -m unittest discover -s examples/python -v
node --experimental-strip-types --test examples/typescript/examples.test.ts
cd examples/go && go vet ./... && go test -race -v ./...
```
