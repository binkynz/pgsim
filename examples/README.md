# pgsim Examples

Five real-world PostgreSQL concurrency and fault-recovery bugs, each implemented in Rust, Python, TypeScript, and Go. Every scenario provides a `--mode buggy` variant that `pgsim` catches deterministically and a `--mode fixed` variant that passes.

## Scenarios

| Scenario | Mode | Bug (`--mode buggy`) | Fix (`--mode fixed`) |
| --- | --- | --- | --- |
| `01-lost-update` | `explore` (Rust: gated `DporExplorer`) | Read-modify-write balance without row lock | `SELECT ... FOR UPDATE` |
| `02-write-skew` | `explore` (Rust: gated `DporExplorer`) | `REPEATABLE READ` on-call check without locking | Py/TS/Go: `READ COMMITTED` + `ORDER BY doctor_id FOR UPDATE`; Rust: `SERIALIZABLE` + `40001` retry |
| `03-ambiguous-commit` | `sweep` (`ambiguous_commit`) | Naive retry after post-`COMMIT` RST duplicates ledger row | Idempotency key with `ON CONFLICT DO NOTHING` (`payments` table in Py/TS/Go; `UNIQUE` on `ex_ac_ledger.idempotency_key` in Rust) |
| `04-timeout-recovery` | Py/TS/Go: `sweep` (`statement_timeout`); Rust: `run_with_rules_unchecked` | Ignores `57014` on first write, causing `25P02` (`in_failed_sql_transaction`) | `ROLLBACK` + bounded retry |
| `05-failover-readonly` | Py/TS/Go: `sweep` (`read_only_transaction`); Rust: `run_with_rules_unchecked` | Unhandled `25006` on stale replica connection | Py/TS/Go: `ROLLBACK`, reconnect, + idempotent retry; Rust: `ROLLBACK` + retry |

> **Note:** Python, TypeScript, and Go `explore` examples do not use an out-of-band lock gate, so `--mode fixed` may explore only 1 interleaving depending on arrival timing. Rust's `01-lost-update` and `02-write-skew` use a gate table to queue both workers at the broker before exploring alternate schedules. Un-targeted `sweep` on `04-timeout-recovery` hits `BEGIN` (`site_index: 0`) with `57014` first.

## Run Commands

Obtain `RESET_SQL` from each language's helper (`reset_sql_for_scenario` / `resetSqlForScenario` / `ResetSQLForScenario`), for example:

```sh
RESET_SQL="CREATE TABLE IF NOT EXISTS accounts (id INT PRIMARY KEY, balance INT NOT NULL); TRUNCATE TABLE accounts; INSERT INTO accounts (id, balance) VALUES (1, 100);"
```

- **Rust:** `cargo run --manifest-path examples/rust/Cargo.toml -- --scenario 01-lost-update --mode buggy`
- **Python (`explore`):** `pgsim explore --upstream "$DATABASE_URL" --reset-sql "$RESET_SQL" -- python3 examples/python/scenarios.py --scenario 01-lost-update --mode buggy`
- **TypeScript (`explore`):** `pgsim explore --upstream "$DATABASE_URL" --reset-sql "$RESET_SQL" -- node --experimental-strip-types examples/typescript/scenarios.ts --scenario 01-lost-update --mode buggy`
- **Go (`explore`):** `pgsim explore --upstream "$DATABASE_URL" --reset-sql "$RESET_SQL" -- go -C examples/go run ./cmd/harness -scenario 01-lost-update -mode buggy`
- **Fault sweep (`sweep`):** `pgsim sweep --upstream "$DATABASE_URL" --fault-kind statement_timeout --reset-sql "$TIMEOUT_RESET_SQL" -- python3 examples/python/scenarios.py --scenario 04-timeout-recovery --mode buggy`
- **Single-fault proxy (`proxy`):** `pgsim proxy --upstream "$DATABASE_URL" --fault 1:3:ambiguous_commit --reset-sql "$AC_RESET_SQL"`

## Test Suites

Offline tests run without a database. Live conformance tests enable automatically when `PGSIM_BIN`, `PGSIM_TEST_DATABASE_URL`, and the language driver (`psycopg` / `pg` / `pgx`) are available:

```sh
python3 -B -m unittest discover -s examples/python -v
node --experimental-strip-types --test examples/typescript/examples.test.ts
cd examples/go && go vet ./... && go test -race -v ./...
```
