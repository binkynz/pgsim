# pgsim Examples

Runnable PostgreSQL concurrency, fault-recovery, virtual-clock, and external-effect examples across Rust, Python, TypeScript, and Go.

## Rust Examples (`examples/rust/`)

Each example starts its own isolated PostgreSQL instance via `pgsim-testdb`. No manual database setup required:

| Example | What it shows |
| --- | --- |
| `lost_update` | Catching a `READ COMMITTED` lost update and verifying the `FOR UPDATE` fix |
| `pooled_http_race` | Testing pooled connections with dynamic session attribution |
| `write_skew` | Catching `REPEATABLE READ` write skew and verifying `SERIALIZABLE` + retry |
| `ambiguous_commit` | Catching duplicate writes after a post-`COMMIT` reset and fixing with idempotency |
| `catch_shrink_replay` | The full loop: catch, shrink, save, inspect, replay bug, replay fix |
| `choice_and_fuzz` | Exploring `any()` choices and coverage-guided fuzzing with faults |
| `deadlock_order` | Catching a lock-ordering deadlock, rendering a Markdown summary, and verifying via `replay_dir()` |
| `lease_expiry` | Catching a lease-expiry race with the virtual SQL clock (no `sleep()`) |
| `outbox_payment` | Catching a Stripe double-charge with `external_step()` and verifying an outbox fix |

Run any example with:

```sh
cargo run -p pgsim-examples --example catch_shrink_replay
```

## Polyglot Scenarios (`examples/{python,typescript,go}/`)

Five shared scenarios implemented in Python, TypeScript, and Go, each offering `--mode buggy` (caught deterministically) and `--mode fixed` (passes):

| Scenario | Mode | What it tests |
| --- | --- | --- |
| `01-lost-update` | `explore` | Read-modify-write balance without vs. with row locking |
| `02-write-skew` | `explore` | On-call constraint check without locking vs. locked ordering |
| `03-ambiguous-commit` | `sweep` | Blind retry vs. idempotent `ON CONFLICT DO NOTHING` after commit reset |
| `04-timeout-recovery` | `sweep` | Ignoring `57014` vs. rollback and bounded retry |
| `05-failover-readonly` | `sweep` | Unhandled `25006` vs. rollback, reconnect, and retry |

## Try It From the CLI

```sh
export DATABASE_URL="postgres://postgres@127.0.0.1:5432/pgsim_test"
export SETUP_SQL="CREATE TABLE IF NOT EXISTS accounts (id INT PRIMARY KEY, balance INT NOT NULL);"
export RESET_SQL="TRUNCATE TABLE accounts; INSERT INTO accounts (id, balance) VALUES (1, 100);"

pgsim explore --setup-sql "$SETUP_SQL" --reset-sql "$RESET_SQL" --trace-out fail.trace -- \
  python3 examples/python/scenarios.py --scenario 01-lost-update --mode buggy
pgsim inspect --timeline fail.trace
pgsim shrink fail.trace --setup-sql "$SETUP_SQL" --reset-sql "$RESET_SQL" --trace-out min.trace -- \
  python3 examples/python/scenarios.py --scenario 01-lost-update --mode buggy
pgsim replay min.trace --setup-sql "$SETUP_SQL" --reset-sql "$RESET_SQL" -- \
  python3 examples/python/scenarios.py --scenario 01-lost-update --mode buggy
```

## Running the Polyglot Tests

Offline checks run without PostgreSQL; live tests turn on automatically when `PGSIM_BIN`, `PGSIM_TEST_DATABASE_URL`, and the language driver (`psycopg`, `pg`, or `pgx`) are present:

```sh
python3 -B -m unittest discover -s examples/python -v
node --experimental-strip-types --test examples/typescript/examples.test.ts
cd examples/go && go vet ./... && go test -race -v ./...
```
