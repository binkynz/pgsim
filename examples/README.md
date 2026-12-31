# pgsim Examples

Real-world PostgreSQL concurrency, fault-recovery, choice-exploration, and fuzzing examples across Rust, Python, TypeScript, and Go.

## Rust Showcase Examples (`examples/rust/`)

Standalone Rust examples (`pgsim-examples`) run directly against an isolated ephemeral PostgreSQL managed by `pgsim-testdb` (no manual setup required):

| Example | Command | Demonstrates |
| --- | --- | --- |
| `lost_update` | `cargo run -p pgsim-examples --example lost_update` | `explore()` catching `READ COMMITTED` lost update & verifying `SELECT ... FOR UPDATE` fix |
| `pooled_http_race` | `cargo run -p pgsim-examples --example pooled_http_race` | `AttributionMode::DynamicSession` + `worker.bind_tx_sql()` catching lost update on a pooled connection & verifying `FOR UPDATE` fix |
| `write_skew` | `cargo run -p pgsim-examples --example write_skew` | `explore()` catching `REPEATABLE READ` write skew & verifying `SERIALIZABLE` + `40001` retry fix |
| `ambiguous_commit` | `cargo run -p pgsim-examples --example ambiguous_commit` | `sweep()` catching duplicate writes after `AmbiguousCommit` RST & verifying `ON CONFLICT DO NOTHING` fix |
| `catch_shrink_replay` | `cargo run -p pgsim-examples --example catch_shrink_replay` | Full 6-step loop: catch + auto-shrink (drops noise worker) + save -> inspect -> replay bug -> replay fix |
| `choice_and_fuzz` | `cargo run -p pgsim-examples --example choice_and_fuzz` | `worker.any_choice(...)` bounded exploration + `.fuzz()` with `FuzzFaults::up_to_per_run` |
| `deadlock_order` | `cargo run -p pgsim-examples --example deadlock_order` | `explore()` catching `A->B` vs `B->A` lock-ordering deadlock, auto-shrinking, printing Markdown summary, & re-verifying ordered-lock fix via `replay_dir()` |
| `lease_expiry` | `cargo run -p pgsim-examples --example lease_expiry` | `ClockPolicy::Virtual` + `worker.advance_clock(...)` catching a lease-expiry race with zero `sleep()` calls & verifying fencing-token fix via replay |
| `outbox_payment` | `cargo run -p pgsim-examples --example outbox_payment` | `worker.external_step(...)` + `ExternalFault::AmbiguousOutcome` catching a Stripe double-charge race & verifying transactional outbox + idempotency-key fix via replay |

## Polyglot Harness Scenarios (`examples/{python,typescript,go}/`)

Five canonical scenarios implemented in Python (`scenarios.py`), TypeScript (`scenarios.ts`), and Go (`cmd/harness`). Each provides `--mode buggy` (caught deterministically) and `--mode fixed` (passes):

| Scenario | Mode | Bug (`--mode buggy`) | Fix (`--mode fixed`) |
| --- | --- | --- | --- |
| `01-lost-update` | `explore` | Read-modify-write balance without row lock | `SELECT ... FOR UPDATE` |
| `02-write-skew` | `explore` | `REPEATABLE READ` on-call check without locking | `READ COMMITTED` + `ORDER BY doctor_id FOR UPDATE` |
| `03-ambiguous-commit` | `sweep` (`ambiguous_commit`) | Blind retry after post-`COMMIT` RST duplicates row | Idempotency key with `ON CONFLICT DO NOTHING` |
| `04-timeout-recovery` | `sweep` (`statement_timeout`) | Ignores `57014` on first write, causing `25P02` | `ROLLBACK` + bounded retry |
| `05-failover-readonly` | `sweep` (`read_only_transaction`) | Unhandled `25006` on stale replica connection | `ROLLBACK`, reconnect, + idempotent retry |

Both `SERIALIZABLE` with `40001` retry (Rust `write_skew`) and `READ COMMITTED` with `ORDER BY doctor_id FOR UPDATE` (polyglot `02-write-skew`) are valid fixes for write skew.

`pgsim explore` automatically synchronizes worker arrivals in `WaitAndRelationLocks` mode, so no out-of-band lock gate table is needed. `pgsim sweep` skips pure transaction-control statements (`BEGIN`/`COMMIT`/`ROLLBACK`) by default so injected faults hit real application queries (pass `--include-tx-control` to opt in).

## 4-Command CLI Walkthrough

All commands that accept `--upstream` fall back to `DATABASE_URL`:

```sh
export DATABASE_URL="postgres://postgres@127.0.0.1:5432/pgsim_test"
export SETUP_SQL="CREATE TABLE IF NOT EXISTS accounts (id INT PRIMARY KEY, balance INT NOT NULL);"
export RESET_SQL="TRUNCATE TABLE accounts; INSERT INTO accounts (id, balance) VALUES (1, 100);"

# 1. Explore and save the failing .trace v1 file
pgsim explore --setup-sql "$SETUP_SQL" --reset-sql "$RESET_SQL" --trace-out fail.trace -- \
  python3 examples/python/scenarios.py --scenario 01-lost-update --mode buggy

# 2. Validate and inspect the redacted trace (add --timeline for human-readable output)
pgsim inspect --timeline fail.trace

# 3. Shrink the failing trace via 4-stage ddmin
pgsim shrink fail.trace --setup-sql "$SETUP_SQL" --reset-sql "$RESET_SQL" --trace-out min.trace -- \
  python3 examples/python/scenarios.py --scenario 01-lost-update --mode buggy

# 4. Replay the minimized trace deterministically (run #1, no search)
pgsim replay min.trace --setup-sql "$SETUP_SQL" --reset-sql "$RESET_SQL" -- \
  python3 examples/python/scenarios.py --scenario 01-lost-update --mode buggy
```

## Polyglot Test Suites

Offline tests run without a database; live conformance tests enable automatically when `PGSIM_BIN`, `PGSIM_TEST_DATABASE_URL`, and the language driver (`psycopg` / `pg` / `pgx`) are available:

```sh
python3 -B -m unittest discover -s examples/python -v
node --experimental-strip-types --test examples/typescript/examples.test.ts
cd examples/go && go vet ./... && go test -race -v ./...
```
