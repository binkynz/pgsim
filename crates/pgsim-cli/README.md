# pgsim-cli

Standalone `pgsim` CLI binary that lets any language harness (Rust, Python, TypeScript, Go, or shell) run deterministic simulation, fault sweeps, DPOR exploration, fuzzing, shrinking, replay, and trace analysis against real PostgreSQL.

## Subcommands

| Subcommand | Purpose |
| --- | --- |
| `doctor` | Verify PostgreSQL readiness and `pg_stat_activity` visibility. |
| `proxy` | Run the simulation proxy and NDJSON Control RPC server. |
| `replay` | Replay a saved `.trace` v1 file deterministically. |
| `inspect` | Validate and print a redacted `.trace` v1 file as JSON. |
| `diff` | Compare two `.trace` v1 files structurally and report the first divergence. |
| `sweep` | Run a clean baseline followed by single-fault sweeps against a harness. |
| `shrink` | Minimize a failing `.trace` v1 file via 4-stage `ddmin`. |
| `explore` | Explore bounded `any()` choice trees and lock-driven DPOR schedules. |
| `fuzz` | Run wire-coverage-guided evolutionary fuzzing against a harness. |

## Output Contract & Exit Codes

- Output is always structured JSON (`schema_version: 1`): pretty-printed on a TTY and compact when piped. Override with `--pretty` or `--compact` (`--json` is accepted for compatibility). `proxy` and `replay` stream NDJSON events.
- JSON enums use `snake_case` everywhere (matching CLI flags and `<worker:site:kind>` specs), and `sql_fingerprint` is serialized as a 16-character lowercase hex string.
- `proxy` / `replay` emit `observed_sites` (array of `FaultSite`); `sweep`, `explore`, and `fuzz` emit `observed_site_count` (integer).
- Exit codes: `0` success/identical/healthy, `1` domain failure (invariant violated, `diff` different, `doctor` unhealthy, `shrink` not reproduced), `2` usage/input/trace-parse error, `3` runtime/infrastructure error or strict replay divergence, `130` `SIGINT`, `143` `SIGTERM`.

## Usage

Check PostgreSQL readiness:

```sh
pgsim doctor --upstream postgres://postgres@127.0.0.1:5432/postgres
```

Run the proxy sidecar with ephemeral ports:

```sh
pgsim proxy \
  --listen 127.0.0.1:0 \
  --rpc-listen 127.0.0.1:0 \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --seed 42 \
  --max-preemptions 2 \
  --yield-budget 16 \
  --fault-policy strict \
  --fault 1:0:ambiguous_commit \
  --trace-out run.trace
```

Fault specs accept `<worker:site:kind>` (optional `w` prefix, e.g. `w1:0:ambiguous_commit`). Supported kinds: `ambiguous_commit`, `serialization_failure`, `deadlock_detected`, `lock_not_available`, `statement_timeout`, `read_only_transaction`, and `disconnect`. Use `--fault-policy permissive` to allow SQLSTATE `40001` under `READ COMMITTED`.

Replay a saved trace (`--divergence fallback` delegates mismatches and post-script steps to `Pct`):

```sh
pgsim replay run.trace \
  --listen 127.0.0.1:0 \
  --rpc-listen 127.0.0.1:0 \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --divergence strict \
  --fault-policy strict \
  --trace-out replay.trace
```

Inspect and diff redacted `.trace` v1 files:

```sh
pgsim inspect run.trace
pgsim diff left.trace right.trace
```

Run single-fault sweeps (`--fingerprint <hex>` targets redacted `SqlFingerprint` sites; `--sampling prefix|uniform` caps expanded faults; pure transaction-control executable queries are skipped unless `--include-tx-control` is passed):

```sh
pgsim sweep \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --seed 42 \
  --fault-kind ambiguous_commit \
  --fault-policy strict \
  --worker 1 \
  --site-kind commit_boundary \
  --max-faults 16 \
  --sampling uniform \
  --reset-sql "TRUNCATE items;" \
  --trace-out failing.trace \
  -- python3 harness.py
```

Minimize a failing trace (`faults -> preemptions -> choices -> workers`):

```sh
pgsim shrink failing.trace \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --yield-budget 16 \
  --fault-policy strict \
  --reset-sql "TRUNCATE items;" \
  --trace-out minimal.trace \
  -- python3 harness.py
```

Explore `any()` choices and lock-driven DPOR (uses `WaitAndRelationLocks`, no faults; `--max-choice-runs` and `--max-dpor-runs` must be `>= 1`; `--divergence <fail_fast|skip_and_continue>` defaults to `fail_fast`; `pruned_branches` and `diverged_branches` are integers on `all_passed` and omitted on `failure_found`):

```sh
pgsim explore \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --max-choice-depth 4 \
  --max-choice-runs 64 \
  --max-preemptions 2 \
  --max-dpor-runs 128 \
  --max-steps 256 \
  --divergence fail_fast \
  --reset-sql "TRUNCATE items;" \
  --trace-out failing.trace \
  -- python3 harness.py
```

Run wire-coverage-guided fuzzing (`--max-iterations` and `--yield-budget` must be `>= 1`; `runs_attempted` includes skipped `ChoiceDiverged` mutants while `runs_executed` counts completed iterations):

```sh
pgsim fuzz \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --seed 42 \
  --max-iterations 64 \
  --initial-seeds 4 \
  --max-faults 2 \
  --fault-kind ambiguous_commit \
  --fault-policy strict \
  --reset-sql "TRUNCATE items;" \
  --trace-out failing.trace \
  -- python3 harness.py
```
