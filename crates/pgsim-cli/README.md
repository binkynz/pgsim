# pgsim-cli

Standalone `pgsim` CLI binary that lets any language harness (Rust, Python, TypeScript, Go, or shell) run deterministic simulation, fault sweeps, DPOR exploration, fuzzing, shrinking, replay, and trace analysis against real PostgreSQL.

## Subcommands

| Subcommand | Purpose |
| --- | --- |
| `doctor` | Verify PostgreSQL readiness and `pg_stat_activity` visibility. |
| `proxy` | Run the simulation proxy and NDJSON Control RPC server. |
| `replay` | Replay a saved `.trace` v1 file deterministically. |
| `verify` | Replay every `.trace` v1 file in a directory in deterministic filename order. |
| `inspect` | Validate and print a redacted `.trace` v1 file under `data` (or `--timeline` / `--markdown` text). |
| `diff` | Compare two `.trace` v1 files structurally and report the first divergence. |
| `sweep` | Run a clean baseline followed by single-fault sweeps (`--max-faults 0` runs baseline only). |
| `shrink` | Minimize a failing `.trace` v1 file via 4-stage `ddmin`. |
| `explore` | Explore bounded `any()` choice trees and lock-driven DPOR schedules. |
| `fuzz` | Run wire-coverage-guided evolutionary fuzzing against a harness. |

## Output Contract & Exit Codes

- Output is structured JSON (`schema_version: 1`) — pretty-printed on a TTY and compact when piped; override with `--pretty` or `--compact` — except `inspect --timeline` and `inspect --markdown`, which emit plain text on success (and JSON envelopes on error; `--pretty`/`--compact` apply only to JSON output), and streaming `proxy` / sidecar `replay` (without `-- <cmd>`), which emit NDJSON events.
- Non-streaming commands nest subcommand payloads under `"data"` with `"outcome"` on the outer envelope as the single source of truth. `inspect` places the `.trace` v1 object directly under `"data"`.
- Errors emit `{"schema_version": 1, "command": "...", "outcome": "error", "error": {"code": "...", "message": "..."}}`.
- Wire enums use `snake_case`, trace events are tagged by `"type"`, command buckets by `"kind"`, diffs by `"status"`, event divergences by `"kind"`, choice domains by `"domain_len"`, fault site indices by `"site_index"`, and SQL fingerprints as 16-char lowercase hex.
- `--upstream` falls back to `DATABASE_URL` on all commands that accept it.
- `--attribution explicit|dynamic_session|auto_assign` (default `explicit`) selects how the proxy attributes connections to logical workers across `proxy`, `replay`, `verify`, `sweep`, `shrink`, `explore`, and `fuzz`. `pgsim-control` connections always pass through unmanaged.
- `--clock-initial-us <i64>` and `--clock-step-us <u64>` enable deterministic SQL time virtualization across `proxy`, `replay`, `verify`, `sweep`, `shrink`, `explore`, and `fuzz` (`replay`, `verify`, and `shrink` inherit the recorded trace's `clock` config when omitted). `NOW()` and `clock_timestamp()` virtualize via `search_path = pgsim_clock, "$user", public, pg_catalog;`; SQL-standard `CURRENT_TIMESTAMP` binds directly to `pg_catalog.now()` in PostgreSQL's grammar and is unaffected.
- `--external-fault <worker:occurrence:fault|worker:label:occurrence:fault>` (repeatable) schedules cross-service external side-effect faults (`timeout`, `unavailable`, `ambiguous_outcome`) across `proxy`, `replay`, `verify`, `sweep`, `shrink`, `explore`, and `fuzz`. On `replay`, `verify`, and `shrink`, omitting `--external-fault` inherits the recorded trace's external fault plan; passing flags overrides it.
- `--upstream-tls disabled|require|verify_ca|verify_full` (default `disabled`), `--upstream-ca-cert <PATH>`, `--client-tls-cert <PATH>`, and `--client-tls-key <PATH>` configure feature-gated TLS (`default = ["tls"]`) across `doctor`, `proxy`, `replay`, `verify`, `sweep`, `shrink`, `explore`, and `fuzz`. Invalid combinations, unreadable/invalid PEM files, Unix-socket upstream TLS, or non-disabled TLS flags when built without `tls` exit `2`. `CancelRequest` remains plaintext; post-upgrade repeated `SSLRequest` is declined; `SCRAM-SHA-256-PLUS` is rejected while `SCRAM-SHA-256` fallback succeeds.
- `--setup-sql` runs **once** on the control connection before `--reset-sql` and before listeners start; `--reset-sql` runs before every iteration (or before listeners start in sidecar mode).
- Exit codes: `0` success/identical/healthy, `1` domain failure, `2` usage/input/trace-parse error, `3` runtime/infrastructure error or strict replay divergence, `130` `SIGINT`, `143` `SIGTERM`.

See [`spec/protocol.md`](../../spec/protocol.md) and [`spec/schemas/`](../../spec/schemas/) for the authoritative v1 contracts.

## Usage

`proxy` and sidecar `replay` (without `-- <cmd>`) default to `127.0.0.1:6432` and `127.0.0.1:6433` (which can collide with PgBouncer); pass `:0` for ephemeral ports. One-shot `replay -- <cmd>` binds ephemeral localhost ports automatically (explicit `--listen` / `--rpc-listen` are rejected with exit `2`) and emits a single JSON envelope (`outcome: "passed"` exit `0`, `outcome: "failed"` exit `1`, divergence/error exit `3`). One-shot `replay -- <cmd>` writes `--trace-out` only when the replayed run fails (`outcome: "failed"`), skipping it on `passed` and strict divergence errors; sidecar `replay` writes `--trace-out` on completion.

```sh
pgsim doctor --upstream postgres://postgres@127.0.0.1:5432/postgres

pgsim proxy \
  --listen 127.0.0.1:0 \
  --rpc-listen 127.0.0.1:0 \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --seed 42 \
  --fault 1:0:ambiguous_commit \
  --trace-out run.trace

# One-shot replay against a harness command (binds ephemeral ports, PGSIM_PHASE=replay)
pgsim replay run.trace \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --divergence strict \
  --setup-sql "CREATE TABLE IF NOT EXISTS items (id int);" \
  --reset-sql "TRUNCATE items;" \
  --trace-out replay.trace \
  -- python3 harness.py

# Streaming sidecar replay (blocks until RPC shutdown or SIGINT/SIGTERM)
pgsim replay run.trace \
  --listen 127.0.0.1:0 \
  --rpc-listen 127.0.0.1:0 \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --divergence strict \
  --trace-out replay.trace

pgsim inspect run.trace
pgsim inspect --timeline run.trace
pgsim inspect --markdown run.trace
pgsim verify ./traces \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --divergence strict \
  --reset-sql "TRUNCATE items;" \
  -- python3 harness.py
pgsim diff left.trace right.trace

pgsim sweep \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --fault-kind ambiguous_commit \
  --auto-shrink \
  --reset-sql "TRUNCATE items;" \
  --trace-out failing.trace \
  -- python3 harness.py

pgsim shrink failing.trace \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --reset-sql "TRUNCATE items;" \
  --trace-out minimal.trace \
  -- python3 harness.py

pgsim explore \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --max-choice-depth 4 \
  --max-choice-runs 64 \
  --max-dpor-runs 128 \
  --divergence fail_fast \
  --auto-shrink \
  --reset-sql "TRUNCATE items;" \
  --trace-out failing.trace \
  -- python3 harness.py

pgsim fuzz \
  --upstream postgres://postgres@127.0.0.1:5432/postgres \
  --seed 42 \
  --max-iterations 64 \
  --fault-kind ambiguous_commit \
  --auto-shrink \
  --reset-sql "TRUNCATE items;" \
  --trace-out failing.trace \
  -- python3 harness.py
```

When `--auto-shrink` is passed to `sweep`, `explore`, or `fuzz`, a failing run attaches a `shrunk` summary under `data` and atomically overwrites `--trace-out` only when a strictly smaller reproducing trace is found (`final_size < initial_size`); otherwise the original failing trace is retained (including when `data.shrunk.outcome` is `"not_reproduced"`).

Shrinking a `bounded_exhaustive` (DPOR) trace uses `ShrinkScheduleMode::StickyFromFirstWorker` and writes `mode: "scripted"`, while other modes use `CoveragePct` and write `mode: "pct"`. Re-shrinking a previously shrunk trace therefore drops back from `WaitAndRelationLocks` to `WaitOnly` lock observation.
