# pgsim-cli

Standalone `pgsim` binary that lets any language harness (Rust, Python, TypeScript, Go, or shell) run deterministic simulation testing against real PostgreSQL.

## Subcommands

| Command | What it does |
| --- | --- |
| `doctor` | Check that PostgreSQL is reachable and configured for deterministic runs. |
| `explore` | Search concurrency schedules and `any()` choice branches for invariant failures. |
| `sweep` | Run a clean baseline, then inject each targeted fault one at a time. |
| `fuzz` | Run coverage-guided fuzzing across schedules, choices, and faults. |
| `shrink` | Minimize a failing `.trace` file by dropping unnecessary faults, switches, choices, and workers. |
| `replay` | Reproduce a saved `.trace` file deterministically (one-shot `-- <cmd>` or streaming sidecar). |
| `verify` | Replay every `.trace` file in a directory in sorted order (built for CI regression suites). |
| `inspect` | Validate and print a `.trace` file as JSON, `--timeline`, or `--markdown`. |
| `diff` | Compare two `.trace` files and show where they first diverge. |
| `proxy` | Run the simulation proxy and Control RPC server directly for custom SDK harnesses. |

## Quick Walkthrough

Commands accepting `--upstream` automatically fall back to `DATABASE_URL`.

```sh
export DATABASE_URL="postgres://postgres@127.0.0.1:5432/pgsim_test"

# 1. Confirm PostgreSQL is ready
pgsim doctor

# 2. Explore and save a failing trace (auto-shrinking if a bug is found)
pgsim explore --reset-sql "TRUNCATE items;" --auto-shrink --trace-out fail.trace -- python3 harness.py

# 3. Read a human-friendly timeline (or --markdown for PR/CI summaries)
pgsim inspect --timeline fail.trace

# 4. Minimize manually or replay deterministically
pgsim shrink fail.trace --reset-sql "TRUNCATE items;" --trace-out min.trace -- python3 harness.py
pgsim replay min.trace --reset-sql "TRUNCATE items;" -- python3 harness.py

# 5. Guard against regressions in CI
pgsim verify ./traces --reset-sql "TRUNCATE items;" -- python3 harness.py
```

Pass `--listen 127.0.0.1:0 --rpc-listen 127.0.0.1:0` when starting `proxy` or sidecar `replay` to avoid colliding with default ports (`6432`/`6433`).

## Common Options

- **Setup & reset SQL:** `--setup-sql` runs once before the command starts; `--reset-sql` runs before each iteration.
- **Connection pools:** `--attribution explicit|dynamic_session|auto_assign` controls how incoming connections map to logical workers.
- **Virtual SQL clock:** `--clock-initial-us` and `--clock-step-us` enable deterministic virtual time (inherited automatically on `replay`, `verify`, and `shrink`). Covers `NOW()` and `clock_timestamp()`; PostgreSQL's `CURRENT_TIMESTAMP` still uses wall clock.
- **TLS:** `--upstream-tls disabled|require|verify_ca|verify_full`, `--upstream-ca-cert`, `--client-tls-cert`, and `--client-tls-key` configure upstream and client TLS when built with the default `tls` feature.
- **External faults:** Repeatable `--external-fault <worker[:label]:occurrence:fault>` schedules `timeout`, `unavailable`, or `ambiguous_outcome` on outbound side-effect calls (inherited from the trace on `replay`, `verify`, and `shrink` when omitted).

## Output & Exit Codes

- Subcommands emit structured JSON (`schema_version: 1`, pretty on a TTY and compact when piped; override with `--pretty` or `--compact`).
- `inspect --timeline` and `inspect --markdown` emit plain text on success. Streaming `proxy` and sidecar `replay` (without `-- <cmd>`) emit NDJSON events.
- Exit codes: `0` success/healthy/identical, `1` domain failure (bug found or unhealthy), `2` usage or trace parse error, `3` runtime error or strict replay divergence, `130` `SIGINT`, `143` `SIGTERM`.

See [`spec/protocol.md`](../../spec/protocol.md) and [`spec/schemas/`](../../spec/schemas/) for the full wire and JSON schema contracts.
