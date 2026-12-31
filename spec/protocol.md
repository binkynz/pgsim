# pgsim Protocol Reference (v1)

This document summarizes the language-neutral contracts enforced across `pgsim`, `pgsim-proxy`, `pgsim-core`, and external SDKs. Authoritative schemas live in `spec/schemas/`, and machine-readable constants live in `spec/constants.json`.

## Environment Variables

- `DATABASE_URL` — fallback for `--upstream` on `doctor`, `proxy`, `replay`, `verify`, `sweep`, `shrink`, `explore`, and `fuzz`.
- `PGSIM_PROXY_ADDR` — bound TCP address (`host:port` or `[ipv6]:port`) of the PostgreSQL proxy listener.
- `PGSIM_PROXY_URL` — upstream URL rewritten to route through `PGSIM_PROXY_ADDR` (contains credentials verbatim for connecting to PostgreSQL).
- `PGSIM_RPC_ADDR` — bound TCP address of the NDJSON Control RPC listener.
- `PGSIM_UPSTREAM_URL` — original upstream PostgreSQL connection URL (contains credentials verbatim for connecting to PostgreSQL).
- `PGSIM_RUN_INDEX` — monotonic zero-based run index within the current CLI command.
- `PGSIM_PHASE` — one of `baseline`, `fault`, `shrink`, `explore`, `fuzz`, or `replay`.
- `PGSIM_WORKERS` — optional comma-separated `u32` worker IDs during `shrink` or one-shot `replay` (removed for non-subset runs).
- `PGSIM_BIN` — SDK override for the `pgsim` binary path.
- `PGSIM_TEST_DATABASE_URL` — enables live SDK integration tests.

In `Debug`, error, and diagnostic messages (and `--help` output via `hide_env_values = true`), URLs redact `UserInfo`, `password`/`sslpassword` query parameters, libpq key=value secrets, and malformed URLs.

## Exit Codes

| Code | Name | Meaning |
| --- | --- | --- |
| `0` | `success` | Completed without domain, usage, or runtime failure. |
| `1` | `domain_failure` | Invariant violation, `diff` different, `shrink` not reproduced, or `doctor` unhealthy. |
| `2` | `usage_or_input_error` | Invalid CLI flag, malformed fault/worker spec, or malformed `.trace` input. |
| `3` | `runtime_error` | PostgreSQL unreachable, proxy/RPC I/O failure, spawn failure, or strict replay divergence. |
| `130` | `sigint` | Terminated cleanly by `SIGINT`. |
| `143` | `sigterm` | Terminated cleanly by `SIGTERM`. |

## Control RPC (NDJSON, protocol v1)

Requests are single-line UTF-8 JSON objects tagged by `"op"` (max 64 KiB per request line plus 2-byte `\r\n` allowance); responses are tagged by `"status"`. Idle persistent connections wait indefinitely for the first byte, then enforce a 30s line-completion deadline (`DEFAULT_RPC_IO_TIMEOUT`), with matching 30s write and client timeouts.

- `hello` negotiates `protocol_version: 1` and returns capabilities (`checkpoint`, `reset_sql`, `replay`, `clock`, `external_effects`).
- `register`, `checkpoint`, `external_step` (`worker`, `label`), `parked`, `unparked`, `done`, `choose` (`domain_len >= 1`), `status`, `clock_now`, `advance_clock` (`delta_us`, optional `worker`), `shutdown`.
- `clock_now` and `advance_clock` return `{"status": "clock", "now_us": <i64>}` when virtual clock mode is enabled (or an error when running on wall-clock time or on overflow).
- `external_step` returns `{"status": "external_step"}` (proceed) or `{"status": "external_step", "fault": "timeout"|"unavailable"|"ambiguous_outcome"}` (inject fault). External steps participate in DPOR dependence tracking (matching `EffectLabel` values conflict; disjoint labels commute), virtual-clock advancement, and `.trace` v1 recording.

## `.trace` v1 Format

Redacted JSON with `format_version: 1`, `seed`, `mode`, `workers`, `faults`, `events`, and optional `clock` (`{ "initial": <i64>, "step_advance": <u64> }`).

- Events are internally tagged by `"type"`: `step`, `checkpoint`, `fault_injected`, `wakeup_observed`, `deadlock_observed`, `teardown_completed`, `choice_made`, `clock_advanced` (`delta_us`, `now_us`, optional `worker`).
- Command buckets inside `step.meta.commands` are internally tagged by `"kind"` (with `"rows": "zero"|"one"|"many"` on DML/`SELECT`/`COPY`).
- `step.meta` optionally includes `"external_effect"` (`EffectLabel`) and `"external_fault"` (`"timeout"|"unavailable"|"ambiguous_outcome"`). `Trace::to_external_fault_plan()` reconstructs exact per-worker occurrence schedules for deterministic replay.
- `choice_made` and `ChoiceDecision` always use `"domain_len"`.
- `FaultSite`, `ScheduledFault`, and `TriggeredFault` always use `"site_index"`.
- `TraceDiff` is internally tagged by `"status"` (`identical` | `different`); `EventDivergence` is internally tagged by `"kind"` (`modified` | `left_extra` | `right_extra`).
- `CheckpointLabel` validation enforces a 128 UTF-8 byte maximum in Rust; JSON Schema Draft 2020-12 `maxLength: 128` counts Unicode scalar values (code points), so 65–128-character multi-byte strings exceeding 128 UTF-8 bytes pass schema validation but fail deserialization.

## CLI Output Envelope (v1)

Non-streaming commands emit JSON only (pretty on TTY, compact when piped; override with `--pretty` or `--compact`):

```json
{
  "schema_version": 1,
  "command": "explore",
  "outcome": "failure_found",
  "duration_ms": 142,
  "data": {}
}
```

- `outcome` on the outer envelope is the single source of truth (no duplicate `status`, `reproduced`, or `healthy` fields inside `data`; `diff` intentionally embeds `TraceDiff`'s internal `"status"` tag under `data.diff`).
- `inspect` places the validated `.trace` v1 object directly under `data`.
- `fuzz` reports `coverage_features` (matching `proxy`, `replay`, `sweep`, and `explore`).
- When `--auto-shrink` runs on a failing `explore`, `sweep`, or `fuzz`, `data.shrunk` carries the minimized summary (`outcome: "reproduced"|"not_reproduced"`), and `--trace-out` is overwritten only when a strictly smaller reproducing trace is found.
- Errors emit `{ "schema_version": 1, "command": "...", "outcome": "error", "error": { "code": "...", "message": "..." } }`.
- Streaming commands (`proxy`, and `replay` without `-- <cmd>`) emit NDJSON lines with `schema_version: 1` and `"event": "ready"|"completed"|"error"`.
- One-shot `pgsim replay <trace> -- <cmd>` runs the harness once against an ephemeral proxy (`127.0.0.1:0`) with `PGSIM_PHASE=replay` and `PGSIM_WORKERS` set from the recorded trace (when non-empty), emitting a standard non-streaming JSON envelope (`outcome: "passed"` exit `0`, `outcome: "failed"` exit `1`, divergence/runtime error envelope exit `3`).
- `pgsim verify <trace_dir> -- <cmd>` loads and validates every regular `*.trace` file in deterministic filename order up front (exit `2` on missing/non-dir/empty dir or malformed `.trace` input), runs `--setup-sql` once before iterating traces and `--reset-sql` before each trace, and emits a standard non-streaming JSON envelope (`outcome: "passed"` exit `0`, invariant failure exit `1`, strict divergence or runtime error exit `3`).
- `pgsim inspect` supports `--timeline` (plain-text timeline) and `--markdown` (redacted Markdown summary table + fenced timeline preview), emitting plain text on success and JSON v1 error envelopes on error.
- `--setup-sql` executes once directly on the upstream control connection before `--reset-sql` and before listeners start (on `proxy`, sidecar/one-shot `replay`, `verify`, `sweep`, `shrink`, `explore`, and `fuzz`). `--reset-sql` runs before every iteration (or before listeners start in sidecar mode).
- `--attribution explicit|dynamic_session|auto_assign` (default `explicit`) controls connection-to-worker attribution on `proxy`, sidecar/one-shot `replay`, `verify`, `sweep`, `shrink`, `explore`, and `fuzz`. Connections with startup `application_name=pgsim-control` always pass through unmanaged in every mode.
  - `explicit`: only startup `application_name=pgsim:<id>` connections are managed.
  - `dynamic_session`: non-`pgsim:` connections attach unbound (bypassing scheduling, lock observation, and fault injection) and bind/unbind safely at idle unit boundaries whenever PostgreSQL sends `ParameterStatus("application_name", ...)`.
  - `auto_assign`: non-`pgsim:` connections deterministically receive a minted `WorkerId` on authentication and mark done on clean disconnect under `DisconnectPolicy::MarkDone`.
- `--clock-initial-us <i64>` and `--clock-step-us <u64>` enable deterministic SQL time virtualization on `proxy`, `replay`, `verify`, `sweep`, `shrink`, `explore`, and `fuzz` (omitting both leaves wall-clock time active, or inherits `trace.clock` on `replay`/`verify`/`shrink`). The proxy maintains `pgsim_clock.now()` (`STABLE`) and `pgsim_clock.clock_timestamp()` (`VOLATILE`), and sessions route to them via `SET search_path = pgsim_clock, "$user", public, pg_catalog;`. Note: SQL-standard `CURRENT_TIMESTAMP` binds directly to `pg_catalog.now()` inside PostgreSQL's grammar and is not virtualized by `search_path`. Also, PostgreSQL processes `CREATE OR REPLACE FUNCTION` catalog invalidations on transaction boundaries and uncached relation-lock acquisitions (never raising SSI false positives).
- `--external-fault <worker:occurrence:fault|worker:label:occurrence:fault>` (repeatable) schedules cross-service external side-effect faults (`timeout`, `unavailable`, `ambiguous_outcome`) on `proxy`, `replay`, `verify`, `sweep`, `shrink`, `explore`, and `fuzz`. On `replay`, `verify`, and `shrink`, omitting `--external-fault` inherits `trace.to_external_fault_plan()`; passing one or more flags overrides the inherited plan.
- `--upstream-tls disabled|require|verify_ca|verify_full` (default `disabled`), `--upstream-ca-cert <PATH>`, `--client-tls-cert <PATH>`, and `--client-tls-key <PATH>` configure feature-gated TLS on `doctor`, `proxy`, `replay`, `verify`, `sweep`, `shrink`, `explore`, and `fuzz`. Invalid flag combinations (e.g., `--upstream-ca-cert` with `disabled`/`require`, or only one of `--client-tls-cert`/`--client-tls-key`), missing/invalid PEM files, Unix-socket upstream TLS, or non-disabled TLS flags in a build without the `tls` feature exit `2` (`invalid_tls_config`). `CancelRequest` remains plaintext per PostgreSQL protocol. When client TLS termination is active, a post-upgrade second `SSLRequest` is declined (`b'N'`), and `SCRAM-SHA-256-PLUS` channel binding is rejected (`SCRAM-SHA-256` fallback succeeds).
