# pgsim Python SDK

Zero-dependency Python 3.10+ SDK (sync + `asyncio`) for deterministic simulation testing against real PostgreSQL. Run your normal `psycopg` code through `pgsim proxy` / `pgsim replay` over NDJSON Control RPC to control query interleaving, inject faults, explore `any()` choices, shrink counterexamples, and replay redacted `.trace` v1 files.

PostgreSQL drivers such as `psycopg` are optional extras.

## Install

```sh
pip install -e ./sdks/python
pip install -e "./sdks/python[bin]"      # prebuilt pgsim binary (tagged releases)
pip install -e "./sdks/python[psycopg]"  # optional driver
```

Binary resolution (`resolve_binary()`): explicit `binary` -> `PGSIM_BIN` -> venv/scripts dir -> `PATH` -> `"pgsim"`. During `0.1.0-dev` development, build `pgsim` from source and set `PGSIM_BIN`.

## Quickstart (`ProxySidecar`)

`ProxySidecar.worker(id)` / `AsyncProxySidecar.worker(id)` automatically register the worker with the broker over Control RPC before returning:

```python
import os
import psycopg
from pgsim import ProxySidecar

upstream = os.environ["DATABASE_URL"]

with ProxySidecar(upstream, seed=42, reset_sql="TRUNCATE items;") as sidecar:
    worker = sidecar.worker(1)
    worker.checkpoint("after_register")
    mode = worker.any_choice(["skip", "retry"])

    with psycopg.connect(worker.url, autocommit=True) as conn:
        conn.execute("SELECT %s::text", (mode,))
    worker.done()
```

Use `worker.connection_url(custom_url)` when overriding the connection URL, and `AsyncProxySidecar` / `AsyncHarness` / `AsyncWorker` / `AsyncControlRpcClient` for `asyncio` workloads. For dynamic session pooling or unattributed connections, pass `attribution="dynamic_session"` or `attribution="auto_assign"` (via `AttributionMode`) to sidecars, pytest helpers, or runners (`--attribution`), and use `worker.bind_tx_sql()` / `worker.bind_session_sql()` to emit `SELECT set_config('application_name', 'pgsim:<id>', true|false)`.

### Virtual SQL Clock

Pass `clock_initial_us` (`0..=253_402_300_799_999_999`, `MIN_SIM_TIMESTAMP_MICROS..=MAX_SIM_TIMESTAMP_MICROS`) and/or `clock_step_us` (`0..=u64::MAX`) to `ProxySidecar`, `AsyncProxySidecar`, `SidecarConfig`, `pytest_helpers`, or any runner (`explore`, `sweep`, `fuzz`, `shrink`, `replay`, `verify`) to emit `--clock-initial-us` / `--clock-step-us` (explicit `0` is preserved). Inspect or advance virtual time via `clock_now()` and `advance_clock(delta_us)` on `ControlRpcClient`, `AsyncControlRpcClient`, `Worker`, and `AsyncWorker`, and execute `worker.virtual_clock_search_path_sql()` (`VIRTUAL_CLOCK_SEARCH_PATH_SQL`) on worker connections to route `NOW()` and `clock_timestamp()` to `pgsim_clock`. Note that SQL-standard `CURRENT_TIMESTAMP` binds directly to `pg_catalog.now()` in PostgreSQL's grammar and is unaffected by `search_path`.

### TLS

Pass optional `upstream_tls` (`UpstreamTlsMode`: `"disabled"`, `"require"`, `"verify_ca"`, `"verify_full"`), `upstream_ca_cert`, `client_tls_cert`, and `client_tls_key` to `SidecarConfig`, `ProxySidecar`, `AsyncProxySidecar`, `pytest_helpers`, or any runner (`explore`, `sweep`, `fuzz`, `shrink`, `replay`, `verify`) to emit `--upstream-tls`, `--upstream-ca-cert`, `--client-tls-cert`, and `--client-tls-key`. `upstream_ca_cert` is only valid when `upstream_tls` is `"verify_ca"` or `"verify_full"`; `client_tls_cert` and `client_tls_key` must be supplied together; and certificate/key paths must be non-empty and must not start with `-`. `SCRAM-SHA-256-PLUS` is unsupported under client TLS termination.

### External Side-Effect Faults

Schedule cross-service external side-effect faults independently of SQL wire faults by calling `external_step(label)` on `ControlRpcClient`, `AsyncControlRpcClient`, `Worker`, or `AsyncWorker`, which returns `ExternalFault | None` (`"timeout"`, `"unavailable"`, `"ambiguous_outcome"`, or `None` to proceed). Effect labels are validated with `EffectLabel` / `validate_effect_label` (non-empty, `<= 128` UTF-8 bytes, no ASCII control characters). Pass optional `external_faults` (sequence of non-empty, non-leading-dash `<worker>:<occurrence>:<fault>` or `<worker>:<label>:<occurrence>:<fault>` strings) to `SidecarConfig`, `ProxySidecar`, `AsyncProxySidecar`, `pytest_helpers`, or any runner (`explore`, `sweep`, `fuzz`, `shrink`, `replay`, `verify`) to emit repeated `--external-fault <spec>`.

## Catch -> Shrink -> Replay Loop

```python
from pgsim import explore, fuzz, replay, shrink, sweep

res = explore(
    ["python3", "-B", "app.py"],
    upstream=upstream,
    setup_sql="CREATE TABLE IF NOT EXISTS items (id int);",
    reset_sql="TRUNCATE items;",
    max_choice_runs=1,
    max_dpor_runs=16,
    auto_shrink=True,
    trace_out="/tmp/fail.trace",
)
if not res.ok:
    sh = shrink(
        "/tmp/fail.trace",
        ["python3", "-B", "app.py"],
        upstream=upstream,
        reset_sql="TRUNCATE items;",
        trace_out="/tmp/minimal.trace",
    )
    assert sh.ok
    rp = replay(
        "/tmp/minimal.trace",
        ["python3", "-B", "app.py"],
        upstream=upstream,
        reset_sql="TRUNCATE items;",
        divergence="strict",
    )
    assert not rp.ok and rp.outcome == "failed"
```

Use `ProxySidecar.replay(...)` when you want a managed streaming sidecar instead of the one-shot `replay(...)` runner. `sweep(...)` and `fuzz(...)` follow the same pattern and also accept `auto_shrink=True` and `setup_sql`.

## Harness (`pgsim sweep/shrink/explore/fuzz/replay`)

`Harness.from_env()` validates `PGSIM_*` + `PGSIM_WORKERS`, filters active workers, pre-registers all active workers sequentially before running callbacks concurrently, guarantees `done()`, and propagates errors:

```python
from pgsim import Harness

with Harness.from_env() as harness:
    def w1(worker):
        worker.checkpoint("start")
        return worker.any_choice(["a", "b"])

    harness.run(w1, lambda w: w.checkpoint("peer"))
```

Use `harness.run_workers({1: w1, 2: w2})` when you need explicit worker IDs.

## API Surface

- **Root (`pgsim`)**: `Harness`, `AsyncHarness`, `Worker`, `AsyncWorker`, `ProxySidecar`, `AsyncProxySidecar`, `ControlRpcClient`, `AsyncControlRpcClient`, `AttributionMode`, `ExternalFault`, `UpstreamTlsMode`, `MIN_SIM_TIMESTAMP_MICROS`, `MAX_SIM_TIMESTAMP_MICROS`, `VIRTUAL_CLOCK_SEARCH_PATH_SQL`, `explore`, `sweep`, `fuzz`, `shrink`, `replay`, `verify`, `resolve_binary`, result/DTO dataclasses (`ExploreResult`, `SweepResult`, `FuzzResult`, `ShrinkResult`, `ReplayResult`, `VerifyResult`, `VerifyEntryResult`, `ShrunkSummary`, `ScheduledFault`, `TriggeredFault`, `ChoiceDecision`, `PreemptionPoint`, `NextCommands`, `EvolutionInput`), and errors (`PgsimError`, `ProtocolMismatchError`, `ControlRpcError`, `SidecarError`, `SidecarStartupError`, `SidecarProtocolError`, `SidecarStateError`).
- **Low-level (`pgsim.protocol`)**: wire framing (`encode_request_line`, `decode_response_line`, `parse_sidecar_event_line`), RPC request/response dataclasses (including `ClockNowRequest`, `AdvanceClockRequest`, `ClockResponse`, `expect_clock`, `ExternalStepRequest`, `ExternalStepResponse`, `expect_external_step`), `PROTOCOL_VERSION`, `SDK_VERSION`, `CLI_SCHEMA_VERSION`, `MIN_SIM_TIMESTAMP_MICROS`, `MAX_SIM_TIMESTAMP_MICROS`, `VIRTUAL_CLOCK_SEARCH_PATH_SQL`, `SidecarConfig`, proof-carrying value types (`WorkerId`, `ChoiceDomain`, `CheckpointLabel`, `EffectLabel`, `HostPort`, `ListenAddress`, `PostgresEndpoint`, `ActiveWorkers`, `HarnessEnv`, `SqlFingerprint`, `NonEmptyCommand`, enums including `ExternalFault`), and URL/env helpers (`parse_host_port`, `rewrite_endpoint_with_app_name`, `parse_active_workers`, `validate_checkpoint_label`, `validate_effect_label`).
- Optional zero-dep `pytest` helpers live in `pgsim.pytest_helpers` (`pgsim_sidecar`, `make_sidecar_fixture`, `harness_from_env`, `replay_traces`, `assert_traces_pass`).

All runners decode the v1 nested JSON envelope (`{"schema_version": 1, "command": ..., "outcome": ..., "duration_ms": ..., "data": {...}}`), normalized fields (`coverage_features`, `site_index`, `domain_len`), and `outcome` as the single source of truth.

## Tests

```sh
python3 -m unittest discover -s sdks/python/tests -v
python3 -O -m unittest discover -s sdks/python/tests -v
```

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL integration tests. See [../../examples/README.md](../../examples/README.md) for runnable scenarios.
