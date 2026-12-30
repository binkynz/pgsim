# pgsim Python SDK

Zero-dependency Python 3.10+ SDK (sync + `asyncio`) for deterministic simulation testing against real PostgreSQL. Run your normal `psycopg` code through `pgsim proxy` / `pgsim replay` over NDJSON Control RPC to control query interleaving, inject faults, explore `any()` choices, and replay redacted `.trace` v1 files.

PostgreSQL drivers such as `psycopg` are optional extras.

## Install

```sh
pip install -e ./sdks/python
pip install -e "./sdks/python[bin]"      # prebuilt pgsim binary (tagged releases)
pip install -e "./sdks/python[psycopg]"  # optional driver
```

Binary resolution (`resolve_binary()`): explicit `binary` -> `PGSIM_BIN` -> venv/scripts dir -> `PATH` -> `"pgsim"`. During `0.1.0-dev` development, build `pgsim` from source and set `PGSIM_BIN`.

## Quickstart (`ProxySidecar`, `checkpoint`, `reset_sql`, `replay`)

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

with ProxySidecar.replay("/tmp/fail.trace", upstream=upstream, reset_sql="TRUNCATE items;") as replay:
    w = replay.worker(1)
    w.done()
```

Use `worker.connection_url(custom_url)` when overriding the connection URL. `ProxySidecar.worker(id)` / `AsyncProxySidecar.worker(id)` automatically register the worker with the broker over Control RPC before returning. Use `AsyncProxySidecar`, `AsyncControlRpcClient`, `AsyncWorker`, and `AsyncHarness` for `asyncio` workloads.

## Harness (`pgsim sweep/shrink/explore/fuzz`)

`Harness.from_env()` validates `PGSIM_*` + `PGSIM_WORKERS`, filters active workers, pre-registers all active workers sequentially before running callbacks concurrently, guarantees `done()`, and propagates errors (`Harness.worker(id)` returns an unregistered handle; call `worker.register()` manually if not using `run()` / `run_workers()`):

```python
from pgsim import Harness

with Harness.from_env() as harness:
    def w1(worker):
        worker.checkpoint("start")
        return worker.any_choice(["a", "b"])

    harness.run(w1, lambda w: w.checkpoint("peer"))
```

Use `harness.run_workers({1: w1, 2: w2})` when you need explicit worker IDs.

## Typed CLI Runners (`explore`, `sweep`, `fuzz`, `shrink`)

```python
from pgsim import explore, fuzz, shrink, sweep

res = explore(
    ["python3", "-B", "app.py"],
    upstream=upstream,
    reset_sql="TRUNCATE items;",
    max_choice_runs=1,
    max_dpor_runs=16,
    divergence="skip_and_continue",
)
assert res.ok, res.reason

sw = sweep(
    ["python3", "-B", "app.py"],
    upstream=upstream,
    seed=42,
    fault_kinds=("statement_timeout",),
    sampling="uniform",
    reset_sql="TRUNCATE items;",
    trace_out="/tmp/fail.trace",
)
assert sw.ok, f"{sw.fault}: {sw.reason}"

fz = fuzz(
    ["python3", "-B", "app.py"],
    upstream=upstream,
    seed=7,
    max_iterations=64,
    reset_sql="TRUNCATE items;",
    trace_out="/tmp/fuzz.trace",
)
assert fz.ok, f"{fz.input}: {fz.reason}"

sh = shrink(
    "/tmp/fail.trace",
    ["python3", "-B", "app.py"],
    upstream=upstream,
    reset_sql="TRUNCATE items;",
    trace_out="/tmp/minimal.trace",
)
assert sh.ok and sh.reproduced
```

All four runners accept `extra_args` (must not contain `"--"`), `cwd`, `env` (overlaid onto `os.environ`), `binary`, and `timeout`. They parse the unified `v1` JSON envelope (`snake_case` enums and 16-char lowercase hex `sql_fingerprint`) into frozen slotted dataclasses:

- Results: `ExploreResult`, `SweepResult`, `FuzzResult`, `ShrinkResult` (with `ok=False` on domain failures such as `failure_found`, `baseline_failed`, or `not_reproduced`).
- DTOs: `ScheduledFault`, `TriggeredFault`, `ChoiceDecision`, `PreemptionPoint`, `NextCommands`, `EvolutionInput`.

Runners raise typed `PgsimError` subclasses (`SidecarError` on spawn failure, timeout, or CLI error envelopes; `SidecarProtocolError` on invalid JSON or malformed/missing schema fields including invalid `sql_fingerprint`; `ProtocolMismatchError` on `schema_version != 1`). All inherit from `RuntimeError`.

Optional zero-dep `pytest` helpers live in `pgsim.pytest_helpers`.

## Types & Errors

- Proof-carrying types (`pgsim.types`): `WorkerId`, `ChoiceDomain`, `CheckpointLabel`, `HostPort`, `PostgresEndpoint`, `ActiveWorkers`, `HarnessEnv`.
- Runner DTOs (`pgsim.runner`): `ScheduledFault`, `TriggeredFault`, `ChoiceDecision`, `PreemptionPoint`, `NextCommands`, `EvolutionInput`, `ExploreResult`, `SweepResult`, `FuzzResult`, `ShrinkResult`.
- Exceptions (`pgsim.errors`, all subclassing `PgsimError` / `RuntimeError`): `PgsimError`, `ProtocolMismatchError`, `ControlRpcError`, `SidecarError`, `SidecarStartupError`, `SidecarProtocolError`, `SidecarStateError`.
- Sidecar config & events: `SidecarConfig`, `ReadyEvent`, `CompletedEvent`, `ErrorEvent`.

## Tests

```sh
python3 -m unittest discover -s sdks/python/tests -v
python3 -O -m unittest discover -s sdks/python/tests -v
```

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL integration tests. See [../../examples/README.md](../../examples/README.md) for runnable scenarios.
