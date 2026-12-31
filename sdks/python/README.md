# pgsim Python SDK

Zero-dependency Python 3.10+ SDK (sync and `asyncio`) for deterministic simulation testing against real PostgreSQL. Run your normal `psycopg` code through the `pgsim` proxy to control concurrency, inject faults, shrink failures, and replay redacted `.trace` files.

## Install

```sh
pip install -e ./sdks/python
pip install -e "./sdks/python[bin]"      # prebuilt pgsim binary (tagged releases)
pip install -e "./sdks/python[psycopg]"  # optional PostgreSQL driver
```

The SDK locates the `pgsim` binary from an explicit argument, `PGSIM_BIN`, your venv/scripts folder, or `PATH`. During `0.1.0-dev`, build `pgsim` from source and set `PGSIM_BIN`.

## Quickstart (`ProxySidecar`)

`sidecar.worker(id)` registers a worker over Control RPC and gives you a proxied PostgreSQL URL:

```python
import os
import psycopg
from pgsim import ProxySidecar

with ProxySidecar(os.environ["DATABASE_URL"], seed=42, reset_sql="TRUNCATE items;") as sidecar:
    worker = sidecar.worker(1)
    worker.checkpoint("after_register")
    mode = worker.any_choice(["skip", "retry"])

    with psycopg.connect(worker.url, autocommit=True) as conn:
        conn.execute("SELECT %s::text", (mode,))
    worker.done()
```

Use `AsyncProxySidecar`, `AsyncWorker`, `AsyncHarness`, and `AsyncControlRpcClient` for `asyncio` workloads.

## Catch, Shrink, and Replay

```python
from pgsim import explore, replay, shrink

upstream = os.environ["DATABASE_URL"]
cmd = ["python3", "-B", "app.py"]

res = explore(cmd, upstream=upstream, reset_sql="TRUNCATE items;", auto_shrink=True, trace_out="/tmp/fail.trace")
if not res.ok:
    sh = shrink("/tmp/fail.trace", cmd, upstream=upstream, reset_sql="TRUNCATE items;", trace_out="/tmp/min.trace")
    if sh.ok:
        rp = replay("/tmp/min.trace", cmd, upstream=upstream, reset_sql="TRUNCATE items;")
        assert not rp.ok
```

`sweep`, `fuzz`, and `verify` follow the same shape. Optional `pytest` helpers live in `pgsim.pytest_helpers` (`pgsim_sidecar`, `harness_from_env`, `replay_traces`, `assert_traces_pass`).

## Writing a Harness

When launched by `pgsim explore`, `sweep`, `fuzz`, `shrink`, or `replay`, use `Harness.from_env()` to connect to the managed proxy, register active workers, and guarantee clean shutdown:

```python
from pgsim import Harness

with Harness.from_env() as harness:
    harness.run(
        lambda w: (w.checkpoint("start"), w.any_choice(["a", "b"])),
        lambda w: w.checkpoint("peer"),
    )
```

## Optional Features

- **Connection pools:** Pass `attribution="dynamic_session"` or `"auto_assign"` and bind pooled connections with `worker.bind_tx_sql()` or `worker.bind_session_sql()`.
- **Virtual SQL clock:** Pass `clock_initial_us` / `clock_step_us`, inspect or advance time with `worker.clock_now()` / `worker.advance_clock(delta_us)`, and execute `worker.virtual_clock_search_path_sql()`. (Covers `NOW()` and `clock_timestamp()`; PostgreSQL's `CURRENT_TIMESTAMP` still reads wall clock.)
- **TLS:** Pass `upstream_tls`, `upstream_ca_cert`, `client_tls_cert`, and `client_tls_key` to sidecars or runners. (`SCRAM-SHA-256-PLUS` is unsupported during client TLS termination.)
- **External side effects:** Call `worker.external_step("charge_stripe")` and schedule faults via `external_faults=["1:0:timeout"]`.

See the module docstrings and [`spec/protocol.md`](../../spec/protocol.md) for full options and wire contracts.

## Tests

```sh
python3 -m unittest discover -s sdks/python/tests -v
```

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL tests. Runnable scenarios are in [../../examples/README.md](../../examples/README.md).
