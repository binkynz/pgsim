# pgsim TypeScript SDK

Zero-dependency TypeScript ESM SDK for deterministic simulation testing against real PostgreSQL. Run your normal `pg` code through the `pgsim` proxy to control concurrency, inject faults, shrink failures, and replay redacted `.trace` files.

Drivers like `pg` are optional. Built ESM output and `.d.ts` files ship in `dist/`, and Node 22.6+ can run `src/` directly with `--experimental-strip-types`.

## Build & Test

```sh
cd sdks/typescript && npm install && npm run build && npm run typecheck && npm run typecheck:dist && npm test
```

The SDK resolves `pgsim` from an explicit `binary` option, `PGSIM_BIN`, an optional `@pgsim/cli-<os>-<arch>` package, or `PATH`. During `0.1.0-dev` (or on Windows), build `pgsim` from source and set `PGSIM_BIN`.

## Quickstart (`ProxySidecar`)

`sidecar.worker(id)` registers a worker over Control RPC and exposes its proxied connection URL:

```ts
import pg from "pg";
import { ProxySidecar } from "@pgsim/sdk";

await using sidecar = await ProxySidecar.start(process.env.DATABASE_URL!, {
  seed: 42,
  resetSql: "TRUNCATE items;",
});
const worker = await sidecar.worker(1);
await worker.checkpoint("after_register");
const mode = await worker.anyChoice(["skip", "retry"]);

const client = new pg.Client({ connectionString: worker.url });
await client.connect();
try {
  await client.query("SELECT $1::text", [mode]);
} finally {
  await client.end();
  await worker.done();
}
```

## Catch, Shrink, and Replay

```ts
import { explore, replay, shrink } from "@pgsim/sdk";

const upstream = process.env.DATABASE_URL!;
const cmd = ["node", "harness.js"];

const exp = await explore(cmd, { upstream, resetSql: "TRUNCATE items;", autoShrink: true, traceOut: "/tmp/fail.trace" });
if (!exp.ok) {
  const shrunk = await shrink("/tmp/fail.trace", cmd, { upstream, resetSql: "TRUNCATE items;", traceOut: "/tmp/min.trace" });
  if (shrunk.ok) {
    const rp = await replay("/tmp/min.trace", cmd, { upstream, resetSql: "TRUNCATE items;" });
    if (!rp.ok) console.error(rp.reason);
  }
}
```

`sweep`, `fuzz`, and `verify` follow the same API. For regression suites in CI (`node:test`, Vitest, Jest), import `replayTraces` and `assertTracesPass` from `@pgsim/sdk/test`.

## Writing a Harness

When spawned by `pgsim explore`, `sweep`, `fuzz`, `shrink`, or `replay`, use `Harness.fromEnv()` to register active workers and ensure clean teardown:

```ts
import { Harness } from "@pgsim/sdk";

await using harness = await Harness.fromEnv();
await harness.run(
  async (w) => {
    await w.checkpoint("start");
    return w.anyChoice(["a", "b"]);
  },
  async (w) => w.checkpoint("peer"),
);
```

## Optional Features

- **Connection pools:** Pass `attribution: "dynamic_session"` or `"auto_assign"`, and bind pooled connections via `worker.bindTxSql()` / `worker.bindSessionSql()`.
- **Virtual SQL clock:** Pass `clockInitialUs` / `clockStepUs`, use `worker.clockNow()` / `worker.advanceClock(deltaUs)` (returning `bigint` microseconds so timestamps stay exact beyond `Number.MAX_SAFE_INTEGER`), and run `worker.virtualClockSearchPathSql()`. (Covers `NOW()` and `clock_timestamp()`; PostgreSQL's `CURRENT_TIMESTAMP` still reads wall clock.)
- **TLS:** Pass `upstreamTls`, `upstreamCaCert`, `clientTlsCert`, and `clientTlsKey` to sidecars or runners.
- **External side effects:** Call `await worker.externalStep("charge_stripe")` and schedule faults via `externalFaults: ["1:0:timeout"]`.

See the generated `.d.ts` files (`@pgsim/sdk`, `@pgsim/sdk/test`, `@pgsim/sdk/protocol`) and [`spec/protocol.md`](../../spec/protocol.md) for complete types and wire contracts.

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL tests. Runnable scenarios are in [../../examples/README.md](../../examples/README.md).
