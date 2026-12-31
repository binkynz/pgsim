# pgsim TypeScript SDK

Zero-dependency TypeScript SDK for deterministic simulation testing against real PostgreSQL. Run your normal `pg` code through `pgsim proxy` / `pgsim replay` over NDJSON Control RPC to control query interleaving, inject faults, explore `any()` choices, shrink counterexamples, and replay redacted `.trace` v1 files.

Ships compiled ESM + `.d.ts` output in `dist/` (and runs directly from `src/` on Node 22.6+ with `--experimental-strip-types`). Drivers such as `pg` are optional.

## Build, Typecheck & Test

```sh
cd sdks/typescript && npm install && npm run build && npm run typecheck && npm run typecheck:dist && npm test
```

Binary resolution (`resolveBinary()`): explicit `binary` -> `PGSIM_BIN` -> optional `@pgsim/cli-<os>-<arch>` -> `"pgsim"`. During `0.1.0-dev` development or on Windows, build `pgsim` from source and set `PGSIM_BIN` or pass `binary`.

## Quickstart (`ProxySidecar`)

`ProxySidecar.start(upstream, options)` and `ProxySidecar.replay(tracePath, options)` accept a `postgres://` URL string or parsed `PostgresEndpoint`. Calling `await sidecar.worker(id)` accepts a raw `number` or branded `WorkerId` and auto-registers the worker over Control RPC:

```ts
import pg from "pg";
import { ProxySidecar } from "@pgsim/sdk";

const upstream = process.env.DATABASE_URL!;

await using sidecar = await ProxySidecar.start(upstream, {
  seed: 42,
  faultPolicy: "strict",
  resetSql: "TRUNCATE items;",
});
const worker = await sidecar.worker(1); // auto-registered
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

## Catch -> Shrink -> Replay Loop

```ts
import { explore, replay, shrink } from "@pgsim/sdk";

const upstream = process.env.DATABASE_URL!;
const cmd = ["node", "harness.js"];

const exp = await explore(cmd, {
  upstream,
  setupSql: "CREATE TABLE IF NOT EXISTS accounts (id int);",
  resetSql: "TRUNCATE accounts;",
  maxChoiceRuns: 1,
  maxDporRuns: 16,
  autoShrink: true,
  traceOut: "/tmp/fail.trace",
});

if (!exp.ok) {
  const shrunk = await shrink("/tmp/fail.trace", cmd, {
    upstream,
    resetSql: "TRUNCATE accounts;",
    traceOut: "/tmp/minimal.trace",
  });
  if (shrunk.ok) {
    const rp = await replay("/tmp/minimal.trace", cmd, {
      upstream,
      resetSql: "TRUNCATE accounts;",
      divergence: "strict",
    });
    if (!rp.ok) {
      console.error(rp.reason);
    }
  }
}
```

Use `ProxySidecar.replay(...)` when you want a managed streaming sidecar instead of the one-shot `replay(...)` runner. `sweep(...)` and `fuzz(...)` follow the same pattern and also accept `autoShrink: true` and `setupSql`. Sidecars and runners also accept `attribution` (`"explicit" | "dynamic_session" | "auto_assign"`), emitting `--attribution <mode>`; for `"dynamic_session"`, use `worker.bindTxSql()` or `worker.bindSessionSql()` to bind pooled connections via `set_config('application_name', 'pgsim:<id>', true|false)`.

## Trace Suite Verification (`@pgsim/sdk/test`)

Replay a directory of `.trace` v1 files in deterministic filename order using `verify(...)` or the framework-agnostic test helpers (`node:test`, Vitest, Jest):

```ts
import { assertTracesPass, replayTraces } from "@pgsim/sdk/test";

const result = await replayTraces("./traces", ["node", "harness.js"], {
  upstream: process.env.DATABASE_URL!,
  resetSql: "TRUNCATE accounts;",
  divergence: "strict",
  failFast: true,
});

await assertTracesPass("./traces", ["node", "harness.js"], {
  upstream: process.env.DATABASE_URL!,
  resetSql: "TRUNCATE accounts;",
});
```

## Harness (`pgsim sweep/shrink/explore/fuzz/replay`)

`Harness.fromEnv()` parses `PGSIM_*` + `PGSIM_WORKERS`, filters active workers, pre-registers all active workers sequentially before launching handlers concurrently, guarantees `done()`, and implements `Symbol.asyncDispose`:

```ts
import { Harness } from "@pgsim/sdk";

await using harness = await Harness.fromEnv();
const results = await harness.run(
  async (w) => {
    await w.checkpoint("start");
    return w.anyChoice(["a", "b"]);
  },
  async (w) => w.checkpoint("peer"),
);
```

## Package Exports

- **Root (`@pgsim/sdk`)**: `Harness`, `Worker`, `ProxySidecar`, `ControlRpcClient`, `explore`, `sweep`, `fuzz`, `shrink`, `replay`, `verify`, `resolveBinary`, `parseAttributionMode`, `DEFAULT_CLI_TIMEOUT_MS`, errors (`ParseError`, `ControlRpcError`, `SidecarError`), and option/result/DTO types (`AttributionMode`, `ExploreOptions`, `ExploreResult`, `SweepOptions`, `SweepResult`, `FuzzOptions`, `FuzzResult`, `ShrinkOptions`, `ShrinkResult`, `ReplayOptions`, `ReplayOutcome`, `ReplayPassedResult`, `ReplayFailedResult`, `ReplayResult`, `VerifyOptions`, `VerifyOutcome`, `VerifyTraceStatus`, `VerifyEntryResult`, `VerifyPassedResult`, `VerifyFailedResult`, `VerifyResult`, `ShrunkSummary`, `ScheduledFault`, `TriggeredFault`, `ChoiceDecision`, `PreemptionPoint`, `NextCommands`, `EvolutionInput`, `FaultKind`, `SiteKind`, `IsolationLevel`, `FaultPolicy`, `SamplingStrategy`, `ExploreDivergence`, `ReplayDivergence`, `ProxySidecarOptions`, `ReplaySidecarOptions`, `HarnessOptions`, `WorkerHandler`).
- **Test helpers (`@pgsim/sdk/test`)**: `replayTraces`, `assertTracesPass`, and verify option/result types (zero test-framework imports).
- **Low-level (`@pgsim/sdk/protocol`)**: `LineFrameDecoder`, `encodeRpcRequestLine`, `parseRpcRequest`, `parseRpcResponse`, `parseSidecarEvent`, `buildSidecarArgs`, `CLI_SCHEMA_VERSION`, `PROTOCOL_VERSION`, `SDK_VERSION`, and all CLI/value parsers (`parseWorkerId`, `parseAttributionMode`, `parsePostgresEndpoint`, `parseHostPort`, `parseActiveWorkers`, `parseHarnessEnv`, etc.).

All runners decode the v1 nested JSON envelope (`{ schema_version, command, outcome, duration_ms, data }`), normalized fields (`coverage_features`, `site_index`, `domain_len`), and `outcome` as the single source of truth.

## Live Tests

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL integration tests. See [../../examples/README.md](../../examples/README.md) for runnable scenarios.
