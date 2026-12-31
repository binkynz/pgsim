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

## TLS Configuration

Sidecars (`ProxySidecar.start`, `ProxySidecar.replay`) and all runners (`explore`, `sweep`, `fuzz`, `shrink`, `replay`, `verify`) accept optional `upstreamTls` (`"disabled" | "require" | "verify_ca" | "verify_full"`), `upstreamCaCert`, `clientTlsCert`, and `clientTlsKey`, emitting `--upstream-tls`, `--upstream-ca-cert`, `--client-tls-cert`, and `--client-tls-key`. Validation rejects unknown modes, `upstreamCaCert` when `upstreamTls` is omitted, `"disabled"`, or `"require"`, half-specified `clientTlsCert`/`clientTlsKey`, and empty, whitespace-only, or leading-dash paths with `ParseError`.

## Virtual SQL Clock

Pass `clockInitialUs` / `clockStepUs` (`number | bigint`, validated strictly against `MIN_SIM_TIMESTAMP_MICROS = 0n`..`MAX_SIM_TIMESTAMP_MICROS = 253_402_300_799_999_999n` and `0n`..`u64::MAX`) to `ProxySidecar` or any runner (`explore`, `sweep`, `fuzz`, `shrink`, `replay`, `verify`). Query or advance virtual time via `rpc.clockNow()` / `rpc.advanceClock(deltaUs)` or `worker.clockNow()` / `worker.advanceClock(deltaUs)`, which return `bigint` microseconds so timestamps up to year 9999 never lose precision beyond `Number.MAX_SAFE_INTEGER` (unsafe `number` inputs are rejected with `ParseError`). Run `worker.virtualClockSearchPathSql()` (`VIRTUAL_CLOCK_SEARCH_PATH_SQL`) on each session to route `NOW()` and `clock_timestamp()` through `pgsim_clock`; SQL-standard `CURRENT_TIMESTAMP` binds directly to `pg_catalog.now()` in PostgreSQL's grammar and is unaffected.

## External Side-Effect Steps

Coordinate cross-service side effects with `await worker.externalStep("charge_stripe")` or `await rpc.externalStep(workerId, "charge_stripe")`, which return `Promise<ExternalFault | undefined>` (`"timeout" | "unavailable" | "ambiguous_outcome"`, or `undefined` when execution may proceed). Labels are validated as non-empty UTF-8 strings up to `MAX_EFFECT_LABEL_BYTES` (128 bytes) with no ASCII control characters via `parseEffectLabel(...)`. Sidecars and all runners (`explore`, `sweep`, `fuzz`, `shrink`, `replay`, `verify`) accept optional `externalFaults?: readonly string[]`, rejecting empty, whitespace-only, or leading-dash specs and emitting repeated `--external-fault <spec>` flags.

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

- **Root (`@pgsim/sdk`)**: `Harness`, `Worker`, `ProxySidecar`, `ControlRpcClient`, `explore`, `sweep`, `fuzz`, `shrink`, `replay`, `verify`, `resolveBinary`, `parseAttributionMode`, `parseUpstreamTlsMode`, `parseExternalFault`, `parseEffectLabel`, `MAX_EFFECT_LABEL_BYTES`, `MIN_SIM_TIMESTAMP_MICROS`, `MAX_SIM_TIMESTAMP_MICROS`, `VIRTUAL_CLOCK_SEARCH_PATH_SQL`, `DEFAULT_CLI_TIMEOUT_MS`, errors (`ParseError`, `ControlRpcError`, `SidecarError`), and option/result/DTO types (`AttributionMode`, `UpstreamTlsMode`, `ExternalFault`, `EffectLabel`, `ExploreOptions`, `ExploreResult`, `SweepOptions`, `SweepResult`, `FuzzOptions`, `FuzzResult`, `ShrinkOptions`, `ShrinkResult`, `ReplayOptions`, `ReplayOutcome`, `ReplayPassedResult`, `ReplayFailedResult`, `ReplayResult`, `VerifyOptions`, `VerifyOutcome`, `VerifyTraceStatus`, `VerifyEntryResult`, `VerifyPassedResult`, `VerifyFailedResult`, `VerifyResult`, `ShrunkSummary`, `ScheduledFault`, `TriggeredFault`, `ChoiceDecision`, `PreemptionPoint`, `NextCommands`, `EvolutionInput`, `FaultKind`, `SiteKind`, `IsolationLevel`, `FaultPolicy`, `SamplingStrategy`, `ExploreDivergence`, `ReplayDivergence`, `ProxySidecarOptions`, `ReplaySidecarOptions`, `HarnessOptions`, `WorkerHandler`).
- **Test helpers (`@pgsim/sdk/test`)**: `replayTraces`, `assertTracesPass`, and verify option/result types (zero test-framework imports).
- **Low-level (`@pgsim/sdk/protocol`)**: `LineFrameDecoder`, `encodeRpcRequestLine`, `parseRpcRequest`, `parseRpcResponse`, `parseSidecarEvent`, `buildSidecarArgs`, `CLI_SCHEMA_VERSION`, `PROTOCOL_VERSION`, `SDK_VERSION`, clock constants/parsers (`MIN_SIM_TIMESTAMP_MICROS`, `MAX_SIM_TIMESTAMP_MICROS`, `VIRTUAL_CLOCK_SEARCH_PATH_SQL`, `parseSimTimestamp`, `parseClockDelta`, `ClockResponse`), external-effect constants/parsers (`MAX_EFFECT_LABEL_BYTES`, `parseEffectLabel`, `parseExternalFault`, `parseExternalFaultSpecs`, `ExternalStepResponse`), and all CLI/value parsers (`parseWorkerId`, `parseAttributionMode`, `parseUpstreamTlsMode`, `parsePostgresEndpoint`, `parseHostPort`, `parseActiveWorkers`, `parseHarnessEnv`, etc.).

All runners decode the v1 nested JSON envelope (`{ schema_version, command, outcome, duration_ms, data }`), normalized fields (`coverage_features`, `site_index`, `domain_len`), and `outcome` as the single source of truth.

## Live Tests

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL integration tests. See [../../examples/README.md](../../examples/README.md) for runnable scenarios.
