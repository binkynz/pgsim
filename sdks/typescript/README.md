# pgsim TypeScript SDK

Zero-dependency TypeScript SDK for deterministic simulation testing against real PostgreSQL. Run your normal `pg` code through `pgsim proxy` / `pgsim replay` over NDJSON Control RPC to control query interleaving, inject faults, explore `any()` choices, and replay redacted `.trace` v1 files.

Ships compiled ESM + `.d.ts` output in `dist/` (and runs directly from `src/` on Node 22.6+ with `--experimental-strip-types`). Pure core modules (`errors`, `url`, `types`, `framing`, `protocol`) use web-standard APIs only. Drivers such as `pg` are optional.

## Build, Typecheck & Test

```sh
cd sdks/typescript && npm install && npm run build && npm run typecheck && npm run typecheck:dist && npm test
```

Binary resolution (`resolveBinary()`): explicit `binary` -> `PGSIM_BIN` -> optional `@pgsim/cli-<os>-<arch>` -> `"pgsim"`. Prebuilt `@pgsim/cli-*` packages target tagged Linux and macOS (`x64`/`arm64`) releases; during `0.1.0-dev` development or on Windows, build `pgsim` from source and set `PGSIM_BIN` or pass `binary`.

## Quickstart (`ProxySidecar`, `checkpoint`, `resetSql`, `replay`)

`ProxySidecar.start(upstream, options)` and `ProxySidecar.replay(tracePath, options)` accept either a `postgres://` URL string or a parsed `PostgresEndpoint`. Calling `await sidecar.worker(id)` creates a `Worker` bound to the proxy endpoint and upstream URL and auto-registers it over Control RPC before returning:

```ts
import pg from "pg";
import { ProxySidecar, parseWorkerId } from "@pgsim/sdk";

const upstream = process.env.DATABASE_URL!;

await using sidecar = await ProxySidecar.start(upstream, {
  seed: 42,
  faultPolicy: "strict",
  resetSql: "TRUNCATE items;",
});
const worker = await sidecar.worker(parseWorkerId(1)); // auto-registered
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

await using replay = await ProxySidecar.replay("/tmp/fail.trace", {
  upstream,
  resetSql: "TRUNCATE items;",
  divergence: "strict",
});
```

## Harness (`pgsim sweep/shrink/explore/fuzz`)

`Harness.fromEnv()` parses `PGSIM_*` + `PGSIM_WORKERS` into `HarnessEnv`, exposes `proxyUrlString`, `upstreamUrlString`, pre-binds `worker.url`, filters active workers, pre-registers all active workers sequentially before launching handlers concurrently via `Promise.allSettled`, guarantees `done()` (including on partial registration failure), and implements `Symbol.asyncDispose`.

Use `harness.run(...)` for auto-numbered workers `1..=N`, or `harness.runWorkers(...)` for explicit worker IDs:

```ts
import { Harness, parseWorkerId } from "@pgsim/sdk";

await using harness = await Harness.fromEnv();
const results = await harness.run(
  async (w) => {
    await w.checkpoint("start");
    return w.anyChoice(["a", "b"]);
  },
  async (w) => w.checkpoint("peer"),
);
const w1 = results.get(parseWorkerId(1));
```

## CLI Runners (`explore`, `sweep`, `fuzz`, `shrink`)

Typed wrappers around `pgsim explore|sweep|fuzz|shrink --json` reuse `resolveBinary()`, accept `upstream: PostgresEndpoint | string`, and parse stdout against `spec/schemas/cli-output.v1.schema.json` (with `snake_case` enums and 16-char lowercase hex `sql_fingerprint` validation). Domain failures (non-zero exit with a valid JSON payload) resolve with `ok: false`; spawn errors, timeouts, CLI error envelopes, and invalid JSON reject:

```ts
import { explore, fuzz, shrink, sweep } from "@pgsim/sdk";

const upstream = process.env.DATABASE_URL!;

const exp = await explore(["node", "harness.js"], {
  upstream,
  resetSql: "TRUNCATE accounts;",
  maxChoiceRuns: 1,
  maxDporRuns: 16,
  divergence: "skip_and_continue",
});

const sw = await sweep(["node", "harness.js"], {
  upstream,
  faultKinds: ["ambiguous_commit"],
  siteKinds: ["commit_boundary"],
  includeTxControl: false,
  resetSql: "TRUNCATE payments, ledger;",
});

const fz = await fuzz(["node", "harness.js"], {
  upstream,
  seed: 7,
  maxIterations: 32,
  yieldBudget: 4,
  faultKinds: ["statement_timeout", "read_only_transaction"],
  traceOut: "/tmp/fuzz-fail.trace",
});

if (!fz.ok && fz.traceOut !== undefined) {
  const shrunk = await shrink(fz.traceOut, ["node", "harness.js"], {
    upstream,
    yieldBudget: 4,
    faultPolicy: "strict",
    traceOut: "/tmp/fuzz-min.trace",
  });
  console.log(shrunk.initialSize, "->", shrunk.finalSize, shrunk.nextCommands);
}
```

## Core Types & Errors

- Value parsers: `parseWorkerId`, `workerApplicationName`, `parseChoiceDomain`, `choiceRange`, `parseCheckpointLabel`, `parseStepIndex`, `parseHostPort`, `formatHostPort`, `parsePostgresEndpoint`, `rewritePostgresEndpoint`, `formatPostgresEndpoint`, `parseActiveWorkers`, `isWorkerActive`, `parseHarnessEnv`.
- Framing & codec: `LineFrameDecoder`, `encodeRpcRequestLine`, `parseRpcRequest`, `parseRpcResponse`, `parseSidecarEvent`, `buildSidecarArgs`.
- Runners: `explore`, `sweep`, `fuzz`, `shrink` (`ExploreOptions`, `ExploreResult`, `ExploreDivergence`, `SweepOptions`, `SweepResult`, `FuzzOptions`, `FuzzResult`, `FuzzStatus`, `ShrinkOptions`, `ShrinkResult`, `ScheduledFault`, `TriggeredFault`, `ChoiceDecision`, `PreemptionPoint`, `NextCommands`, `EvolutionInput`, `FaultKind`, `SiteKind`, `IsolationLevel`).
- Errors (all with `.code`): `ParseError`, `ControlRpcError`, `SidecarError`.

## Live Tests

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL integration tests. See [../../examples/README.md](../../examples/README.md) for runnable scenarios.
