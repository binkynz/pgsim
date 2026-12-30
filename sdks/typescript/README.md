# pgsim TypeScript SDK

Zero-dependency TypeScript SDK for deterministic simulation testing against real PostgreSQL. Run your normal `pg` code through `pgsim proxy` / `pgsim replay` over NDJSON Control RPC to control query interleaving, inject faults, explore `any()` choices, and replay redacted `.trace` v1 files.

Ships compiled ESM + `.d.ts` output in `dist/` (and runs directly from `src/` on Node 22.6+ with `--experimental-strip-types`). Pure core modules (`errors`, `url`, `types`, `framing`, `protocol`) use web-standard APIs only. Drivers such as `pg` are optional.

## Build, Typecheck & Test

```sh
cd sdks/typescript && npm install && npm run build && npm run typecheck && npm run typecheck:dist && npm test
```

Binary resolution (`resolveBinary()`): explicit `binary` -> `PGSIM_BIN` -> optional `@pgsim/cli-<os>-<arch>` -> `"pgsim"`. Prebuilt `@pgsim/cli-*` packages target tagged Linux and macOS (`x64`/`arm64`) releases; during `0.1.0-dev` development or on Windows, build `pgsim` from source and set `PGSIM_BIN` or pass `binary`.

## Quickstart (`ProxySidecar`, `checkpoint`, `resetSql`, `replay`)

```ts
import pg from "pg";
import { ProxySidecar, parseWorkerId } from "@pgsim/sdk";

const upstream = process.env.DATABASE_URL!;

await using sidecar = await ProxySidecar.start(upstream, {
  seed: 42,
  faultPolicy: "strict",
  resetSql: "TRUNCATE items;",
});
const worker = await sidecar.worker(parseWorkerId(1));
await worker.checkpoint("after_register");
const mode = await worker.anyChoice(["skip", "retry"]);

const client = new pg.Client({ connectionString: worker.connectionUrl(upstream) });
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

`Harness.fromEnv()` parses `PGSIM_*` + `PGSIM_WORKERS` into `HarnessEnv`, filters active workers, runs them concurrently via `Promise.allSettled`, guarantees `done()`, and implements `Symbol.asyncDispose`:

```ts
import { Harness, parseWorkerId } from "@pgsim/sdk";

await using harness = await Harness.fromEnv();
const results = await harness.runWorkers({
  1: async (w) => {
    await w.checkpoint("start");
    return w.anyChoice(["a", "b"]);
  },
  2: async (w) => w.checkpoint("peer"),
});
const w1 = results.get(parseWorkerId(1));
```

## Core Types & Errors

- Value parsers: `parseWorkerId`, `workerApplicationName`, `parseChoiceDomain`, `choiceRange`, `parseCheckpointLabel`, `parseStepIndex`, `parseHostPort`, `formatHostPort`, `parsePostgresEndpoint`, `rewritePostgresEndpoint`, `formatPostgresEndpoint`, `parseActiveWorkers`, `isWorkerActive`, `parseHarnessEnv`.
- Framing & codec: `LineFrameDecoder`, `encodeRpcRequestLine`, `parseRpcRequest`, `parseRpcResponse`, `parseSidecarEvent`, `buildSidecarArgs`.
- Errors (all with `.code`): `ParseError`, `ControlRpcError`, `SidecarError`.

## Live Tests

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL integration tests. See [../../examples/README.md](../../examples/README.md) for runnable scenarios.
