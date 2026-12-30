# pgsim Go SDK

Zero-dependency Go 1.22+ SDK (`go.mod` has zero `require` entries) for deterministic simulation testing against real PostgreSQL. Run your normal `pgx` code through `pgsim proxy` / `pgsim replay` over NDJSON Control RPC to control query interleaving, inject faults, explore `any()` choices, and replay redacted `.trace` v1 files.

Binary resolution (`ResolveBinary()`): explicit path -> `PGSIM_BIN` -> cached `<UserCacheDir>/pgsim/v<SDKVersion>/pgsim(.exe)` -> `"pgsim"`. `EnsureBinary(ctx, opts...)` downloads and SHA-256-verifies a tagged Linux/macOS (`amd64`/`arm64`) release binary on cache miss; during `0.1.0-dev` development or on Windows, build `pgsim` from source and pass `PGSIM_BIN` or `WithBinary`.

## Quickstart (`StartSidecar`, `StartWorker`, `Checkpoint`, `ReplaySidecar`)

```go
ctx := context.Background()
upstream, err := pgsim.ParseEndpoint(os.Getenv("DATABASE_URL"))
if err != nil {
	panic(err)
}

sidecar, err := pgsim.StartSidecar(ctx, upstream,
	pgsim.WithSeed(42),
	pgsim.WithResetSQL("TRUNCATE items;"),
	pgsim.WithFaultPolicy(pgsim.FaultPolicyStrict),
)
if err != nil {
	panic(err)
}
defer sidecar.Close()

worker, err := sidecar.StartWorker(ctx, pgsim.WorkerID(1))
if err != nil {
	panic(err)
}
defer worker.Done(ctx)

label, _ := pgsim.ParseCheckpointLabel("after_register")
_ = worker.Checkpoint(ctx, label)
mode, _ := pgsim.AnyChoice(ctx, worker, []string{"skip", "retry"})
_ = mode

replay, err := pgsim.ReplaySidecar(ctx, upstream, "/tmp/fail.trace",
	pgsim.WithResetSQL("TRUNCATE items;"),
	pgsim.WithDivergence(pgsim.DivergenceStrict),
)
if err != nil {
	panic(err)
}
defer replay.Close()
```

Use `pgsim.StartTestSidecar(t, ctx, upstream, opts...)` in Go tests to register `t.Cleanup`. Option interfaces prevent mixing proxy-only flags (`WithSeed`, `WithMaxPreemptions`, `WithYieldBudget`, `WithFaults`) with replay-only flags (`WithDivergence`) at compile time; `WithFaultPolicy` applies to both.

## Harness (`pgsim sweep/shrink/explore/fuzz`)

`pgsim.FromEnv(ctx)` parses `PGSIM_*` + `PGSIM_WORKERS` into `HarnessEnv`, filters active workers, registers and runs them concurrently, guarantees a bounded `Done`, and returns the first error:

```go
harness, err := pgsim.FromEnv(ctx)
if err != nil {
	panic(err)
}
defer harness.Close()

err = harness.RunWorkers(ctx, map[pgsim.WorkerID]func(context.Context, *pgsim.Worker) error{
	1: func(ctx context.Context, w *pgsim.Worker) error {
		label, err := pgsim.ParseCheckpointLabel("start")
		if err != nil {
			return err
		}
		return w.Checkpoint(ctx, label)
	},
	2: func(ctx context.Context, w *pgsim.Worker) error {
		label, err := pgsim.ParseCheckpointLabel("peer")
		if err != nil {
			return err
		}
		return w.Checkpoint(ctx, label)
	},
})
```

## Tests

```sh
cd sdks/go && go vet ./... && go test -race -v ./... && GOOS=windows go vet ./...
```

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL integration tests. See [../../examples/README.md](../../examples/README.md) for runnable scenarios.
