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

_ = worker.Checkpoint(ctx, "after_register")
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

> **Important (`Worker` vs `StartWorker`):** In Go, `sidecar.Worker(id)` and `harness.Worker(id)` return an **unregistered** `*pgsim.Worker` handle (you must call `w.Register(ctx)` explicitly before sending queries or RPCs). Use `sidecar.StartWorker(ctx, id)` to construct and register in one call. This contrasts with the Python and TypeScript SDKs where `worker()` registers automatically.

## Harness (`pgsim sweep/shrink/explore/fuzz`)

`pgsim.FromEnv(ctx)` parses `PGSIM_*` + `PGSIM_WORKERS` into `HarnessEnv`, filters active workers, pre-registers all active workers in sorted ID order before spawning goroutines, guarantees a bounded `Done`, and returns the first error. Each `*pgsim.Worker` created via `Harness.Worker` or `ProxySidecar.Worker` pre-binds its proxy connection URL at `w.URL()`.

```go
harness, err := pgsim.FromEnv(ctx)
if err != nil {
	panic(err)
}
defer harness.Close()

err = harness.Run(ctx,
	func(ctx context.Context, w *pgsim.Worker) error {
		connURL := w.URL()
		_ = connURL
		return w.Checkpoint(ctx, "start")
	},
	func(ctx context.Context, w *pgsim.Worker) error {
		return w.Checkpoint(ctx, "peer")
	},
)
```

Use `harness.RunWorkers(ctx, map[pgsim.WorkerID]pgsim.WorkerFunc{...})` for explicit worker IDs.

## Typed CLI Runners (`Explore`, `Sweep`, `Fuzz`, `Shrink`)

`pgsim.Explore`, `pgsim.Sweep`, `pgsim.Fuzz`, and `pgsim.Shrink` invoke `pgsim explore --json`, `pgsim sweep --json`, `pgsim fuzz --json`, and `pgsim shrink --json` using `ResolveBinary`. Use the generic `pgsim.Ptr[T]` helper to populate optional pointer fields (`MaxDporRuns`, `MaxIterations`, `YieldBudget`, etc.).

All CLI envelopes follow `schema_version=1` with `snake_case` enum strings (e.g. `ambiguous_commit`, `commit_boundary`, `read_committed`) and 16-char lowercase hex `sql_fingerprint` values. On domain failure (`Explore`/`Sweep`/`Fuzz` returning `failure_found` or `baseline_failed`, or `Shrink` returning `not_reproduced`), runners return `(result, nil)` with `result.OK == false`; errors are reserved for invalid options, spawn/timeout failures, CLI error envelopes, or invalid JSON output.

```go
res, err := pgsim.Explore(ctx, []string{"./harness", "-scenario", "01-lost-update", "-mode", "fixed"}, pgsim.ExploreOptions{
	Upstream:    os.Getenv("DATABASE_URL"),
	ResetSQL:    "TRUNCATE accounts;",
	MaxDporRuns: pgsim.Ptr(16),
	Divergence:  pgsim.ExploreDivergenceFailFast, // or pgsim.ExploreDivergenceSkipAndContinue
})
if err != nil {
	panic(err)
}
if !res.OK {
	panic(res.Reason)
}

sweepRes, err := pgsim.Sweep(ctx, []string{"./harness", "-scenario", "04-timeout-recovery", "-mode", "fixed"}, pgsim.SweepOptions{
	Upstream:         os.Getenv("DATABASE_URL"),
	ResetSQL:         "TRUNCATE jobs;",
	FaultKinds:       []pgsim.FaultKind{pgsim.FaultKindStatementTimeout},
	IncludeTxControl: false,
})

fuzzRes, err := pgsim.Fuzz(ctx, []string{"./harness", "-scenario", "01-lost-update", "-mode", "buggy"}, pgsim.FuzzOptions{
	Upstream:      os.Getenv("DATABASE_URL"),
	ResetSQL:      "TRUNCATE accounts;",
	MaxIterations: pgsim.Ptr(32),
	TraceOut:      "/tmp/fuzz.trace",
})

shrinkRes, err := pgsim.Shrink(ctx, "/tmp/fuzz.trace", []string{"./harness", "-scenario", "01-lost-update", "-mode", "buggy"}, pgsim.ShrinkOptions{
	Upstream:    os.Getenv("DATABASE_URL"),
	ResetSQL:    "TRUNCATE accounts;",
	YieldBudget: pgsim.Ptr(16),
	TraceOut:    "/tmp/min.trace",
})
_, _, _ = sweepRes, fuzzRes, shrinkRes
```

## Tests

```sh
cd sdks/go && go vet ./... && go test -race -v ./... && GOOS=windows go vet ./...
```

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL integration tests. See [../../examples/README.md](../../examples/README.md) for runnable scenarios.
