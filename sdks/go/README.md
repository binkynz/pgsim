# pgsim Go SDK

Zero-dependency Go 1.22+ SDK (`go.mod` has zero `require` entries) for deterministic simulation testing against real PostgreSQL. Run your normal `pgx` code through `pgsim proxy` / `pgsim replay` over NDJSON Control RPC to control query interleaving, inject faults, explore `any()` choices, shrink counterexamples, and replay redacted `.trace` v1 files.

Binary resolution (`ResolveBinary()`): explicit path -> `PGSIM_BIN` -> cached `<UserCacheDir>/pgsim/v<SDKVersion>/pgsim(.exe)` -> `"pgsim"`. `EnsureBinary(ctx, opts...)` downloads and SHA-256-verifies a tagged Linux/macOS (`amd64`/`arm64`) release binary on cache miss; during `0.1.0-dev` development or on Windows, build `pgsim` from source and pass `PGSIM_BIN` or `WithBinary`.

## Quickstart (`StartSidecar`, `Worker`, `ReplaySidecar`)

`StartSidecar(ctx, upstreamURL, ...)` and `ReplaySidecar(ctx, upstreamURL, tracePath, ...)` accept the upstream PostgreSQL URL string directly. `sidecar.Worker(ctx, id)` automatically registers the worker over Control RPC (matching Python and TypeScript); use `sidecar.UnregisteredWorker(id)` if you need an unregistered handle.

```go
ctx := context.Background()
upstream := os.Getenv("DATABASE_URL")

sidecar, err := pgsim.StartSidecar(ctx, upstream,
	pgsim.WithSeed(42),
	pgsim.WithResetSQL("TRUNCATE items;"),
	pgsim.WithFaultPolicy(pgsim.FaultPolicyStrict),
)
if err != nil {
	panic(err)
}
defer sidecar.Close()

worker, err := sidecar.Worker(ctx, pgsim.WorkerID(1)) // auto-registered
if err != nil {
	panic(err)
}
defer worker.Done(ctx)

_ = worker.Checkpoint(ctx, "after_register")
mode, _ := pgsim.AnyChoice(ctx, worker, []string{"skip", "retry"})
_ = mode
```

Use `pgsim.StartTestSidecar(t, ctx, upstream, opts...)` in Go tests to register `t.Cleanup`.

## Catch -> Shrink -> Replay Loop

```go
cmd := []string{"./harness", "-scenario", "01-lost-update", "-mode", "buggy"}
upstream := os.Getenv("DATABASE_URL")

res, err := pgsim.Explore(ctx, cmd, pgsim.ExploreOptions{
	Upstream:      upstream,
	SetupSQL:      "CREATE TABLE IF NOT EXISTS accounts (id int);",
	ResetSQL:      "TRUNCATE accounts;",
	MaxChoiceRuns: 1,
	MaxDporRuns:   16,
	AutoShrink:    true,
	TraceOut:      "/tmp/fail.trace",
})
if err != nil {
	panic(err)
}
if !res.OK {
	sh, err := pgsim.Shrink(ctx, "/tmp/fail.trace", cmd, pgsim.ShrinkOptions{
		Upstream: upstream,
		ResetSQL: "TRUNCATE accounts;",
		TraceOut: "/tmp/min.trace",
	})
	if err != nil {
		panic(err)
	}
	if sh.OK {
		rp, err := pgsim.Replay(ctx, "/tmp/min.trace", cmd, pgsim.ReplayOptions{
			Upstream:   upstream,
			ResetSQL:   "TRUNCATE accounts;",
			Divergence: pgsim.DivergenceStrict,
		})
		if err != nil {
			panic(err)
		}
		if !rp.OK {
			fmt.Println(rp.Reason)
		}
	}
}
```

Use `pgsim.ReplaySidecar(...)` when you want a managed streaming sidecar instead of the one-shot `pgsim.Replay(...)` runner. Use `pgsim.Verify(ctx, traceDir, cmd, opts)` (or `pgsim.ReplayDir(t, ctx, traceDir, cmd, opts)` in Go tests) to replay a directory of `.trace` v1 files in deterministic filename order. `WithSetupSQL(...)` and `WithAttribution(...)` (`AttributionModeExplicit`, `AttributionModeDynamicSession`, `AttributionModeAutoAssign`) are available for `StartSidecar` and `ReplaySidecar`, and `Attribution` is supported on all runner option structs. In `dynamic_session` mode, `worker.BindTxSQL()` and `worker.BindSessionSQL()` return `SELECT set_config('application_name', 'pgsim:<id>', true|false)` helpers to bind a pooled transaction or session.

### Virtual SQL Clock

Pass `WithClockInitialUs(us)` / `WithClockStepUs(us)` to `StartSidecar` or `ReplaySidecar`, or set `ClockInitialUs` / `ClockStepUs` on any runner option struct (`ExploreOptions`, `SweepOptions`, `FuzzOptions`, `ShrinkOptions`, `ReplayOptions`, `VerifyOptions`). `ClockInitialUs` is validated against `[MinSimTimestampMicros, MaxSimTimestampMicros]` (`0..=253_402_300_799_999_999`). Query or advance the virtual clock via `rpc.ClockNow(ctx)` / `rpc.AdvanceClock(ctx, deltaUs)` or `worker.ClockNow(ctx)` / `worker.AdvanceClock(ctx, deltaUs)` (the worker method tags `worker` on the RPC request). Execute `pgsim.VirtualClockSearchPathSQL` (also returned by `worker.VirtualClockSearchPathSQL()`) on sessions to route `NOW()` and `clock_timestamp()` to `pgsim_clock`. **Caveat:** SQL-standard `CURRENT_TIMESTAMP` binds directly to `pg_catalog.now()` inside PostgreSQL's grammar and is not virtualized by `search_path`.

### TLS

Pass `WithUpstreamTLS(mode)` (`UpstreamTLSDisabled`, `UpstreamTLSRequire`, `UpstreamTLSVerifyCA`, `UpstreamTLSVerifyFull`), `WithUpstreamCACert(path)`, and `WithClientTLS(certPath, keyPath)` to `StartSidecar` or `ReplaySidecar`, or set `TLS: pgsim.TLSOptions{...}` on any runner option struct (`ExploreOptions`, `SweepOptions`, `FuzzOptions`, `ShrinkOptions`, `ReplayOptions`, `VerifyOptions`). Validation rejects invalid modes, `UpstreamCACert` with unset/`disabled`/`require` mode, half-specified `ClientTLSCert`/`ClientTLSKey`, and empty, whitespace-only, or leading-dash paths before spawning `pgsim`.

### External Effects

Report cross-service side-effect boundaries via `worker.ExternalStep(ctx, label)` or `rpc.ExternalStep(ctx, workerID, label)`. Labels are validated against the same 1..=128 byte, zero ASCII control character rule as `CheckpointLabel` (`EffectLabel`, `ParseEffectLabel`, `ValidateEffectLabel`). The call returns `""` when execution may proceed, or an `ExternalFault` (`ExternalFaultTimeout`, `ExternalFaultUnavailable`, `ExternalFaultAmbiguousOutcome`) when a fault is injected. Schedule faults via `WithExternalFault(spec)` / `WithExternalFaults(faults...)` on `StartSidecar` or `ReplaySidecar`, or set `ExternalFaults: []string{...}` on any runner option struct (`ExploreOptions`, `SweepOptions`, `FuzzOptions`, `ShrinkOptions`, `ReplayOptions`, `VerifyOptions`); empty, whitespace-only, and leading-dash specs are rejected before spawning `pgsim`.

Positive-int option fields (`MaxDporRuns`, `MaxSteps`, `MaxChoiceRuns`, `MaxIterations`, `YieldBudget`) are plain `int` where `0` uses the CLI default and `< 0` returns an error. Pointers (`pgsim.Ptr`) are kept only where `0` is a distinct valid value (`Seed`, `MaxPreemptions`, `MaxChoiceDepth`, `InitialSeeds`, `SweepOptions.MaxFaults`, `FuzzOptions.MaxFaults`, `ClockInitialUs`, `ClockStepUs`).

## Harness (`pgsim sweep/shrink/explore/fuzz/replay`)

`pgsim.FromEnv(ctx)` parses `PGSIM_*` + `PGSIM_WORKERS`, filters active workers, pre-registers all active workers in sorted ID order before spawning goroutines, guarantees a bounded `Done`, and returns the first error.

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

All runners decode the v1 nested JSON envelope (`{"schema_version": 1, "command": ..., "outcome": ..., "duration_ms": ..., "data": {...}}`), normalized fields (`coverage_features`, `site_index`, `domain_len`), and `Outcome` as the single source of truth. On Unix, CLI subprocesses run in their own process group (`Setpgid: true`) so context cancellation sends `SIGTERM` to `-pid` and waits with `WaitDelay` to clean up child harnesses. Error URLs redact credentials, including `UserInfo`, `password`/`sslpassword` query parameters, libpq DSNs, and malformed URLs.

## Tests

```sh
cd sdks/go && go vet ./... && GOOS=windows go vet ./... && go test -race -v ./...
```

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL integration tests. See [../../examples/README.md](../../examples/README.md) for runnable scenarios.
