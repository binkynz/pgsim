# pgsim Go SDK

Zero-dependency Go 1.22+ SDK (`go.mod` has no external requirements) for deterministic simulation testing against real PostgreSQL. Run your normal `pgx` code through the `pgsim` proxy to control concurrency, inject faults, shrink failures, and replay redacted `.trace` files.

The SDK locates `pgsim` from an explicit path, `PGSIM_BIN`, a cached release binary, or `PATH`. `EnsureBinary` can download a verified release binary on Linux/macOS; during `0.1.0-dev` (or on Windows), build `pgsim` from source and set `PGSIM_BIN`.

## Quickstart (`StartSidecar`)

`sidecar.Worker(ctx, id)` registers a worker over Control RPC and exposes its proxied PostgreSQL URL:

```go
sidecar, err := pgsim.StartSidecar(ctx, os.Getenv("DATABASE_URL"),
	pgsim.WithSeed(42),
	pgsim.WithResetSQL("TRUNCATE items;"),
)
if err != nil {
	panic(err)
}
defer sidecar.Close()

worker, err := sidecar.Worker(ctx, pgsim.WorkerID(1))
if err != nil {
	panic(err)
}
defer worker.Done(ctx)

_ = worker.Checkpoint(ctx, "after_register")
mode, _ := pgsim.AnyChoice(ctx, worker, []string{"skip", "retry"})
_ = mode
```

In `go test`, `pgsim.StartTestSidecar` and `pgsim.ReplayDir` handle cleanup automatically via `t.Cleanup`.

## Catch, Shrink, and Replay

```go
cmd := []string{"./harness", "-scenario", "01-lost-update", "-mode", "buggy"}
upstream := os.Getenv("DATABASE_URL")

res, err := pgsim.Explore(ctx, cmd, pgsim.ExploreOptions{
	Upstream: upstream, ResetSQL: "TRUNCATE accounts;", AutoShrink: true, TraceOut: "/tmp/fail.trace",
})
if err == nil && !res.OK {
	sh, _ := pgsim.Shrink(ctx, "/tmp/fail.trace", cmd, pgsim.ShrinkOptions{
		Upstream: upstream, ResetSQL: "TRUNCATE accounts;", TraceOut: "/tmp/min.trace",
	})
	if sh.OK {
		rp, _ := pgsim.Replay(ctx, "/tmp/min.trace", cmd, pgsim.ReplayOptions{
			Upstream: upstream, ResetSQL: "TRUNCATE accounts;",
		})
		if !rp.OK {
			fmt.Println(rp.Reason)
		}
	}
}
```

`Sweep`, `Fuzz`, and `Verify` follow the same options-struct pattern.

## Writing a Harness

When launched by `pgsim explore`, `sweep`, `fuzz`, `shrink`, or `replay`, use `pgsim.FromEnv(ctx)` to register active workers and ensure clean teardown:

```go
harness, err := pgsim.FromEnv(ctx)
if err != nil {
	panic(err)
}
defer harness.Close()

err = harness.Run(ctx,
	func(ctx context.Context, w *pgsim.Worker) error { return w.Checkpoint(ctx, "start") },
	func(ctx context.Context, w *pgsim.Worker) error { return w.Checkpoint(ctx, "peer") },
)
```

## Optional Features

- **Connection pools:** Set `WithAttribution(...)` / `Attribution` (`explicit`, `dynamic_session`, or `auto_assign`) and use `worker.BindTxSQL()` / `worker.BindSessionSQL()`.
- **Virtual SQL clock:** Set `WithClockInitialUs` / `WithClockStepUs` (or `ClockInitialUs` / `ClockStepUs`), inspect or advance time with `worker.ClockNow` / `worker.AdvanceClock`, and execute `worker.VirtualClockSearchPathSQL()`. (Covers `NOW()` and `clock_timestamp()`; PostgreSQL's `CURRENT_TIMESTAMP` still reads wall clock.)
- **TLS:** Configure `WithUpstreamTLS`, `WithUpstreamCACert`, and `WithClientTLS` (or `TLSOptions` on runners).
- **External side effects:** Call `worker.ExternalStep(ctx, "charge_stripe")` and schedule faults via `WithExternalFault` / `ExternalFaults`.

See `go doc` and [`spec/protocol.md`](../../spec/protocol.md) for full option structs and wire contracts.

## Tests

```sh
cd sdks/go && go vet ./... && GOOS=windows go vet ./... && go test -race -v ./...
```

Set `PGSIM_BIN` and `PGSIM_TEST_DATABASE_URL` to enable live PostgreSQL tests. Runnable scenarios are in [../../examples/README.md](../../examples/README.md).
