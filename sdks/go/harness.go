package pgsim

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"
)

// DefaultDoneTimeout bounds best-effort worker Done RPC calls during RunWorkers teardown.
const DefaultDoneTimeout = 5 * time.Second

// Harness connects to an active pgsim proxy described by a parsed HarnessEnv.
type Harness struct {
	rpc *ControlRPCClient
	env HarnessEnv
}

// DialHarness connects to the Control RPC server specified by env.
func DialHarness(ctx context.Context, env HarnessEnv, opts ...RPCOption) (*Harness, error) {
	if env.rpcAddr.IsZero() {
		return nil, fmt.Errorf("%w: missing PGSIM_RPC_ADDR", ErrInvalidEnv)
	}
	rpc, err := DialControlRPC(ctx, env.rpcAddr, opts...)
	if err != nil {
		return nil, err
	}
	return &Harness{
		rpc: rpc,
		env: env,
	}, nil
}

// FromEnv parses PGSIM_* variables from os.LookupEnv and connects to the Control RPC server.
func FromEnv(ctx context.Context, opts ...RPCOption) (*Harness, error) {
	return FromEnvWithLookup(ctx, os.LookupEnv, opts...)
}

// FromEnvWithLookup is like FromEnv but reads environment variables via lookup.
func FromEnvWithLookup(ctx context.Context, lookup func(string) (string, bool), opts ...RPCOption) (*Harness, error) {
	env, err := ParseHarnessEnv(lookup)
	if err != nil {
		return nil, err
	}
	return DialHarness(ctx, env, opts...)
}

// RPC returns the owned ControlRPCClient.
func (h *Harness) RPC() *ControlRPCClient { return h.rpc }

// Env returns the parsed HarnessEnv.
func (h *Harness) Env() HarnessEnv { return h.env }

// RPCAddr returns the Control RPC listener address.
func (h *Harness) RPCAddr() HostPort { return h.env.rpcAddr }

// ProxyAddr returns the PostgreSQL proxy listener address.
func (h *Harness) ProxyAddr() HostPort { return h.env.proxyAddr }

// UpstreamURL returns the original upstream PostgreSQL endpoint.
func (h *Harness) UpstreamURL() Endpoint { return h.env.upstreamURL }

// ProxyURL returns the rewritten PostgreSQL proxy endpoint.
func (h *Harness) ProxyURL() Endpoint { return h.env.proxyURL }

// RunIndex returns the zero-based run index.
func (h *Harness) RunIndex() int { return h.env.runIndex }

// Phase returns the execution phase label.
func (h *Harness) Phase() string { return h.env.phase }

// Workers returns the active worker filter.
func (h *Harness) Workers() WorkerFilter { return h.env.workers }

// Close closes the owned ControlRPCClient.
func (h *Harness) Close() error {
	if h.rpc == nil {
		return nil
	}
	return h.rpc.Close()
}

// IsWorkerActive reports whether id should run under the current PGSIM_WORKERS filter.
func (h *Harness) IsWorkerActive(id WorkerID) bool {
	return h.env.workers.Allows(id)
}

// Worker constructs an unregistered Worker bound to this harness's proxy and RPC client.
func (h *Harness) Worker(id WorkerID) *Worker {
	return NewWorker(id, h.rpc, h.env.proxyAddr)
}

// RunWorkers registers and runs all active handlers concurrently, honoring PGSIM_WORKERS,
// guaranteeing a bounded Done call for each registered worker, and returning the first error.
func (h *Harness) RunWorkers(ctx context.Context, handlers map[WorkerID]func(context.Context, *Worker) error) error {
	active := make([]WorkerID, 0, len(handlers))
	for id := range handlers {
		if h.IsWorkerActive(id) {
			active = append(active, id)
		}
	}
	if len(active) == 0 {
		return nil
	}
	slices.Sort(active)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	for _, id := range active {
		fn := handlers[id]
		wg.Add(1)
		go func(workerID WorkerID, cb func(context.Context, *Worker) error) {
			defer wg.Done()

			w := h.Worker(workerID)
			if err := w.Register(ctx); err != nil {
				recordErr(err)
				return
			}
			defer func() {
				doneCtx, doneCancel := context.WithTimeout(context.Background(), DefaultDoneTimeout)
				defer doneCancel()
				_ = w.Done(doneCtx)
			}()

			recordErr(cb(ctx, w))
		}(id, fn)
	}

	wg.Wait()
	return firstErr
}
