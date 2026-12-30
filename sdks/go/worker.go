package pgsim

import (
	"context"
	"fmt"
)

// AppNamePrefix is the PostgreSQL application_name prefix identifying managed workers.
const AppNamePrefix = "pgsim:"

// Worker represents one logical worker bound to a ControlRPCClient and optional proxy HostPort.
type Worker struct {
	id    WorkerID
	rpc   *ControlRPCClient
	proxy HostPort
}

// NewWorker constructs an unregistered Worker bound to rpc and an optional proxy endpoint.
// Pass a zero HostPort when no proxy endpoint is associated with this worker.
func NewWorker(id WorkerID, rpc *ControlRPCClient, proxy HostPort) *Worker {
	return &Worker{
		id:    id,
		rpc:   rpc,
		proxy: proxy,
	}
}

// ID returns the numeric worker identifier.
func (w *Worker) ID() WorkerID { return w.id }

// ApplicationName returns the canonical PostgreSQL application_name for this worker.
func (w *Worker) ApplicationName() string { return w.id.ApplicationName() }

// Proxy returns the configured proxy HostPort, or the zero value if unset.
func (w *Worker) Proxy() HostPort { return w.proxy }

// ConnectionURL rewrites base to route through the proxy with this worker's application_name.
func (w *Worker) ConnectionURL(base Endpoint) (Endpoint, error) {
	if w.proxy.IsZero() {
		return Endpoint{}, fmt.Errorf("worker %d: %w", w.id, ErrNoProxyEndpoint)
	}
	return base.Rewrite(w.proxy, w.ApplicationName()), nil
}

// Register registers this worker with the broker.
func (w *Worker) Register(ctx context.Context) error {
	return w.rpc.Register(ctx, w.id)
}

// Checkpoint records a validated non-secret developer checkpoint for this worker.
func (w *Worker) Checkpoint(ctx context.Context, label CheckpointLabel) error {
	return w.rpc.Checkpoint(ctx, w.id, label)
}

// Parked marks this worker temporarily parked outside the database.
func (w *Worker) Parked(ctx context.Context) error {
	return w.rpc.Parked(ctx, w.id)
}

// Unparked marks this worker runnable again.
func (w *Worker) Unparked(ctx context.Context) error {
	return w.rpc.Unparked(ctx, w.id)
}

// Done marks this worker finished, releasing any locks it held.
func (w *Worker) Done(ctx context.Context) error {
	return w.rpc.Done(ctx, w.id)
}

// AnyRange returns a deterministic integer in the half-open range [start, stop).
func (w *Worker) AnyRange(ctx context.Context, start, stop int) (int, error) {
	base, domain, err := NewChoiceRange(start, stop)
	if err != nil {
		return 0, err
	}
	offset, err := w.rpc.Choose(ctx, w.id, domain)
	if err != nil {
		return 0, err
	}
	return base + offset, nil
}

// AnyChoice returns a deterministic element from a non-empty slice options.
func AnyChoice[T any](ctx context.Context, w *Worker, options []T) (T, error) {
	var zero T
	domain, err := NewChoiceDomain(len(options))
	if err != nil {
		return zero, err
	}
	idx, err := w.rpc.Choose(ctx, w.id, domain)
	if err != nil {
		return zero, err
	}
	return options[idx], nil
}
