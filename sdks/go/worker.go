package pgsim

import (
	"context"
	"fmt"
)

// AppNamePrefix is the PostgreSQL application_name prefix identifying managed workers.
const AppNamePrefix = "pgsim:"

// VirtualClockSearchPathSQL is the session search_path override routing NOW() and
// clock_timestamp() to pgsim_clock.
//
// SQL-standard CURRENT_TIMESTAMP binds directly to pg_catalog.now() inside PostgreSQL's
// grammar and is not virtualized by search_path.
const VirtualClockSearchPathSQL = "SET search_path = pgsim_clock, \"$user\", public, pg_catalog;"

// WorkerFunc is a callback executed for a registered managed worker.
type WorkerFunc = func(context.Context, *Worker) error

// Worker represents one logical worker bound to a ControlRPCClient, optional proxy HostPort,
// and optional base proxy URL.
type Worker struct {
	id       WorkerID
	rpc      *ControlRPCClient
	proxy    HostPort
	proxyURL Endpoint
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

// NewWorkerWithURL constructs an unregistered Worker bound to rpc, proxy endpoint, and base proxyURL.
// When both proxy and proxyURL are non-zero, URL returns proxyURL rewritten for proxy and this worker's
// application_name.
func NewWorkerWithURL(id WorkerID, rpc *ControlRPCClient, proxy HostPort, proxyURL Endpoint) *Worker {
	return &Worker{
		id:       id,
		rpc:      rpc,
		proxy:    proxy,
		proxyURL: proxyURL,
	}
}

// ID returns the numeric worker identifier.
func (w *Worker) ID() WorkerID { return w.id }

// ApplicationName returns the canonical PostgreSQL application_name for this worker.
func (w *Worker) ApplicationName() string { return w.id.ApplicationName() }

// BindTxSQL returns SQL that binds the current transaction to this worker for dynamic_session attribution.
func (w *Worker) BindTxSQL() string {
	return fmt.Sprintf("SELECT set_config('application_name', '%s', true)", w.ApplicationName())
}

// BindSessionSQL returns SQL that binds the current session to this worker for dynamic_session attribution.
func (w *Worker) BindSessionSQL() string {
	return fmt.Sprintf("SELECT set_config('application_name', '%s', false)", w.ApplicationName())
}

// VirtualClockSearchPathSQL returns the session search_path override routing NOW() and
// clock_timestamp() to pgsim_clock.
//
// SQL-standard CURRENT_TIMESTAMP binds directly to pg_catalog.now() inside PostgreSQL's
// grammar and is not virtualized by search_path.
func (w *Worker) VirtualClockSearchPathSQL() string {
	return VirtualClockSearchPathSQL
}

// Proxy returns the configured proxy HostPort, or the zero value if unset.
func (w *Worker) Proxy() HostPort { return w.proxy }

// URL returns the proxy connection URL string rewritten for this worker's proxy endpoint and
// application_name, or "" if constructed without a proxy endpoint or base proxy URL.
func (w *Worker) URL() string {
	if w.proxy.IsZero() || w.proxyURL.IsZero() {
		return ""
	}
	return w.proxyURL.Rewrite(w.proxy, w.id.ApplicationName()).String()
}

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

// Checkpoint validates label and records a non-secret developer checkpoint for this worker.
func (w *Worker) Checkpoint(ctx context.Context, label string) error {
	parsed, err := ParseCheckpointLabel(label)
	if err != nil {
		return err
	}
	return w.rpc.Checkpoint(ctx, w.id, parsed)
}

// ExternalStep validates label and notifies the broker of a cross-service external side-effect
// step for this worker. Returns an empty ExternalFault ("") when no fault is injected.
func (w *Worker) ExternalStep(ctx context.Context, label string) (ExternalFault, error) {
	if err := ValidateEffectLabel(label); err != nil {
		return "", err
	}
	return w.rpc.ExternalStep(ctx, w.id, label)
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

// ClockNow queries the current virtual clock timestamp in microseconds since the Unix epoch.
func (w *Worker) ClockNow(ctx context.Context) (int64, error) {
	return w.rpc.ClockNow(ctx)
}

// AdvanceClock advances the virtual clock by deltaUs microseconds attributed to this worker
// and returns the updated timestamp in microseconds since the Unix epoch.
func (w *Worker) AdvanceClock(ctx context.Context, deltaUs uint64) (int64, error) {
	id := w.id
	return w.rpc.advanceClock(ctx, &id, deltaUs)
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
