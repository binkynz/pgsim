package pgsim

import (
	"context"
	"testing"
)

// StartTestSidecar starts a ProxySidecar for t and registers t.Cleanup to close it.
// Any error returned by sidecar.Close is reported via t.Errorf.
func StartTestSidecar(t testing.TB, ctx context.Context, upstreamURL string, opts ...ProxyOption) *ProxySidecar {
	t.Helper()

	sidecar, err := StartSidecar(ctx, upstreamURL, opts...)
	if err != nil {
		t.Fatalf("start pgsim sidecar: %v", err)
	}
	t.Cleanup(func() {
		if err := sidecar.Close(); err != nil {
			t.Errorf("close pgsim sidecar: %v", err)
		}
	})
	return sidecar
}
