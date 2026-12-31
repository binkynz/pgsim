package pgsim

import (
	"context"
	"fmt"
	"strings"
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

// ReplayDir runs Verify against traceDir, fails t if Verify returns an error or any trace fails,
// and returns the parsed VerifyResult when all traces pass.
func ReplayDir(t testing.TB, ctx context.Context, traceDir string, cmd []string, opts VerifyOptions) VerifyResult {
	t.Helper()

	res, err := Verify(ctx, traceDir, cmd, opts)
	if err != nil {
		t.Fatalf("pgsim verify %s: %v", traceDir, err)
	}
	if !res.OK {
		t.Fatalf("%s", formatVerifyFailure(traceDir, res))
	}
	return res
}

func formatVerifyFailure(traceDir string, res VerifyResult) string {
	var details []string
	for _, entry := range res.Results {
		if entry.Passed() {
			continue
		}
		head := fmt.Sprintf("%s (%s)", entry.Name, entry.Status)
		if entry.Reason != "" {
			head = fmt.Sprintf("%s: %s", head, entry.Reason)
		}
		var extras []string
		if entry.HarnessExitCode != nil {
			extras = append(extras, fmt.Sprintf("exit_code=%d", *entry.HarnessExitCode))
		}
		if tail := strings.TrimSpace(entry.HarnessStderrTail); tail != "" {
			extras = append(extras, fmt.Sprintf("stderr=%q", tail))
		}
		if tail := strings.TrimSpace(entry.HarnessStdoutTail); tail != "" {
			extras = append(extras, fmt.Sprintf("stdout=%q", tail))
		}
		if len(extras) > 0 {
			head = fmt.Sprintf("%s [%s]", head, strings.Join(extras, ", "))
		}
		details = append(details, head)
	}
	if len(details) > 0 {
		return fmt.Sprintf("pgsim verify %s failed (%d/%d passed, exit %d): %s", traceDir, res.PassedCount, res.TracesReplayed, res.ExitCode, strings.Join(details, "; "))
	}
	return fmt.Sprintf("pgsim verify %s failed (%d/%d passed, exit %d)", traceDir, res.PassedCount, res.TracesReplayed, res.ExitCode)
}
