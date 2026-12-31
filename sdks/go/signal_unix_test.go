//go:build !windows

package pgsim

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestEscalateProcessGroupCancel(t *testing.T) {
	t.Run("escalates_to_sigkill_after_grace", func(t *testing.T) {
		var signals []syscall.Signal
		start := time.Now()
		grace := 60 * time.Millisecond
		err := escalateProcessGroupCancel(
			grace,
			func(sig syscall.Signal) error {
				signals = append(signals, sig)
				return nil
			},
			func() bool { return true },
		)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(signals) != 2 || signals[0] != syscall.SIGTERM || signals[1] != syscall.SIGKILL {
			t.Fatalf("signals = %v, want [SIGTERM SIGKILL]", signals)
		}
		if elapsed < grace {
			t.Fatalf("elapsed = %v, expected >= grace %v", elapsed, grace)
		}
	})

	t.Run("returns_early_without_sigkill_when_exited", func(t *testing.T) {
		var signals []syscall.Signal
		checks := 0
		err := escalateProcessGroupCancel(
			500*time.Millisecond,
			func(sig syscall.Signal) error {
				signals = append(signals, sig)
				return nil
			},
			func() bool {
				checks++
				return checks < 2
			},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(signals) != 1 || signals[0] != syscall.SIGTERM {
			t.Fatalf("signals = %v, want [SIGTERM]", signals)
		}
	})
}

func TestRunCLICommandCancelEscalatesToSIGKILL(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "grandchild.pid")
	script := filepath.Join(dir, "ignore_term.sh")
	body := fmt.Sprintf(`#!/bin/sh
trap '' TERM
(trap '' TERM; sleep 30) &
echo "$!" > "%s"
while true; do sleep 1; done
`, pidFile)
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, _, err := runCLICommand(ctx, "explore", script, "", []string{}, nil)
		done <- err
	}()

	deadline := time.Now().Add(3 * time.Second)
	var pidBytes []byte
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(pidFile)
		if err == nil && strings.TrimSpace(string(data)) != "" {
			pidBytes = data
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(pidBytes) == 0 {
		cancel()
		t.Fatal("grandchild pid file was not written")
	}

	var grandchildPID int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(pidBytes)), "%d", &grandchildPID); err != nil {
		cancel()
		t.Fatalf("parse grandchild pid %q: %v", string(pidBytes), err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(grandchildPID, syscall.SIGKILL)
	})

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("runCLICommand err = %v, want context.Canceled", err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("runCLICommand did not escalate to SIGKILL after context cancel")
	}

	reapDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(reapDeadline) {
		if runtime.GOOS == "linux" {
			if _, statErr := os.Stat(fmt.Sprintf("/proc/%d", grandchildPID)); statErr != nil {
				return
			}
		} else if err := syscall.Kill(grandchildPID, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("grandchild pid %d still alive after SIGKILL escalation", grandchildPID)
}

func TestRunCLICommandReapsGrandchildAfterNormalLeaderExit(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "grandchild.pid")
	script := filepath.Join(dir, "exit_with_gc.sh")
	body := fmt.Sprintf(`#!/bin/sh
(trap '' TERM; exec sleep 30) </dev/null >/dev/null 2>&1 &
echo "$!" > "%s"
sleep 0.05
exit 0
`, pidFile)
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	_, _, code, err := runCLICommand(context.Background(), "explore", script, "", []string{}, nil)
	if err != nil {
		t.Fatalf("runCLICommand unexpected err: %v", err)
	}
	if code != 0 {
		t.Fatalf("exitCode = %d, want 0", code)
	}

	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("ReadFile grandchild pid: %v", err)
	}
	var grandchildPID int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &grandchildPID); err != nil {
		t.Fatalf("parse grandchild pid %q: %v", string(data), err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(grandchildPID, syscall.SIGKILL)
	})

	reapDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(reapDeadline) {
		if runtime.GOOS == "linux" {
			if _, statErr := os.Stat(fmt.Sprintf("/proc/%d", grandchildPID)); statErr != nil {
				return
			}
		} else if err := syscall.Kill(grandchildPID, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("grandchild pid %d survived normal leader exit", grandchildPID)
}
