//go:build !windows

package pgsim

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"
)

const processGroupPollInterval = 20 * time.Millisecond

func signalProcessGroup(pid int, sig syscall.Signal) error {
	if pid <= 0 {
		return os.ErrProcessDone
	}
	if err := syscall.Kill(-pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

func terminateProcess(proc *os.Process) error {
	if proc == nil {
		return os.ErrProcessDone
	}
	return signalProcessGroup(proc.Pid, syscall.SIGTERM)
}

func killProcess(proc *os.Process) error {
	if proc == nil {
		return os.ErrProcessDone
	}
	return signalProcessGroup(proc.Pid, syscall.SIGKILL)
}

func isProcessGroupAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(-pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func escalateProcessGroupCancel(grace time.Duration, send func(syscall.Signal) error, isAlive func() bool) error {
	if err := send(syscall.SIGTERM); err != nil {
		return err
	}
	if !isAlive() {
		return nil
	}
	if grace > 0 {
		deadline := time.Now().Add(grace)
		for time.Now().Before(deadline) {
			remaining := time.Until(deadline)
			sleep := processGroupPollInterval
			if remaining < sleep {
				sleep = remaining
			}
			time.Sleep(sleep)
			if !isAlive() {
				return nil
			}
		}
	}
	return send(syscall.SIGKILL)
}

func reapProcessGroup(pid int, grace time.Duration) {
	if !isProcessGroupAlive(pid) {
		return
	}
	if grace <= 0 {
		_ = signalProcessGroup(pid, syscall.SIGKILL)
		return
	}
	_ = escalateProcessGroupCancel(
		grace,
		func(sig syscall.Signal) error { return signalProcessGroup(pid, sig) },
		func() bool { return isProcessGroupAlive(pid) },
	)
}

func configureCommandProcessGroup(cmd *exec.Cmd) {
	configureCommandProcessGroupWithGrace(cmd, defaultTerminateGrace)
}

func configureCommandProcessGroupWithGrace(cmd *exec.Cmd, grace time.Duration) {
	attr := &syscall.SysProcAttr{Setpgid: true}
	configureParentDeathSignal(attr)
	cmd.SysProcAttr = attr
	cmd.WaitDelay = grace
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		pid := cmd.Process.Pid
		return escalateProcessGroupCancel(
			grace,
			func(sig syscall.Signal) error { return signalProcessGroup(pid, sig) },
			func() bool { return isProcessGroupAlive(pid) },
		)
	}
}
