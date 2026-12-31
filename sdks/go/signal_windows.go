//go:build windows

package pgsim

import (
	"os"
	"os/exec"
	"time"
)

func terminateProcess(proc *os.Process) error {
	if proc == nil {
		return os.ErrProcessDone
	}
	return proc.Kill()
}

func killProcess(proc *os.Process) error {
	if proc == nil {
		return os.ErrProcessDone
	}
	return proc.Kill()
}

func reapProcessGroup(_ int, _ time.Duration) {}

func configureCommandProcessGroup(_ *exec.Cmd) {}
