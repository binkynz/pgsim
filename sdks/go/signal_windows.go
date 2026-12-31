//go:build windows

package pgsim

import (
	"os"
	"os/exec"
)

func terminateProcess(proc *os.Process) error {
	return proc.Kill()
}

func configureCommandProcessGroup(_ *exec.Cmd) {}
