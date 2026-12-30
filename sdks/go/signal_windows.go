//go:build windows

package pgsim

import "os"

func terminateProcess(proc *os.Process) error {
	return proc.Kill()
}
