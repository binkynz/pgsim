//go:build linux

package pgsim

import "syscall"

func configureParentDeathSignal(attr *syscall.SysProcAttr) {
	attr.Pdeathsig = syscall.SIGTERM
}
