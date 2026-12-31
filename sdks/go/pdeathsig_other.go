//go:build !linux && !windows

package pgsim

import "syscall"

func configureParentDeathSignal(_ *syscall.SysProcAttr) {}
