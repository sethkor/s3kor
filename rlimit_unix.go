//go:build !windows

package main

import "syscall"

// readOpenFileLimit is the process's soft limit on open files (ulimit -n), or 0 if it can't be read or is unlimited. Go
// raises the soft limit to the hard one when a program starts (on macOS, to kern.maxfilesperproc), so this is the
// raised value, not the shell's.
func readOpenFileLimit() uint64 {
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		return 0
	}
	if uint64(lim.Cur) >= 1<<31 { // RLIM_INFINITY, or as good as
		return 0
	}
	return uint64(lim.Cur)
}
