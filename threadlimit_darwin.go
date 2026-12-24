package main

import "syscall"

// readThreadLimit is the most threads macOS allows a process (kern.num_taskthreads), or 0 if it can't be read. It
// differs between Macs: 4,096 on one, 2,048 on another.
func readThreadLimit() int {
	n, err := syscall.SysctlUint32("kern.num_taskthreads")
	if err != nil {
		return 0
	}
	return int(n)
}
