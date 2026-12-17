//go:build windows

package main

// readOpenFileLimit is 0 on Windows: it has no per-process limit like ulimit -n to read.
func readOpenFileLimit() uint64 { return 0 }
