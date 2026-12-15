//go:build !windows

package main

import "syscall"

// errTooManyOpenFiles is the operating system's "too many open files" error (EMFILE).
var errTooManyOpenFiles error = syscall.EMFILE
