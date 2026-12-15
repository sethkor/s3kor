//go:build windows

package main

import "syscall"

// errTooManyOpenFiles is Windows' ERROR_TOO_MANY_OPEN_FILES (4), which it returns where Unix returns EMFILE.
var errTooManyOpenFiles error = syscall.Errno(4)
