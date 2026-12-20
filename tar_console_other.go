//go:build !windows

package main

import "os"

// isConsole reports whether f is a terminal: a character device other than the null device (--tar's stdout,
// restore's stdin). Checked without a terminal library, so another character device counts too: a tape on stdout,
// whose path --tar can take instead.
func isConsole(f *os.File) bool {
	info, err := f.Stat()
	if err != nil || info.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	null, err := os.Stat(os.DevNull)
	return err != nil || !os.SameFile(info, null)
}
