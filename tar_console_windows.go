package main

import (
	"os"

	"golang.org/x/sys/windows"
)

// isConsole reports whether f is a console (--tar's stdout, restore's stdin). Windows' Stat can't tell a console from NUL (neither has a file ID), so
// it asks for the console mode, which only a console has.
func isConsole(f *os.File) bool {
	var mode uint32
	return windows.GetConsoleMode(windows.Handle(f.Fd()), &mode) == nil
}
