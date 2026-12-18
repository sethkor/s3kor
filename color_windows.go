//go:build windows

package main

import (
	"os"

	"golang.org/x/sys/windows"
)

// ansiCapable reports whether the console f shows ANSI colour escapes. It turns on virtual terminal processing,
// which Windows Terminal has on already and a classic console (conhost, cmd.exe) has off, where escapes show as
// ←[32m. A console that refuses it (older than Windows 10 1511) gets no colour.
func ansiCapable(f *os.File) bool {
	h := windows.Handle(f.Fd())
	var mode uint32
	if windows.GetConsoleMode(h, &mode) != nil {
		return false // not a console: a terminal emulator's pipe, such as mintty's, gets no colour
	}
	if mode&windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING != 0 {
		return true
	}
	return windows.SetConsoleMode(h, mode|windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING) == nil
}
