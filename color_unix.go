//go:build !windows

package main

import "os"

// ansiCapable reports whether the terminal f shows ANSI colour escapes. Every Unix terminal does.
func ansiCapable(*os.File) bool { return true }
