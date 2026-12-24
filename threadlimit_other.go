//go:build !darwin

package main

// readThreadLimit is 0 except on macOS, the only system where the connections are capped by it (maxConnections).
func readThreadLimit() int { return 0 }
