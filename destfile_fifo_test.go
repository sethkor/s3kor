//go:build !windows

package main

import (
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// A download to a named pipe writes into it: nothing is put in its place.
func TestDownloadToNamedPipe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pipe")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Skip("no named pipes here:", err)
	}
	r, err := os.OpenFile(path, os.O_RDWR, 0) // read and write, so that opening it waits for no one
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	if _, err := cpInto(t, sizedObjectsStub(map[string]int64{"f": 10}), "s3://bucket/f", path); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Lstat(path); err != nil || info.Mode()&fs.ModeNamedPipe == 0 {
		t.Fatalf("the pipe is now %v (%v)", info, err)
	}
	var n int
	waitOrFail(t, func() { n, err = io.ReadFull(r, make([]byte, 10)) })
	if err != nil {
		t.Errorf("read %d bytes (%v), want the object's 10", n, err)
	}
}
