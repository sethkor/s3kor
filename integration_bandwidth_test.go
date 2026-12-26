//go:build integration

package main

import (
	"bytes"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// https://github.com/sethkor/s3kor/issues/370: --max-bandwidth holds a whole run to its rate, with the content (and so the
// signature, checksums and lengths, which the server checks) as it should be. Only the least time is checked: a busy
// runner can always take longer.
func TestIntegrationMaxBandwidth(t *testing.T) {
	t.Parallel()
	needServer(t)
	const rate, size = 4 << 20, 12 << 20 // 3 seconds each way
	bucket := newBucket(t, false)
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(rand.Uint32()) //nolint:gosec // test data
	}
	atLeast := func(t *testing.T, what string, args ...string) result {
		t.Helper()
		start := time.Now()
		res := s3kor(t, append(args, "--max-bandwidth", "4MB/s")...)
		if took := time.Since(start); took < size/rate*time.Second-2*bandwidthBurst {
			t.Errorf("%s took %v, want at least about %v", what, took, size/rate*time.Second)
		}
		return res
	}
	checkFiles := func(t *testing.T, dir string) {
		t.Helper()
		var got []byte
		for _, name := range []string{"big", "small0", "small1", "small2", "small3", "small4", "small5"} {
			b, err := os.ReadFile(filepath.Join(dir, "p", name))
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, b...)
		}
		if !bytes.Equal(got, data) {
			t.Errorf("the files in %s aren't what was uploaded", dir)
		}
	}

	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "big"), data[:size/2], 0o600); err != nil { // in parts
		t.Fatal(err)
	}
	for i := range 6 { // each in one PutObject
		part := data[size/2+i<<20:][:1<<20]
		if err := os.WriteFile(filepath.Join(src, "small"+strconv.Itoa(i)), part, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	uri, down := "s3://"+bucket+"/p", t.TempDir()
	atLeast(t, "the upload", "sync", src, uri)
	atLeast(t, "the download", "cp", "-r", uri+"/", down)
	checkFiles(t, down)

	// A list's keys are read first, and their downloads share the limit just the same.
	list, listed := filepath.Join(t.TempDir(), "keys"), t.TempDir()
	if err := os.WriteFile(list, []byte("big\nsmall0\nsmall1\nsmall2\nsmall3\nsmall4\nsmall5\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	atLeast(t, "the download of a list", "cp", "--files-from", list, uri+"/", listed)
	checkFiles(t, listed)

	putObject(t, bucket, "whole", data)
	if res := atLeast(t, "cat", "cat", "s3://"+bucket+"/whole"); res.stdout != string(data) {
		t.Errorf("cat wrote %d bytes, not the object", len(res.stdout))
	}
}
