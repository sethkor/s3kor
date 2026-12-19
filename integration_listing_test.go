//go:build integration

package main

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestIntegrationParallelListing covers listing folders in parallel (issue 188): a bucket of several folders of over
// 1,000 keys each, so the first page is truncated and spans one folder. cp and du list it by folder, every key once;
// ls lists it one page at a time, in key order.
func TestIntegrationParallelListing(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)

	const perFolder = 1100
	folders := []string{"alpha", "beta", "gamma"}
	src := t.TempDir()
	for _, f := range folders {
		if err := os.MkdirAll(filepath.Join(src, f), 0o755); err != nil {
			t.Fatal(err)
		}
		for i := range perFolder {
			if err := os.WriteFile(filepath.Join(src, f, fmt.Sprintf("%04d", i)), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, name := range []string{"top1", "top2"} { // keys at the top level, beside the folders
		if err := os.WriteFile(filepath.Join(src, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s3kor(t, "cp", "-r", "-q", src, "s3://"+bucket+"/")
	want := keys(t, bucket, "") // as the aws CLI lists them
	if len(want) != len(folders)*perFolder+2 {
		t.Fatalf("uploaded %d keys, want %d", len(want), len(folders)*perFolder+2)
	}

	// delimited counts the listings with a "/" delimiter: a parallel listing makes one, then lists each folder.
	delimited := func(res result) int {
		n := 0
		for _, r := range res.reqs {
			if r.query.Get("list-type") == "2" && r.query.Get("delimiter") == "/" {
				n++
			}
		}
		return n
	}

	t.Run("du", func(t *testing.T) {
		res := s3kor(t, "du", "s3://"+bucket)
		if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w {
			t.Errorf("du:\n%s\nwant\n%s", res.stdout, w)
		}
		if delimited(res) != 1 {
			t.Errorf("du made %d delimited listings, want 1: it lists the folders in parallel", delimited(res))
		}
	})

	t.Run("cp -r: every key once", func(t *testing.T) {
		dst := t.TempDir()
		res := s3kor(t, "cp", "-r", "-q", "s3://"+bucket+"/", dst)
		var got []string
		err := filepath.WalkDir(dst, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			rel, err := filepath.Rel(dst, path)
			got = append(got, filepath.ToSlash(rel))
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("copied %d files, want the bucket's %d keys", len(got), len(want))
		}
		if delimited(res) != 1 {
			t.Errorf("cp made %d delimited listings, want 1: it lists the folders in parallel", delimited(res))
		}
	})

	t.Run("ls keeps key order", func(t *testing.T) {
		res := s3kor(t, "ls", "s3://"+bucket+"/")
		var got []string
		for line := range strings.Lines(res.stdout) {
			if f := strings.Fields(line); len(f) > 0 {
				got = append(got, f[len(f)-1])
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("ls listed %d keys, want the bucket's %d in key order", len(got), len(want))
		}
		if delimited(res) != 0 {
			t.Errorf("ls made %d delimited listings, want none: it lists one page at a time", delimited(res))
		}
	})
}
