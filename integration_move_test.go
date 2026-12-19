//go:build integration

package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// https://github.com/sethkor/s3kor/issues/119: mv in each direction moves the objects or files, and deletes only what
// it copied: a key the source prefixes stays, and an object moved onto itself or into its own prefix is refused.
func TestIntegrationMv(t *testing.T) {
	t.Parallel()
	needServer(t)

	t.Run("upload, recursive", func(t *testing.T) {
		bucket := newBucket(t, false)
		dir := localTree(t)
		s3kor(t, "mv", "-r", dir, "s3://"+bucket+"/up")
		checkObjects(t, bucket, "up/")
		var left []string
		_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				left = append(left, path)
			}
			return err
		})
		if len(left) != 0 {
			t.Errorf("files left: %q", left)
		}
	})

	t.Run("upload, one file", func(t *testing.T) {
		bucket := newBucket(t, false)
		file := filepath.Join(t.TempDir(), "one.txt")
		if err := os.WriteFile(file, []byte("one\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		res := s3kor(t, "mv", "-v", file, "s3://"+bucket+"/")
		if !strings.Contains(res.stdout, "move: "+file+" to s3://"+bucket+"/one.txt") {
			t.Errorf("printed %q, want a move line", res.stdout)
		}
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Errorf("%s still there: %v", file, err)
		}
		if got := string(getObject(t, bucket, "one.txt")); got != "one\n" {
			t.Errorf("uploaded %q", got)
		}
	})

	t.Run("download, recursive", func(t *testing.T) {
		bucket := newBucket(t, false)
		putFixture(t, bucket, "")
		dir := t.TempDir()
		s3kor(t, "mv", "-r", "s3://"+bucket+"/", dir)
		checkFiles(t, dir)
		if got := keys(t, bucket, ""); len(got) != 0 {
			t.Errorf("objects left: %q", got)
		}
	})

	t.Run("S3 to S3, recursive", func(t *testing.T) {
		src, dst := newBucket(t, false), newBucket(t, false)
		putFixture(t, src, "orig/")
		s3kor(t, "mv", "-r", "s3://"+src+"/orig/", "s3://"+dst+"/moved/")
		checkObjects(t, dst, "moved/")
		if got := keys(t, src, ""); len(got) != 0 {
			t.Errorf("objects left: %q", got)
		}
	})

	t.Run("one key, not the keys it prefixes", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObject(t, bucket, "x.txt", []byte("x\n"))
		putObject(t, bucket, "x.txt.bak", []byte("bak\n"))
		s3kor(t, "mv", "s3://"+bucket+"/x.txt", "s3://"+bucket+"/new/")
		if got, want := keys(t, bucket, ""), []string{"new/x.txt", "x.txt.bak"}; !slices.Equal(got, want) {
			t.Errorf("keys %q, want %q", got, want)
		}
	})

	t.Run("onto itself: kept, exit 1", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObject(t, bucket, "k.txt", []byte("k\n"))
		res := runS3kor(t, nil, "mv", "s3://"+bucket+"/k.txt", "s3://"+bucket+"/")
		if res.code != exitFailed {
			t.Errorf("exit %d, want %d\nstderr: %s", res.code, exitFailed, res.stderr)
		}
		if got := string(getObject(t, bucket, "k.txt")); got != "k\n" {
			t.Errorf("k.txt is %q", got)
		}
	})

	// https://github.com/sethkor/s3kor/issues/143: as aws s3 mv, a key not ending in / names the moved object, and
	// naming the source's own key is still refused.
	t.Run("one key to another: renamed", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObject(t, bucket, "dir/x.txt", []byte("x\n"))
		s3kor(t, "mv", "s3://"+bucket+"/dir/x.txt", "s3://"+bucket+"/y.txt")
		if got, want := keys(t, bucket, ""), []string{"y.txt"}; !slices.Equal(got, want) {
			t.Errorf("keys %q, want %q", got, want)
		}
	})

	t.Run("onto its own key: kept, exit 1", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObject(t, bucket, "dir/k.txt", []byte("k\n"))
		res := runS3kor(t, nil, "mv", "s3://"+bucket+"/dir/k.txt", "s3://"+bucket+"/dir/k.txt")
		if res.code != exitFailed || !strings.Contains(res.stderr, "onto itself") {
			t.Errorf("exit %d, want %d and onto itself\nstderr: %s", res.code, exitFailed, res.stderr)
		}
		if got := string(getObject(t, bucket, "dir/k.txt")); got != "k\n" {
			t.Errorf("dir/k.txt is %q", got)
		}
	})

	t.Run("download to a file name", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObject(t, bucket, "dir/d.txt", []byte("d\n"))
		out := filepath.Join(t.TempDir(), "named.txt")
		s3kor(t, "mv", "s3://"+bucket+"/dir/d.txt", out)
		if data, err := os.ReadFile(out); err != nil || string(data) != "d\n" {
			t.Errorf("%s: %q, %v", out, data, err)
		}
		if got := keys(t, bucket, ""); len(got) != 0 {
			t.Errorf("objects left: %q", got)
		}
	})

	t.Run("versioned source: the old version stays", func(t *testing.T) {
		bucket := newBucket(t, true)
		putObject(t, bucket, "v.txt", []byte("v\n"))
		s3kor(t, "mv", "s3://"+bucket+"/v.txt", "s3://"+bucket+"/moved/")
		v := versions(t, bucket)
		var kept bool
		for _, o := range v.Versions {
			kept = kept || o.Key == "v.txt"
		}
		if !kept || len(v.DeleteMarkers) != 1 {
			t.Errorf("versions %+v; want v.txt's version kept behind a delete marker", v)
		}
	})

	t.Run("without -r, a bucket or prefix is refused, exit 2", func(t *testing.T) {
		bucket := newBucket(t, false)
		putFixture(t, bucket, "")
		for _, src := range []string{"s3://" + bucket, "s3://" + bucket + "/sub/"} {
			res := runS3kor(t, nil, "mv", src, t.TempDir())
			if res.code != exitUsage {
				t.Errorf("mv %s: exit %d, want %d\nstderr: %s", src, res.code, exitUsage, res.stderr)
			}
		}
		checkObjects(t, bucket, "")
	})

	t.Run("one key that doesn't exist: exit 1", func(t *testing.T) {
		bucket := newBucket(t, false)
		putFixture(t, bucket, "")
		res := runS3kor(t, nil, "mv", "s3://"+bucket+"/no-such-key.txt", t.TempDir())
		if res.code != 1 || !strings.Contains(res.stderr, "no such object") {
			t.Errorf("exit %d, want 1 and no such object\nstderr: %s", res.code, res.stderr)
		}
		checkObjects(t, bucket, "")
	})

	// A ? is a wildcard and a # part of the key (https://github.com/sethkor/s3kor/issues/114), never read as a.txt or
	// sub as url.Parse once did: these name keys that don't exist, so nothing is moved or deleted.
	t.Run("a ? or # in the source: never another key", func(t *testing.T) {
		bucket := newBucket(t, false)
		putFixture(t, bucket, "")
		for _, args := range [][]string{
			{"mv", "s3://" + bucket + "/a.txt?x", t.TempDir()},
			{"mv", "-r", "s3://" + bucket + "/sub#x/", t.TempDir()},
			{"rm", "s3://" + bucket + "/a.txt?x"},
		} {
			if res := runS3kor(t, nil, args...); res.code != 0 {
				t.Errorf("%q: exit %d, want 0\nstderr: %s", args, res.code, res.stderr)
			}
		}
		checkObjects(t, bucket, "")
	})

	t.Run("into its own prefix: refused, exit 2", func(t *testing.T) {
		bucket := newBucket(t, false)
		putFixture(t, bucket, "a/")
		res := runS3kor(t, nil, "mv", "-r", "s3://"+bucket+"/a/", "s3://"+bucket+"/a/sub/")
		if res.code != exitUsage {
			t.Errorf("exit %d, want %d\nstderr: %s", res.code, exitUsage, res.stderr)
		}
		if w := writes(res.reqs); len(w) > 0 {
			t.Errorf("wrote %v", w)
		}
		checkObjects(t, bucket, "a/")
	})
}
