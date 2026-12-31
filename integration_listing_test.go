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
// ls lists it by key range, in key order.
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

	t.Run("many small folders after a big one", func(t *testing.T) {
		// d/big/ of 1,100 keys, then 60 one-key folders with keys at the level between them: the listing goes down
		// into d/ and lists folders alongside the serial listing, on this server's key order. The serial listing,
		// which never waits for them, makes no more requests than a plain one would.
		bucket := newBucket(t, false)
		src := t.TempDir()
		write := func(name string) {
			path := filepath.Join(src, filepath.FromSlash(name))
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		for i := range 1100 {
			write(fmt.Sprintf("d/big/%04d", i))
		}
		for i := range 60 {
			write(fmt.Sprintf("d/t%03d/x", i))
			if i%10 == 5 {
				write(fmt.Sprintf("d/t%03dk", i))
			}
		}
		write("zz-readme") // beside d/, after every key under it: the serial listing must never jump past it
		s3kor(t, "cp", "-r", "-q", src, "s3://"+bucket+"/")
		want := keys(t, bucket, "")

		res := s3kor(t, "du", "s3://"+bucket)
		if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w {
			t.Errorf("du:\n%s\nwant\n%s", res.stdout, w)
		}
		serial := 0 // the serial listing's requests: the bucket's top, no delimiter
		for _, r := range res.reqs {
			if r.query.Get("list-type") == "2" && r.query.Get("delimiter") == "" && r.query.Get("prefix") == "" {
				serial++
			}
		}
		if plain := (len(want) + 999) / 1000; serial > plain {
			t.Errorf("du's serial listing made %d requests, more than the %d of a plain one", serial, plain)
		}

		dst := t.TempDir()
		s3kor(t, "cp", "-r", "-q", "s3://"+bucket+"/", dst)
		if got := localKeys(t, dst); !slices.Equal(got, want) {
			t.Errorf("copied %d files, want the bucket's %d keys", len(got), len(want))
		}
	})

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
		if got := localKeys(t, dst); !slices.Equal(got, want) {
			t.Errorf("copied %d files, want the bucket's %d keys", len(got), len(want))
		}
		if delimited(res) != 1 {
			t.Errorf("cp made %d delimited listings, want 1: it lists the folders in parallel", delimited(res))
		}
	})

	t.Run("--no-parallel-listing: one page at a time, every key once", func(t *testing.T) {
		res := s3kor(t, "du", "--no-parallel-listing", "s3://"+bucket)
		if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w {
			t.Errorf("du:\n%s\nwant\n%s", res.stdout, w)
		}
		if delimited(res) != 0 {
			t.Errorf("du made %d delimited listings, want none", delimited(res))
		}
		dst := t.TempDir()
		res = s3kor(t, "sync", "-q", "--no-parallel-listing", "s3://"+bucket+"/", dst)
		if got := localKeys(t, dst); !slices.Equal(got, want) {
			t.Errorf("sync copied %d files, want the bucket's %d keys", len(got), len(want))
		}
		if delimited(res) != 0 {
			t.Errorf("sync made %d delimited listings, want none", delimited(res))
		}
	})

	t.Run("ls --folders lists one level, in one request", func(t *testing.T) {
		res := s3kor(t, "ls", "--folders", "s3://"+bucket+"/")
		if w := "alpha/\nbeta/\ngamma/\ntop1\ntop2\n"; res.stdout != w {
			t.Errorf("listed\n%s\nwant\n%s", res.stdout, w)
		}
		if n := delimited(res); n != 1 || len(res.reqs) != 1 {
			t.Errorf("%d requests, %d with a delimiter; want one, with it: %v", len(res.reqs), n, res.reqs)
		}
	})

	for _, flag := range []string{"--parallel-listing", "--no-parallel-listing"} {
		res := s3kor(t, "ls", flag, "s3://"+bucket+"/")
		var got []string
		for line := range strings.Lines(res.stdout) {
			if f := strings.Fields(line); len(f) > 0 {
				got = append(got, f[len(f)-1])
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("ls %s listed %d keys, want the bucket's %d in key order", flag, len(got), len(want))
		}
		if parallel := flag == "--parallel-listing"; delimited(res) > 0 != parallel {
			t.Errorf("ls %s made %d delimited listings, to split at the folders: want some %v", flag, delimited(res), parallel)
		}
	}
}

// TestIntegrationFlatListing: a flat key space listed by key range (https://github.com/sethkor/s3kor/issues/188) on
// this server's key order: 3,300 keys in one level, in names of several shapes, some not ASCII (oddKeys), so its first two
// pages are full and more follow. du, cp -r, compare and rm -r must each see every key once; ls in key order.
func TestIntegrationFlatListing(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	want := oddKeys(3300)
	src := t.TempDir()
	for _, k := range want {
		if err := os.WriteFile(filepath.Join(src, k), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s3kor(t, "cp", "-r", "-q", src, "s3://"+bucket+"/")
	if got := keys(t, bucket, ""); !slices.Equal(got, want) {
		t.Fatalf("uploaded %d keys, want %d", len(got), len(want))
	}
	ranges := func(res result) int { // the listings from a start-after
		n := 0
		for _, r := range res.reqs {
			if r.query.Get("list-type") == "2" && r.query.Get("start-after") != "" {
				n++
			}
		}
		return n
	}

	res := s3kor(t, "du", "s3://"+bucket)
	if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w {
		t.Errorf("du:\n%s\nwant\n%s", res.stdout, w)
	}
	if ranges(res) == 0 {
		t.Error("du listed nothing from a start-after; want key ranges listed at once")
	}
	res = s3kor(t, "du", "--no-parallel-listing", "s3://"+bucket)
	if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w || ranges(res) != 0 {
		t.Errorf("du --no-parallel-listing, %d requests from a start-after:\n%s\nwant none, and\n%s", ranges(res), res.stdout, w)
	}
	for _, flag := range []string{"--parallel-listing", "--no-parallel-listing"} {
		res = s3kor(t, "ls", flag, "s3://"+bucket+"/")
		if got := strings.Split(strings.TrimSuffix(res.stdout, "\n"), "\n"); !slices.Equal(got, want) {
			t.Errorf("ls %s listed %d keys, want the bucket's %d in key order", flag, len(got), len(want))
		}
		if parallel := flag == "--parallel-listing"; ranges(res) > 0 != parallel {
			t.Errorf("ls %s made %d requests from a start-after, want some: %v", flag, ranges(res), parallel)
		}
	}
	res = s3kor(t, "ls", "--folders", "s3://"+bucket+"/") // a level of several pages, none of it folders
	if got := strings.Split(strings.TrimSuffix(res.stdout, "\n"), "\n"); !slices.Equal(got, want) {
		t.Errorf("ls --folders listed %d keys, want the bucket's %d in key order", len(got), len(want))
	}
	// A pattern of one level (https://github.com/sethkor/s3kor/issues/391) lists that level alone, by key range too.
	putObject(t, bucket, "IMG_00500/below", []byte("x"))
	putObject(t, bucket, "zz/below", []byte("x"))
	res = s3kor(t, "du", "s3://"+bucket+"/*")
	if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w {
		t.Errorf("du of *:\n%s\nwant\n%s", res.stdout, w)
	}
	for _, r := range res.reqs {
		if r.query.Get("list-type") == "2" && r.query.Get("delimiter") != "/" {
			t.Errorf("du of * listed below its level: %v", r.query)
		}
	}
	if ranges(res) == 0 {
		t.Error("du of * listed nothing from a start-after; want key ranges listed at once")
	}
	s3kor(t, "rm", "-r", "-q", "s3://"+bucket+"/IMG_00500/")
	s3kor(t, "rm", "-r", "-q", "s3://"+bucket+"/zz/")
	dst := t.TempDir()
	s3kor(t, "cp", "-r", "-q", "s3://"+bucket+"/", dst)
	if got := localKeys(t, dst); !slices.Equal(got, want) {
		t.Errorf("copied %d files, want the bucket's %d keys", len(got), len(want))
	}
	// The join by key range: with a flat local folder on either side, and a bucket on both.
	same := fmt.Sprintf(": %d the same", len(want))
	for _, sides := range [][2]string{{src, "s3://" + bucket + "/"}, {"s3://" + bucket + "/", dst},
		{"s3://" + bucket + "/", "s3://" + bucket + "/"}} {
		res := s3kor(t, "compare", sides[0], sides[1])
		if !strings.Contains(res.stdout, same) {
			t.Errorf("compare %s %s:\n%s\nwant every key once: %q", sides[0], sides[1], res.stdout, same)
		}
		t.Logf("compare %s %s: %d requests from a start-after", sides[0], sides[1], ranges(res))
	}
	s3kor(t, "rm", "-r", "-q", "s3://"+bucket+"/")
	if left := keys(t, bucket, ""); len(left) != 0 {
		t.Errorf("rm -r left %d keys", len(left))
	}
}

// localKeys is the files under dir as keys (slash-separated paths relative to it), sorted.
func localKeys(t *testing.T, dir string) []string {
	t.Helper()
	var got []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		got = append(got, filepath.ToSlash(rel))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	return got
}
