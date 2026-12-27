//go:build awsintegration

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestAWSParallelListing: listing by folder (https://github.com/sethkor/s3kor/issues/188) on real S3's key order. Under
// d/, beside a key after it (zz-readme), a folder of 1,100 keys, so the first page is truncated within one folder and
// the listing goes down into d/ and lists folders alongside the serial listing, then 60 one-key folders with keys at
// the level between them. du, cp -r and rm -r must each see every key once; ls, listing serially, in key order.
func TestAWSParallelListing(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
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
	s3korAWS(t, "cp", "-r", "-q", src, s3uri(awsMain, p))
	want := listKeys(t, awsMain, p) // as the aws CLI lists them, relative to p
	if len(want) != 1100+60+6+1 {
		t.Fatalf("uploaded %d keys, want %d", len(want), 1100+60+6+1)
	}

	t.Run("du", func(t *testing.T) {
		res := s3korAWS(t, "du", s3uri(awsMain, p))
		if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w {
			t.Errorf("du:\n%s\nwant\n%s", res.stdout, w)
		}
	})
	t.Run("cp -r: every key once", func(t *testing.T) {
		dst := t.TempDir()
		s3korAWS(t, "cp", "-r", "-q", s3uri(awsMain, p), dst)
		if got := awsFiles(t, downloaded(dst, p)); !slices.Equal(got, want) { // under the key's whole path
			t.Errorf("copied %d files, want the prefix's %d keys", len(got), len(want))
		}
	})
	t.Run("ls in key order", func(t *testing.T) {
		var got []string
		for line := range strings.Lines(s3korAWS(t, "ls", s3uri(awsMain, p)).stdout) {
			if f := strings.Fields(line); len(f) > 0 {
				got = append(got, strings.TrimPrefix(f[len(f)-1], p))
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("ls listed %d keys, want the prefix's %d in key order", len(got), len(want))
		}
	})
	t.Run("ls --folders", func(t *testing.T) {
		var level []string // d/'s folders and keys, in key order
		for _, k := range want {
			if name, ok := strings.CutPrefix(k, "d/"); ok {
				if folder, _, below := strings.Cut(name, "/"); below {
					name = folder + "/"
				}
				level = append(level, p+"d/"+name)
			}
		}
		level = slices.Compact(level)
		ls := func(args ...string) []string {
			return strings.Fields(s3korAWS(t, append(append([]string{"ls", "--folders"}, args...), s3uri(awsMain, p+"d/"))...).stdout)
		}
		if got := ls(); !slices.Equal(got, level) {
			t.Errorf("listed %q, want %q", got, level)
		}
		// A --start-after inside a folder, or at its name, still gives the folder.
		from := level[slices.Index(level, p+"d/t030/"):]
		for _, after := range []string{"d/t030/", "d/t030/a"} {
			if got := ls("--start-after", p+after); !slices.Equal(got, from) {
				t.Errorf("--start-after %s: listed %q, want %q", after, got, from)
			}
		}
	})
	t.Run("rm -r: every key", func(t *testing.T) { // current objects, listed by folder; the run's cleanup takes the rest
		s3korAWS(t, "rm", "-r", "-q", s3uri(awsMain, p))
		if left := listKeys(t, awsMain, p); len(left) != 0 {
			t.Errorf("rm -r left %d keys: %q", len(left), left[:min(len(left), 5)])
		}
	})
}

// TestAWSFlatListing: a flat key space listed by key range (https://github.com/sethkor/s3kor/issues/188) on
// real S3's key order: 3,300 keys in one level, in names of several shapes, some not ASCII (oddKeys), so its first two
// pages are full and more follow. du, cp -r and rm -r must each see every key once; ls, listing serially, in key order.
func TestAWSFlatListing(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	want := oddKeys(3300)
	src := t.TempDir()
	for _, k := range want {
		if err := os.WriteFile(filepath.Join(src, k), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s3korAWS(t, "cp", "-r", "-q", src, s3uri(awsMain, p))
	if got := listKeys(t, awsMain, p); !slices.Equal(got, want) {
		t.Fatalf("uploaded %d keys, want %d", len(got), len(want))
	}

	res := s3korAWS(t, "--debug", "du", s3uri(awsMain, p))
	if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w {
		t.Errorf("du:\n%s\nwant\n%s", res.stdout, w)
	}
	traced := func(res awsResult) (ranges, plain int) { // the listings from a start-after, and those with no delimiter (listtrace.go)
		for line := range strings.Lines(res.stderr) {
			if _, fields, ok := strings.Cut(line, "\tlist request\t"); ok {
				var req struct {
					StartAfter string `json:"start_after"`
					Delimiter  string `json:"delimiter"`
				}
				if err := json.Unmarshal([]byte(fields), &req); err != nil {
					t.Fatalf("trace line %q: %v", line, err)
				}
				if req.StartAfter != "" {
					ranges++
				}
				if req.Delimiter == "" {
					plain++
				}
			}
		}
		return ranges, plain
	}
	if ranges, _ := traced(res); ranges == 0 {
		t.Error("du listed nothing from a start-after; want key ranges listed at once")
	}
	// A pattern of one level (https://github.com/sethkor/s3kor/issues/391): by key range too, with a delimiter.
	res = s3korAWS(t, "--debug", "du", s3uri(awsMain, p+"*"))
	if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w {
		t.Errorf("du of *:\n%s\nwant\n%s", res.stdout, w)
	}
	if ranges, plain := traced(res); ranges == 0 || plain != 0 {
		t.Errorf("du of *: %d listings from a start-after and %d with no delimiter, want some and none", ranges, plain)
	}
	// Its versions too, one page after another: here the first page's last entry, its 1,000th, is a folder, which the next
	// page starts after.
	folder := s3uri(awsMain, p+want[998]+"!/")
	for _, k := range []string{"a", "b"} {
		runOK(t, runS3korAWS(t, []byte("x"), "cp", "-", folder+k))
	}
	res = s3korAWS(t, "du", "--all-versions", s3uri(awsMain, p+"*"))
	if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w {
		t.Errorf("du --all-versions of *:\n%s\nwant\n%s", res.stdout, w)
	}
	s3korAWS(t, "rm", "-r", "-q", folder)
	// Without the prefix's /, the keys are all in the one folder found: the listing may go on by key range from
	// there (with 4 pages it may also end first), and must give every key once either way.
	res = s3korAWS(t, "du", s3uri(awsMain, strings.TrimSuffix(p, "/")))
	if w := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(want), len(want)); res.stdout != w {
		t.Errorf("du of the prefix without its /:\n%s\nwant\n%s", res.stdout, w)
	}
	var listed []string
	for line := range strings.Lines(s3korAWS(t, "ls", s3uri(awsMain, p)).stdout) {
		listed = append(listed, strings.TrimPrefix(strings.TrimSuffix(line, "\n"), p))
	}
	if !slices.Equal(listed, want) {
		t.Errorf("ls listed %d keys, want the prefix's %d in key order", len(listed), len(want))
	}
	dst := t.TempDir()
	s3korAWS(t, "cp", "-r", "-q", s3uri(awsMain, p), dst)
	if got := awsFiles(t, downloaded(dst, p)); !slices.Equal(got, want) { // under the key's whole path
		t.Errorf("copied %d files, want the prefix's %d keys", len(got), len(want))
	}
	// The join by key range: a flat local folder against the prefix, and the prefix on both sides.
	same := fmt.Sprintf(": %d the same", len(want))
	for _, from := range []string{src, s3uri(awsMain, p)} {
		if res := s3korAWS(t, "compare", from, s3uri(awsMain, p)); !strings.Contains(res.stdout, same) {
			t.Errorf("compare from %s:\n%s\nwant every key once: %q", from, res.stdout, same)
		}
	}
	s3korAWS(t, "rm", "-r", "-q", s3uri(awsMain, p))
	if left := listKeys(t, awsMain, p); len(left) != 0 {
		t.Errorf("rm -r left %d keys: %q", len(left), left[:min(len(left), 5)])
	}
}
