//go:build integration

package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// https://github.com/sethkor/s3kor/issues/365: cp -r, sync and mv -r skip symbolic links with a note, or upload what
// they point to with --follow-symlinks, and compare agrees with either.
func TestIntegrationSymlinks(t *testing.T) {
	t.Parallel()
	needServer(t)
	outside := t.TempDir()
	old := func(path, body string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		past := time.Now().Add(-time.Hour)
		if err := os.Chtimes(path, past, past); err != nil {
			t.Fatal(err)
		}
	}
	old(filepath.Join(outside, "sub", "x.txt"), "x-ray\n")
	tree := func(t *testing.T) string {
		src := localTree(t)
		for name, target := range map[string]string{"ld": outside, "lf.txt": filepath.Join(outside, "sub", "x.txt"),
			"sub/up": src} {
			if err := os.Symlink(target, filepath.Join(src, filepath.FromSlash(name))); err != nil {
				t.Fatal(err)
			}
		}
		return src
	}
	src := tree(t)
	followed := append(fixtureKeys(""), "ld/sub/x.txt", "lf.txt")
	slices.Sort(followed)
	const skipped, loop = "3 symbolic links in the source skipped", "1 symbolic link in the source not followed"

	for _, args := range [][]string{{"cp", "-r"}, {"sync"}, {"sync", "--no-merge-join"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			bucket := newBucket(t, false)
			run := func(want string, more ...string) result {
				t.Helper()
				res := s3kor(t, slices.Concat([]string{"--output=json"}, args, more, []string{src, "s3://" + bucket})...)
				jsonLines(t, res.stdout) // JSON only, whatever the notes
				if !strings.Contains(res.stderr, want) {
					t.Errorf("stderr %q, want %q", res.stderr, want)
				}
				return res
			}
			run(skipped)
			if got, want := keys(t, bucket, ""), fixtureKeys(""); !slices.Equal(got, want) {
				t.Fatalf("keys %q, want %q", got, want)
			}
			run(loop, "--follow-symlinks")
			if got := keys(t, bucket, ""); !slices.Equal(got, followed) {
				t.Fatalf("keys %q with --follow-symlinks, want %q", got, followed)
			}
			for _, k := range []string{"ld/sub/x.txt", "lf.txt"} {
				if got := string(getObject(t, bucket, k)); got != "x-ray\n" {
					t.Errorf("%s: %q, want what the link points to", k, got)
				}
			}
			if args[0] == "sync" {
				checkNoTransfers(t, run(loop, "--follow-symlinks"))
			}
			s3kor(t, "compare", "--follow-symlinks", src, "s3://"+bucket)
			if res := runS3kor(t, nil, "compare", src, "s3://"+bucket); res.code != 1 ||
				strings.Count(res.stdout, "only in destination") < 2 {
				t.Errorf("compare without --follow-symlinks: exit %d, want 1 and the links' keys only in the destination:\n%s",
					res.code, res.stdout)
			}
		})
	}

	t.Run("sync --delete", func(t *testing.T) {
		bucket := newBucket(t, false)
		s3kor(t, "sync", "--follow-symlinks", src, "s3://"+bucket)
		putObject(t, bucket, "ld/gone.txt", []byte("gone\n"))
		s3kor(t, "sync", "--delete", src, "s3://"+bucket) // links not followed keep their keys
		if got, want := len(keys(t, bucket, "ld/")), 2; got != want {
			t.Errorf("%d keys under ld/ after sync --delete, want %d", got, want)
		}
		s3kor(t, "sync", "--delete", "--follow-symlinks", src, "s3://"+bucket)
		if got := keys(t, bucket, ""); !slices.Equal(got, followed) {
			t.Errorf("keys %q after sync --delete --follow-symlinks, want %q", got, followed)
		}
	})

	t.Run("mv", func(t *testing.T) {
		bucket := newBucket(t, false)
		dir := tree(t)
		s3kor(t, "mv", "-r", "--follow-symlinks", dir, "s3://"+bucket)
		if got := keys(t, bucket, ""); !slices.Equal(got, followed) {
			t.Errorf("keys %q, want %q", got, followed)
		}
		for path, want := range map[string]bool{filepath.Join(dir, "ld"): false, filepath.Join(dir, "lf.txt"): false,
			filepath.Join(dir, "a.txt"): false, filepath.Join(outside, "sub", "x.txt"): true} {
			if _, err := os.Lstat(path); (err == nil) != want {
				t.Errorf("%s: there %v, want %v", path, err == nil, want)
			}
		}
	})

	t.Run("dangling", func(t *testing.T) {
		bucket := newBucket(t, false)
		dir := localTree(t)
		if err := os.Symlink("nowhere", filepath.Join(dir, "gone")); err != nil {
			t.Fatal(err)
		}
		putObject(t, bucket, "extra.txt", []byte("extra\n"))
		res := runS3kor(t, nil, "sync", "--delete", "--follow-symlinks", dir, "s3://"+bucket)
		if res.code != 1 || !strings.Contains(res.stderr, "a symbolic link to nowhere, which can't be followed") {
			t.Errorf("exit %d, stderr %q; want 1, naming the link's target", res.code, res.stderr)
		}
		if got := len(keys(t, bucket, "")); got != len(fixture)+1 {
			t.Errorf("%d keys, want the fixture uploaded and extra.txt not deleted", got)
		}
	})
}
