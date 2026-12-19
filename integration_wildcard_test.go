//go:build integration

package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// wildcardKeys are the keys the wildcard tests start from: patterns to match and miss, and keys with characters
// url.Parse once read as something else (?, #, %), spaces and Unicode.
var wildcardKeys = []string{
	"logs/a.gz", "logs/b.txt", "logs/sub/c.gz", "logs/2024-01/x.gz", "logs/2024-02/y.txt", "logsx.gz",
	"odd/k?x", "odd/k#x", "odd/kzx", "odd/100%", "odd/a b", "odd/a\u202fb", "odd/ünï",
}

func putWildcardKeys(t *testing.T, bucket string) {
	t.Helper()
	for _, k := range wildcardKeys {
		putObject(t, bucket, k, []byte(k))
	}
}

// without is wildcardKeys less the given keys, sorted.
func without(gone ...string) []string {
	var out []string
	for _, k := range wildcardKeys {
		if !slices.Contains(gone, k) {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

// localFiles lists the files under dir, with / between folders, sorted.
func localFiles(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		out = append(out, filepath.ToSlash(rel))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(out)
	return out
}

// https://github.com/sethkor/s3kor/issues/114: wildcards, --include/--exclude and --raw select the keys a command
// works on, and nothing outside them is listed, copied or deleted.
func TestIntegrationWildcards(t *testing.T) {
	t.Parallel()
	needServer(t)

	t.Run("ls", func(t *testing.T) {
		bucket := newBucket(t, false)
		putWildcardKeys(t, bucket)
		for _, tc := range []struct {
			args []string
			want []string
		}{
			{[]string{"s3://" + bucket + "/logs/*.gz"}, []string{"logs/a.gz"}},
			{[]string{"s3://" + bucket + "/logs/**.gz"}, []string{"logs/2024-01/x.gz", "logs/a.gz", "logs/sub/c.gz"}},
			{[]string{"s3://" + bucket + "/odd/k?x"}, []string{"odd/k#x", "odd/k?x", "odd/kzx"}},
			{[]string{"--raw", "s3://" + bucket + "/odd/k?x"}, []string{"odd/k?x"}},
			{[]string{"s3://" + bucket + "/odd/k#x"}, []string{"odd/k#x"}},
			{[]string{"s3://" + bucket + "/odd/100%"}, []string{"odd/100%"}},
			{[]string{"s3://" + bucket + "/odd/a?b"}, []string{"odd/a b", "odd/a\u202fb"}},
			{[]string{"--exclude", "*", "--include", "*.txt", "s3://" + bucket + "/logs/"},
				[]string{"logs/2024-02/y.txt", "logs/b.txt"}},
		} {
			res := s3kor(t, append([]string{"ls"}, tc.args...)...)
			got := strings.Split(strings.TrimRight(res.stdout, "\n"), "\n")
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Errorf("ls %q: %q, want %q", tc.args, got, tc.want)
			}
		}
		if res := s3kor(t, "du", "s3://"+bucket+"/logs/*.gz"); !strings.HasPrefix(res.stdout, "Total Objects: 1\n") {
			t.Errorf("du logs/*.gz: %q, want 1 object", res.stdout)
		}
	})

	t.Run("cp", func(t *testing.T) {
		bucket := newBucket(t, false)
		putWildcardKeys(t, bucket)
		out := t.TempDir()
		s3kor(t, "cp", "s3://"+bucket+"/logs/*.gz", out)
		if got := localFiles(t, out); !slices.Equal(got, []string{"logs/a.gz"}) {
			t.Errorf("downloaded %q, want logs/a.gz alone", got)
		}

		dest := newBucket(t, false)
		s3kor(t, "cp", "-r", "--exclude", "*.txt", "s3://"+bucket+"/logs/", "s3://"+dest+"/c/")
		if got := keys(t, dest, ""); !slices.Equal(got, []string{"c/2024-01/x.gz", "c/a.gz", "c/sub/c.gz"}) {
			t.Errorf("copied %q", got)
		}
		s3kor(t, "cp", "-r", "s3://"+bucket+"/logs/2024-*", "s3://"+dest+"/w/")
		if got := keys(t, dest, "w/"); !slices.Equal(got, []string{"w/2024-01/x.gz", "w/2024-02/y.txt"}) {
			t.Errorf("cp -r logs/2024-*: %q", got)
		}

		up := newBucket(t, false)
		s3kor(t, "cp", "-r", "--exclude", "sub/*", "--include", "sub/deeper/*", localTree(t), "s3://"+up+"/u/")
		if got := keys(t, up, ""); !slices.Equal(got, []string{"u/a.txt", "u/sub/deeper/c.txt"}) {
			t.Errorf("uploaded %q", got)
		}
		if got := keys(t, bucket, ""); !slices.Equal(got, without()) {
			t.Errorf("source changed: %q", got)
		}
	})

	t.Run("rm", func(t *testing.T) {
		bucket := newBucket(t, false)
		putWildcardKeys(t, bucket)
		steps := []struct {
			args []string
			gone []string
		}{
			{[]string{"s3://" + bucket + "/logs/*.gz"}, []string{"logs/a.gz"}},
			{[]string{"--raw", "s3://" + bucket + "/odd/k?x"}, []string{"odd/k?x"}},
			{[]string{"s3://" + bucket + "/odd/100%"}, []string{"odd/100%"}},
			{[]string{"-r", "--exclude", "*", "--include", "k#x", "s3://" + bucket + "/odd/"}, []string{"odd/k#x"}},
			{[]string{"-r", "s3://" + bucket + "/logs/2024-*"}, []string{"logs/2024-01/x.gz", "logs/2024-02/y.txt"}},
			{[]string{"s3://" + bucket + "/odd/a?b"}, []string{"odd/a b", "odd/a\u202fb"}},
		}
		var gone []string
		for _, step := range steps {
			s3kor(t, append([]string{"rm"}, step.args...)...)
			gone = append(gone, step.gone...)
			if got := keys(t, bucket, ""); !slices.Equal(got, without(gone...)) {
				t.Fatalf("rm %q: left %q, want %q", step.args, got, without(gone...))
			}
		}
		// A wildcard in --version-id's key is refused, and deletes nothing.
		if res := runS3kor(t, nil, "rm", "--version-id", "v", "s3://"+bucket+"/odd/*"); res.code != 2 {
			t.Errorf("rm --version-id with a wildcard: exit %d, want 2", res.code)
		}
		if got := keys(t, bucket, ""); !slices.Equal(got, without(gone...)) {
			t.Errorf("left %q", got)
		}
	})

	t.Run("sync --delete keeps what the filters leave out", func(t *testing.T) {
		src := newBucket(t, false)
		dest := newBucket(t, false)
		putWildcardKeys(t, src)
		putObject(t, dest, "m/gone.txt", []byte("x"))
		putObject(t, dest, "m/kept.tmp", []byte("x"))
		putObject(t, dest, "outside.txt", []byte("x"))
		s3kor(t, "sync", "--delete", "--exclude", "*.tmp", "--exclude", "odd/*", "s3://"+src+"/", "s3://"+dest+"/m/")
		want := []string{"m/kept.tmp", "m/logs/2024-01/x.gz", "m/logs/2024-02/y.txt", "m/logs/a.gz", "m/logs/b.txt",
			"m/logs/sub/c.gz", "m/logsx.gz", "outside.txt"}
		if got := keys(t, dest, ""); !slices.Equal(got, want) {
			t.Errorf("dest %q, want %q", got, want)
		}

		putObject(t, dest, "w/extra.gz", []byte("x"))
		putObject(t, dest, "w/other.txt", []byte("x"))
		putObject(t, dest, "w/d/deep.gz", []byte("x")) // *.gz stops at /: not the pattern's
		s3kor(t, "sync", "--delete", "s3://"+src+"/logs/*.gz", "s3://"+dest+"/w/")
		if got := keys(t, dest, "w/"); !slices.Equal(got, []string{"w/a.gz", "w/d/deep.gz", "w/other.txt"}) {
			t.Errorf("w/: %q", got)
		}

		out := t.TempDir()
		for _, f := range []string{"logs/old.gz", "logs/keep.txt"} {
			p := filepath.Join(out, filepath.FromSlash(f))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		s3kor(t, "sync", "--delete", "s3://"+src+"/logs/*.gz", out)
		if got := localFiles(t, out); !slices.Equal(got, []string{"logs/a.gz", "logs/keep.txt"}) {
			t.Errorf("local: %q", got)
		}
		if got := keys(t, src, ""); !slices.Equal(got, without()) {
			t.Errorf("source changed: %q", got)
		}
	})

	t.Run("mv", func(t *testing.T) {
		bucket := newBucket(t, false)
		putWildcardKeys(t, bucket)
		s3kor(t, "mv", "s3://"+bucket+"/logs/*.gz", "s3://"+bucket+"/moved/")
		want := append(without("logs/a.gz"), "moved/a.gz")
		slices.Sort(want)
		if got := keys(t, bucket, ""); !slices.Equal(got, want) {
			t.Errorf("after mv: %q, want %q", got, want)
		}
	})

	// https://github.com/sethkor/s3kor/issues/159: what a filter leaves out is neither copied nor deleted, and a
	// one-key mv whose key it leaves out says so and moves nothing.
	t.Run("mv with filters", func(t *testing.T) {
		bucket := newBucket(t, false)
		putWildcardKeys(t, bucket)
		s3kor(t, "mv", "-r", "--exclude", "*.txt", "s3://"+bucket+"/logs/", "s3://"+bucket+"/f/")
		want := append(without("logs/a.gz", "logs/sub/c.gz", "logs/2024-01/x.gz"), "f/a.gz", "f/sub/c.gz", "f/2024-01/x.gz")
		slices.Sort(want)
		if got := keys(t, bucket, ""); !slices.Equal(got, want) {
			t.Errorf("after mv -r --exclude '*.txt': %q, want %q", got, want)
		}
		res := s3kor(t, "mv", "--exclude", "*.txt", "s3://"+bucket+"/logs/b.txt", "s3://"+bucket+"/z/")
		if !strings.Contains(res.stderr, "s3://"+bucket+"/logs/b.txt: left out by --include/--exclude") {
			t.Errorf("one-key mv of an excluded key: stderr %q, want the note", res.stderr)
		}
		if got := keys(t, bucket, ""); !slices.Equal(got, want) {
			t.Errorf("after a one-key mv of an excluded key: %q, want %q", got, want)
		}
	})
}

// https://github.com/sethkor/s3kor/issues/191: --min-size, --max-size, --newer-than and --older-than select by an
// object's size and LastModified (a local file's size and modification time), after the key filters.
func TestIntegrationSizeAndDateFilters(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putObject(t, bucket, "p/small", []byte("s"))
	putObject(t, bucket, "p/big", make([]byte, 2048))
	putObject(t, bucket, "p/big.tmp", make([]byte, 2048))
	ls := func(args ...string) []string {
		t.Helper()
		res := s3kor(t, append(append([]string{"ls"}, args...), "s3://"+bucket+"/p/")...)
		out := strings.Fields(res.stdout)
		slices.Sort(out)
		return out
	}
	for _, tc := range []struct {
		args []string
		want []string
	}{
		{[]string{"--min-size", "1KB"}, []string{"p/big", "p/big.tmp"}},
		{[]string{"--min-size", "1KB", "--exclude", "*.tmp"}, []string{"p/big"}},
		{[]string{"--max-size", "1"}, []string{"p/small"}},
		{[]string{"--newer-than", "1h"}, []string{"p/big", "p/big.tmp", "p/small"}},
		{[]string{"--older-than", "1h"}, nil},
	} {
		if got := ls(tc.args...); !slices.Equal(got, tc.want) {
			t.Errorf("ls %q: %q, want %q", tc.args, got, tc.want)
		}
	}
	if res := s3kor(t, "du", "--max-size", "1KB", "s3://"+bucket+"/p/"); !strings.HasPrefix(res.stdout, "Total Objects: 1\n") {
		t.Errorf("du --max-size 1KB: %q, want 1 object", res.stdout)
	}

	out := t.TempDir()
	s3kor(t, "cp", "-r", "--min-size", "1KB", "--exclude", "*.tmp", "s3://"+bucket+"/p/", out)
	if got := localFiles(t, out); !slices.Equal(got, []string{"p/big"}) { // a download keeps the key's whole path
		t.Errorf("cp -r --min-size 1KB: %q, want p/big alone", got)
	}

	up := newBucket(t, false)
	if err := os.WriteFile(filepath.Join(out, "tiny"), []byte("t"), 0o600); err != nil {
		t.Fatal(err)
	}
	s3kor(t, "sync", "--max-size", "1KB", out, "s3://"+up+"/u/")
	if got := keys(t, up, ""); !slices.Equal(got, []string{"u/tiny"}) {
		t.Errorf("sync --max-size 1KB: %q, want u/tiny alone", got)
	}

	// --delete: the copy of p/big, which --max-size leaves out, is kept; a key the source doesn't have is deleted.
	putObject(t, up, "u/p/big", []byte("stale"))
	putObject(t, up, "u/gone", []byte("g"))
	s3kor(t, "sync", "--delete", "--max-size", "1KB", out, "s3://"+up+"/u/")
	if got := keys(t, up, ""); !slices.Equal(got, []string{"u/p/big", "u/tiny"}) {
		t.Errorf("sync --delete --max-size 1KB: %q, want u/p/big kept and u/gone deleted", got)
	}

	s3kor(t, "rm", "--min-size", "1KB", "s3://"+bucket+"/p/small")
	s3kor(t, "rm", "-r", "--min-size", "1KB", "s3://"+bucket+"/p/")
	if got := keys(t, bucket, ""); !slices.Equal(got, []string{"p/small"}) {
		t.Errorf("rm --min-size 1KB left %q, want p/small", got)
	}
}
