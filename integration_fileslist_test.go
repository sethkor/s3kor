//go:build integration

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// checkNotListed fails the test if res's command listed a bucket.
func checkNotListed(t *testing.T, res result) {
	t.Helper()
	for _, r := range res.reqs {
		if r.query.Has("list-type") || r.query.Has("versions") {
			t.Errorf("a listing: %s", r)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/371: --files-from works on the keys a list names and nothing else, with no
// listing.
func TestIntegrationFilesFrom(t *testing.T) {
	t.Parallel()
	needServer(t)

	t.Run("rm: the listed keys, literally", func(t *testing.T) {
		bucket := newBucket(t, false)
		for _, k := range []string{"p/a.txt", "p/k?x", "p/kax", "p/sp ace#%.txt", "p/dir/x", "a.txt"} {
			putObject(t, bucket, k, []byte("x"))
		}
		res := runS3korIn(t, nil, []byte("a.txt\r\nk?x\r\n\r\nsp ace#%.txt\r\nnot-there\r\n"), "rm", "--files-from", "-", "s3://"+bucket+"/p/")
		if res.code != 0 || !strings.Contains(res.stderr, "counts as deleted too") {
			t.Errorf("exit %d, stderr %q; want 0 and the note on missing keys", res.code, res.stderr)
		}
		checkNotListed(t, res)
		if got, want := keys(t, bucket, ""), []string{"a.txt", "p/dir/x", "p/kax"}; !slices.Equal(got, want) {
			t.Errorf("left %q, want %q", got, want)
		}
	})

	t.Run("rm: an empty list deletes nothing", func(t *testing.T) {
		bucket := newBucket(t, false)
		putFixture(t, bucket, "")
		for _, list := range []string{"", "\n \n\r\n"} {
			for _, uri := range []string{"s3://" + bucket, "s3://" + bucket + "/", "s3://" + bucket + "/sub/"} {
				if res := runS3korIn(t, nil, []byte(list), "rm", "--files-from", "-", uri); res.code != 0 || len(res.reqs) != 0 {
					t.Errorf("rm of %s with the list %q: exit %d, requests %v; want 0 and none", uri, list, res.code, res.reqs)
				}
			}
		}
		if res := runS3kor(t, nil, "rm", "--files-from", "", "s3://"+bucket+"/a.txt"); res.code != exitUsage {
			t.Errorf("an empty file name: exit %d, want %d", res.code, exitUsage)
		}
		checkObjects(t, bucket, "")
	})

	t.Run("cp: download, S3 to S3 and upload", func(t *testing.T) {
		bucket, other := newBucket(t, false), newBucket(t, false)
		putFixture(t, bucket, "p/")
		putObject(t, bucket, "p/unlisted", []byte("no\n"))
		list := strings.Join(append(fixtureKeys(""), "gone"), "\x00")
		file := filepath.Join(t.TempDir(), "list")
		if err := os.WriteFile(file, []byte(list), 0o600); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		for _, dest := range []string{dir, "s3://" + other + "/q"} {
			res := runS3kor(t, nil, "cp", "--from0", "--files-from", file, "s3://"+bucket+"/p/", dest)
			if res.code != exitFailed || !strings.Contains(res.stderr, "s3://"+bucket+"/p/gone: no such object") ||
				!strings.Contains(res.stderr, "s3kor: 1 failed") {
				t.Errorf("to %s: exit %d, stderr %q; want 1, for the missing key alone", dest, res.code, res.stderr)
			}
			checkNotListed(t, res)
		}
		checkFiles(t, filepath.Join(dir, "p"))
		checkObjects(t, other, "q/")

		up := localTree(t)
		if err := os.WriteFile(filepath.Join(up, "unlisted"), []byte("no\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		res := runS3korIn(t, nil, []byte("./"+strings.Join(fixtureKeys(""), "\n./")+"\n../escape\n"), "cp", "--files-from", "-", up,
			"s3://"+other+"/up")
		if res.code != exitFailed || !strings.Contains(res.stderr, "../escape: not copied") {
			t.Errorf("upload: exit %d, stderr %q; want 1, for ../escape alone", res.code, res.stderr)
		}
		checkObjects(t, other, "up/")
	})

	t.Run("mv: only the listed keys go", func(t *testing.T) {
		bucket, other := newBucket(t, false), newBucket(t, false)
		putFixture(t, bucket, "")
		putObject(t, bucket, "unlisted", []byte("no\n"))
		res := runS3korIn(t, nil, []byte(strings.Join(fixtureKeys(""), "\n")), "mv", "--files-from", "-", "s3://"+bucket, "s3://"+other+"/")
		if res.code != 0 {
			t.Errorf("exit %d, stderr %q", res.code, res.stderr)
		}
		checkNotListed(t, res)
		checkObjects(t, other, "")
		if got := keys(t, bucket, ""); !slices.Equal(got, []string{"unlisted"}) {
			t.Errorf("left %q, want unlisted", got)
		}
	})

	// README's retry: the failed objects of a JSON report, relative to the source, are the next run's list.
	t.Run("retry what failed", func(t *testing.T) {
		bucket := newBucket(t, false)
		putFixture(t, bucket, "p/")
		uri, dir := "s3://"+bucket+"/p/", t.TempDir()
		copied := filepath.Join(dir, "p", "a.txt")
		res := runS3korIn(t, nil, []byte("a.txt\nlate.txt\nsub/b.txt\n"), "--output=json", "cp", "--files-from", "-", uri, dir)
		if res.code != exitFailed {
			t.Fatalf("exit %d, want %d\nstderr: %s", res.code, exitFailed, res.stderr)
		}
		var failed []string
		for line := range strings.Lines(res.stdout) {
			var rec jsonRecord
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("%q: %v", line, err)
			}
			if rec.Op == "error" && rec.Src != "" {
				failed = append(failed, strings.TrimPrefix(rec.Src, uri))
			}
		}
		if !slices.Equal(failed, []string{"late.txt"}) {
			t.Fatalf("failed: %q, want late.txt", failed)
		}
		if err := os.Remove(copied); err != nil { // copied, so the retry must leave it alone
			t.Fatal(err)
		}
		putObject(t, bucket, "p/late.txt", []byte("late\n"))
		if res := runS3korIn(t, nil, []byte(strings.Join(failed, "\n")), "cp", "--files-from", "-", uri, dir); res.code != 0 {
			t.Errorf("the retry: exit %d\nstderr: %s", res.code, res.stderr)
		}
		if b, err := os.ReadFile(filepath.Join(dir, "p", "late.txt")); err != nil || string(b) != "late\n" {
			t.Errorf("late.txt: %q, %v", b, err)
		}
		if _, err := os.Stat(copied); !os.IsNotExist(err) {
			t.Errorf("a.txt was copied again: %v", err)
		}
	})
}
