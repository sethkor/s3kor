//go:build integration

package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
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

	// https://github.com/sethkor/s3kor/issues/142: mv takes cp's overwrite flags; a destination they keep is a failure
	// (exit 1), and the source is kept too.
	t.Run("--no-clobber: a destination that exists keeps both, exit 1", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObject(t, bucket, "src/k.txt", []byte("new\n"))
		putObject(t, bucket, "dst/k.txt", []byte("old\n"))
		putObject(t, bucket, "src/free.txt", []byte("free\n"))
		res := runS3kor(t, nil, "mv", "-r", "--no-clobber", "s3://"+bucket+"/src/", "s3://"+bucket+"/dst/")
		if res.code != exitFailed || !strings.Contains(res.stderr, "exists and was kept") {
			t.Errorf("exit %d, want %d and the kept destination\nstderr: %s", res.code, exitFailed, res.stderr)
		}
		if got := string(getObject(t, bucket, "dst/k.txt")); got != "old\n" {
			t.Errorf("dst/k.txt is %q, want it kept", got)
		}
		if got := string(getObject(t, bucket, "src/k.txt")); got != "new\n" {
			t.Errorf("src/k.txt is %q, want it kept", got)
		}
		if got, want := keys(t, bucket, ""), []string{"dst/free.txt", "dst/k.txt", "src/k.txt"}; !slices.Equal(got, want) {
			t.Errorf("keys %q, want %q: free.txt moved, k.txt kept on both sides", got, want)
		}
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

// https://github.com/sethkor/s3kor/issues/142: mv's delete of the source is conditional on the ETag it copied
// (If-Match), so a source overwritten between its copy and its delete is kept, and mv exits 1. The proxy overwrites
// the source once it sees the response that comes between the two: for an S3 copy into another bucket, the
// HeadObject of the source (checkNotSource's, the last request before the delete, so the race reaches the delete's
// condition rather than that check), or for a download the GetObject of the source (no request follows it before the delete; the body, a few bytes, has
// reached the proxy by then). A server that answers 501 to If-Match on DeleteObject gets the delete again without it
// (move.go, deleteObject), so the race isn't caught there: the case is skipped then, saying so.
func TestIntegrationMvSourceOverwritten(t *testing.T) {
	t.Parallel()
	needServer(t)
	orig, racer := []byte("the original\n"), []byte("written by someone else\n")
	racerFile := filepath.Join(t.TempDir(), "racer")
	if err := os.WriteFile(racerFile, racer, 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		trigger string // the method of the response after which the source is overwritten
		s3Dest  bool   // the destination is a bucket; otherwise a local folder
	}{
		{"S3 to S3", http.MethodHead, true}, // the source's HEAD (checkNotSource)
		{"download", http.MethodGet, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := newBucket(t, false)
			putObject(t, src, "k.txt", orig)
			srcPath := "/" + src + "/k.txt"
			dest, triggerPath := t.TempDir(), srcPath
			if tc.s3Dest {
				dest = "s3://" + newBucket(t, false) + "/"
			}
			racerEnv := isolatedEnv(t, "AWS_REQUEST_CHECKSUM_CALCULATION=when_required") // as awsCLIEnv's
			var (
				mu      sync.Mutex
				raced   bool
				raceErr error
				deletes []string // the responses to DELETEs of the source
			)
			onResponse(t, func(resp *http.Response) {
				mu.Lock()
				defer mu.Unlock()
				switch {
				case !raced && resp.Request.URL.Path == triggerPath && resp.Request.Method == tc.trigger &&
					resp.StatusCode == http.StatusOK:
					raced = true
					ctx, cancel := context.WithTimeout(context.Background(), itTimeout)
					defer cancel()
					cmd := exec.CommandContext(ctx, "aws", "--endpoint-url", itEndpoint, "s3api", "put-object",
						"--bucket", src, "--key", "k.txt", "--body", racerFile)
					cmd.Env = racerEnv
					if out, err := cmd.CombinedOutput(); err != nil {
						raceErr = fmt.Errorf("%v: %s", err, out)
					}
				case resp.Request.URL.Path == srcPath && resp.Request.Method == http.MethodDelete:
					deletes = append(deletes, fmt.Sprintf("%s If-Match:%t %d", resp.Request.Method,
						resp.Request.Header.Get("If-Match") != "", resp.StatusCode))
				}
			})
			res := runS3kor(t, nil, "mv", "s3://"+src+"/k.txt", dest)
			itProxy(t).onResponse.Store(nil)

			mu.Lock()
			defer mu.Unlock()
			if raceErr != nil {
				t.Fatalf("the racing write: %v", raceErr)
			}
			if !raced {
				t.Fatalf("no %s of %s answered 200, so there was no race\nstderr: %s", tc.trigger, triggerPath, res.stderr)
			}
			if slices.ContainsFunc(deletes, func(s string) bool { return strings.HasSuffix(s, " 501") }) {
				t.Skipf("not on %s: it answers 501 to If-Match on DeleteObject (%v)", itBackend, deletes)
			}
			if res.code != 1 {
				t.Errorf("exit %d, want 1\nstderr: %s", res.code, res.stderr)
			}
			if want := []string{"DELETE If-Match:true 412"}; !slices.Equal(deletes, want) {
				t.Errorf("deletes of the source %v, want %v", deletes, want)
			}
			if !strings.Contains(res.stderr, "the source changed or was deleted after its copy") {
				t.Errorf("stderr %q, want the source's change", res.stderr)
			}
			if got := getObject(t, src, "k.txt"); !bytes.Equal(got, racer) {
				t.Errorf("source: %q, want the racing object kept", got)
			}
			if tc.s3Dest {
				if got := getObject(t, strings.TrimSuffix(strings.TrimPrefix(dest, "s3://"), "/"), "k.txt"); !bytes.Equal(got, orig) {
					t.Errorf("copy: %q, want the original", got)
				}
			}
		})
	}
}
