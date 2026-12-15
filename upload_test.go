package main

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/service/s3"
)

// stubS3 replaces the Send handler of svc, so no request leaves the process, and records the key and body of every
// PutObject. A listing gets an empty result. The uploader holds the same client, so it sees the stub too. Errors are
// kept and reported by the returned func from the test's goroutine, never by the handler, which may outlive the test.
func stubS3(t *testing.T, svc *s3.S3) func() map[string]string {
	t.Helper()
	var mu sync.Mutex
	puts := map[string]string{}
	var errs []string
	svc.Handlers.Send.Clear()
	svc.Handlers.Send.PushBack(func(r *request.Request) {
		body := ""
		if in, ok := r.Params.(*s3.PutObjectInput); ok {
			var b []byte
			_, err := in.Body.Seek(0, io.SeekStart)
			if err == nil {
				b, err = io.ReadAll(in.Body)
			}
			mu.Lock()
			puts[*in.Key] = string(b)
			if err != nil {
				errs = append(errs, "reading the body of "+*in.Key+": "+err.Error())
			}
			mu.Unlock()
		} else {
			body = `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></ListBucketResult>`
		}
		r.HTTPResponse = &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader(body)),
		}
	})
	return func() map[string]string {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		for _, e := range errs {
			t.Error(e)
		}
		out := make(map[string]string, len(puts))
		for k, v := range puts {
			out[k] = v
		}
		return out
	}
}

// within runs f and fails the test if it hasn't returned in time, so a hang fails rather than stalling CI.
func within(t *testing.T, what string, f func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		t.Fatalf("%s did not finish within 30s", what)
		return nil
	}
}

func writeFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func checkPuts(t *testing.T, got, want map[string]string) {
	t.Helper()
	for k, v := range want {
		if g, ok := got[k]; !ok {
			t.Errorf("no upload to %q", k)
		} else if g != v {
			t.Errorf("upload to %q has body %q, want %q", k, g, v)
		}
	}
	for k, v := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("unexpected upload to %q (body %q)", k, v)
		}
	}
}

// The destination's path keeps its leading slash in the key, as it always has; the SDK drops it from the request.
var nestedTreeKeys = map[string]string{
	"/prefix/top.txt":          "top",
	"/prefix/sub/a.txt":        "a",
	"/prefix/sub/deeper/b.txt": "b",
}

// nestedTree makes <tmp>/src holding a nested tree, and a decoy a.txt beside src that an upload must not read.
func nestedTree(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	writeFiles(t, root, map[string]string{"a.txt": "decoy"})
	src := filepath.Join(root, "src")
	writeFiles(t, src, map[string]string{
		"top.txt":          "top",
		"sub/a.txt":        "a",
		"sub/deeper/b.txt": "b",
	})
	return src
}

// sethkor/s3kor#54: cp -r keeps each file's folders under the destination and uploads the file the walk found.
func TestRecursiveUploadKeepsSubfolders(t *testing.T) {
	for _, quiet := range []bool{true, false} {
		src := nestedTree(t)
		cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", 4, quiet, offlineSession(t), uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatalf("quiet=%v: NewBucketCopier: %v", quiet, err)
		}
		puts := stubS3(t, cp.destSvc)
		if err := within(t, "cp -r", cp.copy); err != nil {
			t.Errorf("quiet=%v: copy: %v", quiet, err)
		}
		checkPuts(t, puts(), nestedTreeKeys)
	}
}

// sethkor/s3kor#54: a single file keeps its base name, and cp -q finishes rather than waiting forever.
func TestSingleFileUpload(t *testing.T) {
	for _, tt := range []struct{ quiet, recursive bool }{
		{true, false},
		{false, false},
		{true, true}, // cp -r of a file: the walk reports the file itself
	} {
		dir := t.TempDir()
		writeFiles(t, dir, map[string]string{"one/file.txt": "single"})
		src := filepath.Join(dir, "one", "file.txt")
		cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", 4, tt.quiet, offlineSession(t), uploadTemplate(), "", tt.recursive, false)
		if err != nil {
			t.Fatalf("%+v: NewBucketCopier: %v", tt, err)
		}
		puts := stubS3(t, cp.destSvc)
		if err := within(t, "cp of a single file", cp.copy); err != nil {
			t.Errorf("%+v: copy: %v", tt, err)
		}
		checkPuts(t, puts(), map[string]string{"/prefix/file.txt": "single"})
	}
}

// sethkor/s3kor#54: sync from a local folder uploads through the same path as cp -r.
func TestSyncUploadKeepsSubfolders(t *testing.T) {
	for _, quiet := range []bool{true, false} {
		src := nestedTree(t)
		sy, err := NewSync(false, src, "s3://bucket/prefix", 4, quiet, offlineSession(t), uploadTemplate(), "", false)
		if err != nil {
			t.Fatalf("quiet=%v: NewSync: %v", quiet, err)
		}
		puts := stubS3(t, sy.destSvc)
		if err := within(t, "sync", sy.sync); err != nil {
			t.Errorf("quiet=%v: sync: %v", quiet, err)
		}
		checkPuts(t, puts(), nestedTreeKeys)
	}
}
