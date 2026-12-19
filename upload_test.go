package main

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// httpClientFunc is an aws.HTTPClient made from a function.
type httpClientFunc func(*http.Request) (*http.Response, error)

func (f httpClientFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

// okResponse is a 200 response with body.
func okResponse(body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

// stubS3 returns an HTTP client for offlineSessionWith, so no request leaves the process, that records the key and
// body of every PutObject. A listing gets an empty result. Errors are kept and reported by the returned func from the
// test's goroutine, never by the client, which may outlive the test.
func stubS3(t *testing.T) (aws.HTTPClient, func() map[string]string) {
	t.Helper()
	var mu sync.Mutex
	puts := map[string]string{}
	var errs []string
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodPut {
			return okResponse(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></ListBucketResult>`), nil
		}
		// The bucket is in the host name (virtual-hosted-style), so the path is "/" and the key.
		key := strings.TrimPrefix(r.URL.Path, "/")
		var b []byte
		var err error
		if r.Body != nil {
			b, err = io.ReadAll(r.Body)
			if err == nil && strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
				b, err = decodeAWSChunked(b)
			}
		}
		mu.Lock()
		puts[key] = string(b)
		if err != nil {
			errs = append(errs, "reading the body of "+key+": "+err.Error())
		}
		mu.Unlock()
		return okResponse(""), nil
	})
	return client, func() map[string]string {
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

// decodeAWSChunked returns the data of an aws-chunked body, which the SDK sends to carry a trailing checksum.
func decodeAWSChunked(body []byte) ([]byte, error) {
	r := bufio.NewReader(strings.NewReader(string(body)))
	var out []byte
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("aws-chunked size line: %w", err)
		}
		sizeText, _, _ := strings.Cut(strings.TrimRight(line, "\r\n"), ";")
		size, err := strconv.ParseInt(sizeText, 16, 64)
		if err != nil {
			return nil, fmt.Errorf("aws-chunked size %q: %w", sizeText, err)
		}
		if size == 0 {
			return out, nil // the trailer (the checksum) follows
		}
		chunk := make([]byte, size+2) // and its \r\n
		if _, err := io.ReadFull(r, chunk); err != nil {
			return nil, fmt.Errorf("aws-chunked chunk: %w", err)
		}
		out = append(out, chunk[:size]...)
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

// The keys as sent: no leading slash (aws-sdk-go v1 dropped the one s3kor's keys had from the request; v2 sends a key
// as it is, so s3kor no longer adds one).
var nestedTreeKeys = map[string]string{
	"prefix/top.txt":          "top",
	"prefix/sub/a.txt":        "a",
	"prefix/sub/deeper/b.txt": "b",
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
		httpClient, puts := stubS3(t)
		cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", 4, testReporter(quiet), offlineSessionWith(t, httpClient), uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatalf("quiet=%v: NewBucketCopier: %v", quiet, err)
		}
		if err := within(t, "cp -r", cp.copy); err != nil {
			t.Errorf("quiet=%v: copy: %v", quiet, err)
		}
		checkPuts(t, puts(), nestedTreeKeys)
	}
}

// sethkor/s3kor#54: cp -q of a single file finishes rather than waiting forever. Without -r the destination key names
// the object (https://github.com/sethkor/s3kor/issues/143); cp -r of a file keeps its base name under it.
func TestSingleFileUpload(t *testing.T) {
	for _, tt := range []struct{ quiet, recursive bool }{
		{true, false},
		{false, false},
		{true, true}, // cp -r of a file: the walk reports the file itself
	} {
		dir := t.TempDir()
		writeFiles(t, dir, map[string]string{"one/file.txt": "single"})
		src := filepath.Join(dir, "one", "file.txt")
		httpClient, puts := stubS3(t)
		cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", 4, testReporter(tt.quiet), offlineSessionWith(t, httpClient), uploadTemplate(), "", tt.recursive, false)
		if err != nil {
			t.Fatalf("%+v: NewBucketCopier: %v", tt, err)
		}
		if err := within(t, "cp of a single file", cp.copy); err != nil {
			t.Errorf("%+v: copy: %v", tt, err)
		}
		want := "prefix"
		if tt.recursive {
			want = "prefix/file.txt"
		}
		checkPuts(t, puts(), map[string]string{want: "single"})
	}
}

// A symbolic link given as the single source uploads its target, and reports the target's size (mv checks that size
// before it removes the link).
func TestSingleFileSymlinkUpload(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"target.txt": "the target"})
	link := filepath.Join(dir, "link.txt")
	if err := os.Symlink(filepath.Join(dir, "target.txt"), link); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	httpClient, puts := stubS3(t)
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, link, "s3://bucket/prefix/", 4, rec, offlineSessionWith(t, httpClient), uploadTemplate(), "", false, false)
	if err != nil {
		t.Fatalf("NewBucketCopier: %v", err)
	}
	if err := within(t, "cp of a symbolic link", cp.copy); err != nil {
		t.Errorf("copy: %v", err)
	}
	checkPuts(t, puts(), map[string]string{"prefix/link.txt": "the target"})
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.events) != 1 || rec.events[0].bytes != int64(len("the target")) {
		t.Errorf("events %+v, want one of %d bytes", rec.events, len("the target"))
	}
}

// sethkor/s3kor#54: sync from a local folder uploads through the same path as cp -r.
func TestSyncUploadKeepsSubfolders(t *testing.T) {
	for _, quiet := range []bool{true, false} {
		src := nestedTree(t)
		httpClient, puts := stubS3(t)
		sy, err := NewSync(false, src, "s3://bucket/prefix", 4, testReporter(quiet), offlineSessionWith(t, httpClient), uploadTemplate(), "", false)
		if err != nil {
			t.Fatalf("quiet=%v: NewSync: %v", quiet, err)
		}
		if err := within(t, "sync", sy.sync); err != nil {
			t.Errorf("quiet=%v: sync: %v", quiet, err)
		}
		checkPuts(t, puts(), nestedTreeKeys)
	}
}

// aws-sdk-go-v2 sends a key as it is, so an upload's key must have no leading "/" and no "//": to a prefix, to the
// bucket root (s3://b/ and s3://b), one file or a walked tree.
func TestUploadPathsKeys(t *testing.T) {
	src := filepath.Join("data", "src")
	tests := []struct {
		dest      string // the destination's URL path
		recursive bool
		walked    string // the path the walk gives, relative to src, with forward slashes; "" for a single file
		wantLocal string
		wantKey   string
	}{
		{"/prefix", false, "", src, "prefix"}, // one file, to its own name, as aws s3 cp writes it
		{"/a/b.txt", false, "", src, "a/b.txt"},
		{"/prefix/", false, "", src, "prefix/src"},
		{"/", false, "", src, "src"},
		{"", false, "", src, "src"},
		{"/prefix", true, "top.txt", filepath.Join(src, "top.txt"), "prefix/top.txt"},
		{"/prefix/", true, "sub/deeper/b.txt", filepath.Join(src, "sub", "deeper", "b.txt"), "prefix/sub/deeper/b.txt"},
		{"/", true, "sub/a.txt", filepath.Join(src, "sub", "a.txt"), "sub/a.txt"},
		{"", true, "sub/a.txt", filepath.Join(src, "sub", "a.txt"), "sub/a.txt"},
		{"/a/b", true, "", src, "a/b/src"}, // cp -r of a file: the walk reports the file itself, with no path
	}
	for _, tt := range tests {
		cp := &BucketCopier{
			source:    url.URL{Path: src},
			dest:      url.URL{Scheme: "s3", Host: "b", Path: tt.dest},
			recursive: tt.recursive,
		}
		cp.single, cp.toName = singleCopy(cp.source, cp.dest, tt.recursive) // as NewBucketCopier sets them
		local, key := cp.uploadPaths(fileJob{path: filepath.FromSlash(tt.walked)})
		if local != tt.wantLocal || key != tt.wantKey {
			t.Errorf("dest %q, recursive %v, walked %q: got %q, %q; want %q, %q",
				tt.dest, tt.recursive, tt.walked, local, key, tt.wantLocal, tt.wantKey)
		}
	}
}
