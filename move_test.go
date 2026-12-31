package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// moveFake answers S3 requests for the mv tests: a HeadObject with size bytes, a listing of keys, and an empty 204
// for anything else. It records each request as "METHOD /path": path-style, /bucket/key, which the SDK uses for a
// bucket name as short as these tests'.
type moveFake struct {
	size string
	keys []string
	// ifMatch, when set, is how a DELETE with If-Match is answered (a DELETE without one gets 204), with the error
	// code S3 gives that status.
	ifMatch int
	code    string // the error code for ifMatch, when not deleteCodes
	// lastModified and versionID, when set, are a HeadObject's Last-Modified and x-amz-version-id.
	lastModified, versionID string
	// gone is the path, /bucket/key, that a HeadObject finds nothing at (404). Changed while requests are in flight
	// (onGone) only with mu held: mv's two HeadObjects are in flight together.
	gone       string
	goneStatus int    // that HeadObject's status, when not 404
	onGone     func() // when set, called as that HeadObject is answered
	mu         sync.Mutex
	reqs       []string
	ifMatches  []string // each DELETE's If-Match header, "" for none
}

// deleteCodes are S3's error codes for the statuses moveFake answers a conditional DELETE with.
var deleteCodes = map[int]string{http.StatusPreconditionFailed: "PreconditionFailed",
	http.StatusNotImplemented: "NotImplemented", http.StatusNotFound: "NoSuchKey", http.StatusConflict: "ConditionalRequestConflict"}

func (f *moveFake) Do(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, r.Method+" "+r.URL.EscapedPath())
	if r.Method == http.MethodDelete {
		f.ifMatches = append(f.ifMatches, r.Header.Get("If-Match"))
	}
	gone := f.gone
	f.mu.Unlock()
	h := http.Header{}
	status, body := 204, ""
	switch {
	case r.Method == http.MethodDelete && r.Header.Get("If-Match") != "" && f.ifMatch != 0:
		status = f.ifMatch
		code := deleteCodes[status]
		if f.code != "" {
			code = f.code
		}
		body = "<Error><Code>" + code + "</Code></Error>"
	case r.Method == http.MethodHead && r.URL.EscapedPath() == gone:
		status = http.StatusNotFound
		if f.goneStatus != 0 {
			status = f.goneStatus
		}
		if f.onGone != nil {
			f.onGone()
		}
	case r.Method == http.MethodHead:
		status = 200
		h.Set("Content-Length", f.size)
		if f.lastModified != "" {
			h.Set("Last-Modified", f.lastModified)
		}
		if f.versionID != "" {
			h.Set("X-Amz-Version-Id", f.versionID)
		}
	case r.URL.Query().Get("list-type") == "2":
		status = 200
		body = `<ListBucketResult><IsTruncated>false</IsTruncated>`
		for _, k := range f.keys {
			body += `<Contents><Key>` + k + `</Key><Size>1</Size></Contents>`
		}
		body += `</ListBucketResult>`
	}
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)), Request: r}, nil
}

func (f *moveFake) requests() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.reqs...)
}

func (f *moveFake) deleteIfMatches() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.ifMatches...)
}

// doneRecorder is a reporter that keeps the events it is given.
type doneRecorder struct {
	silentReporter
	mu     sync.Mutex
	events []objectEvent
	notes  []string
}

func (d *doneRecorder) done(ev objectEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.events = append(d.events, ev)
}

func (d *doneRecorder) note(msg string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.notes = append(d.notes, msg)
}

func TestOverlappingMove(t *testing.T) {
	for _, tc := range []struct {
		src, dst  string
		recursive bool
		refused   bool
	}{
		{"s3://b/a/", "s3://b/a/sub/", true, true},
		{"s3://b/a", "s3://b/a", true, true},
		{"s3://b/", "s3://b/x/", true, true},
		{"s3://b/a/sub/", "s3://b/a/", true, true},
		{"s3://b/a/", "s3://b/", true, true},
		{"s3://b/a/", "s3://b/b/", true, false},
		{"s3://b/a/", "s3://c/a/", true, false},
		{"s3://b/a/", "s3://b/a/sub/", false, false}, // one key: removeSource refuses it onto itself
		{"/tmp/a", "s3://b/a/", true, false},
	} {
		src, _ := parseLocation(tc.src)
		dst, _ := parseLocation(tc.dst)
		err := overlappingMove(src.Scheme, src.Host, src.Path, dst.Scheme, dst.Host, dst.Path, tc.recursive)
		if (err != nil) != tc.refused {
			t.Errorf("mv %v %s %s: %v, want refused %v", tc.recursive, tc.src, tc.dst, err, tc.refused)
		}
	}
}

// mv's claims: a source's destination is its own for the run, and is compared as any file system might.
func TestMoveClaims(t *testing.T) {
	c := moveClaims(&BucketCopier{source: url.URL{Scheme: "s3", Host: "b"}})
	for i, tc := range []struct {
		dst string
		ok  bool
	}{
		{"s3://b/k", true},
		{"s3://b/K", true}, // S3 keys are case-sensitive
		{"s3://b/k", false},
		{filepath.Join("d", "Foo.txt"), true},
		{filepath.Join("d", "foo.txt"), false}, // one file on a case-insensitive file system
		{filepath.Join("d", "bar"), true},
		{filepath.Join("d", "bar. ."), false}, // one file on Windows, which drops trailing dots and spaces
		{filepath.Join("d.", "baz"), true},
		{filepath.Join("d", "baz"), false},
	} {
		if err := c.claim(fmt.Sprintf("source %d", i), tc.dst); (err == nil) != tc.ok {
			t.Errorf("claim(%q) = %v, want it given %v", tc.dst, err, tc.ok)
		}
	}
	if err := c.claim("source 0", "s3://b/k"); err != nil {
		t.Errorf("claimed again for the same source: %v", err)
	}
}

func TestLocalClaim(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"d/Foo.TXT", "d/foo.txt"},
		{filepath.Join("d", "a. "), "d/a"},
		{"d./a..", "d/a"},
		{"d/../a", "d/../a"}, // only dots: kept (paths are cleaned before they're claimed)
		{"d/...", "d/..."},
	} {
		if got := localClaim(tc.in); got != tc.want {
			t.Errorf("localClaim(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// mv refuses a copy onto the source's own key before sending it, so flags that rewrite the object never run.
func TestClaimCopy(t *testing.T) {
	cp := &BucketCopier{source: url.URL{Scheme: "s3", Host: "b"}}
	if err := cp.claimCopy(types.Object{Key: aws.String("k"), Size: aws.Int64(1)}, "s3://b/k"); err != nil {
		t.Errorf("cp: %v, want the copy sent", err)
	}
	cp.claims = moveClaims(cp)
	if err := cp.claimCopy(types.Object{Key: aws.String("k"), Size: aws.Int64(1)}, "s3://b/k"); err == nil || !strings.Contains(err.Error(), "onto itself") {
		t.Errorf("onto itself: %v, want refused", err)
	}
	if err := cp.claimCopy(types.Object{Key: aws.String("x"), Size: aws.Int64(1)}, "s3://b/k"); err == nil || !strings.Contains(err.Error(), "another source of this move, s3://b/k") {
		t.Errorf("onto a key that a copy onto itself claimed: %v, want refused", err)
	}
	if err := cp.claimCopy(types.Object{Key: aws.String("a"), Size: aws.Int64(1)}, "s3://c/k"); err != nil {
		t.Errorf("first claim: %v", err)
	}
	if err := cp.claimCopy(types.Object{Key: aws.String("b"), Size: aws.Int64(1)}, "s3://c/k"); err == nil || !strings.Contains(err.Error(), "another source of this move, s3://b/a") {
		t.Errorf("second claim: %v, want refused", err)
	}
}

// Without -r, mv needs one object's key: a bucket or a prefix would move everything under it.
func TestNewMoverNeedsAKey(t *testing.T) {
	for _, src := range []string{"s3://b", "s3://b/", "s3://b/dir/"} {
		_, err := newMover(false, src, t.TempDir(), 4, false, nil, offlineSession(t), uploadTemplate())
		if err == nil || !strings.Contains(err.Error(), "without -r") {
			t.Errorf("mv %s: %v, want a refusal", src, err)
		}
	}
}

// mv takes ?, # and % in a key as typed, and wildcards with its flags: without them (nil) a wildcard is refused, as
// is a name that isn't a bucket's (PR 133).
func TestNewMoverLiteralURI(t *testing.T) {
	for uri, want := range map[string]string{
		"s3://b/k?x":         "are wildcards",
		"s3://b/report?.csv": "are wildcards",
		"s3://user@b/k":      "isn't a bucket name",
		"s3://b:1/k":         "isn't a bucket name",
	} {
		for _, args := range [][2]string{{uri, t.TempDir()}, {t.TempDir(), uri}} {
			_, err := newMover(false, args[0], args[1], 4, true, nil, offlineSession(t), uploadTemplate())
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("mv -r %s %s: %v, want a refusal (%s)", args[0], args[1], err, want)
			}
		}
	}
	for uri, key := range map[string]string{"s3://b/k#x": "k#x", "s3://b/a%20b": "a%20b", "S3://b/a b+ü": "a b+ü",
		"s3://b/k?x": "k?x"} {
		cp, err := newMover(false, uri, t.TempDir(), 4, false, nil, offlineSession(t), uploadTemplate(),
			withSelection(&selectFlags{raw: true}))
		if err != nil {
			t.Errorf("mv %s: %v", uri, err)
			continue
		}
		if cp.srcLister.onlyKey != key {
			t.Errorf("mv %s moves %q, want %q", uri, cp.srcLister.onlyKey, key)
		}
	}
}

// With wildcards, mv needs no -r (the pattern names the keys) and moves what matches, not one key; a pattern whose
// folder overlaps the destination in one bucket is refused even without -r, as ** could reach what it writes.
func TestNewMoverWildcard(t *testing.T) {
	sf := &selectFlags{}
	cp, err := newMover(false, "s3://b/logs/*.gz", t.TempDir(), 4, false, nil, offlineSession(t), uploadTemplate(),
		withSelection(sf))
	if err != nil {
		t.Fatal(err)
	}
	if cp.srcLister.onlyKey != "" || !cp.sel.hasPattern() {
		t.Errorf("onlyKey %q, pattern %v: want the pattern, not one key", cp.srcLister.onlyKey, cp.sel.hasPattern())
	}
	_, err = newMover(false, "s3://b/logs/**.gz", "s3://b/logs/old/", 4, false, nil, offlineSession(t),
		uploadTemplate(), withSelection(sf))
	if err == nil || !strings.Contains(err.Error(), "overlap") {
		t.Errorf("mv s3://b/logs/**.gz s3://b/logs/old/: %v, want the overlap refused", err)
	}
}

// mv takes cp's --part-size and --multipart-threshold, checked the same way.
func TestNewMoverTransferSizes(t *testing.T) {
	_, err := newMover(false, t.TempDir(), "s3://b/k", 4, true, nil, offlineSession(t), uploadTemplate(),
		withTransferSizes(transferSizes{part: 1024}))
	if err == nil || !strings.Contains(err.Error(), "--part-size") {
		t.Errorf("mv --part-size 1KiB: %v, want a refusal", err)
	}
	cp, err := newMover(false, t.TempDir(), "s3://bucket/k", 4, true, nil, offlineSessionWith(t, newMultipartStub(0)),
		uploadTemplate(), withTransferSizes(transferSizes{part: 64 << 20}))
	if err != nil {
		t.Fatalf("mv --part-size 64MiB: %v", err)
	}
	if cp.sizes.part != 64<<20 {
		t.Errorf("mv --part-size 64MiB: sizes %+v, want part 64MiB", cp.sizes)
	}
}

func TestSplitURI(t *testing.T) {
	if b, k, ok := splitURI("s3://b/dir/k?x"); !ok || b != "b" || k != "dir/k?x" {
		t.Errorf("got %q %q %v", b, k, ok)
	}
	if _, _, ok := splitURI("/tmp/s3://b/k"); ok {
		t.Error("a local path read as an S3 URI")
	}
}

// newTestMover is a copier with svc and destSvc sending to fake, and its moveReporter.
func newTestMover(t *testing.T, fake *moveFake) (*BucketCopier, *moveReporter, *doneRecorder) {
	t.Helper()
	svc := offlineSessionWith(t, fake).s3Client()
	rec := &doneRecorder{}
	cp := &BucketCopier{svc: svc, destSvc: svc, errors: make(chan copyError, 10)}
	m := &moveReporter{reporter: rec, cp: cp}
	cp.rep = m
	return cp, m, rec
}

func TestMoveReporter(t *testing.T) {
	t.Run("S3 to S3: checked, then the source deleted", func(t *testing.T) {
		fake := &moveFake{size: "7"}
		cp, m, rec := newTestMover(t, fake)
		m.done(objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7})
		if got := fake.requests(); len(got) != 2 || got[0] != "HEAD /c/k" || got[1] != "DELETE /b/k" {
			t.Errorf("requests %q, want a HEAD of the copy, then a DELETE of the source", got)
		}
		if len(rec.events) != 1 || rec.events[0].op != opMove {
			t.Errorf("reported %+v, want one move", rec.events)
		}
		if len(cp.errors) != 0 {
			t.Errorf("%d failures", len(cp.errors))
		}
	})

	t.Run("a copy of the wrong size keeps the source", func(t *testing.T) {
		fake := &moveFake{size: "6"}
		cp, m, rec := newTestMover(t, fake)
		m.done(objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7})
		for _, r := range fake.requests() {
			if strings.HasPrefix(r, "DELETE") {
				t.Errorf("deleted the source: %q", fake.requests())
			}
		}
		if len(rec.events) != 0 || len(cp.errors) != 1 {
			t.Errorf("reported %+v and %d failures, want no move and one failure", rec.events, len(cp.errors))
		}
		if err := <-cp.errors; !strings.Contains(err.Error(), "source is kept") {
			t.Errorf("failure %q", err)
		}
	})

	t.Run("onto itself: nothing deleted", func(t *testing.T) {
		fake := &moveFake{size: "7"}
		cp, m, _ := newTestMover(t, fake)
		m.done(objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://b/k", bytes: 7})
		if len(fake.requests()) != 0 || len(cp.errors) != 1 {
			t.Errorf("requests %q, %d failures; want none and one", fake.requests(), len(cp.errors))
		}
	})

	t.Run("kept or skipped: nothing deleted", func(t *testing.T) {
		fake := &moveFake{size: "7"}
		cp, m, rec := newTestMover(t, fake)
		for _, op := range []op{opKept, opSkip} {
			m.done(objectEvent{op: op, src: "s3://b/k", dst: "s3://c/k", bytes: 7})
		}
		if len(fake.requests()) != 0 || len(cp.errors) != 2 || len(rec.events) != 0 {
			t.Errorf("requests %q, %d failures, events %+v; want no request, two failures, no move",
				fake.requests(), len(cp.errors), rec.events)
		}
		// https://github.com/sethkor/s3kor/issues/142: a destination the overwrite flags kept says so.
		if err := <-cp.errors; !strings.Contains(err.Error(), "s3://c/k exists and was kept") {
			t.Errorf("failure %q, want the kept destination named", err)
		}
	})

	t.Run("upload: a file changed since is kept", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "a.txt")
		if err := os.WriteFile(file, []byte("12345678"), 0o600); err != nil {
			t.Fatal(err)
		}
		cp, m, _ := newTestMover(t, &moveFake{size: "7"})
		m.done(objectEvent{op: opUpload, src: file, dst: "s3://c/a.txt", bytes: 7})
		if _, err := os.Stat(file); err != nil || len(cp.errors) != 1 {
			t.Errorf("stat %v, %d failures; want the file kept and one failure", err, len(cp.errors))
		}
	})

	t.Run("upload: a file modified since, same size, is kept", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "a.txt")
		if err := os.WriteFile(file, []byte("1234567"), 0o600); err != nil {
			t.Fatal(err)
		}
		read := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) // the walk's ModTime, before the edit
		cp, m, rec := newTestMover(t, &moveFake{size: "7"})
		m.done(objectEvent{op: opUpload, src: file, dst: "s3://c/a.txt", bytes: 7, modTime: read})
		if _, err := os.Stat(file); err != nil || len(cp.errors) != 1 || len(rec.events) != 0 {
			t.Errorf("stat %v, %d failures, events %+v; want the file kept and one failure", err, len(cp.errors), rec.events)
		}
		if err := <-cp.errors; !strings.Contains(err.Error(), "modified since") {
			t.Errorf("failure %q", err)
		}
	})

	t.Run("upload: the local file removed", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "a.txt")
		if err := os.WriteFile(file, []byte("1234567"), 0o600); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(file)
		if err != nil {
			t.Fatal(err)
		}
		fake := &moveFake{size: "7"}
		cp, m, rec := newTestMover(t, fake)
		m.done(objectEvent{op: opUpload, src: file, dst: "s3://c/a.txt", bytes: 7, modTime: info.ModTime()})
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Errorf("the source file is still there: %v", err)
		}
		if len(rec.events) != 1 || len(cp.errors) != 0 {
			t.Errorf("reported %+v and %d failures", rec.events, len(cp.errors))
		}
	})

	t.Run("download: checked on disk, then the object deleted", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "a.txt")
		if err := os.WriteFile(file, []byte("1234567"), 0o600); err != nil {
			t.Fatal(err)
		}
		fake := &moveFake{}
		_, m, rec := newTestMover(t, fake)
		m.done(objectEvent{op: opDownload, src: "s3://b/a.txt", dst: file, bytes: 7})
		if got := fake.requests(); len(got) != 1 || got[0] != "DELETE /b/a.txt" {
			t.Errorf("requests %q, want the object deleted", got)
		}
		if len(rec.events) != 1 {
			t.Errorf("reported %+v", rec.events)
		}

		fake = &moveFake{}
		cp, m, _ := newTestMover(t, fake)
		m.done(objectEvent{op: opDownload, src: "s3://b/a.txt", dst: file, bytes: 8})
		if len(fake.requests()) != 0 || len(cp.errors) != 1 {
			t.Errorf("a short download: requests %q, %d failures; want none and one", fake.requests(), len(cp.errors))
		}
	})
}

// https://github.com/sethkor/s3kor/issues/142: the source's delete is conditional on the ETag copied (If-Match). A 412
// (or 409) keeps the source as it is and fails the object, but a source that has gone (NoSuchKey, or 412 and then
// nothing there) is moved (https://github.com/sethkor/s3kor/issues/354); a 501 sends the delete again without the
// condition, and every later one goes without it, except for a source already found gone; no ETag, no condition.
func TestMoveConditionalDelete(t *testing.T) {
	const etag = `"0123456789abcdef0123456789abcdef"`
	for _, tc := range []struct {
		name      string
		ev        objectEvent
		answer    int      // the status of a conditional DELETE
		code      string   // its error code, when not deleteCodes
		gone      string   // moveFake.gone
		ifMatches []string // each DELETE's If-Match
		failure   string   // in the object's failure, "" for a move
	}{
		{"S3 to S3, unchanged: deleted", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7, etag: etag},
			0, "", "", []string{etag}, ""},
		{"download, unchanged: deleted", objectEvent{op: opDownload, src: "s3://b/k", bytes: 7, etag: etag},
			0, "", "", []string{etag}, ""},
		{"overwritten since its copy: 412 keeps it", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7,
			etag: etag}, http.StatusPreconditionFailed, "", "", []string{etag}, "the source changed after its copy"},
		{"gone since its copy, 404: moved", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7, etag: etag},
			http.StatusNotFound, "", "", []string{etag}, ""},
		{"gone since its copy, 412: moved", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7, etag: etag},
			http.StatusPreconditionFailed, "", "/b/k", []string{etag}, ""},
		{"gone before the check of another bucket's source: moved", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k",
			bytes: 7, etag: etag, modTime: time.Unix(1, 0)}, http.StatusNotFound, "", "/b/k", []string{etag}, ""},
		{"gone before that check, then the first 501: a failure, never a plain delete", objectEvent{op: opCopy,
			src: "s3://b/k", dst: "s3://c/k", bytes: 7, etag: etag, modTime: time.Unix(1, 0)}, http.StatusNotImplemented, "",
			"/b/k", []string{etag}, "so nothing was deleted"},
		{"gone before that check, but no condition for the delete: a failure", objectEvent{op: opCopy, src: "s3://b/k",
			dst: "s3://c/k", bytes: 7, modTime: time.Unix(1, 0)}, 0, "", "/b/k", nil, "the source couldn't be checked"},
		{"a 404 for something else: a failure", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7,
			etag: etag}, http.StatusNotFound, "NoSuchAccessPoint", "/b/k", []string{etag}, "not deleted: operation error"},
		{"a 404 for the bucket: a failure", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7, etag: etag},
			http.StatusNotFound, "NoSuchBucket", "", []string{etag}, "not deleted: operation error"},
		{"a write in flight at once: 409", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7, etag: etag},
			http.StatusConflict, "", "", []string{etag}, "the source changed or was deleted after its copy"},
		{"another kind of 409: reported as it is", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7,
			etag: etag}, http.StatusConflict, "OperationAborted", "", []string{etag},
			"copied to s3://c/k, but not deleted: operation error"},
		{"not implemented: 501, then deleted without it", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k",
			bytes: 7, etag: etag}, http.StatusNotImplemented, "", "", []string{etag, ""}, ""},
		{"no ETag: a plain delete", objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7},
			http.StatusPreconditionFailed, "", "", []string{""}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.ev.op == opDownload {
				tc.ev.dst = filepath.Join(t.TempDir(), "k")
				if err := os.WriteFile(tc.ev.dst, []byte("1234567"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			fake := &moveFake{size: "7", ifMatch: tc.answer, code: tc.code, gone: tc.gone}
			cp, m, rec := newTestMover(t, fake)
			m.done(tc.ev)
			if got := fake.deleteIfMatches(); !slices.Equal(got, tc.ifMatches) {
				t.Errorf("DELETEs with If-Match %q, want %q", got, tc.ifMatches)
			}
			wantNotes := 0
			if tc.answer == http.StatusNotImplemented {
				wantNotes = 1
			}
			if len(rec.notes) != wantNotes {
				t.Errorf("notes %q, want %d", rec.notes, wantNotes)
			}
			if tc.failure == "" {
				if len(rec.events) != 1 || rec.events[0].op != opMove || len(cp.errors) != 0 {
					t.Errorf("reported %+v and %d failures, want one move", rec.events, len(cp.errors))
				}
				return
			}
			if len(rec.events) != 0 || len(cp.errors) != 1 {
				t.Fatalf("reported %+v and %d failures, want one failure", rec.events, len(cp.errors))
			}
			if err := <-cp.errors; !strings.Contains(err.Error(), tc.failure) {
				t.Errorf("failure %q, want %q", err, tc.failure)
			}
		})
	}

	t.Run("after a 501, later deletes go without the condition", func(t *testing.T) {
		fake := &moveFake{size: "7", ifMatch: http.StatusNotImplemented}
		cp, m, rec := newTestMover(t, fake)
		m.done(objectEvent{op: opCopy, src: "s3://b/k1", dst: "s3://c/k1", bytes: 7, etag: etag})
		m.done(objectEvent{op: opCopy, src: "s3://b/k2", dst: "s3://c/k2", bytes: 7, etag: etag})
		if got, want := fake.deleteIfMatches(), []string{etag, "", ""}; !slices.Equal(got, want) {
			t.Errorf("DELETEs with If-Match %q, want %q", got, want)
		}
		if len(rec.events) != 2 || len(cp.errors) != 0 {
			t.Errorf("reported %+v and %d failures, want two moves", rec.events, len(cp.errors))
		}
		if len(rec.notes) != 1 || !strings.Contains(rec.notes[0], "501") {
			t.Errorf("notes %q, want one saying the deletes go without the condition", rec.notes)
		}
	})

	// https://github.com/sethkor/s3kor/issues/358: once the check has found the source gone, no plain delete is sent.
	gone := objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7, etag: etag, modTime: time.Unix(1, 0)}
	wantFailure := func(t *testing.T, cp *BucketCopier, want string) {
		t.Helper()
		if len(cp.errors) != 1 {
			t.Fatalf("%d failures, want one", len(cp.errors))
		}
		if err := <-cp.errors; !strings.Contains(err.Error(), want) {
			t.Errorf("failure %q, want %q", err, want)
		}
	}

	t.Run("found gone, then another worker's 501: a failure, never a plain delete", func(t *testing.T) {
		fake := &moveFake{size: "7", ifMatch: http.StatusNotImplemented, gone: "/b/k"}
		cp, m, rec := newTestMover(t, fake)
		fake.onGone = func() { // the other worker, between the check and the delete
			m.done(objectEvent{op: opCopy, src: "s3://b/k2", dst: "s3://c/k2", bytes: 7, etag: `"k2"`})
		}
		m.done(gone)
		if got, want := fake.deleteIfMatches(), []string{`"k2"`, "", etag}; !slices.Equal(got, want) {
			t.Errorf("DELETEs with If-Match %q, want %q", got, want)
		}
		if len(rec.events) != 1 || rec.events[0].src != "s3://b/k2" {
			t.Errorf("reported %+v, want the other worker's move alone", rec.events)
		}
		if len(rec.notes) != 1 {
			t.Errorf("notes %q, want one", rec.notes)
		}
		wantFailure(t, cp, "so nothing was deleted")
	})

	t.Run("found gone, then written again: 412 keeps it", func(t *testing.T) {
		fake := &moveFake{size: "7", ifMatch: http.StatusPreconditionFailed, gone: "/b/k"}
		cp, m, rec := newTestMover(t, fake)
		fake.onGone = func() {
			fake.mu.Lock()
			fake.gone = ""
			fake.mu.Unlock()
		}
		m.done(gone)
		if got, want := fake.deleteIfMatches(), []string{etag}; !slices.Equal(got, want) {
			t.Errorf("DELETEs with If-Match %q, want %q", got, want)
		}
		if len(rec.events) != 0 {
			t.Errorf("reported %+v, want no move", rec.events)
		}
		wantFailure(t, cp, "the source changed after its copy")
	})

	t.Run("412, but the source can't be headed: it may have been deleted", func(t *testing.T) {
		fake := &moveFake{size: "7", ifMatch: http.StatusPreconditionFailed, gone: "/b/k", goneStatus: http.StatusForbidden}
		cp, m, rec := newTestMover(t, fake)
		m.done(objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7, etag: etag})
		if len(rec.events) != 0 {
			t.Errorf("reported %+v, want no move", rec.events)
		}
		wantFailure(t, cp, "the source changed or was deleted after its copy")
	})
}

// https://github.com/sethkor/s3kor/issues/345: a throttled delete of the source waits at most deleteMaxBackoff before
// each retry, and is tried more often than the 31 attempts of other requests.
func TestMoveThrottledDelete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const throttled = 40
		fake, deletes := &moveFake{size: "7"}, 0
		sess := retryingSession(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodDelete {
				if deletes++; deletes <= throttled {
					return slowDownResponse(), nil
				}
			}
			return fake.Do(r)
		}))
		cp, m, rec := newTestMover(t, fake)
		cp.svc = sess.s3Client()
		start := time.Now()
		m.done(objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7, etag: `"e"`})
		if took := time.Since(start); took > throttled*deleteMaxBackoff {
			t.Errorf("%d throttled attempts waited %v, want at most %v each", throttled, took, deleteMaxBackoff)
		}
		if len(rec.events) != 1 || len(cp.errors) != 0 || deletes != throttled+1 {
			t.Errorf("reported %+v and %d failures after %d deletes, want one move after %d", rec.events, len(cp.errors),
				deletes, throttled+1)
		}
	})
}

// https://github.com/sethkor/s3kor/issues/142: mv refuses --version-id, given at all, as it parses (exit 2), pointing
// at cp --version-id and rm --version-id.
func TestMvRefusesVersionID(t *testing.T) {
	for _, args := range [][]string{
		{"mv", "--version-id", "abc", "s3://b/k", "s3://b/j"},
		{"mv", "s3://b/k", "s3://b/j", "--version-id", ""},
	} {
		_, err := app.Parse(args)
		if !errors.Is(err, errMvVersionID) {
			t.Errorf("%q: %v, want the refusal", args, err)
			continue
		}
		for _, want := range []string{"cp --version-id", "rm --version-id"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%q: %q doesn't say %s", args, err, want)
			}
		}
	}
	if _, err := app.Parse([]string{"mv", "s3://b/k", "s3://b/j"}); err != nil {
		t.Errorf("mv without --version-id: %v", err)
	}
}

// mv without -r moves one key, not the keys it prefixes.
func TestListOnlyKey(t *testing.T) {
	fake := &moveFake{keys: []string{"x.txt", "x.txt.bak"}}
	bl, err := listerFor("s3://b/x.txt", false, 4, offlineSessionWith(t, fake).s3Client())
	if err != nil {
		t.Fatal(err)
	}
	bl.onlyKey = "x.txt"
	bl.objects = make(chan []types.Object, 4)
	if err = bl.listObjects(false); err != nil {
		t.Fatal(err)
	}
	var got []string
	for page := range bl.objects {
		for _, o := range page {
			got = append(got, aws.ToString(o.Key))
		}
	}
	if len(got) != 1 || got[0] != "x.txt" {
		t.Errorf("listed %q, want x.txt alone", got)
	}
}

// rm takes ?, # and % in a key as typed, and refuses a wildcard without its flags.
func TestNewBucketDeleterLiteralURI(t *testing.T) {
	_, err := NewBucketDeleter(false, "s3://b/k?x", nil, 4, false, true, false, offlineSession(t), nil)
	if err == nil || !strings.Contains(err.Error(), "are wildcards") {
		t.Errorf("rm -r s3://b/k?x: %v, want a refusal", err)
	}
	for uri, key := range map[string]string{"s3://b/notes#old": "notes#old", "s3://b/a%20b": "a%20b",
		"s3://b/k?x": "k?x", "s3://b/ünï": "ünï"} {
		bd, err := NewBucketDeleter(false, uri, nil, 4, false, false, false, offlineSession(t),
			&selectFlags{raw: true})
		if err != nil {
			t.Errorf("rm %s: %v", uri, err)
			continue
		}
		if got := bd.source.Path[1:]; got != key {
			t.Errorf("rm %s deletes %q, want %q", uri, got, key)
		}
	}
	// Without -r, a bucket or a key ending in / is refused on every OS (a key's separator is /, never \).
	for _, uri := range []string{"s3://b", "s3://b/", "s3://b/dir/", "s3://b/ü/"} {
		_, err := NewBucketDeleter(false, uri, nil, 4, false, false, false, offlineSession(t), &selectFlags{})
		if err == nil || !strings.Contains(err.Error(), "must pass an object") {
			t.Errorf("rm %s without -r: %v, want a refusal", uri, err)
		}
	}
}

// A one-key mv whose key the listing didn't find fails, as aws s3 mv does.
func TestMissingKey(t *testing.T) {
	cp := &BucketCopier{source: url.URL{Scheme: "s3", Host: "b", Path: "/k"}, srcLister: &BucketLister{onlyKey: "k"}}
	if err := missingKey(cp, "moved"); err == nil || !strings.Contains(err.Error(), "s3://b/k: no such object") {
		t.Errorf("not found: %v, want an error", err)
	}
	cp.srcLister.onlyKeyFound.Store(true)
	if err := missingKey(cp, "moved"); err != nil {
		t.Errorf("found: %v", err)
	}
	for _, other := range []*BucketCopier{{}, {srcLister: &BucketLister{}}} { // a local source; mv -r
		if err := missingKey(other, "moved"); err != nil {
			t.Errorf("%+v: %v", other.srcLister, err)
		}
	}
	// cp to the copy's own name says copied; with --version-id the listing itself fails a missing version.
	cp = &BucketCopier{source: url.URL{Scheme: "s3", Host: "b", Path: "/k"}, srcLister: &BucketLister{onlyKey: "k"}}
	if err := missingKey(cp, "copied"); err == nil || !strings.Contains(err.Error(), "no such object, nothing copied") {
		t.Errorf("cp, not found: %v, want an error", err)
	}
	cp.srcLister.versionID = "v1"
	if err := missingKey(cp, "copied"); err != nil {
		t.Errorf("cp --version-id: %v, want none (listVersion's to report)", err)
	}
}

// https://github.com/sethkor/s3kor/issues/142: an S3 to S3 move into another bucket name heads the source after the
// copy, and keeps it when the copy turns out to be the source itself (an access point alias): its version is the one
// the copy made, or it was written after it was listed. Within one bucket name there is no such check.
func TestMoveCheckNotSource(t *testing.T) {
	listed := time.Date(2026, 1, 2, 3, 4, 5, 678e6, time.UTC) // a listing's LastModified has milliseconds
	const sameSecond, later = "Fri, 02 Jan 2026 03:04:05 GMT", "Fri, 02 Jan 2026 03:04:09 GMT"
	for _, tc := range []struct {
		name                    string
		dst                     string
		lastModified, versionID string // the HEAD's
		destVersion             string // the copy's
		requests                []string
		failure                 string // "" for a move
	}{
		{"another bucket, unchanged: moved", "s3://c/k", sameSecond, "", "",
			[]string{"HEAD /c/k", "HEAD /b/k", "DELETE /b/k"}, ""},
		{"versioned, another version: moved", "s3://c/k", sameSecond, "v1", "v2",
			[]string{"HEAD /c/k", "HEAD /b/k", "DELETE /b/k"}, ""},
		{"the source's version is the copy's: kept", "s3://c/k", sameSecond, "v2", "v2",
			[]string{"HEAD /c/k", "HEAD /b/k"}, "which is the source itself"},
		{"written since it was listed: kept", "s3://c/k", later, "", "",
			[]string{"HEAD /c/k", "HEAD /b/k"}, "has been written since it was listed"},
		{"unversioned: a null version ID is no match", "s3://c/k", sameSecond, "null", "null",
			[]string{"HEAD /c/k", "HEAD /b/k", "DELETE /b/k"}, ""},
		{"one bucket name: no check", "s3://b/k2", later, "", "",
			[]string{"HEAD /b/k2", "DELETE /b/k"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &moveFake{size: "7", lastModified: tc.lastModified, versionID: tc.versionID}
			cp, m, rec := newTestMover(t, fake)
			m.done(objectEvent{op: opCopy, src: "s3://b/k", dst: tc.dst, bytes: 7, modTime: listed,
				destVersion: tc.destVersion})
			// The two HEADs are sent together, so in either order; a DELETE comes after both.
			got := fake.requests()
			if n := len(got); n >= 2 {
				slices.Sort(got[:2])
				slices.Reverse(got[:2]) // as tc.requests has them: /c/k, then /b/k
			}
			if !slices.Equal(got, tc.requests) {
				t.Errorf("requests %q, want %q (the HEADs in either order)", got, tc.requests)
			}
			if tc.failure == "" {
				if len(rec.events) != 1 || len(cp.errors) != 0 {
					t.Errorf("reported %+v and %d failures, want one move", rec.events, len(cp.errors))
				}
				return
			}
			if len(rec.events) != 0 || len(cp.errors) != 1 {
				t.Fatalf("reported %+v and %d failures, want one failure", rec.events, len(cp.errors))
			}
			if err := <-cp.errors; !strings.Contains(err.Error(), tc.failure) {
				t.Errorf("failure %q, want %q", err, tc.failure)
			}
		})
	}

	// https://github.com/sethkor/s3kor/issues/423: the two HEADs are in flight at the same time. Each is answered only
	// once both have arrived, so sent one after the other the first would never be answered.
	t.Run("the two HEADs are sent together", func(t *testing.T) {
		fake := &moveFake{size: "7", lastModified: sameSecond}
		var (
			mu      sync.Mutex
			arrived int
			both    = make(chan struct{})
		)
		together := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				mu.Lock()
				if arrived++; arrived == 2 {
					close(both)
				}
				mu.Unlock()
				select {
				case <-both:
				case <-time.After(10 * time.Second):
					return nil, errors.New("a HEAD waited 10 s for the other: they aren't sent together")
				}
			}
			return fake.Do(r)
		})
		svc := offlineSessionWith(t, together).s3Client()
		rec := &doneRecorder{}
		cp := &BucketCopier{svc: svc, destSvc: svc, errors: make(chan copyError, 10)}
		m := &moveReporter{reporter: rec, cp: cp}
		m.done(objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7, modTime: listed})
		if len(rec.events) != 1 || len(cp.errors) != 0 {
			t.Errorf("reported %+v and %d failures, want one move", rec.events, len(cp.errors))
		}
		if got := fake.requests(); len(got) != 3 || got[2] != "DELETE /b/k" {
			t.Errorf("requests %q, want two HEADs, then the DELETE", got)
		}
	})

	// Both checks fail: the copy's is the one reported, as when the source was headed only after it passed.
	t.Run("a copy of the wrong size, and a source written since: the copy's failure", func(t *testing.T) {
		fake := &moveFake{size: "6", lastModified: later}
		cp, m, rec := newTestMover(t, fake)
		m.done(objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 7, modTime: listed})
		if len(rec.events) != 0 || len(cp.errors) != 1 {
			t.Fatalf("reported %+v and %d failures, want one failure", rec.events, len(cp.errors))
		}
		if err := <-cp.errors; !strings.Contains(err.Error(), "the copy is 6 bytes, not 7") {
			t.Errorf("failure %q, want the copy's size", err)
		}
		for _, r := range fake.requests() {
			if strings.HasPrefix(r, "DELETE") {
				t.Errorf("deleted the source: %q", fake.requests())
			}
		}
	})
}
