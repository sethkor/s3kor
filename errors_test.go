package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/iafan/cwalk"
)

func TestExitCode(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{"success", nil, exitOK},
		{"setup", asSetupError(errors.New("no such bucket")), exitUsage},
		{"wrapped setup", fmt.Errorf("context: %w", asSetupError(errors.New("x"))), exitUsage},
		{"object failures", copyErrorList{errorList: []copyError{{error: errors.New("x")}}}, exitFailed},
		{"other", errors.New("listing failed"), exitFailed},
	}
	for _, tt := range tests {
		if got := exitCode(tt.err); got != tt.want {
			t.Errorf("%s: exitCode = %d, want %d", tt.name, got, tt.want)
		}
	}
	if asSetupError(nil) != nil {
		t.Error("asSetupError(nil) is not nil")
	}
}

// sethkor/s3kor#40: running out of file handles was not reported.
func TestReportErrorTooManyOpenFiles(t *testing.T) {
	emfile := &fs.PathError{Op: "open", Path: "/src/a.txt", Err: errTooManyOpenFiles}
	err := copyErrorList{errorList: []copyError{
		{error: emfile},
		{error: errors.New("b.txt AccessDenied")},
	}}
	if !isTooManyOpenFiles(err) {
		t.Fatal("isTooManyOpenFiles: want true for a list holding EMFILE")
	}

	var out bytes.Buffer
	if code := reportError(&out, err, true); code != exitFailed {
		t.Errorf("exit code = %d, want %d", code, exitFailed)
	}
	got := out.String()
	for _, want := range []string{"/src/a.txt", "b.txt AccessDenied", "2 failed", "--concurrent", "ulimit -Hn"} {
		if !strings.Contains(got, want) {
			t.Errorf("report %q lacks %q", got, want)
		}
	}
}

func TestReportErrorPlain(t *testing.T) {
	var out bytes.Buffer
	if code := reportError(&out, asSetupError(errors.New("bucket not found")), true); code != exitUsage {
		t.Errorf("exit code = %d, want %d", code, exitUsage)
	}
	if got := out.String(); got != "s3kor: error: bucket not found\n" {
		t.Errorf("report = %q", got)
	}
	if isTooManyOpenFiles(errors.New("bucket not found")) {
		t.Error("isTooManyOpenFiles: want false")
	}

	out.Reset()
	if code := reportError(&out, nil, true); code != exitOK || out.Len() != 0 {
		t.Errorf("nil error: code %d, output %q; want 0 and nothing", code, out.String())
	}
}

// The walker's own errors can't be unwrapped, so their text is checked.
func TestIsTooManyOpenFilesByText(t *testing.T) {
	if !isTooManyOpenFiles(errors.New("open /src: " + errTooManyOpenFiles.Error())) {
		t.Error("want true for the EMFILE text")
	}
}

func TestReportWalkErrors(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a", "b"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	walkErr := cwalk.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if info != nil && info.Mode().IsRegular() {
			return errors.New("cannot read " + path)
		}
		return nil
	})
	if walkErr == nil {
		t.Fatal("cwalk.Walk: want an error list, got nil")
	}

	errs := make(chan copyError, 10)
	reportWalkErrors(walkErr, errs)
	reportWalkErrors(cwalk.ErrNotDir, errs) // walking a single file isn't a failure
	reportWalkErrors(nil, errs)
	close(errs)
	var got []string
	for e := range errs {
		got = append(got, e.Error())
	}
	if len(got) != 2 {
		t.Fatalf("reported %q, want one error per file", got)
	}
}

// sethkor/s3kor#40: a source file that can't be opened is a failed object, not a silent skip.
func TestCopyFileReportsOpenFailure(t *testing.T) {
	// A relative source: url.Parse reads a Windows absolute path such as C:\... as a scheme, leaving no path.
	t.Chdir(t.TempDir())
	src := "a.txt"
	if err := os.WriteFile(src, []byte("a"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := NewBucketCopier(false, src, "s3://bucket/key", 2, nil, offlineSession(t), uploadTemplate(), "", false, false)
	if err != nil {
		t.Fatalf("NewBucketCopier: %v", err)
	}
	info, err := os.Lstat(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(src); err != nil {
		t.Fatal(err)
	}

	cp.copyFile(fileJob{path: src, info: info}) // fails to open, so makes no AWS call
	select {
	case e := <-cp.errors:
		if !errors.Is(e, fs.ErrNotExist) || !strings.Contains(e.Error(), src) {
			t.Errorf("error = %v, want a not-exist error for %s", e, src)
		}
	default:
		t.Fatal("copyFile reported no error for a missing file")
	}
}

func TestListingErrors(t *testing.T) {
	failed := &BucketLister{}
	failed.setListError(errors.New("listing s3://bucket: AccessDenied"))
	got := listingErrors(nil, &BucketLister{}, failed)
	if len(got) != 1 || !strings.Contains(got[0].Error(), "AccessDenied") {
		t.Errorf("listingErrors = %v, want the one failure", got)
	}
}

// A sync whose destination listing failed must not transfer everything again.
func TestDestListingFailed(t *testing.T) {
	failed := &BucketLister{}
	failed.setListError(errors.New("listing s3://dest: AccessDenied"))
	if !(&BucketSyncer{destLister: failed}).destListingFailed() {
		t.Error("destListingFailed = false for a failed listing")
	}
	if (&BucketSyncer{destLister: &BucketLister{}}).destListingFailed() {
		t.Error("destListingFailed = true for a listing that succeeded")
	}
}

func TestArchivedCount(t *testing.T) {
	archived := &smithy.GenericAPIError{Code: "InvalidObjectState", Message: "not valid for the object's storage class"}
	gone := &smithy.GenericAPIError{Code: "NoSuchKey"}
	tests := []struct {
		name string
		err  error
		want int
	}{
		{"nil", nil, 0},
		{"another error", errors.New("boom"), 0},
		{"another S3 error", gone, 0},
		{"archived, wrapped", fmt.Errorf("s3://b/k: %w", &smithy.OperationError{Err: archived}), 1},
		{"a list, counted per object", copyErrorList{errorList: []copyError{
			{error: archived}, {error: gone}, {error: fmt.Errorf("x: %w", archived)}}}, 2},
		{"a wrapped list", fmt.Errorf("copy: %w", copyErrorList{errorList: []copyError{{error: archived}}}), 1},
		// https://github.com/sethkor/s3kor/issues/225: a tar entry already started is archived as zeros, a failure.
		{"after a tar entry started", fmt.Errorf("k: %w", entryStartedError{fmt.Errorf("zeros: %w", archived)}), 0},
	}
	for _, tt := range tests {
		if got := archivedCount(tt.err); got != tt.want {
			t.Errorf("%s: archivedCount %d, want %d", tt.name, got, tt.want)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/221: the archived notes name the storage class S3's InvalidObjectState gives,
// with an Intelligent-Tiering object's access tier, and fall back to the archive classes where it gives none.
func TestArchivedClass(t *testing.T) {
	deep := &types.InvalidObjectState{StorageClass: types.StorageClassDeepArchive}
	glacier := &types.InvalidObjectState{StorageClass: types.StorageClassGlacier}
	it := &types.InvalidObjectState{StorageClass: types.StorageClassIntelligentTiering,
		AccessTier: types.IntelligentTieringAccessTierArchiveAccess}
	tierOnly := &types.InvalidObjectState{AccessTier: types.IntelligentTieringAccessTierDeepArchiveAccess}
	generic := &smithy.GenericAPIError{Code: "InvalidObjectState"}
	for _, tt := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("s3://b/k: %w", &smithy.OperationError{Err: deep}), "DEEP_ARCHIVE"},
		{it, "INTELLIGENT_TIERING (ARCHIVE_ACCESS)"},
		{tierOnly, "INTELLIGENT_TIERING (DEEP_ARCHIVE_ACCESS)"},
		{&types.InvalidObjectState{}, ""},
		{generic, ""},
		{errors.New("boom"), ""},
	} {
		if got := archivedClass(tt.err); got != tt.want {
			t.Errorf("archivedClass(%v) = %q, want %q", tt.err, got, tt.want)
		}
	}
	for _, tt := range []struct {
		errs []copyError
		want string
	}{
		{[]copyError{{error: deep}}, "1 object is archived (DEEP_ARCHIVE) and"},
		{[]copyError{{error: glacier}, {error: deep}}, "2 objects are archived (DEEP_ARCHIVE: 1, GLACIER: 1) and"},
		{[]copyError{{error: deep}, {error: deep}, {error: it}},
			"3 objects are archived (DEEP_ARCHIVE: 2, INTELLIGENT_TIERING (ARCHIVE_ACCESS): 1) and"},
		{[]copyError{{error: deep}, {error: generic}},
			"2 objects are archived (DEEP_ARCHIVE: 1, class not given: 1) and"},
		{[]copyError{{error: generic}},
			"1 object is archived (GLACIER, DEEP_ARCHIVE or an Intelligent-Tiering archive tier) and"},
	} {
		var out bytes.Buffer
		reportError(&out, copyErrorList{errorList: tt.errs}, true)
		if !strings.Contains(out.String(), "s3kor: "+tt.want) {
			t.Errorf("stderr:\n%s\nwant %q", out.String(), tt.want)
		}
	}
}

// An archived object in a recursive download (https://github.com/sethkor/s3kor/issues/187), fetched whole or in parts
// by the transfer manager, is skipped as a failed object, the rest are copied, and the error says it's archived and
// to restore it: exit 1.
func TestCopyReportsArchived(t *testing.T) {
	for _, tc := range []struct {
		size  int64
		class string // in the 403's body; none, as from an S3-compatible store that doesn't say
		want  string
	}{
		{50, "DEEP_ARCHIVE", "s3kor: 1 object is archived (DEEP_ARCHIVE) and"},
		{transferPartSize + 1, "DEEP_ARCHIVE", "s3kor: 1 object is archived (DEEP_ARCHIVE) and"},
		{50, "", "s3kor: 1 object is archived (GLACIER, DEEP_ARCHIVE or an Intelligent-Tiering archive tier) and"},
	} {
		size := tc.size
		stub := sizedObjectsStub(map[string]int64{"a": 100, "cold": size})
		client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/cold") {
				resp := okResponse(archivedBody(tc.class))
				resp.StatusCode = http.StatusForbidden
				return resp, nil
			}
			return stub(r)
		})
		rec := &recordingReporter{}
		cp, err := NewBucketCopier(false, "s3://bucket/", t.TempDir(), 2, rec, offlineSessionWith(t, client),
			uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		err = cp.copy()
		rec.check(t)
		if len(rec.events) != 1 || rec.events[0].src != "s3://bucket/a" || len(rec.failures) != 1 {
			t.Fatalf("%d bytes: events %+v, failures %v; want a done and one failure", size, rec.events, rec.failures)
		}
		var out bytes.Buffer
		if code := reportError(&out, err, true); code != exitFailed {
			t.Errorf("%d bytes: exit %d, want %d", size, code, exitFailed)
		}
		if got := out.String(); !strings.Contains(got, "InvalidObjectState") ||
			!strings.Contains(got, tc.want) || !strings.Contains(got, "s3kor restore") ||
			!strings.Contains(got, "--skip-archived") {
			t.Errorf("%d bytes: stderr:\n%s\nwant InvalidObjectState, then %q, how to restore it and --skip-archived",
				size, got, tc.want)
		}
	}
}

// archivedBody is S3's 403 InvalidObjectState body for an archived object of storage class class, or without a
// StorageClass for "", as an S3-compatible store may send it.
func archivedBody(class string) string {
	if class != "" {
		class = "<StorageClass>" + class + "</StorageClass>"
	}
	return "<Error><Code>InvalidObjectState</Code><Message>The operation is not valid for the object's storage " +
		"class</Message>" + class + "</Error>"
}

// archivedStub serves sizes as sizedObjectsStub does, but refuses to read the key cold as S3 refuses an archived
// DEEP_ARCHIVE object (403 InvalidObjectState), whether by GetObject or as a CopyObject's source, copies any other
// key, and answers a DeleteObject with 204, recording its key in deleted.
func archivedStub(sizes map[string]int64, deleted *[]string, mu *sync.Mutex) httpClientFunc {
	return archivedClassStub(sizes, deleted, mu, "DEEP_ARCHIVE")
}

// archivedClassStub is archivedStub, with class in the 403's body (none for "").
func archivedClassStub(sizes map[string]int64, deleted *[]string, mu *sync.Mutex, class string) httpClientFunc {
	stub := sizedObjectsStub(sizes)
	return func(r *http.Request) (*http.Response, error) {
		// CopyObject's source is bucket/key, query-escaped (copySource).
		copySrc, _ := url.QueryUnescape(r.Header.Get("X-Amz-Copy-Source"))
		switch {
		case r.Method == http.MethodHead: // HeadObject works on an archived object
			return objectResponse(int(sizes[path.Base(r.URL.Path)]), strings.NewReader("")), nil
		case r.Method == http.MethodPut && copySrc != "" && !strings.HasSuffix(copySrc, "/cold"):
			return okResponse(`<CopyObjectResult><ETag>"e"</ETag></CopyObjectResult>`), nil
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/cold") || strings.HasSuffix(copySrc, "/cold"):
			resp := okResponse(archivedBody(class))
			resp.StatusCode = http.StatusForbidden
			return resp, nil
		case r.Method == http.MethodDelete:
			mu.Lock()
			*deleted = append(*deleted, filepath.Base(r.URL.Path))
			mu.Unlock()
			resp := okResponse("")
			resp.StatusCode = http.StatusNoContent
			return resp, nil
		}
		return stub(r)
	}
}

// checkSkippedArchived fails the test unless rec has no failures, a skip of s3://bucket/cold for being archived
// (DEEP_ARCHIVE, archivedStub's), with a note naming it, its class and --skip-archived, and a done (op want) of
// s3://bucket/a.
func checkSkippedArchived(t *testing.T, name string, rec *recordingReporter, want op) {
	t.Helper()
	checkSkippedArchivedAs(t, name, rec, want, "DEEP_ARCHIVE", "DEEP_ARCHIVE")
}

// checkSkippedArchivedAs is checkSkippedArchived for a skip whose event gives storage class class and whose note says
// why (the class, or "archived" where S3's error gave none).
func checkSkippedArchivedAs(t *testing.T, name string, rec *recordingReporter, want op, class, why string) {
	t.Helper()
	if len(rec.failures) != 0 {
		t.Errorf("%s: failures %v, want none", name, rec.failures)
	}
	var skipped, done bool
	var bytes int64
	for _, ev := range rec.events {
		bytes += ev.bytes
		switch {
		case ev.op == opSkip && ev.reason == reasonArchived && ev.src == "s3://bucket/cold" && ev.storageClass == class:
			skipped = true
		case ev.op == want && ev.src == "s3://bucket/a":
			done = true
		}
	}
	if !skipped || !done {
		t.Errorf("%s: events %+v; want an archived skip of cold (%q) and a %s of a", name, rec.events, class, want)
	}
	// The skip has the object's size, so the size bar reaches its total (https://github.com/sethkor/s3kor/issues/225).
	// sync has no size bar, and from S3 finds no bytes.
	if rec.layout == layoutCountAndBytes && bytes != rec.bytes {
		t.Errorf("%s: the events add up to %d bytes, want the %d found", name, bytes, rec.bytes)
	}
	var noted bool
	for _, n := range rec.notes {
		if strings.Contains(n, "s3://bucket/cold: skipped: "+why+", ") && strings.Contains(n, "--skip-archived") {
			noted = true
		}
	}
	if !noted {
		t.Errorf("%s: notes %q, want one saying cold was skipped: %s (--skip-archived)", name, rec.notes, why)
	}
}

// https://github.com/sethkor/s3kor/issues/221: cp -r --skip-archived skips an archived object, fetched whole or in
// parts, with a note, and copies the rest: no failure, exit 0.
func TestCopySkipsArchived(t *testing.T) {
	for _, size := range []int64{50, transferPartSize + 1} {
		var mu sync.Mutex
		var deleted []string
		rec := &recordingReporter{}
		dest := t.TempDir()
		cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, rec,
			offlineSessionWith(t, archivedStub(map[string]int64{"a": 100, "cold": size}, &deleted, &mu)),
			uploadTemplate(), "", true, false, withSkipArchived(true))
		if err != nil {
			t.Fatal(err)
		}
		err = cp.copy()
		rec.check(t)
		if code := reportError(io.Discard, err, true); code != exitOK {
			t.Errorf("%d bytes: %v, exit %d; want 0", size, err, code)
		}
		checkSkippedArchived(t, fmt.Sprintf("%d bytes", size), rec, opDownload)
		if exists(filepath.Join(dest, "cold")) {
			t.Errorf("%d bytes: cold was written", size)
		}
	}
}

// Where S3's error gives no storage class (an S3-compatible store), cp -r --skip-archived's note says "archived" and
// the skip event has no class; downloaded or copied in S3.
func TestCopySkipsArchivedClassNotGiven(t *testing.T) {
	for _, dest := range []string{t.TempDir(), "s3://dest/"} {
		var mu sync.Mutex
		var deleted []string
		rec := &recordingReporter{}
		cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, rec,
			offlineSessionWith(t, archivedClassStub(map[string]int64{"a": 100, "cold": 50}, &deleted, &mu, "")),
			uploadTemplate(), "", true, false, withSkipArchived(true))
		if err != nil {
			t.Fatal(err)
		}
		err = cp.copy()
		rec.check(t)
		if code := reportError(io.Discard, err, true); code != exitOK {
			t.Errorf("to %s: %v, exit %d; want 0", dest, err, code)
		}
		want := opDownload
		if strings.HasPrefix(dest, "s3://") {
			want = opCopy
		}
		checkSkippedArchivedAs(t, "to "+dest, rec, want, "", "archived")
	}
}

// mv -r --skip-archived moves the rest and keeps an archived source: it isn't deleted, and isn't a failure.
func TestMoveSkipsArchived(t *testing.T) {
	var mu sync.Mutex
	var deleted []string
	rec := &recordingReporter{}
	mover, err := newMover(false, "s3://bucket/", t.TempDir(), 2, true, rec,
		offlineSessionWith(t, archivedStub(map[string]int64{"a": 100, "cold": 50}, &deleted, &mu)), uploadTemplate(),
		withSkipArchived(true))
	if err != nil {
		t.Fatal(err)
	}
	if err = mover.copy(); err != nil {
		t.Fatalf("mv: %v, want no error", err)
	}
	rec.check(t)
	checkSkippedArchived(t, "mv", rec, opMove)
	if len(deleted) != 1 || deleted[0] != "a" {
		t.Errorf("deleted %q, want only a: the archived source is kept", deleted)
	}
}

// sync --skip-archived skips an archived object as cp does, leaving the stale local copy it would have replaced as it
// was (not emptied), and --delete still runs: a skip isn't a failure.
func TestSyncSkipsArchived(t *testing.T) {
	dest := t.TempDir()
	for name, data := range map[string]string{"extra": "xyz", "cold": "old"} {
		if err := os.WriteFile(filepath.Join(dest, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	var deleted []string
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://bucket/", dest, 2, rec,
		offlineSessionWith(t, archivedStub(map[string]int64{"a": 100, "cold": 50}, &deleted, &mu)), uploadTemplate(),
		"", false, withSkipArchived(true))
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	if err := sy.sync(); err != nil {
		t.Fatalf("sync: %v, want no error", err)
	}
	rec.check(t)
	checkSkippedArchived(t, "sync", rec, opDownload)
	for name, want := range map[string]bool{"a": true, "cold": true, "extra": false} {
		if got := exists(filepath.Join(dest, name)); got != want {
			t.Errorf("%s: there %v, want %v", name, got, want)
		}
	}
	if b, err := os.ReadFile(filepath.Join(dest, "cold")); err != nil || string(b) != "old" {
		t.Errorf("cold: %q, %v; want the old copy untouched", b, err)
	}
	if info, err := os.Stat(filepath.Join(dest, "a")); err != nil || info.Size() != 100 {
		t.Errorf("a: %v, %v; want 100 bytes", info, err)
	}
}

// cp -r --skip-archived onto files that exist leaves an archived object's file as it was, and a downloaded object's
// file, longer before, ends at the object's size: none of the old file is left.
func TestCopySkipArchivedExistingFiles(t *testing.T) {
	dest := t.TempDir()
	for name, size := range map[string]int{"a": 300, "cold": 7} {
		if err := os.WriteFile(filepath.Join(dest, name), bytes.Repeat([]byte("x"), size), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	var deleted []string
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, rec,
		offlineSessionWith(t, archivedStub(map[string]int64{"a": 100, "cold": 50}, &deleted, &mu)),
		uploadTemplate(), "", true, false, withSkipArchived(true))
	if err != nil {
		t.Fatal(err)
	}
	if err = cp.copy(); err != nil {
		t.Fatalf("cp: %v, want no error", err)
	}
	checkSkippedArchived(t, "existing files", rec, opDownload)
	if b, err := os.ReadFile(filepath.Join(dest, "cold")); err != nil || string(b) != "xxxxxxx" {
		t.Errorf("cold: %q, %v; want it untouched", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(dest, "a")); err != nil || !bytes.Equal(b, make([]byte, 100)) {
		t.Errorf("a: %d bytes, %v; want the object's 100 zero bytes and nothing of the old file", len(b), err)
	}
}

// cp -r --skip-archived over existing files, with objects downloaded in parts by the transfer manager: an archived
// one leaves its file as it was, and one downloaded over a longer file is cut to the object's size (Truncate after
// the download), so nothing of the old file's end is left.
func TestCopySkipArchivedExistingLargeFiles(t *testing.T) {
	const size = transferPartSize + 1
	dest := t.TempDir()
	for name, n := range map[string]int{"a": size + 1000, "cold": 7} {
		if err := os.WriteFile(filepath.Join(dest, name), bytes.Repeat([]byte("x"), n), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	var deleted []string
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, rec,
		offlineSessionWith(t, archivedStub(map[string]int64{"a": size, "cold": size}, &deleted, &mu)),
		uploadTemplate(), "", true, false, withSkipArchived(true))
	if err != nil {
		t.Fatal(err)
	}
	if err = cp.copy(); err != nil {
		t.Fatalf("cp: %v, want no error", err)
	}
	checkSkippedArchived(t, "existing large files", rec, opDownload)
	if b, err := os.ReadFile(filepath.Join(dest, "cold")); err != nil || string(b) != "xxxxxxx" {
		t.Errorf("cold: %q, %v; want it untouched", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(dest, "a")); err != nil || !bytes.Equal(b, make([]byte, size)) {
		t.Errorf("a: %d bytes, %v; want the object's %d zero bytes and nothing of the old file", len(b), err, size)
	}
}

// A server-side S3 to S3 cp -r --skip-archived skips an archived source and names it (CopyObject's input names only
// the destination), and copies the rest.
func TestCopyS3ToS3SkipsArchived(t *testing.T) {
	var mu sync.Mutex
	var deleted []string
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, "s3://bucket/", "s3://dest/", 2, rec,
		offlineSessionWith(t, archivedStub(map[string]int64{"a": 100, "cold": 50}, &deleted, &mu)),
		uploadTemplate(), "", true, false, withSkipArchived(true))
	if err != nil {
		t.Fatal(err)
	}
	if err = cp.copy(); err != nil {
		t.Fatalf("cp: %v, want no error", err)
	}
	rec.check(t)
	checkSkippedArchived(t, "S3 to S3", rec, opCopy)
}

// The same for an archived source over CopyObject's 5 GiB, copied in parts: S3 refuses a part, the multipart upload is
// aborted, and the skip has the object's size, which the size bar counts
// (https://github.com/sethkor/s3kor/issues/225).
func TestCopyS3ToS3SkipsArchivedInParts(t *testing.T) {
	var mu sync.Mutex
	var deleted []string
	var parts, aborted int
	stub := archivedStub(map[string]int64{"a": 100, "cold": MaxCopyPartSize + 1}, &deleted, &mu)
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		mu.Lock()
		switch {
		case r.Method == http.MethodPut && q.Get("uploadId") == "u":
			parts++
		case r.Method == http.MethodDelete && q.Get("uploadId") == "u":
			aborted++
		}
		mu.Unlock()
		if r.Method == http.MethodPost && q.Has("uploads") {
			return okResponse(`<InitiateMultipartUploadResult><Bucket>dest</Bucket><Key>cold</Key>` +
				`<UploadId>u</UploadId></InitiateMultipartUploadResult>`), nil
		}
		return stub(r)
	})
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, "s3://bucket/", "s3://dest/", 2, rec, offlineSessionWith(t, client),
		uploadTemplate(), "", true, false, withSkipArchived(true))
	if err != nil {
		t.Fatal(err)
	}
	if err = cp.copy(); err != nil {
		t.Fatalf("cp: %v, want no error", err)
	}
	rec.check(t)
	checkSkippedArchived(t, "S3 to S3 in parts", rec, opCopy)
	if parts == 0 || aborted == 0 {
		t.Errorf("%d parts asked for, %d aborts; want the copy tried in parts, and its upload aborted", parts, aborted)
	}
}

// cp s3://... - --skip-archived doesn't skip: an empty stream with exit 0 would pass for an empty object.
func TestCopyToStdoutDoesNotSkipArchived(t *testing.T) {
	var mu sync.Mutex
	var deleted []string
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, "s3://bucket/cold", "-", 2, rec,
		offlineSessionWith(t, archivedStub(map[string]int64{"cold": 50}, &deleted, &mu)),
		uploadTemplate(), "", false, false, withStreams(), withSkipArchived(true))
	if err != nil {
		t.Fatal(err)
	}
	cp.stdout = io.Discard
	if err = cp.copy(); exitCode(err) != exitFailed || archivedCount(err) != 1 {
		t.Errorf("cp to stdout: %v, want the archived failure (exit 1)", err)
	}
	// So the note on it says how to restore it, but doesn't offer --skip-archived (skipArchivedApplies).
	var out bytes.Buffer
	reportError(&out, err, false)
	if got := out.String(); !strings.Contains(got, "s3kor restore") || !strings.Contains(got, "then run this again\n") ||
		strings.Contains(got, "--skip-archived") {
		t.Errorf("stderr:\n%s\nwant how to restore it, and no --skip-archived", got)
	}
}

// --skip-archived is offered for cp, mv and sync, but not for cp to stdout or cat, where it doesn't apply.
func TestSkipArchivedApplies(t *testing.T) {
	saved := *cpDestination
	t.Cleanup(func() { *cpDestination = saved })
	for _, tc := range []struct {
		command, dest string
		want          bool
	}{
		{cp.FullCommand(), "dir", true},
		{cp.FullCommand(), "s3://dest/", true},
		{cp.FullCommand(), stdio, false},
		{mvCmd.FullCommand(), "", true},
		{syncOp.FullCommand(), "", true},
		{catCmd.FullCommand(), "", false},
		{"ls", "", false},
	} {
		*cpDestination = tc.dest
		if got := skipArchivedApplies(tc.command); got != tc.want {
			t.Errorf("%s to %q: %v, want %v", tc.command, tc.dest, got, tc.want)
		}
	}
}

// --output=json gives the archived object a skip record with reason archived and its storage class, and the summary
// counts it apart from the objects up to date and the failures.
func TestSkipArchivedJSON(t *testing.T) {
	var mu sync.Mutex
	var deleted []string
	var out, errOut bytes.Buffer
	rep := newReporter(outputJSON, &out, &errOut, false)
	cp, err := NewBucketCopier(false, "s3://bucket/", t.TempDir(), 2, rep,
		offlineSessionWith(t, archivedStub(map[string]int64{"a": 100, "cold": 50}, &deleted, &mu)),
		uploadTemplate(), "", true, false, withSkipArchived(true))
	if err != nil {
		t.Fatal(err)
	}
	if err = cp.copy(); err != nil {
		t.Fatalf("cp: %v, want no error", err)
	}
	var skip, summary map[string]any
	sc := bufio.NewScanner(&out)
	for sc.Scan() {
		var rec map[string]any
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			t.Fatalf("%q: %v", sc.Text(), err)
		}
		switch rec["op"] {
		case "skip":
			skip = rec
		case "summary":
			summary = rec
		}
	}
	if skip == nil || skip["src"] != "s3://bucket/cold" || skip["reason"] != "archived" || skip["size"] != nil ||
		skip["storage_class"] != "DEEP_ARCHIVE" {
		t.Errorf("skip record %v, want src s3://bucket/cold, reason archived, storage_class DEEP_ARCHIVE and no size",
			skip)
	}
	if summary == nil || summary["archived"] != 1.0 || summary["skipped"] != 0.0 || summary["failed"] != 0.0 ||
		summary["objects"] != 1.0 {
		t.Errorf("summary %v, want 1 object, 1 archived, 0 skipped and 0 failed", summary)
	}
	if !strings.Contains(errOut.String(), "s3kor: s3://bucket/cold: skipped: DEEP_ARCHIVE,") {
		t.Errorf("stderr %q, want the note on cold", errOut.String())
	}
}

// The summary line counts archived skips apart from objects up to date.
func TestSummarySkippedArchived(t *testing.T) {
	var tl tally
	tl.add(objectEvent{op: opSkip, src: "s3://b/old"})
	tl.add(objectEvent{op: opSkip, src: "s3://b/cold", reason: reasonArchived})
	if got := tl.summary(0, false); !strings.Contains(got, ", 1 up to date, 1 skipped (archived)") {
		t.Errorf("summary %q, want 1 up to date and 1 skipped (archived)", got)
	}
}

// Under --skip-archived a download that fails for another reason before writing anything (here a 404) is a failure,
// and leaves the file it was replacing as it was, as it does without the flag (TestCopyFailedDownloadOldFile).
func TestSkipArchivedOtherFailureKeepsFile(t *testing.T) {
	dest := t.TempDir()
	if err := os.WriteFile(filepath.Join(dest, "gone"), bytes.Repeat([]byte("x"), 50), 0o600); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var deleted []string
	stub := archivedStub(map[string]int64{"gone": 50}, &deleted, &mu)
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/gone") { // not retried
			resp := okResponse("<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>")
			resp.StatusCode = http.StatusNotFound
			return resp, nil
		}
		return stub(r)
	})
	cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, &recordingReporter{}, offlineSessionWith(t, client),
		uploadTemplate(), "", true, false, withSkipArchived(true))
	if err != nil {
		t.Fatal(err)
	}
	if err = cp.copy(); failureCount(err) != 1 {
		t.Fatalf("cp: %v, want one failure", err)
	}
	if b, err := os.ReadFile(filepath.Join(dest, "gone")); err != nil || !bytes.Equal(b, bytes.Repeat([]byte("x"), 50)) {
		t.Errorf("gone: %d bytes, %v; want the old file as it was", len(b), err)
	}
}
