package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
	if code := reportError(&out, err); code != exitFailed {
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
	if code := reportError(&out, asSetupError(errors.New("bucket not found"))); code != exitUsage {
		t.Errorf("exit code = %d, want %d", code, exitUsage)
	}
	if got := out.String(); got != "s3kor: error: bucket not found\n" {
		t.Errorf("report = %q", got)
	}
	if isTooManyOpenFiles(errors.New("bucket not found")) {
		t.Error("isTooManyOpenFiles: want false")
	}

	out.Reset()
	if code := reportError(&out, nil); code != exitOK || out.Len() != 0 {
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
	}
	for _, tt := range tests {
		if got := archivedCount(tt.err); got != tt.want {
			t.Errorf("%s: archivedCount %d, want %d", tt.name, got, tt.want)
		}
	}
}

// An archived object in a recursive download (https://github.com/sethkor/s3kor/issues/187), fetched whole or in parts
// by the transfer manager, is skipped as a failed object, the rest are copied, and the error says it's archived and
// to restore it: exit 1.
func TestCopyReportsArchived(t *testing.T) {
	for _, size := range []int64{50, transferPartSize + 1} {
		stub := sizedObjectsStub(map[string]int64{"a": 100, "cold": size})
		client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/cold") {
				resp := okResponse("<Error><Code>InvalidObjectState</Code><Message>The operation is not valid for " +
					"the object's storage class</Message><StorageClass>DEEP_ARCHIVE</StorageClass></Error>")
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
		if code := reportError(&out, err); code != exitFailed {
			t.Errorf("%d bytes: exit %d, want %d", size, code, exitFailed)
		}
		if got := out.String(); !strings.Contains(got, "InvalidObjectState") ||
			!strings.Contains(got, "s3kor: 1 object is archived") || !strings.Contains(got, "restore-object") {
			t.Errorf("%d bytes: stderr:\n%s\nwant InvalidObjectState, then that 1 object is archived and how to "+
				"restore it", size, got)
		}
	}
}
