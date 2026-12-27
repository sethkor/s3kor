package main

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// claimStub serves the bucket named bucket, whose objects are a byte each (keyByte), and records what is copied to any
// other, which is empty.
type claimStub struct {
	list   *bucketsStub
	mu     sync.Mutex
	copied []string // "source key > destination key"
	heads  int
	lists  int
}

func newClaimStub(keys ...string) *claimStub {
	s := &claimStub{list: &bucketsStub{buckets: map[string][]stubObject{}}}
	for _, k := range keys {
		s.list.buckets["bucket"] = append(s.list.buckets["bucket"], stubObject{k, "2020-01-01T00:00:00.000Z"})
	}
	return s
}

// keyByte is the content of the object at key: its place among the bucket's keys.
func (s *claimStub) keyByte(key string) string {
	i := slices.IndexFunc(s.list.buckets["bucket"], func(o stubObject) bool { return o.key == key })
	if i < 0 {
		return ""
	}
	return string(rune('0' + i))
}

func (s *claimStub) client() httpClientFunc {
	return func(r *http.Request) (*http.Response, error) {
		bucket, _, _ := strings.Cut(r.URL.Host, ".")
		key := strings.TrimPrefix(r.URL.Path, "/")
		s.mu.Lock()
		defer s.mu.Unlock()
		switch {
		case r.URL.Query().Get("list-type") == "2":
			s.lists++
			return okResponse(s.list.listing(bucket, r.URL.Query())), nil
		case r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "":
			from, err := url.PathUnescape(r.Header.Get("X-Amz-Copy-Source"))
			if err != nil {
				return nil, err
			}
			from = strings.TrimPrefix(strings.TrimPrefix(from, "/"), "bucket/")
			s.copied = append(s.copied, from+" > "+key)
			return okResponse(`<CopyObjectResult><ETag>"e"</ETag></CopyObjectResult>`), nil
		case r.Method == http.MethodPut:
			if _, err := io.Copy(io.Discard, r.Body); err != nil { // the checksum comes after it
				return nil, err
			}
			s.copied = append(s.copied, "? > "+key)
			return okResponse(""), nil
		case s.keyByte(key) == "":
			resp := okResponse(s3Error("NoSuchKey"))
			resp.StatusCode = http.StatusNotFound
			return resp, nil
		}
		body := s.keyByte(key)
		if r.Method == http.MethodHead {
			s.heads++
			body = ""
		}
		resp := objectResponse(1, strings.NewReader(body))
		resp.Header.Set("ETag", `"e"`)
		return resp, nil
	}
}

// claimRun runs one of cp -r, sync, and sync --no-merge-join.
func claimRun(t *testing.T, run, source, dest string, stub *claimStub, opts ...copierOption) (*recordingReporter, error) {
	t.Helper()
	rec := &recordingReporter{}
	sess := offlineSessionWith(t, stub.client())
	if run == "cp -r" {
		cp, err := NewBucketCopier(false, source, dest, 4, rec, sess, uploadTemplate(), "", true, false, opts...)
		if err != nil {
			t.Fatal(err)
		}
		waitOrFail(t, func() { err = cp.copy() })
		return rec, err
	}
	sy, err := NewSync(false, source, dest, 4, rec, sess, uploadTemplate(), "", false, opts...)
	if err != nil {
		t.Fatal(err)
	}
	sy.noJoin = run != "sync"
	waitOrFail(t, func() { err = sy.sync() })
	return rec, err
}

// dryRunOption makes a copier's run a --dry-run.
func dryRunOption(cp *BucketCopier) error {
	cp.dryRun = true
	return nil
}

// oneRefused checks that the run failed for one object alone, and that the failure names both keys.
func oneRefused(t *testing.T, name string, rec *recordingReporter, err error, keys ...string) {
	t.Helper()
	if err == nil || exitCode(err) != exitFailed || len(rec.failures) != 1 {
		t.Errorf("%s: %v, exit %d, failures %v; want one failure and exit %d", name, err, exitCode(err), rec.failures,
			exitFailed)
		return
	}
	for _, k := range keys {
		if uri := "s3://bucket/" + k; !strings.Contains(rec.failures[0].Error()+" ", uri+" ") &&
			!strings.Contains(rec.failures[0].Error(), uri+",") && !strings.Contains(rec.failures[0].Error(), uri+":") {
			t.Errorf("%s: failure %q doesn't name %s", name, rec.failures[0], uri)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/385: two keys whose local path is one file aren't both downloaded to it: the
// key that is the file's own path gets it, and the other fails, naming both. sync comes to the same on every run.
func TestDownloadKeysOneFile(t *testing.T) {
	for _, run := range linkRuns {
		for _, tc := range []struct{ clean, other, file string }{
			{"a/b", "a//b", "a/b"},
			{"a/.x", "a//.x", "a/.x"}, // listed before the other
			{"x", "/x", "x"},
			{"a/b", "a/./b", "a/b"},
		} {
			dest := t.TempDir()
			stub := newClaimStub(tc.other, "plain", tc.clean)
			for i := range 2 {
				name := fmt.Sprintf("%s of %s and %s, run %d", run, tc.clean, tc.other, i+1)
				rec, err := claimRun(t, run, "s3://bucket/", dest, stub)
				oneRefused(t, name, rec, err, tc.clean, tc.other)
				b, readErr := os.ReadFile(filepath.Join(dest, filepath.FromSlash(tc.file)))
				if want := stub.keyByte(tc.clean); readErr != nil || string(b) != want {
					t.Errorf("%s: the file has %q (%v), want %s's %q", name, b, readErr, tc.clean, want)
				}
				if got := len(opsOf(rec, opDownload)); i == 0 && got != 2 || i == 1 && run != "cp -r" && got != 0 {
					t.Errorf("%s: %d downloads, events %+v", name, got, rec.events)
				}
			}
			rec, err := claimRun(t, run, "s3://bucket/", t.TempDir(), stub, dryRunOption)
			oneRefused(t, run+" --dry-run", rec, err, tc.clean, tc.other)
		}
	}
}

// Keys that differ only in case are one file on a file system that ignores case, macOS's and Windows's by default, and two
// on any other, where both are downloaded.
func TestDownloadKeysDifferInCase(t *testing.T) {
	for _, run := range linkRuns {
		dest := t.TempDir()
		stub := newClaimStub("Report.txt", "plain", "report.txt")
		rec, err := claimRun(t, run, "s3://bucket/", dest, stub)
		upper, err1 := os.ReadFile(filepath.Join(dest, "Report.txt"))
		lower, err2 := os.ReadFile(filepath.Join(dest, "report.txt"))
		if err1 != nil || err2 != nil {
			t.Fatal(errors.Join(err1, err2))
		}
		if len(folderNamesIn(t, dest)) == 3 {
			if err != nil || string(upper) != "0" || string(lower) != "2" {
				t.Errorf("%s: %v, files %q and %q; want both downloaded", run, err, upper, lower)
			}
			continue
		}
		oneRefused(t, run, rec, err, "Report.txt", "report.txt")
		got := opsOf(rec, opDownload)
		if len(got) != 2 || !slices.ContainsFunc(got, func(s string) bool {
			return strings.HasSuffix(s, "s3://bucket/Report.txt") && string(upper) == "0" ||
				strings.HasSuffix(s, "s3://bucket/report.txt") && string(upper) == "2"
		}) {
			t.Errorf("%s: the file has %q, downloads %q; want the one downloaded", run, upper, got)
		}
	}
}

// Names that differ only by trailing dots or spaces are one file on Windows alone, in a folder that ignores case or not.
func TestDownloadKeysDifferInTrailingDots(t *testing.T) {
	for _, run := range linkRuns {
		for _, other := range []string{"a.", "a "} {
			dest := t.TempDir()
			stub := newClaimStub("a", other, "plain")
			rec, err := claimRun(t, run, "s3://bucket/", dest, stub)
			if runtime.GOOS == "windows" {
				oneRefused(t, run, rec, err, "a", other)
				continue
			}
			if got := folderNamesIn(t, dest); err != nil || len(rec.failures) != 0 || len(got) != 3 {
				t.Errorf("%s of a and %q: %v, failures %v, files %q; want all three", run, other, err, rec.failures, got)
			}
		}
	}
}

// Two keys that an S3 to S3 copy gives one name aren't both copied to it, with --dest-profile either.
func TestCopyKeysOneKey(t *testing.T) {
	const clean, other = "dir/a", "dir//a"
	for _, run := range append([]string{"cp --dest-profile"}, linkRuns...) {
		stub := newClaimStub(other, "dir/plain", clean)
		var rec *recordingReporter
		var err error
		from := clean
		if run == "cp --dest-profile" {
			from = "?"
			rec = &recordingReporter{}
			var cp *BucketCopier
			if cp, err = NewBucketCopier(false, "s3://bucket/dir/", "s3://dest/to/", 4, rec, offlineSessionWith(t, stub.client()),
				uploadTemplate(), "", true, false); err != nil {
				t.Fatal(err)
			}
			cp.serverSide = false // as --dest-profile sets it
			waitOrFail(t, func() { err = cp.copy() })
		} else {
			rec, err = claimRun(t, run, "s3://bucket/dir/", "s3://dest/to/", stub)
		}
		oneRefused(t, run, rec, err, clean, other)
		slices.Sort(stub.copied)
		plain := "dir/plain"
		if from == "?" {
			plain = "?"
		}
		if want := []string{from + " > to/a", plain + " > to/plain"}; !slices.Equal(stub.copied, want) {
			t.Errorf("%s: copied %q, want %q", run, stub.copied, want)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/385: a key whose local path isn't the key as it stands is matched with its file,
// so it isn't downloaded again on every run, and compare finds it.
func TestSyncUncleanKeyUpToDate(t *testing.T) {
	for _, run := range linkRuns[1:] {
		dest := t.TempDir()
		stub := newClaimStub("/top", "a//b", "plain")
		for i, want := range []int{3, 0} {
			rec, err := claimRun(t, run, "s3://bucket/", dest, stub)
			if got := opsOf(rec, opDownload); err != nil || len(got) != want {
				t.Errorf("%s, run %d: %v, downloaded %q; want %d", run, i+1, err, got, want)
			}
		}
		rec := &recordingReporter{}
		sy, err := NewSync(false, "s3://bucket/", dest, 4, rec, offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
		if err != nil {
			t.Fatal(err)
		}
		sy.noJoin = run != "sync"
		sy.withCompare(compareSizeOnly)
		waitOrFail(t, func() { err = sy.compare() })
		if got := opsOf(rec, opSame); err != nil || len(got) != 3 || len(rec.events) != 3 {
			t.Errorf("compare, %s: %v, events %+v; want three the same", run, err, rec.events)
		}
	}
}

// cp and sync hold no claims for ordinary keys, whose copies would otherwise make memory grow with the listing: only for
// unclean ones, and in a folder that ignores case. A bucket whose keys all start with / costs one listing of the folder
// they would share with another's, not a HeadObject each.
func TestClaimsHeld(t *testing.T) {
	stub := newClaimStub("/logs/a", "/logs/b", "/logs/c", "plain", "sub/x")
	cp, err := NewBucketCopier(false, "s3://bucket/", "s3://dest/", 4, nil, offlineSessionWith(t, stub.client()),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, func() { err = cp.copy() })
	if err != nil || len(stub.copied) != 5 {
		t.Fatalf("%v, copied %q; want all five", err, stub.copied)
	}
	if len(cp.claims.taken) != 3 {
		t.Errorf("claims %v, want those of the three keys that start with /", cp.claims.taken)
	}
	if stub.heads != 0 || !maps.Equal(cp.claims.folders, map[string]bool{"logs/": false}) {
		t.Errorf("%d HeadObjects, folders asked for %v; want logs/ alone", stub.heads, cp.claims.folders)
	}
}

// The clean one of two keys is out of the way if this run doesn't copy it.
func TestClaimsLeftOutKey(t *testing.T) {
	for _, tc := range []struct {
		source string
		sel    *selectFlags
	}{
		{"s3://bucket/", &selectFlags{rules: []filterRule{{pattern: "a/b", glob: mustGlob(t, "a/b", true)}}}},
		{"s3://bucket/", &selectFlags{attrs: attrFilter{newer: time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)}}},
		{"s3://bucket/a//", nil},
	} {
		dest := t.TempDir()
		stub := newClaimStub("a//b", "a/b")
		stub.list.buckets["bucket"][0].modified = "2022-01-01T00:00:00.000Z"
		rec, err := claimRun(t, "cp -r", tc.source, dest, stub, withSelection(tc.sel))
		if err != nil || len(rec.failures) != 0 {
			t.Errorf("%s %+v: %v, failures %v; want a//b copied", tc.source, tc.sel, err, rec.failures)
		}
		if b, err := os.ReadFile(filepath.Join(dest, "a", "b")); err != nil || string(b) != stub.keyByte("a//b") {
			t.Errorf("%s %+v: the file has %q (%v), want a//b's", tc.source, tc.sel, b, err)
		}
	}
}

// Two listed keys are held against each other, and a key listed again is still its own.
func TestClaimsFilesFrom(t *testing.T) {
	stub := newClaimStub("a//b", "a/b", "plain")
	list := newKeyList("list", strings.NewReader("a/b\nplain\na//b\nplain\n"), false)
	dest := t.TempDir()
	rec, err := claimRun(t, "cp -r", "s3://bucket/", dest, stub, withKeyList(list))
	oneRefused(t, "cp --files-from", rec, err, "a/b", "a//b")
}

// foldsCase says what the system does with the two names, from a file that is there or one it makes, and leaves none.
func TestFoldsCase(t *testing.T) {
	dir := t.TempDir()
	made := foldsCase(dir, false)
	if got := folderNamesIn(t, dir); len(got) != 0 {
		t.Errorf("left %q", got)
	}
	if !foldsCase(dir, true) {
		t.Error("an empty folder, --dry-run: false; want true, as it can't be told")
	}
	writeTree(t, dir, []string{"Name"})
	want := exists(filepath.Join(dir, "nAME"))
	if there := foldsCase(dir, true); there != want || made != want {
		t.Errorf("foldsCase: %v from a file made, %v from one there; want %v", made, there, want)
	}
	if !foldsCase(filepath.Join(dir, "missing"), false) {
		t.Error("a missing folder: false; want true, as it can't be told")
	}
}
