package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Tests for what the reviews of https://github.com/sethkor/s3kor/pull/399 and https://github.com/sethkor/s3kor/pull/409
// found: the claims of folder markers and of keys made of slashes, and --checksum on objects of many parts.

var markerSize = regexp.MustCompile(`(<Key>[^<]*/</Key>.*?<Size>)1<`)

// markerStub is stub with its keys that end in / as folder markers, empty, but for those in full. deleted is what is
// deleted.
func markerStub(stub *claimStub, full []string, deleted *[]string) httpClientFunc {
	serve := stub.client()
	return func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			stub.mu.Lock()
			defer stub.mu.Unlock()
			for _, m := range regexp.MustCompile(`<Key>([^<]*)</Key>`).FindAllStringSubmatch(string(body), -1) {
				*deleted = append(*deleted, m[1])
			}
			return okResponse(`<DeleteResult></DeleteResult>`), nil
		}
		resp, err := serve(r)
		if err != nil {
			return nil, err
		}
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch {
		case r.URL.Query().Has("list-type"):
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				return nil, err
			}
			return okResponse(markerSize.ReplaceAllStringFunc(string(body), func(s string) string {
				if slices.ContainsFunc(full, func(k string) bool { return strings.HasPrefix(s, "<Key>"+k+"</Key>") }) {
					return s
				}
				return strings.TrimSuffix(s, "1<") + "0<"
			})), nil
		case r.Method == http.MethodHead && resp.StatusCode == http.StatusOK && strings.HasSuffix(key, "/") &&
			!slices.Contains(full, key):
			etag := resp.Header.Get("ETag")
			resp = objectResponse(0, strings.NewReader(""))
			resp.Header.Set("ETag", etag)
		}
		return resp, nil
	}
}

// Two folder markers that an S3 to S3 copy gives one name are no failure: they are empty, so nothing is lost. The one
// spelled as the destination is copied, on every run. One with content is an object like any other, and kept from the other.
func TestCopyFolderMarkersOneKey(t *testing.T) {
	for _, run := range linkRuns {
		for _, tc := range []struct {
			name   string
			keys   []string
			full   []string
			copied []string
			failed []string // the keys the one failure names
		}{
			{"both empty", []string{"dir//", "dir/", "dir/a"}, nil, []string{"dir/ > to/", "dir/a > to/a"}, nil},
			{"the clean one has content", []string{"dir//", "dir/"}, []string{"dir/"}, []string{"dir/ > to/"},
				[]string{"dir/", "dir//"}},
			{"the other has content", []string{"dir//", "dir/"}, []string{"dir//"}, []string{"dir/ > to/"},
				[]string{"dir/", "dir//"}},
		} {
			for i := range 2 {
				name := fmt.Sprintf("%s, %s, run %d", run, tc.name, i+1)
				stub := newClaimStub(tc.keys...)
				stub.list.buckets["dest"] = []stubObject{{"to/old", "2020-01-01T00:00:00.000Z"}}
				var deleted []string
				rec := &recordingReporter{}
				sess := offlineSessionWith(t, markerStub(stub, tc.full, &deleted))
				var err error
				if run == "cp -r" {
					var cp *BucketCopier
					if cp, err = NewBucketCopier(false, "s3://bucket/dir/", "s3://dest/to/", 4, rec, sess, uploadTemplate(), "",
						true, false); err != nil {
						t.Fatal(err)
					}
					waitOrFail(t, func() { err = cp.copy() })
				} else {
					var sy *BucketSyncer
					if sy, err = NewSync(false, "s3://bucket/dir/", "s3://dest/to/", 4, rec, sess, uploadTemplate(), "",
						false); err != nil {
						t.Fatal(err)
					}
					sy.noJoin = run != "sync"
					sy.withDelete(-1)
					waitOrFail(t, func() { err = sy.sync() })
				}
				if len(tc.failed) > 0 {
					oneRefused(t, name, rec, err, tc.failed...)
				} else if err != nil {
					t.Errorf("%s: %v, want no failure", name, err)
				}
				slices.Sort(stub.copied)
				if !slices.Equal(stub.copied, tc.copied) {
					t.Errorf("%s: copied %q, want %q", name, stub.copied, tc.copied)
				}
				var want []string
				if run != "cp -r" && len(tc.failed) == 0 {
					want = []string{"to/old"}
				}
				if !slices.Equal(deleted, want) {
					t.Errorf("%s: deleted %q, want %q", name, deleted, want)
				}
			}
		}
	}
}

// mv still keeps a marker whose destination another has, and says so.
func TestMoveFolderMarkersOneKey(t *testing.T) {
	stub := newClaimStub("dir//", "dir/")
	var deleted []string
	rec := &recordingReporter{}
	serve := markerStub(stub, nil, &deleted)
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		switch {
		case r.Method == http.MethodDelete:
			stub.mu.Lock()
			deleted = append(deleted, strings.TrimPrefix(r.URL.Path, "/"))
			stub.mu.Unlock()
			return okResponse(""), nil
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Host, "dest."):
			return objectResponse(0, strings.NewReader("")), nil
		}
		resp, err := serve(r)
		if err == nil && r.Method == http.MethodHead {
			resp.Header.Set("Last-Modified", "Wed, 01 Jan 2020 00:00:00 GMT") // as listed
		}
		return resp, err
	})
	mv, err := newMover(false, "s3://bucket/dir/", "s3://dest/to/", 1, true, rec, offlineSessionWith(t, client), uploadTemplate())
	if err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, func() { err = mv.copy() })
	if err == nil || len(rec.failures) != 1 || len(deleted) != 1 {
		t.Errorf("%v, failures %v, deleted %q; want one moved and one kept", err, rec.failures, deleted)
	}
}

// A key made of slashes alone has nothing left to look for once they are taken off, and is copied: a HeadObject with an
// empty key is a HeadBucket, which finds the bucket.
func TestCopySlashKey(t *testing.T) {
	for _, run := range linkRuns {
		stub := newClaimStub("/", "a")
		_, err := claimRun(t, run, "s3://bucket/", "s3://dest/to/", stub)
		slices.Sort(stub.copied)
		if want := []string{"/ > to/", "a > to/a"}; err != nil || !slices.Equal(stub.copied, want) {
			t.Errorf("%s: %v, copied %q, want %q", run, err, stub.copied, want)
		}
	}
}

// A key such as a//b costs one HeadObject, though sync asks before it compares and again before it downloads.
func TestClaimAsksOnce(t *testing.T) {
	for _, run := range linkRuns {
		stub := newClaimStub("a//b", "a/c")
		serve := stub.client()
		var mu sync.Mutex
		heads := 0
		client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				mu.Lock()
				heads++
				mu.Unlock()
			}
			return serve(r)
		})
		var err error
		sess := offlineSessionWith(t, client)
		if run == "cp -r" {
			var cp *BucketCopier
			if cp, err = NewBucketCopier(false, "s3://bucket/", t.TempDir(), 2, nil, sess, uploadTemplate(), "", true, false); err != nil {
				t.Fatal(err)
			}
			waitOrFail(t, func() { err = cp.copy() })
		} else {
			var sy *BucketSyncer
			if sy, err = NewSync(false, "s3://bucket/", t.TempDir(), 2, nil, sess, uploadTemplate(), "", false); err != nil {
				t.Fatal(err)
			}
			sy.noJoin = run != "sync"
			waitOrFail(t, func() { err = sy.sync() })
		}
		if err != nil || heads != 1 {
			t.Errorf("%s: %v, %d HeadObjects, want 1", run, err, heads)
		}
	}
}

// sync --checksum copies a file whose value differs from that of an object of more parts than are read, though the object
// is the newer: it may have changed. compare says that they differ. Where the last parts show that the
// object isn't in even parts, the values say nothing, and the date decides.
func TestChecksumManyParts(t *testing.T) {
	const n = 1500
	for _, tc := range []struct {
		name            string
		beforeLast, end int // the sizes of the last two parts; the others are 2
		copied          int
	}{
		{"even", 2, 2, 1},
		{"uneven", 3, 1, 0},
	} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "f"), make([]byte, 2*n), 0o600); err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		puts, reads := 0, 0
		client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch {
			case q.Has("list-type"):
				return okResponse(fmt.Sprintf(`<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>f</Key>`+
					`<LastModified>2099-01-01T00:00:00.000Z</LastModified><ETag>"e"</ETag><Size>%d</Size></Contents></ListBucketResult>`,
					2*n)), nil
			case r.Method == http.MethodHead:
				size := 2 * n
				if num, err := strconv.Atoi(q.Get("partNumber")); err == nil {
					mu.Lock()
					reads++
					mu.Unlock()
					size = map[int]int{n - 1: tc.beforeLast, n: tc.end}[num]
					if num < n-1 {
						size = 2
					}
				}
				resp := objectResponse(size, strings.NewReader(""))
				resp.Header.Set("ETag", fmt.Sprintf(`"%032d-%d"`, 0, n))
				resp.Header.Set("X-Amz-Mp-Parts-Count", strconv.Itoa(n))
				return resp, nil
			case r.Method == http.MethodPut:
				_, err := io.Copy(io.Discard, r.Body)
				mu.Lock()
				puts++
				mu.Unlock()
				return okResponse(""), err
			}
			return nil, errors.New("unexpected " + r.Method + " " + r.URL.String())
		})
		for _, compare := range []bool{false, true} {
			rec := &recordingReporter{}
			sy, err := NewSync(false, dir, "s3://bucket/", 2, rec, offlineSessionWith(t, client), uploadTemplate(), "", false)
			if err != nil {
				t.Fatal(err)
			}
			sy.withCompare(compareChecksum)
			puts, reads = 0, 0
			want := tc.copied
			if compare {
				want = 0
				waitOrFail(t, func() { err = sy.compare() })
				if same := opsOf(rec, opSame); len(same) != 1-tc.copied || len(rec.notes) != 1-tc.copied {
					t.Errorf("compare, %s: the same %q, notes %q; want %d, with a note", tc.name, same, rec.notes, 1-tc.copied)
				}
			} else {
				waitOrFail(t, func() { err = sy.sync() })
			}
			if err != nil || puts != want || reads > 50 {
				t.Errorf("%s, compare %v: %v, %d uploads in %d reads of a part, want %d in a few", tc.name, compare, err, puts, reads, want)
			}
		}
	}
}

// An access point of a directory bucket is another name for it, as an alias is for a general purpose bucket: a copy into
// its own source through one is refused, and so is a --delete that would take the source.
func TestDirectoryAccessPointNames(t *testing.T) {
	const bucket, point, other = "b--use1-az4--x-s3", "ap--use1-az4--xa-s3", "ap2--use1-az4--xa-s3"
	const day = "2026-01-01T00:00:00.000Z"
	objects := []stubObject{{"p/a", day}, {"x", day}}
	for _, tc := range []struct {
		run, source, dest string
		refused           bool
	}{
		{"cp -r", "s3://" + bucket + "/", "s3://" + point + "/backup/", true},
		{"sync", "s3://" + point + "/", "s3://" + bucket + "/backup/", true},
		{"sync --delete", "s3://" + point + "/p/", "s3://" + bucket + "/", true},
		{"cp -r", "s3://" + bucket + "/", "s3://" + other + "/backup/", false}, // another bucket's
		{"sync --delete", "s3://" + bucket + "/p/", "s3://" + other + "/", false},
		{"cp -r", "s3://" + bucket + "/", "s3://acc-s3alias/backup/", false}, // of a bucket of the other kind
	} {
		stub := &bucketsStub{buckets: map[string][]stubObject{bucket: objects, point: objects,
			other: {{"p/a", "2026-02-01T00:00:00.000Z"}}}}
		serve := stub.client()
		client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			name, _, _ := strings.Cut(r.URL.Host, ".")
			switch {
			case r.URL.Query().Has("session"):
				return newDirectoryStub().Do(r)
			case r.Method == http.MethodHead:
				key := strings.TrimPrefix(r.URL.Path, "/")
				for _, o := range stub.buckets[name] {
					if o.key == key {
						at, err := time.Parse(time.RFC3339, o.modified)
						resp := objectResponse(1, strings.NewReader(""))
						resp.Header.Set("ETag", `"e"`)
						resp.Header.Set("Last-Modified", at.Format(http.TimeFormat))
						return resp, err
					}
				}
				resp := okResponse("")
				resp.StatusCode = http.StatusNotFound
				return resp, nil
			}
			return serve(r)
		})
		sess, rec, template := offlineSessionWith(t, client), &recordingReporter{}, uploadTemplate()
		template.ACL = "" // a directory bucket takes none
		var err error
		if tc.run == "cp -r" {
			var cp *BucketCopier
			if cp, err = NewBucketCopier(false, tc.source, tc.dest, 2, rec, sess, template, "", true, false); err == nil {
				waitOrFail(t, func() { err = cp.copy() })
			}
		} else {
			var sy *BucketSyncer
			if sy, err = NewSync(false, tc.source, tc.dest, 2, rec, sess, template, "", false); err == nil {
				if tc.run == "sync --delete" {
					sy.withDelete(-1)
				}
				waitOrFail(t, func() { err = sy.sync() })
			}
		}
		if tc.refused && (exitCode(err) != exitUsage || len(stub.copied)+len(stub.deleted) != 0) {
			t.Errorf("%s %s %s: %v, copied %q, deleted %q; want it refused", tc.run, tc.source, tc.dest, err, stub.copied,
				stub.deleted)
		}
		if !tc.refused && err != nil {
			t.Errorf("%s %s %s: %v, want it done", tc.run, tc.source, tc.dest, err)
		}
	}
}
