package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func init() {
	wantFlags["rm"] = append([]string{"quiet q false", "recursive r false", "all-versions  false", "yes  false", "multi-part  false", "multi-part-only  false", "upload-id  ", "concurrent c 30", "version-id  ", "parallel-listing  true"}, slices.Concat(selectFlagNames, keyListFlagNames)...)
}

// https://github.com/sethkor/s3kor/issues/159: rm --multi-part aborts only the uploads of the keys rm selects. A
// pattern, a filter, or one key (with --all-versions or not) leaves the other keys' uploads alone. The stub lists uploads under the request's prefix, as S3 does, and records each abort.
func TestRmMultiPartScope(t *testing.T) {
	uploads := []string{"logs/a.gz", "logs/b.txt", "logs/a.gz.bak", "logsx/d.gz"}
	run := func(t *testing.T, uri string, recursive, versions bool, sf *selectFlags) []string {
		t.Helper()
		var mu sync.Mutex
		var aborted []string
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				var b strings.Builder
				b.WriteString(`<ListMultipartUploadsResult><Bucket>b</Bucket><IsTruncated>false</IsTruncated>`)
				for _, k := range uploads {
					if strings.HasPrefix(k, q.Get("prefix")) {
						fmt.Fprintf(&b, `<Upload><Key>%s</Key><UploadId>id-%s</UploadId></Upload>`, k, k)
					}
				}
				b.WriteString(`</ListMultipartUploadsResult>`)
				return 200, nil, b.String()
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				mu.Lock()
				aborted = append(aborted, strings.TrimPrefix(q.Get("uploadId"), "id-"))
				mu.Unlock()
				return 204, nil, ""
			case q.Has("versions"):
				return 200, nil, `<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>`
			case q.Get("list-type") == "2":
				return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`
			}
			return 204, nil, ""
		}}
		bd, err := NewBucketDeleter(false, uri, nil, 4, versions, recursive, true, offlineSessionWith(t, fake), sf)
		if err != nil {
			t.Fatal(err)
		}
		if err := bd.delete(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		slices.Sort(aborted)
		return aborted
	}
	exclude := func(pattern string) *selectFlags {
		return &selectFlags{rules: []filterRule{{pattern: pattern, glob: mustGlob(t, pattern, true)}}}
	}
	for _, tc := range []struct {
		name               string
		uri                string
		recursive, version bool
		sf                 *selectFlags
		want               []string
	}{
		{"a pattern", "s3://b/logs/*.gz", false, false, &selectFlags{}, []string{"logs/a.gz"}},
		{"a filter", "s3://b/logs/", true, false, exclude("*.txt"), []string{"logs/a.gz", "logs/a.gz.bak"}},
		{"one key", "s3://b/logs/a.gz", false, false, &selectFlags{}, []string{"logs/a.gz"}},
		{"one key, --all-versions", "s3://b/logs/a.gz", false, true, &selectFlags{}, []string{"logs/a.gz"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := run(t, tc.uri, tc.recursive, tc.version, tc.sf); !slices.Equal(got, tc.want) {
				t.Errorf("aborted %q, want %q", got, tc.want)
			}
		})
	}
}

// https://github.com/sethkor/s3kor/issues/308: what rm --multi-part and --multi-part-only abort, delete and report. The
// bucket has two uploads of k, of 2 parts each, and an object at k only with there.
func TestRmUploads(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		recursive, only, dry bool
		there                bool
		uploadID             string
		partsRefused         bool
		abortRefused         bool
		want                 []string // the aborts, by upload ID, and "DELETE" for the object
		summary, note        string
	}{
		{name: "one key", there: true, want: []string{"DELETE", "u1", "u2"},
			summary: "Done: 1 object deleted, 2 multipart uploads aborted"},
		{name: "one key without an object", want: []string{"u1", "u2"},
			summary: "Done: 2 multipart uploads aborted", note: "no object there, so none is deleted"},
		{name: "one key, the abort refused", there: true, abortRefused: true, summary: "Done: 0 objects, 2 failed"},
		{name: "only, one key", only: true, there: true, want: []string{"u1", "u2"}, summary: "Done: 2 multipart uploads aborted"},
		{name: "only, -r", only: true, recursive: true, there: true, want: []string{"u1", "u2"},
			summary: "Done: 2 multipart uploads aborted"},
		{name: "only, one ID", only: true, there: true, uploadID: "u2", want: []string{"u2"},
			summary: "Done: 1 multipart upload aborted"},
		{name: "only, no such ID", only: true, there: true, uploadID: "u3", summary: "Done: 0 objects",
			note: "has the ID u3"},
		{name: "dry run", dry: true, there: true,
			summary: "Dry run: 1 object to delete, 2 multipart uploads to abort (4 parts, 2.0 KiB)"},
		{name: "dry run, only", dry: true, only: true, there: true,
			summary: "Dry run: 2 multipart uploads to abort (4 parts, 2.0 KiB)"},
		{name: "dry run, no object", dry: true, summary: "Dry run: 2 multipart uploads to abort (4 parts, 2.0 KiB)",
			note: "no object there"},
		{name: "dry run, parts refused", dry: true, only: true, partsRefused: true,
			summary: "Dry run: 2 multipart uploads to abort", note: "the parts of 2 uploads couldn't be listed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var did []string
			fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
				mu.Lock()
				defer mu.Unlock()
				q := r.URL.Query()
				switch id := q.Get("uploadId"); {
				case q.Has("uploads"):
					return 200, nil, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated>` +
						`<Upload><Key>k</Key><UploadId>u1</UploadId></Upload><Upload><Key>k</Key><UploadId>u2</UploadId></Upload>` +
						`</ListMultipartUploadsResult>`
				case r.Method == http.MethodGet && id != "":
					if tc.partsRefused {
						return 403, nil, s3Error("AccessDenied")
					}
					return 200, nil, `<ListPartsResult><IsTruncated>false</IsTruncated>` +
						`<Part><PartNumber>1</PartNumber><Size>512</Size></Part><Part><PartNumber>2</PartNumber><Size>512</Size></Part>` +
						`</ListPartsResult>`
				case r.Method == http.MethodDelete && id != "":
					if tc.abortRefused {
						return 403, nil, s3Error("AccessDenied")
					}
					did = append(did, id)
				case r.Method == http.MethodDelete:
					did = append(did, "DELETE")
				case r.Method == http.MethodHead:
					if !tc.there {
						return 404, nil, ""
					}
					return 200, nil, ""
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				return 204, nil, ""
			}}
			uri := "s3://bkt/k"
			if tc.recursive {
				uri = "s3://bkt/"
			}
			var out, errOut strings.Builder
			rep := &chattyReporter{out: &out, errOut: &errOut, summaryOnly: true}
			if tc.dry {
				rep.markDryRun()
			}
			bd, err := NewBucketDeleter(false, uri, rep, 4, false, tc.recursive, true, offlineSessionWith(t, fake), &selectFlags{})
			if err != nil {
				t.Fatal(err)
			}
			bd.abortOnly, bd.uploadID, bd.dryRun = tc.only, tc.uploadID, tc.dry
			err = bd.delete()
			var failures deleteErrorList
			if failed := errors.As(err, &failures); failed != tc.abortRefused || (err != nil) != tc.abortRefused {
				t.Errorf("error %v, want one: %v", err, tc.abortRefused)
			}
			slices.Sort(did)
			if !slices.Equal(did, tc.want) {
				t.Errorf("did %q, want %q", did, tc.want)
			}
			// Part by part, as the time taken comes after the first.
			for _, part := range strings.Split(tc.summary, ", ") {
				if !strings.Contains(out.String(), part) {
					t.Errorf("summary %q, want %q in it", out.String(), part)
				}
			}
			if (tc.note == "") != (errOut.Len() == 0) || !strings.Contains(errOut.String(), tc.note) {
				t.Errorf("notes %q, want %q", errOut.String(), tc.note)
			}
		})
	}
}

func TestCheckRmUploads(t *testing.T) {
	for _, tc := range []struct {
		also, only, versions bool
		version, id          string
		ok                   bool
	}{
		{ok: true}, {only: true, ok: true}, {only: true, id: "u", ok: true}, {versions: true, ok: true},
		{also: true, versions: true, ok: true}, {version: "v", ok: true}, {also: true, version: "v"}, {also: true, id: "u"},
		{id: "u"}, {only: true, versions: true}, {only: true, version: "v"},
	} {
		if err := checkRmUploads(tc.also, tc.only, tc.versions, tc.version, tc.id); (err == nil) != tc.ok {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}

func TestUploadIDRefusedEmpty(t *testing.T) {
	var s string
	if err := (uploadIDValue{&s}).Set(""); err == nil {
		t.Error(`--upload-id "": want an error, not every upload aborted`)
	}
	if err := (uploadIDValue{&s}).Set("u"); err != nil || s != "u" {
		t.Errorf("--upload-id u: %q, %v", s, err)
	}
}

// An excluded key's uploads are left alone, with a note; a failed abort names its key and upload; and an upload with no
// parts yet has "parts":0 in a dry run's record.
func TestRmUploadsReported(t *testing.T) {
	run := func(t *testing.T, rep reporter, sf *selectFlags, dry bool) (int, error) {
		t.Helper()
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			switch q := r.URL.Query(); {
			case q.Has("uploads"):
				return 200, nil, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated>` +
					`<Upload><Key>k</Key><UploadId>u1</UploadId></Upload></ListMultipartUploadsResult>`
			case r.Method == http.MethodGet:
				return 200, nil, `<ListPartsResult><IsTruncated>false</IsTruncated></ListPartsResult>`
			}
			return 403, nil, s3Error("AccessDenied")
		}}
		bd, err := NewBucketDeleter(false, "s3://bkt/k", rep, 4, false, false, true, offlineSessionWith(t, fake), sf)
		if err != nil {
			t.Fatal(err)
		}
		bd.abortOnly, bd.dryRun = true, dry
		err = bd.delete()
		return len(fake.calls), err
	}
	var out, errOut strings.Builder
	chatty := &chattyReporter{out: &out, errOut: &errOut}
	excluded := &selectFlags{rules: []filterRule{{pattern: "*", glob: mustGlob(t, "*", true)}}}
	if calls, err := run(t, chatty, excluded, false); err != nil || calls != 0 ||
		!strings.Contains(errOut.String(), "so nothing is aborted") {
		t.Errorf("excluded: %v, %d requests, notes %q", err, calls, errOut.String())
	}
	_, err := run(t, chatty, &selectFlags{}, false)
	if err == nil || !strings.Contains(err.Error(), "s3://bkt/k (upload ID u1)") {
		t.Errorf("a refused abort: %v, want its key and upload ID", err)
	}
	if src, _, _ := failedObject(err); src != "s3://bkt/k" {
		t.Errorf("a refused abort's src %q, want its key", src)
	}
	var js strings.Builder
	j := &jsonReporter{enc: json.NewEncoder(&js), errOut: &errOut}
	if _, err := run(t, j, &selectFlags{}, true); err != nil || !strings.Contains(js.String(), `"parts":0`) {
		t.Errorf("dry run of an upload with no parts: %v, %s", err, js.String())
	}
}

// https://github.com/sethkor/s3kor/issues/390: rm --all-versions of one key sends no DeleteObjects for a page that has only
// other keys starting with it, and lists no page past the key. The stub refuses an empty DeleteObjects.
func TestRmAllVersionsOneKeyAmongSiblings(t *testing.T) {
	keys := regexp.MustCompile(`<Key>([^<]*)</Key>`)
	for _, tc := range []struct {
		name     string
		pages    [][]string // the keys of each page of versions
		serial   bool       // --no-parallel-listing, for a store that lists keys in some other order
		want     []string   // the keys deleted, one for each version
		listings int
	}{
		{"siblings on later pages", [][]string{{"k", "k.1"}, {"k.2"}, {"k.3"}}, false, []string{"k"}, 1},
		{"versions on two pages", [][]string{{"k"}, {"k", "k.1"}, {"k.2"}}, false, []string{"k", "k"}, 2},
		{"the key ends its page", [][]string{{"k", "k"}, {"k.1"}, {"k.2"}}, false, []string{"k", "k"}, 2},
		{"no such key", [][]string{{"k.1"}, {"k.2"}}, false, nil, 1},
		{"no order", [][]string{{"k.1"}, {"k.2"}, {"k"}}, true, []string{"k"}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var deleted []string
			listings := 0
			fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
				mu.Lock()
				defer mu.Unlock()
				q := r.URL.Query()
				switch {
				case q.Has("versions"):
					listings++
					n, _ := strconv.Atoi(q.Get("version-id-marker")) // the stub's marker is the next page's number
					var b strings.Builder
					fmt.Fprintf(&b, `<ListVersionsResult><IsTruncated>%v</IsTruncated>`, n+1 < len(tc.pages))
					if n+1 < len(tc.pages) {
						fmt.Fprintf(&b, `<NextKeyMarker>%s</NextKeyMarker><NextVersionIdMarker>%d</NextVersionIdMarker>`,
							tc.pages[n][len(tc.pages[n])-1], n+1)
					}
					for i, k := range tc.pages[n] {
						fmt.Fprintf(&b, `<Version><Key>%s</Key><VersionId>v%d-%d</VersionId></Version>`, k, n, i)
					}
					b.WriteString(`</ListVersionsResult>`)
					return 200, nil, b.String()
				case r.Method == http.MethodPost && q.Has("delete"):
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Error(err)
					}
					batch := keys.FindAllStringSubmatch(string(body), -1)
					if len(batch) == 0 {
						t.Error("a DeleteObjects with no objects was sent")
						return 400, nil, s3Error("MalformedXML")
					}
					for _, k := range batch {
						deleted = append(deleted, k[1])
					}
					return 200, nil, `<DeleteResult></DeleteResult>`
				}
				t.Errorf("unexpected request %s %s", r.Method, r.URL)
				return 400, nil, s3Error("InvalidRequest")
			}}
			bd, err := NewBucketDeleter(false, "s3://bkt/k", nil, 4, true, false, false, offlineSessionWith(t, fake), &selectFlags{})
			if err != nil {
				t.Fatal(err)
			}
			bd.lister.serial = tc.serial
			if err := bd.delete(); err != nil {
				t.Errorf("rm failed: %v", err)
			}
			if !slices.Equal(deleted, tc.want) {
				t.Errorf("deleted %q, want %q", deleted, tc.want)
			}
			if listings != tc.listings {
				t.Errorf("listed %d pages, want %d", listings, tc.listings)
			}
		})
	}
}

// deleteObjects sends nothing for an empty batch, whichever listing gave it.
func TestDeleteObjectsEmptyBatch(t *testing.T) {
	fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 400, nil, s3Error("MalformedXML") }}
	bd, err := NewBucketDeleter(false, "s3://bkt/k", nil, 4, true, false, false, offlineSessionWith(t, fake), &selectFlags{})
	if err != nil {
		t.Fatal(err)
	}
	limit := newDeleteLimit(1)
	bd.wg.Add(1)
	limit.acquire()
	bd.deleteObjects(limit)(nil)
	if len(fake.calls) != 0 {
		t.Errorf("sent %q, want no request", fake.calls)
	}
}
