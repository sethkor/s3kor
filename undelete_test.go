package main

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func init() {
	wantFlags["undelete"] = append([]string{"quiet q false", "recursive r false", "concurrent c 30"}, selectFlagNames...)
}

// bucketEntry is one version of a key, or one delete marker.
type bucketEntry struct {
	key, id string
	marker  bool
	date    time.Time
	gone    bool // removed by the run
}

// versionedBucket is a versioned bucket for undelete's tests. It lists its entries as S3 does, in the order given (by
// key, then newest first), pageSize to a page, or with grouped a page's versions before its markers. It fails the
// test if anything but a delete marker is deleted, or a delete names no version.
type versionedBucket struct {
	t           *testing.T
	entries     []bucketEntry
	pageSize    int // 1000 if 0
	grouped     bool
	failPage    int               // the listing page to refuse, from 1
	noToken     bool              // a truncated page doesn't say where the next starts
	noDelimiter bool              // a listing with a delimiter is refused
	refuse      map[string]string // the error code for a marker, by its version ID
	refused     bool              // every DeleteObjects is refused

	mu         sync.Mutex
	listings   []string // each listing's key-marker
	delimiters []string // and its delimiter
	deletes    []int    // each DeleteObjects' markers
}

// at is a date n seconds into the tests' day.
func at(n int) time.Time { return time.Date(2026, 12, 1, 0, 0, n, 0, time.UTC) }

// parseEntry makes a bucketEntry from "key id date", with a * after the ID for a marker: "a m2* 5".
func parseEntry(t *testing.T, s string) bucketEntry {
	t.Helper()
	var e bucketEntry
	var n int
	if _, err := fmt.Sscanf(s, "%s %s %d", &e.key, &e.id, &n); err != nil {
		t.Fatalf("entry %q: %v", s, err)
	}
	e.id, e.marker = strings.CutSuffix(e.id, "*")
	e.date = at(n)
	return e
}

func newVersionedBucket(t *testing.T, entries ...string) *versionedBucket {
	t.Helper()
	b := &versionedBucket{t: t}
	for _, s := range entries {
		b.entries = append(b.entries, parseEntry(t, s))
	}
	return b
}

func (b *versionedBucket) answer(r *http.Request) (int, http.Header, string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodGet && q.Has("versions"):
		b.delimiters = append(b.delimiters, q.Get("delimiter"))
		if q.Has("delimiter") && b.noDelimiter {
			b.listings = append(b.listings, q.Get("key-marker"))
			return 403, nil, s3Error("AccessDenied")
		}
		return b.list(q.Get("prefix"), q.Get("delimiter"), q.Get("key-marker"), q.Get("version-id-marker"))
	case r.Method == http.MethodPost && q.Has("delete"):
		return b.remove(r.Body)
	}
	b.t.Errorf("unexpected request %s %s", r.Method, r.URL)
	return 400, nil, s3Error("InvalidRequest")
}

func (b *versionedBucket) list(prefix, delimiter, keyMarker, idMarker string) (int, http.Header, string) {
	b.listings = append(b.listings, keyMarker)
	if len(b.listings) == b.failPage {
		return 403, nil, s3Error("AccessDenied")
	}
	size := b.pageSize
	if size == 0 {
		size = 1000
	}
	var versions, markers, all, folders strings.Builder
	var last bucketEntry
	n, truncated, started, latest := 0, false, idMarker == "", ""
	for _, e := range b.entries {
		isLatest := false
		if !e.gone {
			isLatest, latest = e.key != latest, e.key
		}
		if !started {
			started = e.key == keyMarker && e.id == idMarker
			continue
		}
		if e.gone || !strings.HasPrefix(e.key, prefix) || idMarker == "" && e.key <= keyMarker {
			continue
		}
		folder := "" // the common prefix it is in, one entry for all of them
		if head, _, ok := strings.Cut(e.key[len(prefix):], "/"); ok && delimiter == "/" {
			if folder = prefix + head + "/"; folder == last.key || folder == keyMarker {
				continue
			}
		}
		if n == size {
			truncated = true
			break
		}
		if folder != "" {
			n, last = n+1, bucketEntry{key: folder}
			fmt.Fprintf(&folders, "<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>", folder)
			continue
		}
		n, last = n+1, e
		name, to := "Version", &versions
		if e.marker {
			name, to = "DeleteMarker", &markers
		}
		if !b.grouped {
			to = &all
		}
		fmt.Fprintf(to, `<%s><Key>%s</Key><VersionId>%s</VersionId><IsLatest>%v</IsLatest><LastModified>%s</LastModified></%[1]s>`,
			name, e.key, e.id, isLatest, e.date.Format("2006-01-02T15:04:05.000Z"))
	}
	next := ""
	if truncated && !b.noToken {
		next = fmt.Sprintf(`<NextKeyMarker>%s</NextKeyMarker><NextVersionIdMarker>%s</NextVersionIdMarker>`, last.key, last.id)
		if last.id == "" { // a folder
			next = fmt.Sprintf(`<NextKeyMarker>%s</NextKeyMarker>`, last.key)
		}
	}
	return 200, nil, fmt.Sprintf(`<ListVersionsResult><Name>bkt</Name><IsTruncated>%v</IsTruncated>%s%s%s%s%s</ListVersionsResult>`,
		truncated, next, all.String(), versions.String(), markers.String(), folders.String())
}

func (b *versionedBucket) remove(body io.Reader) (int, http.Header, string) {
	var in struct {
		Object []struct{ Key, VersionId string }
	}
	if err := xml.NewDecoder(body).Decode(&in); err != nil {
		b.t.Errorf("DeleteObjects body: %v", err)
	}
	b.deletes = append(b.deletes, len(in.Object))
	if len(in.Object) > 1000 {
		b.t.Errorf("a DeleteObjects of %d, want at most 1000", len(in.Object))
	}
	if b.refused {
		return 403, nil, s3Error("AccessDenied")
	}
	var failed strings.Builder
	for _, o := range in.Object {
		i := slices.IndexFunc(b.entries, func(e bucketEntry) bool { return e.key == o.Key && e.id == o.VersionId && !e.gone })
		switch {
		case o.VersionId == "" || i < 0 || !b.entries[i].marker:
			b.t.Errorf("deleted %s version %q, which isn't a delete marker", o.Key, o.VersionId)
		case b.refuse[o.VersionId] != "":
			fmt.Fprintf(&failed, `<Error><Key>%s</Key><VersionId>%s</VersionId><Code>%s</Code><Message>test</Message></Error>`,
				o.Key, o.VersionId, b.refuse[o.VersionId])
		default:
			b.entries[i].gone = true
		}
	}
	return 200, nil, `<DeleteResult>` + failed.String() + `</DeleteResult>`
}

// ids is the version IDs of what the run removed (gone), or of what it left.
func (b *versionedBucket) ids(gone bool) []string {
	var ids []string
	for _, e := range b.entries {
		if e.gone == gone {
			ids = append(ids, e.id)
		}
	}
	return ids
}

// undeleteRun is what a run of undelete on a versionedBucket printed and returned.
type undeleteRun struct {
	out, notes string
	err        error
}

func runUndeleteOn(t *testing.T, b *versionedBucket, uri string, recursive, dryRun bool, sf *selectFlags) undeleteRun {
	t.Helper()
	if sf == nil {
		sf = &selectFlags{}
	}
	var out, notes strings.Builder
	rep := &chattyReporter{out: &out, errOut: &notes}
	if dryRun {
		rep.markDryRun()
	}
	u, err := newUndeleter(offlineSessionWith(t, &fakeS3{answer: b.answer}), false, uri, recursive, 4, sf, rep)
	if err != nil {
		t.Fatal(err)
	}
	u.dryRun = dryRun
	err = u.undelete()
	return undeleteRun{out: out.String(), notes: notes.String(), err: err}
}

// https://github.com/sethkor/s3kor/issues/367: which delete markers undelete removes, on every page size, so that
// every page boundary falls in the middle of a key's versions at least once, and what it says.
func TestUndelete(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entries []string
		uri     string // s3://bkt/ if empty
		one     bool   // without -r
		sf      *selectFlags
		removed []string
		lines   []string // the chatty lines, sorted
		summary []string // parts of the summary
		note    string
		failure string
	}{
		{name: "a marker on a version", entries: []string{"a m1* 2", "a v1 1", "b v2 1"},
			removed: []string{"m1"}, lines: []string{"undelete: s3://bkt/a"},
			summary: []string{"Done: 1 object undeleted in ", "(1 delete marker removed)"}},
		{name: "stacked markers", entries: []string{"a m3* 4", "a m2* 3", "a m1* 2", "a v1 1"},
			removed: []string{"m3", "m2", "m1"}, lines: []string{"undelete: s3://bkt/a (3 delete markers)"},
			summary: []string{"Done: 1 object undeleted in ", "(3 delete markers removed)"}},
		{name: "a marker below the newest version stays",
			entries: []string{"a m2* 4", "a v2 3", "a m1* 2", "a v1 1", "b v4 3", "b m3* 2", "b v3 1"},
			removed: []string{"m2"}, lines: []string{"undelete: s3://bkt/a"}},
		// To the second S3 gives, the order alone tells the marker above the version from the one below.
		{name: "all made in one second", entries: []string{"a m3* 1", "a m2* 1", "a v2 1", "a m1* 1", "a v1 1"},
			removed: []string{"m3", "m2"}, lines: []string{"undelete: s3://bkt/a (2 delete markers)"}},
		{name: "no version left", entries: []string{"a m2* 2", "a m1* 1", "b m3* 2", "b v1 1"},
			removed: []string{"m3"}, lines: []string{"undelete: s3://bkt/b"},
			summary: []string{"Done: 1 object undeleted", ", 1 skipped (no version left)"}},
		{name: "nothing deleted", entries: []string{"a v1 1"}, summary: []string{"Done: 0 objects undeleted in "}},
		{name: "an empty prefix", summary: []string{"Done: 0 objects undeleted in "}},
		{name: "a null marker, stacked", entries: []string{"a m1* 3", "a null* 2", "a v1 1", "b m2* 2", "b v2 1"},
			removed: []string{"m2"}, lines: []string{"undelete: s3://bkt/b"},
			summary: []string{"Done: 1 object undeleted", "1 failed"}, failure: "rm --version-id null"},
		{name: "a null marker below", entries: []string{"a m1* 4", "a v2 3", "a null* 2", "a v1 1"},
			removed: []string{"m1"}, lines: []string{"undelete: s3://bkt/a"}},
		{name: "a null version", entries: []string{"a m1* 2", "a null 1"},
			removed: []string{"m1"}, lines: []string{"undelete: s3://bkt/a"}},

		// The newest marker decides for the key.
		{name: "--newer-than, only the newest marker", entries: []string{"a m2* 9", "a m1* 2", "a v1 1", "b m3* 3", "b v2 1"},
			sf: &selectFlags{attrs: attrFilter{newer: at(5)}}, removed: []string{"m2", "m1"},
			lines: []string{"undelete: s3://bkt/a (2 delete markers)"}},
		{name: "--older-than, not the newest marker", entries: []string{"a m2* 9", "a m1* 2", "a v1 1", "b m3* 3", "b v2 1"},
			sf: &selectFlags{attrs: attrFilter{older: at(5)}}, removed: []string{"m3"}, lines: []string{"undelete: s3://bkt/b"}},
		{name: "a date filter leaves out a key with no version", entries: []string{"a m1* 2"},
			sf: &selectFlags{attrs: attrFilter{newer: at(5)}}, summary: []string{"Done: 0 objects undeleted in "}},

		{name: "a prefix", uri: "s3://bkt/x/", entries: []string{"a m1* 2", "a v1 1", "x/a m2* 2", "x/a v2 1", "y m3* 2", "y v3 1"},
			removed: []string{"m2"}, lines: []string{"undelete: s3://bkt/x/a"}},
		{name: "a wildcard", uri: "s3://bkt/*.gz", one: true,
			entries: []string{"a.gz m1* 2", "a.gz v1 1", "a.txt m2* 2", "a.txt v2 1", "d/a.gz m3* 2", "d/a.gz v3 1"},
			removed: []string{"m1"}, lines: []string{"undelete: s3://bkt/a.gz"}},
		{name: "--exclude", entries: []string{"a.gz m1* 2", "a.gz v1 1", "a.txt m2* 2", "a.txt v2 1"},
			sf:      &selectFlags{rules: []filterRule{{pattern: "*.txt", glob: mustGlob(t, "*.txt", true)}}},
			removed: []string{"m1"}, lines: []string{"undelete: s3://bkt/a.gz"}},
		{name: "a key range",
			entries: []string{"a m1* 2", "a v1 1", "b m2* 2", "b v2 1", "c m4* 3", "c m3* 2", "c v3 1", "d m5* 2", "d v4 1"},
			sf:      &selectFlags{keys: keyRange{startAfter: "a", stopAt: "c"}}, removed: []string{"m2", "m4", "m3"},
			lines: []string{"undelete: s3://bkt/b", "undelete: s3://bkt/c (2 delete markers)"}},

		{name: "one key, not those it starts", uri: "s3://bkt/a", one: true,
			entries: []string{"a m2* 3", "a m1* 2", "a v1 1", "a.bak m3* 2", "a.bak v2 1"},
			removed: []string{"m2", "m1"}, lines: []string{"undelete: s3://bkt/a (2 delete markers)"}},
		{name: "one key, not deleted", uri: "s3://bkt/a", one: true, entries: []string{"a v2 3", "a m1* 2", "a v1 1"},
			note: "s3://bkt/a: not deleted, so there is nothing to undelete"},
		{name: "one key, no version", uri: "s3://bkt/a", one: true, entries: []string{"a m1* 2"},
			summary: []string{", 1 skipped (no version left)"}, note: "no version left, so there is nothing to bring back"},
		{name: "one key, not there", uri: "s3://bkt/a", one: true, entries: []string{"a.bak m3* 2", "a.bak v2 1"},
			failure: "s3://bkt/a: no such key"},
		{name: "one key, left out by its date", uri: "s3://bkt/a", one: true, entries: []string{"a m1* 2", "a v1 1"},
			sf: &selectFlags{attrs: attrFilter{newer: at(5)}}, note: "--newer-than or --older-than leaves out"},
		{name: "one key, excluded", uri: "s3://bkt/a", one: true, entries: []string{"a m1* 2", "a v1 1"},
			sf:   &selectFlags{rules: []filterRule{{pattern: "*", glob: mustGlob(t, "*", true)}}},
			note: "left out by --include/--exclude"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for size := 1; size <= 8; size++ {
				b := newVersionedBucket(t, tc.entries...)
				b.pageSize = size
				uri := tc.uri
				if uri == "" {
					uri = "s3://bkt/"
				}
				run := runUndeleteOn(t, b, uri, !tc.one, false, tc.sf)
				if got := b.ids(true); !slices.Equal(got, tc.removed) {
					t.Errorf("pages of %d: removed %q, want %q", size, got, tc.removed)
				}
				lines := strings.Split(strings.TrimSuffix(run.out, "\n"), "\n")
				summary := lines[len(lines)-1]
				lines = lines[:len(lines)-1]
				slices.Sort(lines)
				if !slices.Equal(lines, tc.lines) {
					t.Errorf("pages of %d: printed %q, want %q", size, lines, tc.lines)
				}
				for _, part := range tc.summary {
					if !strings.Contains(summary, part) {
						t.Errorf("pages of %d: summary %q, want %q in it", size, summary, part)
					}
				}
				if (tc.note == "") != (run.notes == "") || !strings.Contains(run.notes, tc.note) {
					t.Errorf("pages of %d: notes %q, want %q", size, run.notes, tc.note)
				}
				if (tc.failure == "") != (run.err == nil) || run.err != nil && !strings.Contains(run.err.Error(), tc.failure) {
					t.Errorf("pages of %d: error %v, want %q", size, run.err, tc.failure)
				}
			}
		})
	}
}

// Whatever a bucket holds, undelete deletes no version (versionedBucket fails the test if it does), brings back every
// deleted key that has one, and leaves the other keys, and the markers below a version, alone.
func TestUndeleteNeverAVersion(t *testing.T) {
	for seed := range uint64(300) {
		r := rand.New(rand.NewPCG(seed, 367))
		b := &versionedBucket{t: t, pageSize: 1 + r.IntN(9)}
		var want []string // the markers to remove
		id := 0
		for k := range 1 + r.IntN(6) {
			n := 1 + r.IntN(6)
			var top []string
			found := false
			date := 20
			for range n {
				id++
				e := bucketEntry{key: fmt.Sprintf("k%d", k), id: fmt.Sprintf("id%d", id), marker: r.IntN(5) < 3, date: at(date)}
				date -= r.IntN(2) // often the same second as the one above
				found = found || !e.marker
				if !found {
					top = append(top, e.id)
				}
				b.entries = append(b.entries, e)
			}
			if found {
				want = append(want, top...)
			}
		}
		run := runUndeleteOn(t, b, "s3://bkt/", true, false, nil)
		if got := b.ids(true); !slices.Equal(got, want) || run.err != nil {
			t.Fatalf("seed %d, pages of %d: removed %q (error %v), want %q of %+v", seed, b.pageSize, got, run.err, want, b.entries)
		}
	}
}

// A store that lists a page's versions before its markers: the dates decide which markers are on top, and what they
// don't tell is left alone, with a note.
func TestUndeleteGrouped(t *testing.T) {
	for _, tc := range []struct {
		name     string
		entries  []string
		pageSize int
		removed  []string
		unsure   bool
	}{
		{name: "stacked, and one below", entries: []string{"a m3* 5", "a m2* 4", "a v2 3", "a m1* 2", "a v1 1", "b m4* 2", "b v3 1"},
			removed: []string{"m3", "m2", "m4"}},
		{name: "the current one, made in the version's second", entries: []string{"a m1* 1", "a v1 1"}, removed: []string{"m1"}},
		{name: "another made in the version's second", entries: []string{"a m2* 1", "a m1* 1", "a v1 1"},
			removed: []string{"m2"}, unsure: true},
		{name: "no version left", entries: []string{"a m2* 2", "a m1* 1"}},
		{name: "one entry to a page", entries: []string{"a m3* 5", "a m2* 4", "a v1 1", "a m0* 0"}, pageSize: 1,
			removed: []string{"m3", "m2"}},
		{name: "the version on the next page", entries: []string{"a m3* 5", "a m2* 4", "a v1 1"}, pageSize: 2,
			removed: []string{"m3", "m2"}},
		{name: "above, but listed below", entries: []string{"a m3* 5", "b m2* 5", "b m1* 4", "b v1 1"}, pageSize: 2,
			removed: []string{"m2"}, unsure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newVersionedBucket(t, tc.entries...)
			b.grouped, b.pageSize = true, tc.pageSize
			run := runUndeleteOn(t, b, "s3://bkt/", true, false, nil)
			if got := b.ids(true); !slices.Equal(got, tc.removed) || run.err != nil {
				t.Errorf("removed %q (error %v), want %q", got, run.err, tc.removed)
			}
			if unsure := strings.Contains(run.notes, "run undelete again"); unsure != tc.unsure {
				t.Errorf("notes %q, want one about markers left alone: %v", run.notes, tc.unsure)
			}
		})
	}
}

// S3 dates an object uploaded in parts from when its upload began, so a marker below it can have a later date. The order
// listed tells, so it is left alone without a note.
func TestUndeleteLaterMarkerBelow(t *testing.T) {
	b := newVersionedBucket(t, "a m2* 9", "a v2 1", "a m1* 5", "a v1 0")
	run := runUndeleteOn(t, b, "s3://bkt/", true, false, nil)
	if got, want := b.ids(true), []string{"m2"}; !slices.Equal(got, want) || run.err != nil || run.notes != "" {
		t.Errorf("removed %q (error %v, notes %q), want %q and no note", got, run.err, run.notes, want)
	}
}

// --dry-run says what it would do, and sends no delete.
func TestUndeleteDryRun(t *testing.T) {
	b := newVersionedBucket(t, "a m2* 3", "a m1* 2", "a v1 1", "b m3* 2")
	run := runUndeleteOn(t, b, "s3://bkt/", true, true, nil)
	if len(b.deletes) > 0 {
		t.Errorf("sent %d deletes", len(b.deletes))
	}
	if run.err != nil {
		t.Error(run.err)
	}
	for _, part := range []string{"(dryrun) undelete: s3://bkt/a (2 delete markers)\n", "Dry run: 1 object to undelete in ",
		" (2 delete markers to remove), 1 skipped (no version left)\n"} {
		if !strings.Contains(run.out, part) {
			t.Errorf("printed %q, want %q in it", run.out, part)
		}
	}
}

// A key with a marker S3 couldn't remove isn't undeleted, and fails; the batch's other keys are.
func TestUndeleteRefused(t *testing.T) {
	b := newVersionedBucket(t, "a m2* 3", "a m1* 2", "a v1 1", "b m3* 2", "b v2 1")
	b.refuse = map[string]string{"m1": "AccessDenied"}
	run := runUndeleteOn(t, b, "s3://bkt/", true, false, nil)
	if got, want := b.ids(true), []string{"m2", "m3"}; !slices.Equal(got, want) {
		t.Errorf("removed %q, want %q", got, want)
	}
	if strings.Contains(run.out, "undelete: s3://bkt/a") || !strings.Contains(run.out, "undelete: s3://bkt/b\n") ||
		!strings.Contains(run.out, "Done: 1 object undeleted") || !strings.Contains(run.out, "1 failed") {
		t.Errorf("printed %q, want b alone undeleted, and 1 failed", run.out)
	}
	var kf keyFailed
	var list deleteErrorList
	if !errors.As(run.err, &list) || len(list.errorList) != 1 || !errors.As(list.errorList[0].error, &kf) ||
		kf.uri != "s3://bkt/a" || kf.versionID != "m1" || kf.code != "AccessDenied" {
		t.Errorf("error %v, want a's AccessDenied for m1", run.err)
	}

	b = newVersionedBucket(t, "a m1* 2", "a v1 1")
	b.refused = true
	run = runUndeleteOn(t, b, "s3://bkt/", true, false, nil)
	if run.err == nil || strings.Contains(run.out, "undelete: ") || !strings.Contains(run.out, "Done: 0 objects undeleted") {
		t.Errorf("a request refused: error %v, printed %q; want an error and nothing undeleted", run.err, run.out)
	}
}

// When the listing fails part way, the keys listed in full are undeleted, and the one being read, whose other versions
// aren't known, is left alone.
func TestUndeleteListingFails(t *testing.T) {
	entries := []string{"a m1* 2", "a v1 1", "b m3* 3", "b m2* 2", "b v2 1"}
	b := newVersionedBucket(t, entries...)
	b.pageSize, b.failPage = 3, 2
	run := runUndeleteOn(t, b, "s3://bkt/", true, false, nil)
	if got, want := b.ids(true), []string{"m1"}; !slices.Equal(got, want) {
		t.Errorf("removed %q, want %q", got, want)
	}
	if run.err == nil || !strings.Contains(run.err.Error(), "listing versions in s3://bkt") {
		t.Errorf("error %v, want the listing's", run.err)
	}

	// One key whose listing fails isn't said to be missing.
	b = newVersionedBucket(t, entries...)
	b.failPage = 1
	run = runUndeleteOn(t, b, "s3://bkt/a", false, false, nil)
	if run.err == nil || strings.Contains(run.err.Error(), "no such key") || len(b.deletes) > 0 {
		t.Errorf("one key: error %v and %d deletes, want the listing's error alone", run.err, len(b.deletes))
	}

	// A page that says more follow, but not from where, isn't the end, nor read again for ever.
	b = newVersionedBucket(t, entries...)
	b.pageSize, b.noToken = 3, true
	run = runUndeleteOn(t, b, "s3://bkt/", true, false, nil)
	if run.err == nil || !strings.Contains(run.err.Error(), errNoContinuation.Error()) || len(b.listings) != 1 {
		t.Errorf("no token: error %v after %d listings, want errNoContinuation after 1", run.err, len(b.listings))
	}
	if got, want := b.ids(true), []string{"m1"}; !slices.Equal(got, want) {
		t.Errorf("no token: removed %q, want %q", got, want)
	}
}

// Markers go up to 1,000 to a request, a key's together unless it alone has more.
func TestUndeleteBatches(t *testing.T) {
	b := &versionedBucket{t: t}
	add := func(key string, markers int) {
		for i := range markers {
			b.entries = append(b.entries, bucketEntry{key: key, id: fmt.Sprintf("%s-%d", key, i), marker: true, date: at(5)})
		}
		b.entries = append(b.entries, bucketEntry{key: key, id: key + "-v", date: at(5)})
	}
	add("a", 600)
	add("b", 600)
	add("c", 2300)
	run := runUndeleteOn(t, b, "s3://bkt/", true, false, nil)
	if run.err != nil {
		t.Fatal(run.err)
	}
	slices.Sort(b.deletes)
	if want := []int{300, 600, 600, 1000, 1000}; !slices.Equal(b.deletes, want) {
		t.Errorf("requests of %v markers, want %v", b.deletes, want)
	}
	if got, want := b.ids(false), []string{"a-v", "b-v", "c-v"}; !slices.Equal(got, want) {
		t.Errorf("left %q, want %q", got, want)
	}
	if !strings.Contains(run.out, "(3500 delete markers removed)") {
		t.Errorf("printed %q, want 3500 delete markers removed", run.out)
	}

	// The oldest markers go first, and none after a failure, so the newest is still there for --newer-than to go by.
	b = &versionedBucket{t: t}
	add("a", 2300)
	b.refuse = map[string]string{"a-2299": "AccessDenied"}
	run = runUndeleteOn(t, b, "s3://bkt/", true, false, nil)
	if run.err == nil || len(b.deletes) != 1 || b.entries[0].gone || b.entries[1299].gone || !b.entries[1300].gone {
		t.Errorf("the oldest refused: error %v after requests of %v markers, want one of the oldest 1000 alone", run.err, b.deletes)
	}
}

// The listing starts after --start-after, and stops past --stop-at, or past the one key.
func TestUndeleteListsNoMore(t *testing.T) {
	entries := []string{"a m1* 2", "a v1 1", "b m2* 2", "b v2 1", "c m3* 2", "c v3 1", "d m4* 2", "d v4 1", "e m5* 2", "e v5 1"}
	b := newVersionedBucket(t, entries...)
	b.pageSize = 2
	runUndeleteOn(t, b, "s3://bkt/", true, false, &selectFlags{keys: keyRange{startAfter: "a", stopAt: "b"}})
	// b's page ends at b, so one more is read.
	if want := []string{"a", "b"}; !slices.Equal(b.listings, want) {
		t.Errorf("a key range: listed from %q, want %q", b.listings, want)
	}

	b = newVersionedBucket(t, "a m1* 2", "a v1 1", "a1 v2 1", "a2 v3 1", "a3 v4 1", "a4 v5 1", "a5 v6 1")
	b.pageSize = 3
	runUndeleteOn(t, b, "s3://bkt/a", false, false, nil)
	if len(b.listings) != 1 {
		t.Errorf("one key: %d listings, want 1", len(b.listings))
	}
}

func TestUndeleteRefuses(t *testing.T) {
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		t.Errorf("unexpected request %s %s", r.Method, r.URL)
		return 400, nil, s3Error("InvalidRequest")
	}}
	for _, tc := range []struct {
		uri       string
		recursive bool
		sf        *selectFlags
		want      string
	}{
		{"photos/", true, &selectFlags{}, "usage: s3kor undelete"},
		{"s3://bkt", false, &selectFlags{}, "must pass an object"},
		{"s3://bkt/", false, &selectFlags{}, "must pass an object"},
		{"s3://bkt/photos/", false, &selectFlags{}, "must pass an object"},
		{"s3://bkt--use1-az4--x-s3/", true, &selectFlags{}, "directory bucket"},
		{"s3://bkt/", true, &selectFlags{attrs: attrFilter{minSize: 1, hasMin: true}}, "can't take --min-size or --max-size"},
		{"s3://bkt/", true, &selectFlags{attrs: attrFilter{maxSize: 1, hasMax: true}}, "can't take --min-size or --max-size"},
	} {
		_, err := newUndeleter(offlineSessionWith(t, fake), false, tc.uri, tc.recursive, 4, tc.sf, silentReporter{})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s, -r %v: error %v, want %q in it", tc.uri, tc.recursive, err, tc.want)
		}
	}
}

func TestNewDeleteMarker(t *testing.T) {
	for _, id := range []*string{nil, aws.String(""), aws.String("null")} {
		if d, err := newDeleteMarker(types.DeleteMarkerEntry{Key: aws.String("k"), VersionId: id}); err == nil || d != (deleteMarker{}) {
			t.Errorf("version ID %q: got %+v and error %v, want it refused", aws.ToString(id), d, err)
		}
	}
	d, err := newDeleteMarker(types.DeleteMarkerEntry{Key: aws.String("k"), VersionId: aws.String("m1")})
	if want := (deleteMarker{key: "k", versionID: "m1"}); err != nil || d != want {
		t.Errorf("got %+v and error %v, want %+v", d, err, want)
	}
}

// undelete's records and summary in the json output.
func TestUndeleteJSON(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entries []string
		dryRun  bool
		want    []map[string]any
	}{
		{name: "some", entries: []string{"a m2* 3", "a m1* 2", "a v1 1", "b m3* 2"}, want: []map[string]any{
			{"op": "skip", "src": "s3://bkt/b", "reason": "no_version"},
			{"op": "undelete", "src": "s3://bkt/a", "markers": 2.0},
			{"op": "summary", "objects": 0.0, "skipped": 0.0, "undeleted": 1.0, "markers": 2.0, "no_version": 1.0, "failed": 0.0}}},
		{name: "dry run", entries: []string{"a m1* 2", "a v1 1"}, dryRun: true, want: []map[string]any{
			{"op": "undelete", "src": "s3://bkt/a", "markers": 1.0, "dry_run": true},
			{"op": "summary", "objects": 0.0, "undeleted": 1.0, "markers": 1.0, "dry_run": true}}},
		{name: "none", entries: []string{"a v1 1"}, want: []map[string]any{{"op": "summary", "objects": 0.0, "undeleted": 0.0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			rep := &jsonReporter{enc: json.NewEncoder(&out), errOut: io.Discard}
			if tc.dryRun {
				rep.markDryRun()
			}
			b := newVersionedBucket(t, tc.entries...)
			u, err := newUndeleter(offlineSessionWith(t, &fakeS3{answer: b.answer}), false, "s3://bkt/", true, 4, &selectFlags{}, rep)
			if err != nil {
				t.Fatal(err)
			}
			u.dryRun = tc.dryRun
			if err := u.undelete(); err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			if len(lines) != len(tc.want) {
				t.Fatalf("printed %d records, want %d:\n%s", len(lines), len(tc.want), out.String())
			}
			for i, line := range lines {
				var got map[string]any
				if err := json.Unmarshal([]byte(line), &got); err != nil {
					t.Fatal(err)
				}
				for field, want := range tc.want[i] {
					if got[field] != want {
						t.Errorf("record %d: %s is %v, want %v: %s", i, field, got[field], want, line)
					}
				}
				for _, field := range []string{"size", "markers", "no_version", "dry_run"} {
					if _, want := tc.want[i][field]; !want && got[field] != nil {
						t.Errorf("record %d has %s: %s", i, field, line)
					}
				}
			}
		})
	}
}

// cutBody is a response body that fails before its end.
type cutBody struct{ io.Reader }

func (cutBody) Close() error { return nil }

// cutOnce is an S3 whose first answer is cut off part way through its body.
type cutOnce struct {
	fakeS3
	cut sync.Once
}

func (c *cutOnce) Do(r *http.Request) (*http.Response, error) {
	resp, err := c.fakeS3.Do(r)
	c.cut.Do(func() {
		resp.Body = cutBody{io.MultiReader(io.LimitReader(resp.Body, 150), failingReader{io.ErrUnexpectedEOF})}
	})
	return resp, err
}

// A listing page cut off part way is never taken for a whole one: it is read again, or fails, and the order is the
// last answer's alone.
func TestVersionOrderCutOff(t *testing.T) {
	b := newVersionedBucket(t, "a m2* 1", "a v2 1", "a m1* 1", "a v1 1")
	client := &cutOnce{fakeS3: fakeS3{answer: b.answer}}
	svc := s3.NewFromConfig(offlineSessionWith(t, client).cfg)
	var order []bool
	page, err := svc.ListObjectVersions(t.Context(), &s3.ListObjectVersionsInput{Bucket: aws.String("bkt")}, withVersionOrder(&order))
	if err != nil {
		if len(b.listings) != 1 {
			t.Errorf("error %v after %d requests", err, len(b.listings))
		}
		return
	}
	if want := []bool{true, false, true, false}; !slices.Equal(order, want) || len(page.Versions) != 2 || len(page.DeleteMarkers) != 2 {
		t.Errorf("order %v of %d versions and %d markers, want %v", order, len(page.Versions), len(page.DeleteMarkers), want)
	}
}

func TestVersionOrder(t *testing.T) {
	for _, tc := range []struct {
		body string
		want []bool
	}{
		{"", nil},
		{"<ListVersionsResult></ListVersionsResult>", nil},
		{`<?xml version="1.0"?><ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><DeleteMarker><Key>a</Key></DeleteMarker>` +
			`<Version><Key>a</Key></Version><DeleteMarker/></ListVersionsResult>`, []bool{true, false, true}},
		// Only the result's own elements count.
		{`<R><Version><Owner><DeleteMarker/></Owner></Version><CommonPrefixes><Version/></CommonPrefixes></R>`, []bool{false}},
		{`<R><Version></Version><DeleteMarker></R>`, []bool{false, true}},
	} {
		if got := versionOrder([]byte(tc.body)); !slices.Equal(got, tc.want) {
			t.Errorf("versionOrder(%s) = %v, want %v", tc.body, got, tc.want)
		}
	}
}
