package main

import (
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// attrFlagNames are attrFlagsFor's flags, part of selectFlagNames.
var attrFlagNames = []string{"min-size  ", "max-size  ", "newer-than  ", "older-than  "}

func TestParseWhen(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		in   string
		want time.Time
	}{
		{"30d", now.AddDate(0, 0, -30)},
		{"2w", now.AddDate(0, 0, -14)},
		{"12h", now.Add(-12 * time.Hour)},
		{"1h30m", now.Add(-90 * time.Minute)},
		{"0s", now},
		{"2026-12-01T00:00:00Z", time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)},
		{"2026-12-01T10:00:00+10:00", time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)},
	} {
		got, err := parseWhen(tc.in, now)
		if err != nil || !got.Equal(tc.want) {
			t.Errorf("parseWhen(%q) = %v, %v; want %v", tc.in, got, err, tc.want)
		}
	}
	for _, bad := range []string{"", "30", "-5h", "30y", "2026-12-01", "yesterday", "99999999999999999d"} {
		if _, err := parseWhen(bad, now); err == nil {
			t.Errorf("parseWhen(%q): no error", bad)
		}
	}
}

// The bounds are inclusive for sizes and strict for dates.
func TestAttrFilterKeep(t *testing.T) {
	cut := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		a     attrFilter
		size  int64
		mtime time.Time
		want  bool
	}{
		{"none", attrFilter{}, 5, cut, true},
		{"min, at it", attrFilter{minSize: 5, hasMin: true}, 5, cut, true},
		{"min, under", attrFilter{minSize: 5, hasMin: true}, 4, cut, false},
		{"min 0 keeps empty objects", attrFilter{hasMin: true}, 0, cut, true},
		{"max, at it", attrFilter{maxSize: 5, hasMax: true}, 5, cut, true},
		{"max, over", attrFilter{maxSize: 5, hasMax: true}, 6, cut, false},
		{"max 0", attrFilter{hasMax: true}, 0, cut, true},
		{"newer, after", attrFilter{newer: cut}, 1, cut.Add(time.Second), true},
		{"newer, at it", attrFilter{newer: cut}, 1, cut, false},
		{"older, before", attrFilter{older: cut}, 1, cut.Add(-time.Second), true},
		{"older, at it", attrFilter{older: cut}, 1, cut, false},
		{"older, no date", attrFilter{older: cut}, 1, time.Time{}, true},
		{"newer, no date", attrFilter{newer: cut}, 1, time.Time{}, false},
	} {
		if got := tc.a.keep(tc.size, tc.mtime); got != tc.want {
			t.Errorf("%s: keep = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// The flags parse as --part-size's sizes and parseWhen's times, on every command that has --include.
func TestAttrFlags(t *testing.T) {
	app := kingpin.New("t", "")
	cmd := app.Command("c", "")
	sf := selectFlagsFor(cmd)
	before := time.Now()
	if _, err := app.Parse([]string{"c", "--min-size", "1KB", "--max-size", "2GiB", "--older-than", "30d",
		"--newer-than", "2000-01-01T00:00:00Z"}); err != nil {
		t.Fatal(err)
	}
	a := sf.attrs
	if !a.hasMin || a.minSize != 1024 || !a.hasMax || a.maxSize != 2<<30 {
		t.Errorf("sizes %+v, want 1024 to 2 GiB", a)
	}
	if !a.newer.Equal(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("--newer-than %v", a.newer)
	}
	if want := before.AddDate(0, 0, -30); a.older.Before(want.Add(-time.Minute)) || a.older.After(want.Add(time.Minute)) {
		t.Errorf("--older-than %v, want about %v", a.older, want)
	}
	for _, bad := range [][]string{{"--min-size", "lots"}, {"--max-size", "-1"}, {"--newer-than", "soon"}} {
		app := kingpin.New("t", "")
		selectFlagsFor(app.Command("c", ""))
		if _, err := app.Parse(append([]string{"c"}, bad...)); err == nil {
			t.Errorf("%q: no error", bad)
		}
	}
}

// The size and date filters alone make a selection, for S3 and local sources, and need no source ending in /: they
// don't depend on where the key's folder starts. Bounds that select nothing are refused.
func TestResolveSelectionAttrs(t *testing.T) {
	sf := &selectFlags{attrs: attrFilter{minSize: 1, hasMin: true}}
	for _, src := range []string{"s3://b/logs", "s3://b/logs/", "s3://b", "dir"} {
		u, err := parseLocation(src)
		if err != nil {
			t.Fatal(err)
		}
		sel, err := resolveSelection(u, sf, true)
		if err != nil || !sel.hasAttrs() {
			t.Errorf("%s: %+v, %v; want a selection with the size filter", src, sel, err)
		}
		if u.Scheme == "s3" && sel.listPrefix(*u) != strings.TrimPrefix(u.Path, "/") {
			t.Errorf("%s: lists %q", src, sel.listPrefix(*u))
		}
	}
	cut := time.Now()
	for _, a := range []attrFilter{
		{minSize: 10, hasMin: true, maxSize: 9, hasMax: true},
		{newer: cut, older: cut},
		{newer: cut, older: cut.Add(-time.Hour)},
	} {
		u, _ := parseLocation("s3://b/")
		if _, err := resolveSelection(u, &selectFlags{attrs: a}, true); err == nil ||
			!strings.Contains(err.Error(), "nothing would be selected") {
			t.Errorf("%+v: %v, want refused", a, err)
		}
	}
}

// A listing gives only the objects the size and date filters keep, after the key filters; a single key they leave
// out gets its own note.
func TestListAttrFilters(t *testing.T) {
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated>` +
			`<Contents><Key>small-old</Key><Size>1</Size><LastModified>2000-01-01T00:00:00Z</LastModified></Contents>` +
			`<Contents><Key>big-old</Key><Size>100</Size><LastModified>2000-01-01T00:00:00Z</LastModified></Contents>` +
			`<Contents><Key>big-new</Key><Size>100</Size><LastModified>2030-01-01T00:00:00Z</LastModified></Contents>` +
			`<Contents><Key>big-old.tmp</Key><Size>100</Size><LastModified>2000-01-01T00:00:00Z</LastModified></Contents>` +
			`</ListBucketResult>`
	}}
	svc := offlineSessionWith(t, fake).s3Client()
	sel := &selection{
		rules: []filterRule{{pattern: "*.tmp", glob: mustGlob(t, "*.tmp", true)}},
		attrs: attrFilter{minSize: 10, hasMin: true, older: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)},
	}
	var out []string
	sel.onAttrOut = func(name string) { out = append(out, name) }
	bl := NewBucketListerWithSvc(url.URL{Scheme: "s3", Host: "b", Path: "/"}, sel, false, 2, svc)
	bl.objects = make(chan []types.Object, 4)
	if err := bl.listObjects(false); err != nil {
		t.Fatal(err)
	}
	var got []string
	for page := range bl.objects {
		for _, o := range page {
			got = append(got, aws.ToString(o.Key))
		}
	}
	if !slices.Equal(got, []string{"big-old"}) {
		t.Errorf("listed %q, want only big-old", got)
	}
	slices.Sort(out)
	if !slices.Equal(out, []string{"big-new", "small-old"}) {
		t.Errorf("onAttrOut got %q, want the two the size and date filters left out (not the excluded .tmp)", out)
	}

	sel.onAttrOut = nil
	bl = NewBucketListerWithSvc(url.URL{Scheme: "s3", Host: "b", Path: "/small-old"}, sel, false, 2, svc)
	bl.onlyKey = "small-old"
	bl.objects = make(chan []types.Object, 4)
	if err := bl.listObjects(false); err != nil {
		t.Fatal(err)
	}
	if note := bl.filteredOutNote(); !strings.Contains(note, "s3://b/small-old: left out by --min-size") {
		t.Errorf("note %q, want the size and date filters'", note)
	}
}

// A walk gives only the files the size and date filters keep; a single local file they leave out gets the note.
func TestWalkAttrFilters(t *testing.T) {
	dir := t.TempDir()
	for name, size := range map[string]int{"small": 1, "big": 100} {
		if err := os.WriteFile(filepath.Join(dir, name), make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	sel := &selection{attrs: attrFilter{minSize: 10, hasMin: true}}
	files := make(chan fileJob, 4)
	sizes := make(chan int64, 4)
	errs := make(chan copyError, 4)
	walkFiles(dir, sel, files, sizes, errs)
	var got []string
	for f := range files {
		got = append(got, f.path)
	}
	if !slices.Equal(got, []string{"big"}) {
		t.Errorf("walked %q, want only big", got)
	}

	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, filepath.Join(dir, "small"), "s3://b/x", 2, rec, offlineSessionWith(t, &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 200, nil, "" }}),
		uploadTemplate(), "", false, false, withSelection(&selectFlags{attrs: sel.attrs}))
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.copy(); err != nil {
		t.Fatal(err)
	}
	if len(rec.notes) != 1 || !strings.Contains(rec.notes[0], "small: left out by --min-size") {
		t.Errorf("notes %q, want the size and date filters' note", rec.notes)
	}
}

// rm --multi-part refuses the size filters, before any request: an upload has no size.
func TestRmMultiPartRefusesSize(t *testing.T) {
	fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 200, nil, "" }}
	sf := &selectFlags{attrs: attrFilter{minSize: 1, hasMin: true}}
	_, err := NewBucketDeleter(false, "s3://b/p/", nil, 2, false, true, true, offlineSessionWith(t, fake), sf)
	if err == nil || !strings.Contains(err.Error(), "--multi-part") || len(fake.calls) != 0 {
		t.Errorf("%v, %d requests; want refused before any request", err, len(fake.calls))
	}
	sf = &selectFlags{attrs: attrFilter{older: time.Now()}}
	if _, err := NewBucketDeleter(false, "s3://b/p/", nil, 2, false, true, true,
		offlineSessionWith(t, &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 200, nil, "" }}),
		sf); err != nil {
		t.Errorf("--older-than with --multi-part: %v", err)
	}
}

// sync --delete with the date filters, S3 to S3, from a source folder and from a prefix: a destination object they
// leave out is kept, and so is the copy of a source object they leave out, though that copy's own date passes them;
// only what the source doesn't have and the filters select is deleted.
func TestSyncDeleteS3ToS3AttrFilters(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	for _, tc := range []struct{ source, at string }{{"s3://src/p/", "mirror/"}, {"s3://src/p", "mirror/p/"}} {
		t.Run(tc.source, func(t *testing.T) {
			stub := &bucketsStub{buckets: map[string][]stubObject{
				"src": {{"p/old", old}, {"p/recent", newer}},
				"dst": {{tc.at + "old", newer}, {tc.at + "recent", old}, {tc.at + "gone-old", old},
					{tc.at + "gone-new", newer}},
			}}
			sf := &selectFlags{attrs: attrFilter{older: time.Date(2050, 1, 1, 0, 0, 0, 0, time.UTC)}}
			rec := &recordingReporter{}
			sy, err := NewSync(false, tc.source, "s3://dst/mirror", 4, rec, offlineSessionWith(t, stub.client()),
				uploadTemplate(), "", false, withSelection(sf))
			if err != nil {
				t.Fatal(err)
			}
			sy.withDelete(-1)
			waitOrFail(t, func() { err = sy.sync() })
			if err != nil {
				t.Fatal(err)
			}
			rec.check(t)
			if want := []string{"dst/" + tc.at + "gone-old"}; len(stub.copied) != 0 || !slices.Equal(stub.deleted, want) {
				t.Errorf("copied %q, deleted %q; want nothing copied, only %q deleted", stub.copied, stub.deleted, want)
			}
		})
	}
}

// sync --delete with the date filters, a local folder to S3: the copy of a file they leave out is kept, though its
// own date passes them, and so is a destination object they leave out.
func TestSyncDeleteUploadAttrFilters(t *testing.T) {
	src := t.TempDir()
	oldTime := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	for name, mtime := range map[string]time.Time{"recent": time.Now(), filepath.Join("sub", "old"): oldTime} {
		path := filepath.Join(src, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil { // 1 byte, as the stub's objects
			t.Fatal(err)
		}
		if err := os.Chtimes(path, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	stub := &bucketsStub{buckets: map[string][]stubObject{
		"dst": {{"m/recent", newer}, {"m/sub/old", newer}, {"m/gone", newer}, {"m/gone-old", old}},
	}}
	sf := &selectFlags{attrs: attrFilter{newer: time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC)}}
	rec := &recordingReporter{}
	sy, err := NewSync(false, src, "s3://dst/m/", 4, rec, offlineSessionWith(t, stub.client()), uploadTemplate(), "",
		false, withSelection(sf))
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	waitOrFail(t, func() { err = sy.sync() })
	if err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	if want := []string{"dst/m/gone"}; !slices.Equal(stub.deleted, want) {
		t.Errorf("deleted %q, want only %q: m/sub/old is sub/old's copy, m/gone-old is older than --newer-than",
			stub.deleted, want)
	}
}

// sync --delete with the size filters, S3 to a local folder: the stale copy of a source key they leave out is kept,
// a file they leave out is kept, and the rest of what the source doesn't have is deleted.
func TestSyncDeleteDownloadAttrFilters(t *testing.T) {
	dest := t.TempDir()
	for name, size := range map[string]int{"big": 5, "extra": 3, "huge-extra": 100} {
		if err := os.WriteFile(filepath.Join(dest, name), make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	sizes := map[string]int64{"keep": 10, "big": 60}
	sf := &selectFlags{attrs: attrFilter{maxSize: 50, hasMax: true}}
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, sizedObjectsStub(sizes)),
		uploadTemplate(), "", false, withSelection(sf))
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	if err := sy.sync(); err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	for name, want := range map[string]bool{"keep": true, "big": true, "extra": false, "huge-extra": true} {
		if got := exists(filepath.Join(dest, name)); got != want {
			t.Errorf("%s: there %v, want %v", name, got, want)
		}
	}
	if info, err := os.Stat(filepath.Join(dest, "big")); err != nil || info.Size() != 5 {
		t.Errorf("big: %v, %v; want the 5-byte file left as it was (the source's is over --max-size)", info, err)
	}
}

// The copy of a source key the size filters leave out is kept when the local file's name differs only in case, as a
// case-insensitive file system (macOS, Windows) may store it.
func TestSyncDeleteDownloadAttrFiltersCase(t *testing.T) {
	dest := t.TempDir()
	if err := os.WriteFile(filepath.Join(dest, "readme.txt"), make([]byte, 5), 0o600); err != nil {
		t.Fatal(err)
	}
	sf := &selectFlags{attrs: attrFilter{maxSize: 50, hasMax: true}}
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://bucket/", dest, 2, rec,
		offlineSessionWith(t, sizedObjectsStub(map[string]int64{"README.txt": 60})), uploadTemplate(), "", false,
		withSelection(sf))
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	if err := sy.sync(); err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	if !exists(filepath.Join(dest, "readme.txt")) {
		t.Error("readme.txt: deleted, want kept: the source's README.txt, over --max-size, may be stored as it")
	}
}

// rm without -r reads its one object with a HeadObject: kept, it is deleted; left out, or not there, it isn't, with a
// note; any other failure fails the rm. --version-id is sent with the HeadObject.
func TestRmOneKeyAttrFilters(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		size       string
		wantDelete bool
		wantNote   string
		wantErr    bool
	}{
		{"kept", 200, "100", true, "", false},
		{"left out", 200, "1", false, "left out by --min-size", false},
		{"not there", 404, "", false, "not there", false},
		{"denied", 403, "", false, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotVersion string
			fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
				switch r.Method {
				case http.MethodHead:
					gotVersion = r.URL.Query().Get("versionId")
					h := http.Header{"Last-Modified": {"Sat, 01 Jan 2000 00:00:00 GMT"}}
					if tc.size != "" {
						h.Set("Content-Length", tc.size)
					}
					return tc.status, h, ""
				case http.MethodDelete:
					return 204, nil, ""
				}
				return 500, nil, ""
			}}
			sel := &selection{attrs: attrFilter{minSize: 10, hasMin: true}}
			rec := &recordingReporter{}
			bd := newBucketDeleterWithSvc(url.URL{Scheme: "s3", Host: "b", Path: "/k"}, sel, rec, 2, false, false, false,
				offlineSessionWith(t, fake).s3Client())
			bd.versionID = "v1"
			err := bd.delete()
			if (err != nil) != tc.wantErr {
				t.Fatalf("err %v, want an error: %v", err, tc.wantErr)
			}
			deleted := slices.ContainsFunc(fake.calls, func(c string) bool { return strings.HasPrefix(c, "DELETE ") })
			if deleted != tc.wantDelete || gotVersion != "v1" {
				t.Errorf("deleted %v (calls %q), HeadObject version %q; want deleted %v, version v1", deleted, fake.calls,
					gotVersion, tc.wantDelete)
			}
			if tc.wantNote != "" && (len(rec.notes) != 1 || !strings.Contains(rec.notes[0], tc.wantNote)) {
				t.Errorf("notes %q, want one with %q", rec.notes, tc.wantNote)
			}
		})
	}
}

// rm --version-id naming a delete marker, without -r: S3 answers its HeadObject with 405 and the marker's
// Last-Modified (https://github.com/sethkor/s3kor/issues/159). The marker is there, matched by that date with a size of
// 0, as --all-versions matches one: a date filter that keeps it deletes it, one that doesn't leaves it with a note, and
// a size filter leaves it out. A 405 with no date to match, or without x-amz-delete-marker: true, fails the rm, as
// before.
func TestRmOneKeyDeleteMarkerVersion(t *testing.T) {
	old := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		attrs      attrFilter
		modified   string
		wantDelete bool
		wantNote   string
		wantErr    bool
		marker     bool // the 405 says x-amz-delete-marker: true
	}{
		{"older-than keeps it", attrFilter{older: old.AddDate(1, 0, 0)}, "Sat, 01 Jan 2000 00:00:00 GMT", true, "", false,
			true},
		{"newer-than leaves it", attrFilter{newer: old.AddDate(1, 0, 0)}, "Sat, 01 Jan 2000 00:00:00 GMT", false,
			"left out by", false, true},
		{"min-size leaves it", attrFilter{minSize: 1, hasMin: true}, "Sat, 01 Jan 2000 00:00:00 GMT", false,
			"left out by --min-size", false, true},
		{"no date", attrFilter{older: old.AddDate(1, 0, 0)}, "", false, "", true, true},
		{"405 not a delete marker", attrFilter{older: old.AddDate(1, 0, 0)}, "Sat, 01 Jan 2000 00:00:00 GMT", false, "",
			true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
				switch r.Method {
				case http.MethodHead:
					h := http.Header{}
					if tc.marker {
						h.Set("X-Amz-Delete-Marker", "true")
					}
					if tc.modified != "" {
						h.Set("Last-Modified", tc.modified)
					}
					return http.StatusMethodNotAllowed, h, ""
				case http.MethodDelete:
					if r.URL.Query().Get("versionId") != "marker" {
						return 500, nil, ""
					}
					return 204, nil, ""
				}
				return 500, nil, ""
			}}
			rec := &recordingReporter{}
			bd := newBucketDeleterWithSvc(url.URL{Scheme: "s3", Host: "b", Path: "/k"}, &selection{attrs: tc.attrs}, rec,
				2, false, false, false, offlineSessionWith(t, fake).s3Client())
			bd.versionID = "marker"
			err := bd.delete()
			if (err != nil) != tc.wantErr {
				t.Fatalf("err %v, want an error: %v", err, tc.wantErr)
			}
			deleted := slices.ContainsFunc(fake.calls, func(c string) bool { return strings.HasPrefix(c, "DELETE ") })
			if deleted != tc.wantDelete {
				t.Errorf("deleted %v (calls %q), want %v", deleted, fake.calls, tc.wantDelete)
			}
			if tc.wantNote != "" && (len(rec.notes) != 1 || !strings.Contains(rec.notes[0], tc.wantNote)) {
				t.Errorf("notes %q, want one with %q", rec.notes, tc.wantNote)
			}
		})
	}
}
