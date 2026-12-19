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

// sync --delete with the date filters, S3 to S3: a destination object they leave out is kept, and so is the copy of
// a source object they leave out, though that copy's own date passes them; only what the source doesn't have and
// the filters select is deleted.
func TestSyncDeleteS3ToS3AttrFilters(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	stub := &bucketsStub{buckets: map[string][]stubObject{
		"src": {{"p/old", old}, {"p/recent", newer}},
		"dst": {{"mirror/old", newer}, {"mirror/recent", old}, {"mirror/gone-old", old}, {"mirror/gone-new", newer}},
	}}
	sf := &selectFlags{attrs: attrFilter{older: time.Date(2050, 1, 1, 0, 0, 0, 0, time.UTC)}}
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", 4, rec, offlineSessionWith(t, stub.client()),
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
	if len(stub.copied) != 0 || !slices.Equal(stub.deleted, []string{"dst/mirror/gone-old"}) {
		t.Errorf("copied %q, deleted %q; want nothing copied, only dst/mirror/gone-old deleted", stub.copied, stub.deleted)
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
