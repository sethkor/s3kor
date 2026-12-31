package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// lsLister is ls's lister of uri with sf's filters and view, through client, printing to the buffer returned.
func lsLister(t *testing.T, client aws.HTTPClient, uri string, sf *selectFlags, versions bool, view lsView) (
	*BucketLister, *bytes.Buffer) {
	t.Helper()
	u, err := parseLocation(uri)
	if err != nil {
		t.Fatal(err)
	}
	sel, err := resolveSelection(u, sf, false)
	if err != nil {
		t.Fatal(err)
	}
	bl := NewBucketListerWithSvc(*u, sel, versions, 2, offlineSessionWith(t, client).s3Client())
	var out bytes.Buffer
	bl.view, bl.out = view, &out
	return bl, &out
}

// --long puts the date, size and storage class before each key, and leaves plain ls as it was: the keys alone.
func TestLsLong(t *testing.T) {
	answer := func(*http.Request) (int, http.Header, string) {
		return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated>` +
			`<Contents><Key>p/a b.txt</Key><Size>1536</Size><LastModified>2026-01-02T03:04:05.000Z</LastModified>` +
			`<StorageClass>GLACIER</StorageClass></Contents>` +
			`<Contents><Key>p/empty</Key><Size>0</Size></Contents></ListBucketResult>`
	}
	for _, tc := range []struct {
		name string
		view lsView
		want string
	}{
		{"plain", lsView{}, "p/a b.txt\np/empty\n"},
		{"long", lsView{long: true}, "2026-01-02T03:04:05Z\t1536\tGLACIER\tp/a b.txt\n-\t0\tSTANDARD\tp/empty\n"},
		{"long, humanize", lsView{long: true, humanize: true},
			"2026-01-02T03:04:05Z\t1.5 KiB\tGLACIER\tp/a b.txt\n-\t0 B\tSTANDARD\tp/empty\n"},
	} {
		fake := &fakeS3{answer: answer}
		bl, out := lsLister(t, fake, "s3://bkt/p/", nil, false, tc.view)
		if err := bl.List(false); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if out.String() != tc.want {
			t.Errorf("%s: printed %q, want %q", tc.name, out.String(), tc.want)
		}
		if len(fake.calls) != 1 || strings.Contains(fake.calls[0], "delimiter") {
			t.Errorf("%s: requests %q, want one listing without a delimiter", tc.name, fake.calls)
		}
	}
}

// --all-versions --long adds the version ID, and marks a delete marker; without --long the lines are as they were.
func TestLsLongVersions(t *testing.T) {
	answer := func(*http.Request) (int, http.Header, string) {
		return 200, nil, `<ListVersionsResult><IsTruncated>false</IsTruncated>` +
			`<DeleteMarker><Key>k</Key><VersionId>v3</VersionId><IsLatest>true</IsLatest>` +
			`<LastModified>2026-01-03T00:00:00Z</LastModified></DeleteMarker>` +
			`<Version><Key>k</Key><VersionId>v2</VersionId><Size>2048</Size><StorageClass>STANDARD_IA</StorageClass>` +
			`<LastModified>2026-01-02T00:00:00Z</LastModified></Version></ListVersionsResult>`
	}
	for _, tc := range []struct {
		view lsView
		want string
	}{
		{lsView{}, "v2 k\nv3 k\n"},
		{lsView{long: true}, "2026-01-02T00:00:00Z\t2048\tSTANDARD_IA\tv2\tk\n2026-01-03T00:00:00Z\t-\tDELETE_MARKER\tv3\tk\n"},
		{lsView{long: true, humanize: true},
			"2026-01-02T00:00:00Z\t2.0 KiB\tSTANDARD_IA\tv2\tk\n2026-01-03T00:00:00Z\t-\tDELETE_MARKER\tv3\tk\n"},
	} {
		bl, out := lsLister(t, &fakeS3{answer: answer}, "s3://bkt/k", nil, true, tc.view)
		if err := bl.List(true); err != nil {
			t.Fatal(err)
		}
		if out.String() != tc.want {
			t.Errorf("%+v: printed %q, want %q", tc.view, out.String(), tc.want)
		}
	}
}

// ls --long with no S3 URL gives each bucket's creation date and Region.
func TestLsBucketsLong(t *testing.T) {
	var out bytes.Buffer
	if err := listBuckets(offlineSessionWith(t, &fakeS3{answer: bucketPages}), &out, true, nil); err != nil {
		t.Fatal(err)
	}
	want := "2026-01-02T03:04:05Z\tap-southeast-2\talpha\n2026-02-03T04:05:06Z\tus-east-1\tbeta\n-\t-\tgamma\n"
	if out.String() != want {
		t.Errorf("printed %q, want %q", out.String(), want)
	}
}

// --folders lists one level, folders and objects merged in key order, across pages, and asks for nothing but that level.
func TestLsFolders(t *testing.T) {
	excludeA, excludeFolderA := &selectFlags{}, &selectFlags{}
	if err := (ruleFlag{sf: excludeA}).Set("a*"); err != nil {
		t.Fatal(err)
	}
	if err := (ruleFlag{sf: excludeFolderA}).Set("a/*"); err != nil {
		t.Fatal(err)
	}
	between := func(after, stop string) *selectFlags {
		return &selectFlags{keys: keyRange{startAfter: after, stopAt: stop}}
	}
	for _, tc := range []struct {
		name  string
		uri   string
		sf    *selectFlags
		want  string
		lists []string // fakeBucket's: prefix|delimiter|token, and the start-after
	}{
		{"the bucket's top", "s3://bkt", nil, "a.txt a/ b b/ c/", []string{"|/|", "|/|3"}},
		{"a folder", "s3://bkt/a/", nil, "a/1 a/2/", []string{"a/|/|"}},
		{"a prefix that is no folder", "s3://bkt/a", nil, "a.txt a/", []string{"a|/|"}},
		{"nothing there", "s3://bkt/x/", nil, "", []string{"x/|/|"}},
		{"--exclude", "s3://bkt/", excludeA, "b b/ c/", []string{"|/|", "|/|3"}},
		{"--exclude of a folder's keys", "s3://bkt/", excludeFolderA, "a.txt b b/ c/", []string{"|/|", "|/|3"}},
		{"a wildcard", "s3://bkt/?", &selectFlags{}, "a/ b b/ c/", []string{"|/|", "|/|3"}},
		{"a wildcard for folders only", "s3://bkt/*/", &selectFlags{}, "a/ b/ c/", []string{"|/|", "|/|3"}},
		{"a wildcard in a folder", "s3://bkt/a/2*", &selectFlags{}, "a/2/", []string{"a/2|/|"}},
		// a/ holds keys after a/2: the listing starts before the folder, which a server may leave out otherwise.
		{"--start-after inside a folder", "s3://bkt/", between("a/2", ""), "a/ b b/ c/", []string{"|/||after=a", "|/|3|after=a"}},
		{"--start-after a folder's name", "s3://bkt/", between("b/", ""), "b/ c/", []string{"|/||after=b"}},
		{"--start-after an object", "s3://bkt/", between("b", ""), "b/ c/", []string{"|/||after=b"}},
		{"--stop-at inside a folder", "s3://bkt/", between("", "b/0"), "a.txt a/ b b/", []string{"|/|", "|/|3"}},
		{"--stop-at on the first page", "s3://bkt/", between("", "a/1"), "a.txt a/", []string{"|/|"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &fakeBucket{keys: []string{"a.txt", "a/1", "a/2/x", "b", "b/1", "c/1", "c/2"}, pageSize: 3}
			bl, out := lsLister(t, &fakeS3{answer: b.answer}, tc.uri, tc.sf, false, lsView{folders: true})
			if err := bl.listLevel(); err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(strings.Fields(out.String()), " "); got != tc.want {
				t.Errorf("listed %q, want %q", got, tc.want)
			}
			if !slices.Equal(b.lists, tc.lists) {
				t.Errorf("listings %q, want %q", b.lists, tc.lists)
			}
		})
	}
}

// A folder's own marker object, whose key is the prefix, is listed as the object it is, not as a folder.
func TestLsFoldersMarker(t *testing.T) {
	b := &fakeBucket{keys: []string{"a/", "a/1", "a/2/", "a/2/x"}, pageSize: 10}
	bl, out := lsLister(t, &fakeS3{answer: b.answer}, "s3://bkt/a/", nil, false, lsView{folders: true, long: true})
	if err := bl.listLevel(); err != nil {
		t.Fatal(err)
	}
	if want := "-\t1\tSTANDARD\ta/\n-\t1\tSTANDARD\ta/1\n-\t-\tFOLDER\ta/2/\n"; out.String() != want {
		t.Errorf("printed %q, want %q", out.String(), want)
	}
}

// fullDisk refuses every write, and counts them.
type fullDisk struct{ writes int }

func (d *fullDisk) Write([]byte) (int, error) {
	d.writes++
	return 0, errors.New("disk full")
}

// A line of --long or --folders that can't be written fails the run.
func TestLsViewWriteFails(t *testing.T) {
	b := &fakeBucket{keys: []string{"a.txt", "a/1"}, pageSize: 10}
	bl, _ := lsLister(t, &fakeS3{answer: b.answer}, "s3://bkt/", nil, false, lsView{long: true})
	bl.out = &fullDisk{}
	if err := bl.List(false); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Errorf("--long: error %v, want the write's", err)
	}
	bl, _ = lsLister(t, &fakeS3{answer: b.answer}, "s3://bkt/", nil, false, lsView{folders: true})
	bl.out = &fullDisk{}
	if err := bl.listLevel(); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Errorf("--folders: error %v, want the write's", err)
	}
}

// After a line of --long that can't be written, no other is tried and the listing stops: an object listing one page at a
// time (TestListOrderedStops has the other) is by then at most three pages ahead of the printer (two in the channel, at lsLister's -c of 2, and one waiting to go in), a
// versions listing none.
func TestLsLongWriteStops(t *testing.T) {
	const most = 50 // pages; the listing would go on to there
	for _, tc := range []struct {
		versions bool
		pages    int // the most to list
	}{{false, 4}, {true, 1}} {
		var pages atomic.Int64
		answer := func(r *http.Request) (int, http.Header, string) {
			n := pages.Add(1)
			if tc.versions {
				return 200, nil, fmt.Sprintf(`<ListVersionsResult><IsTruncated>%v</IsTruncated><NextKeyMarker>k%03d</NextKeyMarker>`+
					`<Version><Key>k%03[2]d</Key><VersionId>v</VersionId><Size>1</Size></Version>`+
					`<DeleteMarker><Key>k%03[2]d</Key><VersionId>m</VersionId></DeleteMarker></ListVersionsResult>`, n < most, n)
			}
			return 200, nil, fmt.Sprintf(`<ListBucketResult><IsTruncated>%v</IsTruncated><NextContinuationToken>t%d</NextContinuationToken>`+
				`<Contents><Key>k%03[2]d</Key><Size>1</Size></Contents></ListBucketResult>`, n < most, n)
		}
		bl, _ := lsLister(t, &fakeS3{answer: answer}, "s3://bkt/", nil, tc.versions, lsView{long: true})
		disk := &fullDisk{}
		bl.out, bl.serial = disk, true
		if err := bl.List(tc.versions); err == nil || !strings.Contains(err.Error(), "disk full") {
			t.Errorf("versions %v: error %v, want the write's", tc.versions, err)
		}
		if got := int(pages.Load()); got > tc.pages || disk.writes != 1 {
			t.Errorf("versions %v: listed %d pages and tried %d writes, want at most %d pages and 1 write",
				tc.versions, got, disk.writes, tc.pages)
		}
	}
}

func TestLsFoldersLong(t *testing.T) {
	b := &fakeBucket{keys: []string{"a.txt", "a/1"}, pageSize: 10}
	bl, out := lsLister(t, &fakeS3{answer: b.answer}, "s3://bkt/", nil, false, lsView{folders: true, long: true})
	if err := bl.listLevel(); err != nil {
		t.Fatal(err)
	}
	if want := "-\t1\tSTANDARD\ta.txt\n-\t-\tFOLDER\ta/\n"; out.String() != want {
		t.Errorf("printed %q, want %q", out.String(), want)
	}
}

// A directory bucket lists in no order and takes no start-after: every page is listed, and the range still holds.
func TestLsFoldersDirectoryBucket(t *testing.T) {
	const page = `<ListBucketResult><IsTruncated>`
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		q := r.URL.Query()
		if q.Has("session") {
			return 200, nil, `<CreateSessionResult><Credentials><SessionToken>t</SessionToken>` +
				`<SecretAccessKey>s</SecretAccessKey><AccessKeyId>a</AccessKeyId>` +
				`<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>`
		}
		if q.Get("delimiter") != "/" || q.Get("prefix") != "p/" || q.Has("start-after") {
			t.Errorf("asked for %q, want p/ with a delimiter and no start-after", r.URL.RawQuery)
		}
		if q.Get("continuation-token") == "" {
			return 200, nil, page + `true</IsTruncated><NextContinuationToken>t2</NextContinuationToken>` +
				`<CommonPrefixes><Prefix>p/z/</Prefix></CommonPrefixes>` +
				`<CommonPrefixes><Prefix>p/b/</Prefix></CommonPrefixes></ListBucketResult>`
		}
		return 200, nil, page + `false</IsTruncated><Contents><Key>p/c</Key><Size>1</Size></Contents>` +
			`<CommonPrefixes><Prefix>p/a/</Prefix></CommonPrefixes></ListBucketResult>`
	}}
	sf := &selectFlags{keys: keyRange{startAfter: "p/a/x", stopAt: "p/c"}}
	bl, out := lsLister(t, fake, "s3://"+testDirectoryBucket+"/p/", sf, false, lsView{folders: true})
	if err := bl.listLevel(); err != nil {
		t.Fatal(err)
	}
	if want := "p/b/\np/a/\np/c\n"; out.String() != want {
		t.Errorf("printed %q, want %q", out.String(), want)
	}
}

// --folders --output=json gives a folder record each, and a summary that counts folders apart from objects.
func TestLsFoldersJSON(t *testing.T) {
	var out bytes.Buffer
	j := newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	b := &fakeBucket{keys: []string{"a.txt", "a/1", "b/1"}, pageSize: 10}
	bl, plain := lsLister(t, &fakeS3{answer: b.answer}, "s3://bkt/", nil, false, lsView{folders: true})
	bl.json = j
	j.start(layoutCount)
	err := bl.listLevel()
	if err != nil {
		t.Fatal(err)
	}
	_ = j.end(err) // as switchCommand does: no second summary
	records, summary := parseJSONLines(t, out.String())
	if len(records) != 3 || records[0].Op != "list" || records[0].Key != "a.txt" || aws.ToInt64(records[0].Size) != 1 {
		t.Fatalf("records %+v, want the object a.txt and two folders", records)
	}
	for i, name := range []string{"a/", "b/"} {
		if want := (jsonRecord{Schema: jsonSchema, Op: "folder", Src: "s3://bkt/" + name, Key: name}); records[i+1] != want {
			t.Errorf("record %+v, want %+v", records[i+1], want)
		}
	}
	if aws.ToInt64(summary.Folders) != 2 || *summary.Objects != 1 || *summary.Bytes != 1 || *summary.Failed != 0 {
		t.Errorf("summary %+v, want 2 folders, 1 object of 1 byte", summary)
	}
	if plain.Len() != 0 {
		t.Errorf("plain output %q with json", plain.String())
	}
}

// A refused page fails the run after what was listed before it; json gives the error, then a summary that counts it.
func TestLsFoldersFails(t *testing.T) {
	b := &fakeBucket{keys: []string{"a/1", "b/1"}, pageSize: 1}
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		if r.URL.Query().Has("continuation-token") {
			return 403, nil, s3Error("AccessDenied")
		}
		return b.answer(r)
	}}
	bl, out := lsLister(t, fake, "s3://bkt/", nil, false, lsView{folders: true})
	err := bl.listLevel()
	if err == nil || exitCode(err) != exitFailed || !strings.Contains(err.Error(), "AccessDenied") || out.String() != "a/\n" {
		t.Errorf("error %v, printed %q; want AccessDenied, exit %d, after a/", err, out.String(), exitFailed)
	}

	var jsonOut bytes.Buffer
	j := newReporter(outputJSON, &jsonOut, io.Discard, false).(*jsonReporter)
	bl, _ = lsLister(t, fake, "s3://bkt/", nil, false, lsView{folders: true})
	bl.json = j
	j.start(layoutCount)
	_ = j.end(bl.listLevel())
	records, summary := parseJSONLines(t, jsonOut.String())
	if len(records) != 2 || records[0].Op != "folder" || records[1].Op != "error" || *summary.Failed != 1 ||
		aws.ToInt64(summary.Folders) != 1 {
		t.Errorf("records %+v, summary %+v; want a folder, then the error", records, summary)
	}
}

func TestCheckLsView(t *testing.T) {
	long, folders := lsView{long: true}, lsView{folders: true}
	both := lsView{long: true, humanize: true, folders: true}
	for _, tc := range []struct {
		name                             string
		view                             lsView
		noURL, versions, multiPart, json bool
		sf                               selectFlags
		want                             string // "" for allowed
	}{
		{name: "plain, whatever else", versions: true, json: true},
		{name: "--long", view: long},
		{name: "--long --all-versions", view: long, versions: true},
		{name: "--long of the buckets", view: long, noURL: true},
		{name: "--long --newer-than", view: long, sf: selectFlags{attrs: attrFilter{newer: time.Now()}}},
		{name: "--long --humanize --folders", view: both},
		{name: "--folders --output=json", view: folders, json: true},
		{name: "--folders with a key range", view: folders, sf: selectFlags{keys: keyRange{startAfter: "a"}}},
		{name: "--long --output=json", view: long, json: true, want: "--output=json"},
		{name: "--humanize --output=json", view: lsView{humanize: true}, json: true, want: "--output=json"},
		{name: "--humanize alone", view: lsView{humanize: true}, want: "needs --long"},
		{name: "--long --multi-part", view: long, multiPart: true, want: "--multi-part"},
		{name: "--humanize --multi-part", view: lsView{humanize: true}, multiPart: true, want: "--multi-part"},
		{name: "--folders --multi-part", view: folders, multiPart: true, want: "--multi-part"},
		{name: "--folders of the buckets", view: folders, noURL: true, want: "--folders needs an S3 URL"},
		{name: "--long --humanize of the buckets", view: lsView{long: true, humanize: true}, noURL: true, want: "--humanize needs an S3 URL"},
		{name: "--folders --all-versions", view: folders, versions: true, want: "--all-versions"},
		{name: "--folders --min-size", view: folders, sf: selectFlags{attrs: attrFilter{hasMin: true}}, want: "--min-size"},
		{name: "--folders --older-than", view: both, sf: selectFlags{attrs: attrFilter{older: time.Now()}}, want: "--older-than"},
	} {
		err := checkLsView(tc.view, !tc.noURL, tc.versions, tc.multiPart, tc.json, &tc.sf)
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%s: error %v, want %q", tc.name, err, tc.want)
		}
	}
}

// --folders takes a wildcard that names folders or objects of its one level, and refuses one that looks deeper.
func TestCheckLevelPattern(t *testing.T) {
	for uri, ok := range map[string]bool{
		"s3://b":            true,
		"s3://b/logs/":      true,
		"s3://b/logs/*":     true,
		"s3://b/logs/2?-*":  true,
		"s3://b/logs/*/":    true,
		"s3://b/logs/*/*":   false,
		"s3://b/logs/*/x":   false,
		"s3://b/logs/*//":   false,
		"s3://b/logs/**":    false,
		"s3://b/logs/**.gz": false,
	} {
		if err := checkLevelPattern(uri, &selectFlags{}); (err == nil) != ok {
			t.Errorf("%s: %v, want ok %v", uri, err, ok)
		}
	}
	if err := checkLevelPattern("s3://b/logs/**", &selectFlags{raw: true}); err != nil {
		t.Errorf("--raw: %v", err)
	}
}

// ls's flags reach the listing: a refusal is a usage error, before any request.
func TestRunLsView(t *testing.T) {
	savedPath, savedLong, savedFolders := *lsPath, *lsLong, *lsFolders
	t.Cleanup(func() { *lsPath, *lsLong, *lsFolders = savedPath, savedLong, savedFolders })
	run := func(uri string, j *jsonReporter) (int, error) {
		*lsPath = optionalValue{value: uri, given: true}
		b := &fakeBucket{keys: []string{"a.txt", "a/1"}, pageSize: 10}
		fake := &fakeS3{answer: b.answer}
		err := runLs(offlineSessionWith(t, fake), j)
		return len(fake.calls), err
	}
	var out bytes.Buffer
	j := newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	*lsFolders = true
	if _, err := run("s3://bkt/", j); err != nil {
		t.Fatal(err)
	}
	if records, _ := parseJSONLines(t, out.String()); len(records) != 2 || records[1].Op != "folder" {
		t.Errorf("records %+v, want an object and a folder", records)
	}
	if calls, err := run("s3://bkt/**", j); exitCode(err) != exitUsage || calls != 0 {
		t.Errorf("a pattern below the level: error %v after %d requests, want a usage error before any", err, calls)
	}
	*lsLong = true
	if calls, err := run("s3://bkt/", j); exitCode(err) != exitUsage || calls != 0 {
		t.Errorf("--long with json: error %v after %d requests, want a usage error before any", err, calls)
	}
}

// matchFolder of a folder outside the pattern's own, which a listing never gives, is false.
func TestMatchFolderOutside(t *testing.T) {
	u := &url.URL{Scheme: "s3", Host: "b", Path: "/logs/2*"}
	sel, err := resolveSelection(u, &selectFlags{}, false)
	if err != nil {
		t.Fatal(err)
	}
	if sel.matchFolder("other/") || !sel.matchFolder("logs/2024/") {
		t.Error("matchFolder: want logs/2024/ alone")
	}
}
