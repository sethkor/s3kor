package main

import (
	"cmp"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// keyRangeFlagNames are keyRangeFlagsFor's flags, part of selectFlagNames.
var keyRangeFlagNames = []string{"start-after  ", "stop-at  "}

// --start-after is exclusive and --stop-at inclusive, so a job split at one key does every key exactly once. Keys
// compare byte by byte: "a/b" sorts after "a.txt" ('/' is after '.'), as S3 lists them.
func TestKeyRangeIn(t *testing.T) {
	for _, tc := range []struct {
		r    keyRange
		key  string
		want bool
	}{
		{keyRange{}, "", true},
		{keyRange{}, "anything", true},
		{keyRange{startAfter: "b"}, "b", false},
		{keyRange{startAfter: "b"}, "b0", true},
		{keyRange{startAfter: "b"}, "a", false},
		{keyRange{stopAt: "m"}, "m", true},
		{keyRange{stopAt: "m"}, "m/", false},
		{keyRange{stopAt: "m"}, "a", true},
		{keyRange{startAfter: "a.txt", stopAt: "a/z"}, "a/b", true},
		{keyRange{startAfter: "a/b"}, "a.txt", false},
		{keyRange{startAfter: "é"}, "z", false}, // é is 0xC3 0xA9: after every ASCII byte
	} {
		if got := tc.r.in(tc.key); got != tc.want {
			t.Errorf("%+v in(%q) = %v, want %v", tc.r, tc.key, got, tc.want)
		}
	}
	split := "logs/2024-06"
	for _, key := range []string{"logs/2024-05/x", split, "logs/2024-06/x", "logs/2024-07"} {
		first, second := keyRange{stopAt: split}.in(key), keyRange{startAfter: split}.in(key)
		if first == second {
			t.Errorf("%q: in the first half %v, the second %v; want exactly one", key, first, second)
		}
	}
	if (keyRange{}).past("zzz") || !(keyRange{stopAt: "m"}).past("n") || (keyRange{stopAt: "m"}).past("m") {
		t.Error("past: want true only for a key after --stop-at")
	}
}

func TestKeyRangeFlags(t *testing.T) {
	app := kingpin.New("t", "")
	sf := selectFlagsFor(app.Command("c", ""))
	if _, err := app.Parse([]string{"c", "--start-after", "logs/a", "--stop-at", "logs/m"}); err != nil {
		t.Fatal(err)
	}
	if sf.keys != (keyRange{startAfter: "logs/a", stopAt: "logs/m"}) {
		t.Errorf("parsed %+v", sf.keys)
	}
}

// The key range alone makes a selection, for S3 and local sources, with no source ending in / needed: it compares
// whole keys. A range that selects nothing is refused.
func TestResolveSelectionKeyRange(t *testing.T) {
	sf := &selectFlags{keys: keyRange{startAfter: "logs/a"}}
	for _, src := range []string{"s3://b/logs", "s3://b/logs/", "s3://b", "s3://b/logs/*.gz", "dir"} {
		u, err := parseLocation(src)
		if err != nil {
			t.Fatal(err)
		}
		sel, err := resolveSelection(u, sf, true)
		if err != nil || sel.startAfter() != "logs/a" {
			t.Errorf("%s: %+v, %v; want a selection with the range", src, sel, err)
		}
	}
	for _, r := range []keyRange{{startAfter: "b", stopAt: "b"}, {startAfter: "b", stopAt: "a"}} {
		u, _ := parseLocation("s3://b/")
		if _, err := resolveSelection(u, &selectFlags{keys: r}, true); err == nil ||
			!strings.Contains(err.Error(), "nothing would be selected") {
			t.Errorf("%+v: %v, want refused", r, err)
		}
	}
}

// An S3 listing asks S3 to start after --start-after, keeps only the keys in range (whatever S3 sends), and stops
// asking for pages once one ends past --stop-at. The range compares whole keys, the source's folder included.
func TestListKeyRange(t *testing.T) {
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		if r.URL.Query().Get("continuation-token") == "" {
			// A store that ignores start-after: the listing still keeps the range.
			return 200, nil, `<ListBucketResult><IsTruncated>true</IsTruncated>` +
				`<NextContinuationToken>t2</NextContinuationToken>` +
				`<Contents><Key>p/a</Key><Size>1</Size></Contents><Contents><Key>p/b</Key><Size>1</Size></Contents>` +
				`<Contents><Key>p/c</Key><Size>1</Size></Contents></ListBucketResult>`
		}
		return 200, nil, `<ListBucketResult><IsTruncated>true</IsTruncated>` +
			`<NextContinuationToken>t3</NextContinuationToken>` +
			`<Contents><Key>p/d</Key><Size>1</Size></Contents><Contents><Key>p/e</Key><Size>1</Size></Contents>` +
			`</ListBucketResult>`
	}}
	svc := offlineSessionWith(t, fake).s3Client()
	u, _ := parseLocation("s3://b/p/")
	sel, err := resolveSelection(u, &selectFlags{keys: keyRange{startAfter: "p/a", stopAt: "p/d"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	bl := NewBucketListerWithSvc(*u, sel, false, 2, svc)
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
	slices.Sort(got)
	if !slices.Equal(got, []string{"p/b", "p/c", "p/d"}) {
		t.Errorf("listed %q, want p/b to p/d", got)
	}
	if len(fake.calls) != 2 {
		t.Errorf("requests %q, want 2: none after the page past --stop-at", fake.calls)
	}
	if !strings.Contains(fake.calls[0], "start-after=p%2Fa") {
		t.Errorf("first request %q, want start-after=p/a", fake.calls[0])
	}
}

// A local source compares each file's path below its folder, with /.
func TestWalkKeyRange(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a", "b/c", "b/d", "e"} {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	sel := &selection{keys: keyRange{startAfter: "a", stopAt: "b/c"}}
	files := make(chan fileJob, 8)
	walkFiles(dir, sel, files, make(chan int64, 8), make(chan copyError, 8))
	var got []string
	for f := range files {
		got = append(got, filepath.ToSlash(f.path))
	}
	if !slices.Equal(got, []string{"b/c"}) {
		t.Errorf("walked %q, want only b/c", got)
	}
}

// sync --delete with a key range deletes only inside it: a destination object whose source key is outside the range
// is kept, though the source doesn't have it.
func TestSyncDeleteKeyRange(t *testing.T) {
	const old = "2000-01-01T00:00:00.000Z"
	stub := &bucketsStub{buckets: map[string][]stubObject{
		"src": {{"p/b", old}},
		"dst": {{"m/a", old}, {"m/b", old}, {"m/c", old}, {"m/z", old}},
	}}
	sf := &selectFlags{keys: keyRange{startAfter: "p/a", stopAt: "p/y"}}
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://src/p/", "s3://dst/m", 4, rec, offlineSessionWith(t, stub.client()),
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
	if want := []string{"dst/m/c"}; !slices.Equal(stub.deleted, want) {
		t.Errorf("deleted %q, want only %q (m/a and m/z are outside the range)", stub.deleted, want)
	}
}

// A versions listing (ls and rm with --all-versions) starts after --start-after with key-marker and stops once a page
// ends past --stop-at; du counts only the range, with the same start and stop.
func TestListVersionsAndDuKeyRange(t *testing.T) {
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		if r.URL.Query().Has("versions") {
			return 200, nil, `<ListVersionsResult><IsTruncated>true</IsTruncated><NextKeyMarker>p/e</NextKeyMarker>` +
				`<NextVersionIdMarker>v</NextVersionIdMarker>` +
				`<Version><Key>p/a</Key><VersionId>1</VersionId><Size>1</Size></Version>` +
				`<Version><Key>p/b</Key><VersionId>1</VersionId><Size>1</Size></Version>` +
				`<DeleteMarker><Key>p/c</Key><VersionId>2</VersionId></DeleteMarker>` +
				`<Version><Key>p/e</Key><VersionId>1</VersionId><Size>1</Size></Version></ListVersionsResult>`
		}
		return 200, nil, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t</NextContinuationToken>` +
			`<Contents><Key>p/a</Key><Size>1</Size></Contents><Contents><Key>p/b</Key><Size>2</Size></Contents>` +
			`<Contents><Key>p/e</Key><Size>4</Size></Contents></ListBucketResult>`
	}}
	svc := offlineSessionWith(t, fake).s3Client()
	u, _ := parseLocation("s3://b/p/")
	sel, err := resolveSelection(u, &selectFlags{keys: keyRange{startAfter: "p/a", stopAt: "p/d"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	bl := NewBucketListerWithSvc(*u, sel, true, 2, svc)
	bl.versions = make(chan []types.ObjectIdentifier, 4)
	if err := bl.listObjectVersions(false); err != nil {
		t.Fatal(err)
	}
	var got []string
	for page := range bl.versions {
		for _, o := range page {
			got = append(got, aws.ToString(o.Key))
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"p/b", "p/c"}) {
		t.Errorf("listed %q, want p/b and the delete marker p/c", got)
	}
	if len(fake.calls) != 1 || !strings.Contains(fake.calls[0], "key-marker=p%2Fa") {
		t.Errorf("requests %q, want one, with key-marker=p/a", fake.calls)
	}

	for _, allVersions := range []bool{false, true} {
		calls := len(fake.calls)
		tot, err := countObjects(t.Context(), svc, "b", "p/", sel, allVersions, listWorkers)
		if err != nil {
			t.Fatal(err)
		}
		if want := map[bool]int64{false: 2, true: 1}[allVersions]; tot.total.bytes != want {
			t.Errorf("du --all-versions=%v: %d bytes, want %d (p/b only)", allVersions, tot.total.bytes, want)
		}
		if n := len(fake.calls) - calls; n != 1 {
			t.Errorf("du --all-versions=%v: %d requests, want 1", allVersions, n)
		}
	}
}

// sync --delete to a local folder lists every key (no start-after, no early stop), so a key outside the range that
// cleans to a file path inside it is seen and its file kept.
func TestListKeyRangeSeesExcluded(t *testing.T) {
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated>` +
			`<Contents><Key>a//b</Key><Size>1</Size></Contents><Contents><Key>a/d</Key><Size>1</Size></Contents>` +
			`</ListBucketResult>`
	}}
	sel := &selection{keys: keyRange{startAfter: "a//c"}}
	bl := NewBucketListerWithSvc(url.URL{Scheme: "s3", Host: "b", Path: "/"}, sel, false, 2,
		offlineSessionWith(t, fake).s3Client())
	var excluded []string
	bl.onExcluded = func(key string) { excluded = append(excluded, key) }
	bl.objects = make(chan []types.Object, 4)
	if err := bl.listObjects(false); err != nil {
		t.Fatal(err)
	}
	for range bl.objects {
	}
	if strings.Contains(fake.calls[0], "start-after") || !slices.Equal(excluded, []string{"a//b"}) {
		t.Errorf("request %q, excluded %q; want no start-after and a//b seen as excluded", fake.calls[0], excluded)
	}
}

// A single local file outside the range gets the note naming the range flags.
func TestKeyRangeOneFileNote(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, filepath.Join(dir, "a"), "s3://b/x", 2, rec,
		offlineSessionWith(t, &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 200, nil, "" }}),
		uploadTemplate(), "", false, false, withSelection(&selectFlags{keys: keyRange{startAfter: "a"}}))
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.copy(); err != nil {
		t.Fatal(err)
	}
	if len(rec.notes) != 1 || !strings.Contains(rec.notes[0], "left out by --include/--exclude, --start-after or --stop-at") {
		t.Errorf("notes %q, want the range's note", rec.notes)
	}
}

// The early stop at --stop-at trusts a listing in order (https://github.com/sethkor/s3kor/issues/217). A directory
// bucket (a name ending in --x-s3) lists out of order and takes no StartAfter, so it gets neither; any other listing
// stops trusting the order, for good, at the first key that sorts before one already seen, on its page or an earlier one.
func TestRangeListing(t *testing.T) {
	sel := &selection{keys: keyRange{startAfter: "a", stopAt: "m"}}
	page := func(r *rangeListing, end string, keys ...string) bool {
		r.keys(len(keys), func(i int) string { return keys[i] })
		return r.stop(end)
	}

	r := sel.rangeListing("bucket")
	if r.startAfter() != "a" || page(r, "c", "b", "c") || !page(r, "n", "d", "n") {
		t.Error("general purpose bucket: want StartAfter a, and a stop at the first page ending past m")
	}
	r = sel.rangeListing("bucket--usw2-az1--x-s3")
	if r.startAfter() != "" || page(r, "n", "d", "n") || page(r, "z", "z") {
		t.Error("directory bucket: want no StartAfter and no early stop")
	}
	r = sel.rangeListing("bucket")
	if page(r, "n", "c", "b", "n") || page(r, "z", "x", "z") {
		t.Error("keys out of order on a page: want no early stop then or later")
	}
	r = sel.rangeListing("bucket")
	if page(r, "d", "c", "d") || page(r, "z", "b", "z") {
		t.Error("a page starting before the last page's keys: want no early stop")
	}
	r = sel.rangeListing("bucket")
	page(r, "c", "b", "c")
	r.keys(1, func(int) string { return "c" }) // a versions page: versions of c, then a delete marker on c
	r.keys(2, func(i int) string { return []string{"c", "n"}[i] })
	if !r.stop("n") {
		t.Error("versions and delete markers each in order, the same key again: want the stop")
	}
	var none *selection
	if r := none.rangeListing("bucket"); r.startAfter() != "" || page(r, "z", "z") {
		t.Error("no selection: want no StartAfter and no stop")
	}
	if r := (&selection{keys: keyRange{startAfter: "a"}}).rangeListing("b--x-s3"); r.startAfter() != "" {
		t.Error("directory bucket with only --start-after: want no StartAfter")
	}
}

// A store that lists out of order: the page ending past --stop-at is out of order, so the listing goes on and finds
// the in-range key on the next page. ls, cp, rm and du alike.
func TestListKeyRangeUnsorted(t *testing.T) {
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		if r.URL.Query().Get("continuation-token") == "" {
			return 200, nil, `<ListBucketResult><IsTruncated>true</IsTruncated>` +
				`<NextContinuationToken>t2</NextContinuationToken>` +
				`<Contents><Key>p/c</Key><Size>1</Size></Contents><Contents><Key>p/a</Key><Size>1</Size></Contents>` +
				`<Contents><Key>p/z</Key><Size>1</Size></Contents></ListBucketResult>`
		}
		return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated>` +
			`<Contents><Key>p/d</Key><Size>1</Size></Contents></ListBucketResult>`
	}}
	svc := offlineSessionWith(t, fake).s3Client()
	u, _ := parseLocation("s3://b/p/")
	sel, err := resolveSelection(u, &selectFlags{keys: keyRange{stopAt: "p/d"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	bl := NewBucketListerWithSvc(*u, sel, false, 2, svc)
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
	slices.Sort(got)
	if !slices.Equal(got, []string{"p/a", "p/c", "p/d"}) || len(fake.calls) != 2 {
		t.Errorf("listed %q in %d requests, want p/a, p/c and p/d in 2", got, len(fake.calls))
	}
	tot, err := countObjects(t.Context(), svc, "b", "p/", sel, false, listWorkers)
	if err != nil {
		t.Fatal(err)
	}
	if tot.total.objects != 3 || len(fake.calls) != 4 {
		t.Errorf("du: %d objects in %d requests, want 3 in 2", tot.total.objects, len(fake.calls)-2)
	}
}

// A directory bucket's listing, through the SDK: ls, cp, rm and du send no start-after, and list on past the page
// that ends beyond --stop-at; the range still keeps only its keys.
func TestListKeyRangeDirectoryBucket(t *testing.T) {
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		if r.URL.Query().Has("session") { // S3 Express's CreateSession, before the listing
			return 200, nil, `<CreateSessionResult><Credentials><SessionToken>t</SessionToken>` +
				`<SecretAccessKey>s</SecretAccessKey><AccessKeyId>a</AccessKeyId>` +
				`<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>`
		}
		if r.URL.Query().Get("continuation-token") == "" {
			return 200, nil, `<ListBucketResult><IsTruncated>true</IsTruncated>` +
				`<NextContinuationToken>t2</NextContinuationToken>` +
				`<Contents><Key>p/b</Key><Size>1</Size></Contents><Contents><Key>p/z</Key><Size>1</Size></Contents>` +
				`</ListBucketResult>`
		}
		return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated>` +
			`<Contents><Key>p/a</Key><Size>1</Size></Contents><Contents><Key>p/c</Key><Size>1</Size></Contents>` +
			`</ListBucketResult>`
	}}
	const bucket = "b--use1-az4--x-s3"
	svc := offlineSessionWith(t, fake).s3Client()
	u, _ := parseLocation("s3://" + bucket + "/p/")
	sel, err := resolveSelection(u, &selectFlags{keys: keyRange{startAfter: "p/a", stopAt: "p/d"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	bl := NewBucketListerWithSvc(*u, sel, false, 2, svc)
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
	slices.Sort(got)
	listCalls := func() (n int) {
		for _, c := range fake.calls {
			if strings.Contains(c, "start-after") {
				t.Errorf("request %q: want no start-after for a directory bucket", c)
			}
			if strings.Contains(c, "list-type=2") {
				n++
			}
		}
		return n
	}
	if !slices.Equal(got, []string{"p/b", "p/c"}) || listCalls() != 2 {
		t.Errorf("listed %q in requests %q, want p/b and p/c in 2 listing requests", got, fake.calls)
	}
	tot, err := countObjects(t.Context(), svc, bucket, "p/", sel, false, listWorkers)
	if err != nil {
		t.Fatal(err)
	}
	if tot.total.objects != 2 || listCalls() != 4 {
		t.Errorf("du: %d objects, requests %q; want 2 objects in 2 more listing requests", tot.total.objects, fake.calls)
	}
}

func TestKeyRangeRebase(t *testing.T) {
	const none = "\U0010FFFF"
	for _, tt := range []struct {
		name, from, to string
		in, want       keyRange
	}{
		{"both inside", "p/", "m/x/", keyRange{"p/a", "p/y/z"}, keyRange{"m/x/a", "m/x/y/z"}},
		{"to the bucket's root", "p/", "", keyRange{"p/a", "p/y"}, keyRange{"a", "y"}},
		{"a local source", "", "m/", keyRange{"a", "y"}, keyRange{"m/a", "m/y"}},
		{"not given", "p/", "m/", keyRange{}, keyRange{}},
		{"around every key", "p/", "m/", keyRange{"a", "z"}, keyRange{}},
		{"start after every key", "p/", "m/", keyRange{"q", ""}, keyRange{"m/" + none, ""}},
		{"stop before every key", "p/", "m/", keyRange{"", "a"}, keyRange{"m/" + none, ""}},
		{"at the root", "p/", "m/", keyRange{"p/", ""}, keyRange{"m/", ""}},
		{"stop at the root", "p/", "m/", keyRange{"", "p/"}, keyRange{"", "m/"}},
		{"stop at the root, to the bucket's root", "p/", "", keyRange{"", "p/"}, keyRange{none, ""}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.in.rebase(tt.from, tt.to)
			if got != tt.want {
				t.Errorf("rebase(%q, %q) of %q = %q, want %q", tt.from, tt.to, tt.in, got, tt.want)
			}
			for _, name := range []string{"0", "a", "a.b", "a/b", "m", "y", "y/z", "y/zz", "z"} {
				if in, out := tt.in.in(tt.from+name), got.in(tt.to+name); in != out {
					t.Errorf("%q: in the source's range %v, in the destination's %v", name, in, out)
				}
			}
		})
	}
}

// https://github.com/sethkor/s3kor/issues/217: with a key range, sync lists only the range at an S3 destination too,
// and copies and deletes what the map path, which lists it all, does.
func TestSyncKeyRangeBoundsDestination(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	var source, dest []stubObject
	for f := range 20 {
		for k := range 10 {
			name := fmt.Sprintf("f%02d/k%d", f, k)
			if k != 3 {
				source = append(source, stubObject{"p/" + name, old})
			}
			if k != 5 {
				dest = append(dest, stubObject{"m/" + name, newer})
			}
		}
	}
	local := t.TempDir()
	for _, o := range source {
		path := filepath.Join(local, filepath.FromSlash(strings.TrimPrefix(o.key, "p/")))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, pageSize := range []int{0, 7, 25, 50} { // in one page, by folder (a page is in 1 to 4 folders), and serially (in 6)
		for _, keys := range []keyRange{
			{startAfter: "f03/k4"}, {stopAt: "f03/k4"}, {startAfter: "f08/k2", stopAt: "f10/k6"},
			{startAfter: "f08", stopAt: "f08/k5"}, {startAfter: "f08/", stopAt: "f09"}, {startAfter: "g"}, {stopAt: "a"},
		} {
			t.Run(fmt.Sprintf("pages of %d, %q to %q", pageSize, keys.startAfter, keys.stopAt), func(t *testing.T) {
				for _, src := range []string{"s3://src/p/", local} {
					r := keys
					if src != local {
						if r.startAfter != "" {
							r.startAfter = "p/" + r.startAfter
						}
						if r.stopAt != "" {
							r.stopAt = "p/" + r.stopAt
						}
					}
					// run is a dry run's copies and deletes, and how many listings of the destination it made.
					run := func(noJoin bool) (copied, deleted []string, lists int) {
						stub := &bucketsStub{pageSize: pageSize, buckets: map[string][]stubObject{"src": source, "dst": dest}}
						rec := &recordingReporter{}
						sy, err := NewSync(false, src, "s3://dst/m", 4, rec, offlineSessionWith(t, stub.client()),
							uploadTemplate(), "", false, withSelection(&selectFlags{keys: r}))
						if err != nil {
							t.Fatal(err)
						}
						sy.noJoin, sy.dryRun = noJoin, true
						sy.withDelete(-1)
						waitOrFail(t, func() { err = sy.sync() })
						if err != nil {
							t.Fatal(err)
						}
						for _, ev := range rec.events {
							switch ev.op {
							case opCopy, opUpload:
								copied = append(copied, ev.dst)
							case opDelete:
								deleted = append(deleted, cmp.Or(ev.dst, ev.src))
							}
						}
						slices.Sort(copied)
						slices.Sort(deleted)
						for _, p := range stub.prefixes {
							if strings.HasPrefix(p, "dst/") {
								lists++
							}
						}
						return copied, deleted, lists
					}
					copied, deleted, lists := run(false)
					allCopied, allDeleted, _ := run(true)
					if !slices.Equal(copied, allCopied) || !slices.Equal(deleted, allDeleted) {
						t.Errorf("from %s: copied %q, deleted %q; the map path copied %q, deleted %q", src, copied, deleted,
							allCopied, allDeleted)
					}
					for _, k := range slices.Concat(copied, deleted) {
						if !keys.in(strings.TrimPrefix(k, "s3://dst/m/")) {
							t.Errorf("from %s: %q is outside the range", src, k)
						}
					}
					// f08/k2 to f10/k6 is a tenth of the destination.
					if pageSize > 0 && keys.startAfter == "f08/k2" {
						if len(copied) == 0 || len(deleted) == 0 {
							t.Errorf("from %s: copied %q, deleted %q, want some of each", src, copied, deleted)
						}
						if whole := (len(dest) + pageSize - 1) / pageSize; lists >= whole {
							t.Errorf("from %s: %d listings of the destination, want fewer than its %d pages", src, lists, whole)
						}
					}
				}
			})
		}
	}
}

// A local source's folders outside the key range cost no request at the destination, and don't count as small ones,
// which would leave the rest of a resumed sync to one serial listing (mostlySmall).
func TestSyncKeyRangeFoldersOutside(t *testing.T) {
	local := t.TempDir()
	var dest []stubObject
	for f := range minFoldersToJudge + 10 {
		folder := fmt.Sprintf("f%03d", f)
		if err := os.Mkdir(filepath.Join(local, folder), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(local, folder, "k0"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		for k := range 10 {
			dest = append(dest, stubObject{fmt.Sprintf("m/%s/k%d", folder, k), "2099-01-01T00:00:00.000Z"})
		}
	}
	first := fmt.Sprintf("f%03d/", minFoldersToJudge+8) // the last two folders
	stub := &bucketsStub{pageSize: 7, buckets: map[string][]stubObject{"dst": dest}}
	sy, err := NewSync(false, local, "s3://dst/m", 4, &recordingReporter{}, offlineSessionWith(t, stub.client()),
		uploadTemplate(), "", false, withSelection(&selectFlags{keys: keyRange{startAfter: first}}))
	if err != nil {
		t.Fatal(err)
	}
	j := sy.newJoin(nil)
	if j == nil {
		t.Fatal("newJoin took the map path, want a join")
	}
	waitOrFail(t, func() { j.run(func(_, _ *joinEntry) {}) })
	if got := j.listed.Load(); got != 2 {
		t.Errorf("%d folders judged, want the 2 in the range", got)
	}
	for _, p := range stub.prefixes {
		if name, ok := strings.CutPrefix(p, "dst/m/"); ok && name != "" && name < first {
			t.Errorf("listed %q, a folder outside the range", p)
		}
	}
}
