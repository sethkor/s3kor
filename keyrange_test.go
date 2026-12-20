package main

import (
	"net/http"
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
