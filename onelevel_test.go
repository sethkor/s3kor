package main

import (
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// listPattern lists uri, an S3 source with wildcards, as rm (with recursive, rm -r) and du do, from b behind answer (nil
// for b's own), and returns rm's keys, sorted. du must count the same ones.
func listPattern(t *testing.T, b *fakeBucket, answer func(*http.Request) (int, http.Header, string), uri string,
	recursive bool, keys keyRange) []string {
	t.Helper()
	if answer == nil {
		answer = b.answer
	}
	svc := offlineSessionWith(t, &fakeS3{answer: answer}).s3Client()
	u, err := parseLocation(uri)
	if err != nil {
		t.Fatal(err)
	}
	sel, err := resolveSelection(u, &selectFlags{keys: keys}, recursive)
	if err != nil {
		t.Fatal(err)
	}
	bl := NewBucketListerWithSvc(*u, sel, false, listWorkers, svc)
	bl.objects = make(chan []types.Object, listWorkers)
	listErr := make(chan error, 1)
	go func() { listErr <- bl.listObjects(false) }()
	var got []string
	for page := range bl.objects {
		for _, o := range page {
			got = append(got, *o.Key)
		}
	}
	if err := <-listErr; err != nil {
		t.Fatalf("%s: %v", uri, err)
	}
	slices.Sort(got)
	tot, err := countObjects(t.Context(), svc, u.Host, sel.prefix, sel, false, listWorkers)
	if err != nil {
		t.Fatalf("du %s: %v", uri, err)
	}
	if tot.total.objects != int64(len(got)) {
		t.Errorf("%s: du counts %d objects, rm lists %d", uri, tot.total.objects, len(got))
	}
	return got
}

// A pattern that can't match below its level lists that level alone, however much is in the folders under it.
func TestOneLevelPattern(t *testing.T) {
	below := folderKeys("logs/", []string{"archive", "b.tmp", "old"}, 300)
	keys := slices.Concat([]string{"logs/a.tmp"}, below, []string{"logs/x.txt", "logs/z.tmp", "other/a.tmp"})
	slices.Sort(keys)
	want := []string{"logs/a.tmp", "logs/z.tmp"}
	b := &fakeBucket{keys: keys, pageSize: 10, serialDelay: -1}
	if got := listPattern(t, b, nil, "s3://b/logs/*.tmp", false, keyRange{}); !slices.Equal(got, want) {
		t.Errorf("keys %q, want %q", got, want)
	}
	if n := len(b.lists); n != 2 { // rm's and du's
		t.Errorf("%d listing requests, want one each for rm and du: %.300q", n, b.lists)
	}

	b = &fakeBucket{keys: keys, pageSize: 2, serialDelay: -1}
	got := listPattern(t, b, nil, "s3://b/logs/*", false, keyRange{startAfter: "logs/archive/0100", stopAt: "logs/old/0001"})
	if len(got) != 0 || len(b.lists) > 4 {
		t.Errorf("between folders: keys %q from %d requests, want none from at most 4: %.300q", got, len(b.lists), b.lists)
	}
}

// Its level is still shared out by key range where it is flat, each key once, folders beside the keys or not.
func TestOneLevelPatternFlat(t *testing.T) {
	flat := numbered("logs/k", 3000)
	for name, more := range map[string][]string{
		"flat":            nil,
		"a folder first":  folderKeys("logs/", []string{"a"}, 500),
		"a folder last":   folderKeys("logs/", []string{"z"}, 500),
		"folders between": folderKeys("logs/", []string{"k00500", "k01000x", "k02999z"}, 200),
	} {
		keys := slices.Concat(flat, more)
		slices.Sort(keys)
		b := &fakeBucket{keys: keys, pageSize: 100, serialDelay: -1}
		slow := func(r *http.Request) (int, http.Header, string) {
			if r.URL.Query().Has("continuation-token") {
				time.Sleep(5 * time.Millisecond) // time for the ranges ahead of it
			}
			return b.answer(r)
		}
		if got := listPattern(t, b, slow, "s3://b/logs/*", false, keyRange{}); !slices.Equal(got, flat) {
			t.Errorf("%s: %d keys, want each of the %d in the level once", name, len(got), len(flat))
		}
		ranges, below := 0, 0
		for _, l := range b.lists {
			if strings.Contains(l, "|after=") {
				ranges++
			}
			if !strings.HasPrefix(l, "logs/|/|") {
				below++
			}
		}
		if ranges == 0 || below > 0 {
			t.Errorf("%s: %d requests from a start-after and %d not of the level alone, want some and none: %.300q", name,
				ranges, below, b.lists)
		}
	}
}

// What a pattern can match below its first level is still listed.
func TestPatternBelowItsLevel(t *testing.T) {
	keys := []string{"logs/", "logs/a", "logs/d.x/", "logs/d.x/a", "logs/d.x/e/f.x", "logs/e/a", "logs/g.x"}
	for _, tc := range []struct {
		uri       string
		recursive bool
		want      []string
	}{
		{"s3://b/logs/*", false, []string{"logs/", "logs/a", "logs/g.x"}},
		{"s3://b/logs/*.x", false, []string{"logs/g.x"}},
		{"s3://b/logs/*.x", true, []string{"logs/d.x/", "logs/d.x/a", "logs/d.x/e/f.x", "logs/g.x"}},
		{"s3://b/logs/**.x", false, []string{"logs/d.x/e/f.x", "logs/g.x"}},
		{"s3://b/logs/*/", false, []string{"logs/d.x/"}},
		{"s3://b/logs/*/a", false, []string{"logs/d.x/a", "logs/e/a"}},
		{"s3://b/log?/a", false, []string{"logs/a"}},
	} {
		b := &fakeBucket{keys: keys, pageSize: 2, serialDelay: -1}
		if got := listPattern(t, b, nil, tc.uri, tc.recursive, keyRange{}); !slices.Equal(got, tc.want) {
			t.Errorf("%s, recursive %v: keys %q, want %q", tc.uri, tc.recursive, got, tc.want)
		}
	}
}

// A store that refuses a delimiter is listed as before.
func TestOneLevelPatternRefused(t *testing.T) {
	b := &fakeBucket{keys: append([]string{"logs/a.tmp"}, folderKeys("logs/", []string{"b"}, 30)...), pageSize: 10, serialDelay: -1}
	got := listPattern(t, b, func(r *http.Request) (int, http.Header, string) {
		if r.URL.Query().Has("delimiter") {
			return 403, nil, s3Error("AccessDenied")
		}
		return b.answer(r)
	}, "s3://b/logs/*.tmp", false, keyRange{})
	if !slices.Equal(got, []string{"logs/a.tmp"}) {
		t.Errorf("keys %q, want logs/a.tmp", got)
	}
}

// sync --delete to a local folder needs the keys a pattern leaves out as well, so they are all listed.
func TestOneLevelPatternExcluded(t *testing.T) {
	b := &fakeBucket{keys: []string{"logs/a.tmp", "logs/b/c"}, pageSize: 10, serialDelay: -1}
	u := url.URL{Scheme: "s3", Host: "b", Path: "/logs/*.tmp"}
	sel, err := resolveSelection(&u, &selectFlags{}, false)
	if err != nil {
		t.Fatal(err)
	}
	bl := NewBucketListerWithSvc(u, sel, false, 2, offlineSessionWith(t, &fakeS3{answer: b.answer}).s3Client())
	var excluded []string
	bl.onExcluded = func(key string) { excluded = append(excluded, key) }
	bl.objects = make(chan []types.Object, 4)
	if err := bl.listObjects(false); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(excluded, []string{"logs/b/c"}) {
		t.Errorf("excluded %q, want logs/b/c", excluded)
	}
}

// levelVersions are the versions and delete markers of a level, a.tmp deleted and z.tmp not, with a folder of many
// deleted keys between them.
func levelVersions(t *testing.T) *versionedBucket {
	entries := []string{"logs/a.tmp a2* 2", "logs/a.tmp a1 1"}
	for i := range 40 {
		entries = append(entries, fmt.Sprintf("logs/b/%02d.tmp m%d* 2", i, i), fmt.Sprintf("logs/b/%02d.tmp v%d 1", i, i))
	}
	b := newVersionedBucket(t, append(entries, "logs/c.txt c1* 2", "logs/z.tmp z2 2", "logs/z.tmp z1 1")...)
	b.pageSize = 3
	return b
}

// A pattern of one level lists the versions of that level alone too: ls, du and rm with --all-versions, and undelete.
func TestOneLevelPatternVersions(t *testing.T) {
	const uri = "s3://bkt/logs/*.tmp"
	want := []string{"a2 logs/a.tmp", "a1 logs/a.tmp", "z2 logs/z.tmp", "z1 logs/z.tmp"}
	for name, refused := range map[string]bool{"": false, ", a delimiter refused": true} {
		check := func(t *testing.T, b *versionedBucket) {
			t.Helper()
			if refused { // one refusal, then every key, as before
				if n := len(b.delimiters); n < 25 || b.delimiters[0] != "/" || slices.Contains(b.delimiters[1:], "/") {
					t.Errorf("listings with the delimiters %q, want one refused, then some with none", b.delimiters)
				}
			} else if n := len(b.delimiters); n > 3 || slices.Contains(b.delimiters, "") {
				t.Errorf("%d listings with the delimiters %q, want at most 3, all with /", n, b.delimiters)
			}
		}
		bucket := func(t *testing.T) *versionedBucket {
			b := levelVersions(t)
			b.noDelimiter = refused
			return b
		}
		t.Run("ls"+name, func(t *testing.T) {
			b := bucket(t)
			bl, out := lsLister(t, &fakeS3{answer: b.answer}, uri, &selectFlags{}, true, lsView{})
			err := bl.List(true)
			got := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
			slices.Sort(got)
			if err != nil || !slices.Equal(got, slices.Sorted(slices.Values(want))) {
				t.Errorf("error %v, listed %q, want %q", err, got, want)
			}
			check(t, b)
		})
		t.Run("rm"+name, func(t *testing.T) {
			b := bucket(t)
			bl, _ := lsLister(t, &fakeS3{answer: b.answer}, uri, &selectFlags{}, true, lsView{})
			bl.versions = make(chan []types.ObjectIdentifier, 100)
			err := bl.listObjectVersions(true) // as deleteAll does without -r
			n := 0
			for page := range bl.versions {
				n += len(page)
			}
			if err != nil || n != len(want) {
				t.Errorf("error %v, %d versions, want %d", err, n, len(want))
			}
			check(t, b)
		})
		t.Run("du"+name, func(t *testing.T) {
			b := bucket(t)
			u, err := parseLocation(uri)
			if err != nil {
				t.Fatal(err)
			}
			sel, err := resolveSelection(u, &selectFlags{}, false)
			if err != nil {
				t.Fatal(err)
			}
			tot, err := countObjects(t.Context(), offlineSessionWith(t, &fakeS3{answer: b.answer}).s3Client(), u.Host, sel.prefix,
				sel, true, 1)
			if err != nil || tot.total.objects != 3 { // no delete marker
				t.Errorf("error %v, totals %+v, want 3 versions", err, tot)
			}
			check(t, b)
		})
		t.Run("undelete"+name, func(t *testing.T) {
			b := bucket(t)
			run := runUndeleteOn(t, b, uri, false, false, nil)
			if got := b.ids(true); run.err != nil || !slices.Equal(got, []string{"a2"}) {
				t.Errorf("error %v, removed %q, want a2", run.err, got)
			}
			check(t, b)
		})
	}
}

// Only the first listing falls back: a later page refused fails the listing.
func TestOneLevelPatternVersionsFails(t *testing.T) {
	b := levelVersions(t)
	b.failPage = 2
	run := runUndeleteOn(t, b, "s3://bkt/logs/*.tmp", false, false, nil)
	if run.err == nil || len(b.listings) != 2 {
		t.Errorf("error %v after %d listings, want the second's refusal", run.err, len(b.listings))
	}
}

// What a pattern can match below its level, or a prefix, is still listed whole.
func TestPatternVersionsBelowItsLevel(t *testing.T) {
	for uri, recursive := range map[string]bool{"s3://bkt/logs/**.tmp": false, "s3://bkt/logs/b*": true, "s3://bkt/logs/b/": true} {
		b := levelVersions(t)
		run := runUndeleteOn(t, b, uri, recursive, false, nil)
		if n := len(b.ids(true)); run.err != nil || n < 40 || slices.Contains(b.delimiters, "/") {
			t.Errorf("%s: error %v, %d markers removed, delimiters %q; want at least 40, and none", uri, run.err, n, b.delimiters)
		}
	}
}
