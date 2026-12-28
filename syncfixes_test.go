package main

import (
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// Tests for the sync and folder walk boxes of https://github.com/sethkor/s3kor/issues/391.

// A sync or cp -r to a prefix that its own source has would copy its own copies, a level deeper on each run. It is
// refused unless the pattern, the filters or the key range leave the destination out.
func TestNestedCopy(t *testing.T) {
	exclude := func(patterns ...string) *selectFlags {
		sf := &selectFlags{}
		for _, p := range patterns {
			p, include := strings.CutPrefix(p, "+")
			sf.rules = append(sf.rules, filterRule{include: include, pattern: p, glob: mustGlob(t, p, true)})
		}
		return sf
	}
	for _, tc := range []struct {
		source, dest string
		flags        *selectFlags
		refused      bool
	}{
		{"s3://bucket/", "s3://bucket/backup/", nil, true},
		{"s3://bucket", "s3://bucket/backup", nil, true},
		{"s3://bucket/p/", "s3://bucket/p/old/", nil, true},
		{"s3://bucket/p", "s3://bucket/p", nil, true},      // p/a to p/p/a
		{"s3://bucket/p", "s3://bucket/p-old/", nil, true}, // p-old/p/a, which the prefix p has too
		{"s3://bucket/b*", "s3://bucket/backup/", nil, true},
		{"s3://bucket/", "s3://bucket/backup/", exclude("tmp/*"), true},
		{"s3://bucket/", "s3://bucket/backup/", exclude("backup/*", "+*.txt"), true},
		{"s3://bucket/", "s3://bucket/backup/", exclude("backup/a*"), true},
		{"s3://bucket/", "s3://bucket/backup/", &selectFlags{keys: keyRange{startAfter: "b"}}, true},

		{"s3://bucket/", "s3://bucket/backup/", exclude("backup/*"), false},
		{"s3://bucket/", "s3://bucket/backup/", exclude("+*.txt", "back*"), false},
		{"s3://bucket/", "s3://bucket/backup/", exclude("*", "+p/*"), false},
		{"s3://bucket/", "s3://bucket/backup/", &selectFlags{keys: keyRange{stopAt: "a"}}, false},
		{"s3://bucket/", "s3://bucket/backup/", &selectFlags{keys: keyRange{startAfter: "c"}}, false},
		{"s3://bucket/p*", "s3://bucket/backup/", nil, false},
		{"s3://bucket/p/", "s3://bucket/p/", nil, false},   // each onto itself: a change of storage class, say
		{"s3://bucket/p", "s3://bucket/", nil, false},      // the same
		{"s3://bucket/p/a/", "s3://bucket/p/", nil, false}, // up a level
		{"s3://bucket/p/", "s3://bucket/q/", nil, false},
		{"s3://bucket/", "s3://other/backup/", nil, false},
	} {
		if tc.flags == nil {
			tc.flags = &selectFlags{}
		}
		for _, name := range []string{"cp -r", "sync"} {
			stub := newClaimStub("a", "p/a", "p/a/b", "backup/a.txt")
			sess, rec := offlineSessionWith(t, stub.client()), &recordingReporter{}
			var err error
			if name == "sync" {
				var sy *BucketSyncer
				if sy, err = NewSync(false, tc.source, tc.dest, 2, rec, sess, uploadTemplate(), "", false,
					withSelection(tc.flags)); err == nil {
					waitOrFail(t, func() { err = sy.sync() })
				}
			} else {
				var cp *BucketCopier
				if cp, err = NewBucketCopier(false, tc.source, tc.dest, 2, rec, sess, uploadTemplate(), "", true, false,
					withSelection(tc.flags)); err == nil {
					waitOrFail(t, func() { err = cp.copy() })
				}
			}
			switch {
			case !tc.refused && err != nil:
				t.Errorf("%s %s %s: %v, want it done", name, tc.source, tc.dest, err)
			case tc.refused && (exitCode(err) != exitUsage || len(stub.copied) != 0):
				t.Errorf("%s %s %s: %v, copied %q; want it refused", name, tc.source, tc.dest, err, stub.copied)
			}
		}
	}

	// A pattern without -r stays in its folder, and a list names its keys.
	stub := newClaimStub("a.txt", "backup/a.txt")
	cp, err := NewBucketCopier(false, "s3://bucket/*.txt", "s3://bucket/backup/", 2, &recordingReporter{},
		offlineSessionWith(t, stub.client()), uploadTemplate(), "", false, false, withSelection(&selectFlags{}))
	if err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, func() { err = cp.copy() })
	if err != nil || !slices.Equal(stub.copied, []string{"a.txt > backup/a.txt"}) {
		t.Errorf("cp *.txt: %v, copied %q; want a.txt", err, stub.copied)
	}
}

// A sync to a local folder that holds the destination's listing (--no-merge-join) lists the source no further ahead
// than the downloads need, rather than all of it while they wait.
func TestSyncMapBackpressure(t *testing.T) {
	var keys []string
	for i := range 300 {
		keys = append(keys, "k"+string(rune('a'+i/26))+string(rune('a'+i%26)))
	}
	stub := newClaimStub(keys...)
	stub.list.pageSize = 1
	serve, release := stub.client(), make(chan struct{})
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Has("list-type") {
			return serve(r)
		}
		<-release
		return objectResponse(1, strings.NewReader("x")), nil
	})
	sy, err := NewSync(false, "s3://bucket/", t.TempDir(), 2, &recordingReporter{}, offlineSessionWith(t, client),
		uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.noJoin = true
	pages := func() int {
		stub.mu.Lock()
		defer stub.mu.Unlock()
		return stub.lists
	}
	var ahead int
	waitOrFail(t, func() {
		done := make(chan error)
		go func() { done <- sy.sync() }()
		for last := -1; ahead == 0 || ahead != last; { // until the listing stands still
			last = ahead
			time.Sleep(500 * time.Millisecond)
			ahead = pages()
		}
		close(release)
		err = <-done
	})
	if err != nil {
		t.Fatal(err)
	}
	if ahead > 50 {
		t.Errorf("listed %d of %d pages before a download ended, want a few", ahead, len(keys))
	}
}

// A key that the file system stores under another name (on Windows, one with a dot or a space at its end) is the
// source's: --delete leaves its file.
func TestSyncDeleteTrailingDot(t *testing.T) {
	for _, noJoin := range []bool{false, true} {
		dest := t.TempDir()
		stub := newClaimStub("a.", "d./b", "plain", "space ")
		for run := 1; run <= 2; run++ {
			rec := &recordingReporter{}
			sy, err := NewSync(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, stub.client()), uploadTemplate(),
				"", false)
			if err != nil {
				t.Fatal(err)
			}
			sy.noJoin = noJoin
			sy.withDelete(-1)
			waitOrFail(t, func() { err = sy.sync() })
			if gone := opsOf(rec, opDelete); err != nil || len(gone) != 0 {
				t.Errorf("no merge join %v, run %d: %v, deleted %q; want none", noJoin, run, err, gone)
			}
			if again := opsOf(rec, opDownload); run == 2 && len(again) != 0 {
				t.Errorf("no merge join %v, run %d: downloaded %q again", noJoin, run, again)
			}
			for _, name := range []string{"a.", "d./b", "plain", "space "} {
				if _, err := os.Stat(filepath.Join(dest, filepath.FromSlash(name))); err != nil {
					t.Errorf("no merge join %v, run %d: %v", noJoin, run, err)
				}
			}
		}
	}
}

// So is one that a filter leaves out.
func TestSyncDeleteTrailingDotExcluded(t *testing.T) {
	dest := t.TempDir()
	for run := 1; run <= 2; run++ {
		var opts []copierOption
		if run == 2 {
			opts = append(opts, withSelection(&selectFlags{rules: []filterRule{{pattern: "a.", glob: mustGlob(t, "a.", true)}}}))
		}
		rec := &recordingReporter{}
		sy, err := NewSync(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, newClaimStub("a.", "plain").client()),
			uploadTemplate(), "", false, opts...)
		if err != nil {
			t.Fatal(err)
		}
		sy.withDelete(-1)
		waitOrFail(t, func() { err = sy.sync() })
		if gone := opsOf(rec, opDelete); err != nil || len(gone) != 0 {
			t.Errorf("run %d: %v, deleted %q; want none", run, err, gone)
		}
	}
}

func TestWindowsName(t *testing.T) {
	for name, want := range map[string]string{
		"a": "a", "a.": "a", "a .. ": "a", "d./b": "d/b", "d /b": "d /b", "d../b.": "d../b", ".a/b.c": ".a/b.c", ".../x": ".../x",
		"d/...": "d/...",
	} {
		if got := windowsName(name); got != want {
			t.Errorf("%q: %q, want %q", name, got, want)
		}
	}
}

// sync --delete between a bucket's folder and the bucket is refused where one of them is named by an access point alias
// too, as the deletes would take the source.
func TestSyncDeleteAccessPointAlias(t *testing.T) {
	const alias = "acc-hrzrlukc5m36ft7okagglf3gmwluquse1b-s3alias"
	const day1, day2 = "2026-01-01T00:00:00.000Z", "2026-01-02T00:00:00.000Z"
	objects := []stubObject{{"photos/a", day1}, {"x", day1}}
	for _, tc := range []struct {
		source, dest string
		atDest       []stubObject
		refused      bool
	}{
		{"s3://" + alias + "/photos/", "s3://bucket/", objects, true},
		{"s3://bucket/photos/", "s3://" + alias + "/", objects, true},
		{"s3://" + alias + "/", "s3://bucket/", []stubObject{{"photos/a", day2}, {"y", day2}}, false}, // another bucket's
	} {
		src, dst := strings.Split(tc.source, "/")[2], strings.Split(tc.dest, "/")[2]
		stub := &bucketsStub{buckets: map[string][]stubObject{src: objects, dst: tc.atDest}}
		sy, err := NewSync(false, tc.source, tc.dest, 2, &recordingReporter{}, offlineSessionWith(t, stub.client()),
			uploadTemplate(), "", false)
		if err != nil {
			t.Fatal(err)
		}
		sy.withDelete(-1)
		waitOrFail(t, func() { err = sy.sync() })
		if tc.refused && (exitCode(err) != exitUsage || len(stub.deleted) != 0) {
			t.Errorf("%s to %s: %v, deleted %q; want it refused", tc.source, tc.dest, err, stub.deleted)
		}
		if !tc.refused && err != nil {
			t.Errorf("%s to %s: %v, want it done", tc.source, tc.dest, err)
		}
	}
}

// walkedNames are the files that a walk of root finds, sorted.
func walkedNames(t *testing.T, walk func(files chan<- fileJob, errs chan<- copyError)) []string {
	t.Helper()
	files, errs := make(chan fileJob, 100), make(chan copyError, 100)
	walk(files, errs)
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	var names []string
	for f := range files {
		names = append(names, filepath.ToSlash(f.path))
	}
	slices.Sort(names)
	return names
}

// A folder with a temporary file's name isn't walked, as the join doesn't, and what is beside it is.
func TestWalkTempFolder(t *testing.T) {
	dir := t.TempDir()
	want := []string{"a", "b/c", "z"}
	writeTree(t, dir, append([]string{tempName() + "/in", "b/" + tempName() + "/in"}, want...))
	for name, walk := range map[string]func(chan<- fileJob, chan<- copyError){
		"upload": func(files chan<- fileJob, errs chan<- copyError) {
			walkFiles(dir, nil, files, make(chan int64, 100), errs)
		},
		"destination": func(files chan<- fileJob, errs chan<- copyError) { walkFilesQuiet(dir, files, errs) },
	} {
		if got := walkedNames(t, walk); !slices.Equal(got, want) {
			t.Errorf("%s: %q, want %q", name, got, want)
		}
	}
}

// A walk of a single file leaves no goroutine behind.
func TestWalkFileEnds(t *testing.T) {
	file := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	const walks = 50
	before := runtime.NumGoroutine()
	for range walks {
		if got := walkedNames(t, func(files chan<- fileJob, errs chan<- copyError) { walkFilesQuiet(file, files, errs) }); len(got) != 1 {
			t.Fatalf("walked %q, want the file", got)
		}
	}
	after := runtime.NumGoroutine()
	for deadline := time.Now().Add(5 * time.Second); after >= before+walks/2 && time.Now().Before(deadline); after = runtime.NumGoroutine() {
		time.Sleep(10 * time.Millisecond)
	}
	if after >= before+walks/2 {
		t.Errorf("%d goroutines after %d walks, %d before", after, walks, before)
	}
}

// A sync or cp -r into its own source is refused where one of the two is named by an access point alias too. Only a copy
// that such an alias could nest costs the listings that tell.
func TestNestedCopyAccessPointAlias(t *testing.T) {
	const alias = "acc-hrzrlukc5m36ft7okagglf3gmwluquse1b-s3alias"
	const day1, day2 = "2026-01-01T00:00:00.000Z", "2026-01-02T00:00:00.000Z"
	objects := []stubObject{{"p/a", day1}, {"x", day1}}
	for _, tc := range []struct {
		source, dest string
		atDest       []stubObject
		denied       bool // the destination can't be listed
		refused      bool
		lists        int // of the destination by cp -r
	}{
		{"s3://bucket/", "s3://" + alias + "/backup/", objects, false, true, 1},
		{"s3://" + alias + "/", "s3://bucket/backup/", objects, false, true, 1},
		{"s3://" + alias + "/p/", "s3://bucket/p/old/", objects, false, true, 1},
		{"s3://bucket/", "s3://" + alias + "/backup/", []stubObject{{"p/a", day2}, {"y", day1}}, false, false, 1}, // another bucket's
		{"s3://bucket/", "s3://" + alias + "/backup/", nil, false, false, 1},                                      // an empty one's
		{"s3://bucket/", "s3://" + alias + "/backup/", objects, true, false, 0},
		{"s3://bucket/p/", "s3://" + alias + "/q/", objects, false, false, 0},
		{"s3://bucket/p/", "s3://" + alias + "/p/", objects, false, false, 0},
		{"s3://bucket/", "s3://other/backup/", objects, false, false, 0},
	} {
		src, dst := strings.Split(tc.source, "/")[2], strings.Split(tc.dest, "/")[2]
		for _, name := range []string{"cp -r", "sync"} {
			if tc.denied && name == "sync" {
				continue // it needs the destination's listing
			}
			stub := &bucketsStub{buckets: map[string][]stubObject{src: objects, dst: tc.atDest}}
			serve := stub.client()
			client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
				if tc.denied && strings.HasPrefix(r.URL.Host, dst+".") && r.URL.Query().Has("list-type") {
					resp := okResponse(s3Error("AccessDenied"))
					resp.StatusCode = http.StatusForbidden
					return resp, nil
				}
				return serve(r)
			})
			sess, rec := offlineSessionWith(t, client), &recordingReporter{}
			var err error
			if name == "sync" {
				var sy *BucketSyncer
				if sy, err = NewSync(false, tc.source, tc.dest, 2, rec, sess, uploadTemplate(), "", false); err == nil {
					waitOrFail(t, func() { err = sy.sync() })
				}
			} else {
				var cp *BucketCopier
				if cp, err = NewBucketCopier(false, tc.source, tc.dest, 2, rec, sess, uploadTemplate(), "", true, false); err == nil {
					waitOrFail(t, func() { err = cp.copy() })
				}
			}
			switch {
			case tc.refused && (exitCode(err) != exitUsage || len(stub.copied) != 0):
				t.Errorf("%s %s %s: %v, copied %q; want it refused", name, tc.source, tc.dest, err, stub.copied)
			case !tc.refused && (err != nil || len(stub.copied) == 0):
				t.Errorf("%s %s %s: %v, copied %q; want it done", name, tc.source, tc.dest, err, stub.copied)
			}
			lists := 0
			for _, p := range stub.prefixes {
				if strings.HasPrefix(p, dst+"/") {
					lists++
				}
			}
			if name == "cp -r" && lists != tc.lists {
				t.Errorf("%s %s %s: %d listings of the destination, want %d", name, tc.source, tc.dest, lists, tc.lists)
			}
		}
	}
}
