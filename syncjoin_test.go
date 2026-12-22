package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// https://github.com/sethkor/s3kor/issues/211: an S3 to S3 sync --delete copies and deletes the same keys joined as
// through the map path (--no-merge-join), with keys whose order trips a naive walk: a.b sorts before a/b in S3 (. is
// below /), folders only one side has, loose keys between folders, and nested folders.
func TestSyncJoinMatchesMapPath(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	source := []stubObject{
		{"p/a", old}, {"p/a.b", old}, {"p/a/b", old}, {"p/a/c/d", old}, {"p/a-c/x", old}, {"p/m", newer},
		{"p/only-src/k", old}, {"p/z", old},
	}
	dest := []stubObject{
		{"mirror/a", newer}, {"mirror/a.b", old}, {"mirror/a/b", newer}, {"mirror/a/c/e", newer},
		{"mirror/a-c/x", newer}, {"mirror/b", newer}, {"mirror/m", old}, {"mirror/only-dst/k", newer},
		{"mirror/only-dst/l/m", newer}, {"other/x", newer},
	}
	wantCopied := []string{"dst/mirror/a.b", "dst/mirror/a/c/d", "dst/mirror/m", "dst/mirror/only-src/k", "dst/mirror/z"}
	wantDeleted := []string{"dst/mirror/a/c/e", "dst/mirror/b", "dst/mirror/only-dst/k", "dst/mirror/only-dst/l/m"}
	// In one page, each side's first page is the whole listing, so the join goes serially; in pages of 2, the source's
	// first page (p/a, p/a-c/x) is truncated with its keys in one folder, so it goes folder by folder; in pages of 1,
	// both first pages are a loose key, so it goes by key range from the pages the decision listed (one key a page gives no split points: one range).
	for _, tc := range []struct {
		name     string
		noJoin   bool
		pageSize int
	}{{"join serially", false, 0}, {"join by folder", false, 2}, {"join in pages of 1", false, 1}, {"map", true, 0}} {
		noJoin := tc.noJoin
		t.Run(tc.name, func(t *testing.T) {
			stub := &bucketsStub{pageSize: tc.pageSize, buckets: map[string][]stubObject{"src": source, "dst": dest}}
			rec := &recordingReporter{}
			sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", 4, rec, offlineSessionWith(t, stub.client()),
				uploadTemplate(), "", false)
			if err != nil {
				t.Fatal(err)
			}
			sy.noJoin = noJoin
			sy.withDelete(-1)
			if j := sy.newJoin(nil); (j != nil) == noJoin {
				t.Fatalf("newJoin: %v, want a join %v", j, !noJoin)
			}
			waitOrFail(t, func() { err = sy.sync() })
			if err != nil {
				t.Fatal(err)
			}
			rec.check(t)
			slices.Sort(stub.copied)
			slices.Sort(stub.deleted)
			if !slices.Equal(stub.copied, wantCopied) || !slices.Equal(stub.deleted, wantDeleted) {
				t.Errorf("copied %q, deleted %q; want copied %q, deleted %q", stub.copied, stub.deleted, wantCopied, wantDeleted)
			}
		})
	}
}

// A bucket whose first level is one folder (top/) is joined from the level below it, whose folders the workers share;
// the copies and deletes are the map path's.
func TestSyncJoinDescends(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	for _, noJoin := range []bool{false, true} {
		t.Run(map[bool]string{false: "join", true: "map"}[noJoin], func(t *testing.T) {
			stub := &bucketsStub{pageSize: 2, buckets: map[string][]stubObject{ // first pages in one folder: by folder
				"src": {{"top/a/x", old}, {"top/b/y", old}, {"top/b/z/w", old}},
				"dst": {{"top/a/x", newer}, {"top/c/z", newer}, {"top/b/z/w", newer}},
			}}
			sy, err := NewSync(false, "s3://src/", "s3://dst/", 4, &recordingReporter{},
				offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
			if err != nil {
				t.Fatal(err)
			}
			sy.noJoin = noJoin
			sy.withDelete(-1)
			waitOrFail(t, func() { err = sy.sync() })
			if err != nil {
				t.Fatal(err)
			}
			slices.Sort(stub.copied)
			slices.Sort(stub.deleted)
			if want := []string{"dst/top/b/y"}; !slices.Equal(stub.copied, want) {
				t.Errorf("copied %q, want %q", stub.copied, want)
			}
			if want := []string{"dst/top/c/z"}; !slices.Equal(stub.deleted, want) {
				t.Errorf("deleted %q, want %q", stub.deleted, want)
			}
		})
	}
}

// A destination listing that fails part way deletes nothing, and the sync fails (exit 1).
func TestSyncJoinDestListingFails(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	stub := &bucketsStub{failPage2: "dst", buckets: map[string][]stubObject{
		"src": {{"p/a", old}, {"p/b", old}},
		"dst": {{"mirror/a", newer}, {"mirror/gone", newer}},
	}}
	sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", 4, &recordingReporter{},
		offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	if sy.newJoin(nil) == nil {
		t.Fatal("newJoin took the map path, want a join")
	}
	waitOrFail(t, func() { err = sy.sync() })
	if exitCode(err) != exitFailed {
		t.Fatalf("sync: %v, want a failure (exit 1)", err)
	}
	if len(stub.deleted) != 0 {
		t.Errorf("deleted %q after the destination listing failed, want nothing", stub.deleted)
	}
}

// -c caps the folders a join lists at once, for a server-side sync too, whose copies run at many times -c; -c 1 lists
// serially, with no folder listed by its own prefix (https://github.com/sethkor/s3kor/issues/146), and so does
// --no-parallel-listing, whatever -c is.
func TestSyncJoinWorkersCappedByConcurrent(t *testing.T) {
	var source []stubObject
	for _, f := range []string{"a", "b", "c"} {
		for i := range 8 {
			source = append(source, stubObject{fmt.Sprintf("p/%s/%d", f, i), "2000-01-01T00:00:00.000Z"})
		}
	}
	for _, tt := range []struct {
		concurrent, want int
		serial           bool
	}{{1, 1, false}, {4, 4, false}, {256, listWorkers, false}, {4, 1, true}} {
		stub := &bucketsStub{pageSize: 5, buckets: map[string][]stubObject{"src": source, "dst": {}}}
		sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", tt.concurrent, &recordingReporter{},
			offlineSessionWith(t, stub.client()), uploadTemplate(), "", false, withParallelListing(!tt.serial))
		if err != nil {
			t.Fatal(err)
		}
		sy.threads = make(semaphore, serverSideCopies(tt.concurrent)) // as syncS3ToS3 does before it makes its join
		j := sy.newJoin(nil)
		if j == nil {
			t.Fatalf("-c %d: newJoin took the map path, want a join", tt.concurrent)
		}
		j.cancel()
		if j.workers != tt.want {
			t.Errorf("-c %d: %d workers, want %d", tt.concurrent, j.workers, tt.want)
		}
		waitOrFail(t, func() { err = sy.sync() })
		if err != nil {
			t.Fatalf("-c %d: %v", tt.concurrent, err)
		}
		if len(stub.copied) != len(source) {
			t.Errorf("-c %d: copied %d objects, want %d", tt.concurrent, len(stub.copied), len(source))
		}
		if got := slices.Contains(stub.prefixes, "src/p/b/"); got != (tt.want > 1) {
			t.Errorf("-c %d: folder b listed by its own prefix: %v; listed %q", tt.concurrent, got, stub.prefixes)
		}
	}
}

// A source key just below the source folder that starts with "/" is copied to a key without it (joinKey), out of
// the order the destination lists in: that sync takes the map path.
func TestSyncJoinLeadingSlashTakesMapPath(t *testing.T) {
	stub := &bucketsStub{buckets: map[string][]stubObject{
		"src": {{"p//x", "2000-01-01T00:00:00.000Z"}, {"p/y", "2000-01-01T00:00:00.000Z"}},
		"dst": {},
	}}
	sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", 4, &recordingReporter{},
		offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	if j := sy.newJoin(nil); j != nil {
		t.Errorf("newJoin made a join for a source with p//x, want the map path")
	}
}

// A store whose listing isn't in key order (across pages: a page is sorted as it comes) fails the join, naming
// --no-merge-join.
func TestSyncJoinUnorderedFails(t *testing.T) {
	sy := &BucketSyncer{BucketCopier: &BucketCopier{rep: &recordingReporter{}}, destMap: map[string]objDateSize{}}
	srcLister, dstLister := &BucketLister{}, &BucketLister{}
	j := &syncJoin{sy: sy, workers: 2,
		destKey: func(name string) string { return name },
		srcKey:  func(e *joinEntry) string { return *e.obj.Key }}
	j.src = s3Side{api: &listStub{pages: [][]string{{"b"}, {"a"}}}, bucket: "src", source: srcLister}.side(srcLister)
	j.dst = s3Side{api: &listStub{pages: [][]string{{"a", "b"}}}, bucket: "dst"}.side(dstLister)
	j.ctx, j.cancel = context.WithCancel(context.Background())
	j.run(func(s, d *joinEntry) {})
	err := srcLister.listError()
	if !errors.Is(err, errKeyOrder) || !strings.Contains(err.Error(), "--no-merge-join") {
		t.Errorf("source listing error %v, want the key-order error naming --no-merge-join", err)
	}
	if dstLister.listError() != nil {
		t.Errorf("destination listing error %v, want none", dstLister.listError())
	}
}

// The local walk gives paths in S3's key order, byte by byte with / between folders: "-" (0x2d) and "." (0x2e) sort
// below "/" (0x2f), so a-c/x and a.b come before a/b, and a/c.e before a/c/d; C before a!. No two names differ only in case: macOS and Windows fold it.
func TestLocalSideOrder(t *testing.T) {
	dir := t.TempDir()
	files := []string{"a!", "a-c/x", "a.b", "a/b", "a/c/d", "a/c.e", "b", "C", "z/y/x"}
	for _, f := range files {
		p := filepath.Join(dir, filepath.FromSlash(f))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	sy := &BucketSyncer{BucketCopier: &BucketCopier{errors: make(chan copyError, 10)}}
	side := localSide{sy: sy, root: dir}
	var levelNames, names []string
	var folders []string
	collect := func(to *[]string) func([]joinEntry) bool {
		return func(batch []joinEntry) bool {
			for _, e := range batch {
				*to = append(*to, e.name)
				if e.folder {
					folders = append(folders, e.name)
				}
			}
			return true
		}
	}
	ctx := context.Background()
	if err := side.level("")(ctx, collect(&levelNames)); err != nil {
		t.Fatal(err)
	}
	if err := side.span(folders)(ctx, collect(&names)); err != nil {
		t.Fatal(err)
	}
	want := slices.Clone(files)
	slices.Sort(want) // byte order, as S3 lists keys
	var got []string
	for _, n := range levelNames {
		if !strings.HasSuffix(n, "/") {
			got = append(got, n)
		}
	}
	got = append(got, names...)
	slices.Sort(got) // the level's loose files and the folders' files, together
	if !slices.Equal(got, want) {
		t.Errorf("walked %q, want %q", got, want)
	}
	if !slices.IsSorted(levelNames) || !slices.IsSorted(names) {
		t.Errorf("level %q, folders %q: want each in byte order", levelNames, names)
	}
	if wantFolders := []string{"a-c/", "a/", "z/"}; !slices.Equal(folders, wantFolders) {
		t.Errorf("folders %q, want %q", folders, wantFolders)
	}
}

// A symbolic link in a local source is neither walked nor joined; onLink hears of it, by its path below the root.
func TestLocalSideLinks(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "d", "f"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "d"), filepath.Join(dir, "d", "loop")); err != nil {
		t.Skip("no symbolic links here:", err)
	}
	sy := &BucketSyncer{BucketCopier: &BucketCopier{errors: make(chan copyError, 10), rep: &recordingReporter{}}}
	var mu sync.Mutex
	var links []string
	side := localSide{sy: sy, root: dir, source: true, onLink: func(rel string) {
		mu.Lock()
		links = append(links, filepath.ToSlash(rel))
		mu.Unlock()
	}}
	var names []string
	if err := side.span([]string{"d/"})(context.Background(), func(b []joinEntry) bool {
		for _, e := range b {
			names = append(names, e.name)
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names, []string{"d/f"}) || !slices.Equal(links, []string{"d/loop"}) {
		t.Errorf("walked %q, links %q; want [d/f], [d/loop]", names, links)
	}

	// Nor is a folder reached through a link, as the other side's folders name it: the join goes down into data/
	// when the bucket has only data/x/ and data/y/, and the local data is a link.
	if err := os.Symlink(filepath.Join(dir, "d"), filepath.Join(dir, "data")); err != nil {
		t.Fatal(err)
	}
	var through []string
	collect := func(b []joinEntry) bool {
		for _, e := range b {
			through = append(through, e.name)
		}
		return true
	}
	if err := side.level("data/")(context.Background(), collect); err != nil {
		t.Fatal(err)
	}
	if err := side.span([]string{"data/", "data/loop/"})(context.Background(), collect); err != nil {
		t.Fatal(err)
	}
	if len(through) != 0 {
		t.Errorf("walked %q through a link, want nothing", through)
	}
}

// listStub lists the keys of pages, the page its continuation token names (the first without one), whatever else the
// request asks.
type listStub struct {
	pages [][]string
}

func (l *listStub) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	i, _ := strconv.Atoi(aws.ToString(in.ContinuationToken)) // the page to list: 0 for a listing's first
	out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(i+1 < len(l.pages))}
	if i < len(l.pages) {
		for _, k := range l.pages[i] {
			out.Contents = append(out.Contents, types.Object{Key: aws.String(k), Size: aws.Int64(1)})
		}
	}
	if aws.ToBool(out.IsTruncated) {
		out.NextContinuationToken = aws.String(strconv.Itoa(i + 1))
	}
	return out, nil
}

// A folder's listing stops at the first key past its folders, so a store out of byte order could hide keys after it:
// that key, and the rest of its page, are checked too, and the join fails rather than miss a/2.
func TestSyncJoinUnorderedAfterStopFails(t *testing.T) {
	sy := &BucketSyncer{BucketCopier: &BucketCopier{rep: &recordingReporter{}}, destMap: map[string]objDateSize{}}
	srcLister, dstLister := &BucketLister{}, &BucketLister{}
	j := &syncJoin{sy: sy, workers: 1,
		destKey: func(name string) string { return name },
		srcKey:  func(e *joinEntry) string { return *e.obj.Key }}
	j.src = s3Side{api: &listStub{pages: [][]string{{"a/1", "b/x", "a/2"}}}, bucket: "src", source: srcLister}.side(srcLister)
	j.dst = s3Side{api: &listStub{pages: [][]string{{"a/1", "a/2"}}}, bucket: "dst"}.side(dstLister)
	j.ctx, j.cancel = context.WithCancel(context.Background())
	var pairs int
	j.joinRun([]string{"a/"}, func(s, d *joinEntry) { pairs++ })
	j.cancel()
	j.streams.Wait()
	if err := srcLister.listError(); !errors.Is(err, errKeyOrder) {
		t.Errorf("source listing error %v (after %d pairs), want the key-order error", err, pairs)
	}
}

// A folder the other side spells differently isn't walked: on a file system that ignores case (macOS's and Windows's
// by default, where CI runs this too) root/B would open b, and give b/y a second time as B/y.
func TestLocalSideCase(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "b"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b", "y"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	sy := &BucketSyncer{BucketCopier: &BucketCopier{errors: make(chan copyError, 10)}}
	for _, side := range []localSide{{sy: sy, root: dir}, {sy: sy, root: dir, names: &folderNames{byDir: map[string]map[string]bool{}}}} {
		var names []string
		collect := func(b []joinEntry) bool {
			for _, e := range b {
				names = append(names, e.name)
			}
			return true
		}
		if err := side.level("B/")(context.Background(), collect); err != nil {
			t.Fatal(err)
		}
		if err := side.span([]string{"B/", "b/"})(context.Background(), collect); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(names, []string{"b/y"}) {
			t.Errorf("walked %q, want [b/y]", names)
		}
	}
}

// A level of one big folder then many one-key folders (the listing benchmark's mixed layout) goes folder by folder
// until the folders prove small, then lists the rest of the level serially: the map path's copies and deletes, in
// fewer requests than two per folder.
func TestSyncJoinTail(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	var source, dest []stubObject
	for i := range 6 {
		source = append(source, stubObject{fmt.Sprintf("p/a/%d", i), old})
		dest = append(dest, stubObject{fmt.Sprintf("mirror/a/%d", i), newer})
	}
	for i := range 150 {
		source = append(source, stubObject{fmt.Sprintf("p/f%03d/k", i), old})
		switch i % 3 {
		case 0: // the same
			dest = append(dest, stubObject{fmt.Sprintf("mirror/f%03d/k", i), newer})
		case 1: // only the destination's: deleted
			dest = append(dest, stubObject{fmt.Sprintf("mirror/f%03d/j", i), newer})
		} // case 2: only the source's: copied
		if i == 30 {
			source = append(source, stubObject{"p/g", old}) // a loose key after the tail starts
			dest = append(dest, stubObject{"mirror/h", newer})
		}
	}
	type result struct {
		copied, deleted []string
		lists           int
	}
	results := map[bool]result{}
	for _, noJoin := range []bool{false, true} {
		stub := &bucketsStub{pageSize: 5, buckets: map[string][]stubObject{"src": source, "dst": dest}}
		rec := &recordingReporter{}
		sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", 4, rec, offlineSessionWith(t, stub.client()),
			uploadTemplate(), "", false)
		if err != nil {
			t.Fatal(err)
		}
		sy.noJoin = noJoin
		sy.withDelete(-1)
		waitOrFail(t, func() { err = sy.sync() })
		if err != nil {
			t.Fatal(err)
		}
		rec.check(t)
		// Each source key counted once, those a level read ahead and the tail listed again too, and each delete, as
		// the totals count them.
		if want := int64(len(source) + len(stub.deleted)); rec.objects != want {
			t.Errorf("noJoin %v: found %d objects, want %d", noJoin, rec.objects, want)
		}
		slices.Sort(stub.copied)
		slices.Sort(stub.deleted)
		results[noJoin] = result{stub.copied, stub.deleted, stub.lists}
	}
	join, mapped := results[false], results[true]
	if !slices.Equal(join.copied, mapped.copied) || !slices.Equal(join.deleted, mapped.deleted) {
		t.Errorf("join copied %q, deleted %q; map path copied %q, deleted %q",
			join.copied, join.deleted, mapped.copied, mapped.deleted)
	}
	if len(mapped.copied) != 101 || len(mapped.deleted) != 51 {
		t.Errorf("map path copied %d, deleted %d; want 101 and 51", len(mapped.copied), len(mapped.deleted))
	}
	// Folder by folder all the way would take two listings of each of 151 folders, beside the level's; with the tail,
	// about 36 folders' runs (minFoldersToJudge, and those in flight when it holds), a few pages of the level and
	// about 25 pages a side of the tail: about 140.
	if join.lists >= 2*151 {
		t.Errorf("the join made %d listing requests, want fewer than %d: the tail wasn't listed serially", join.lists, 2*151)
	}
}

// The join lists a folder by its own prefix, and once a policy that limits s3:ListBucket to the prefix given refuses
// that, lists each side's folders from the listing's prefix instead: the same copies and deletes as the map path,
// with the refusal tried once a side, not once a folder.
func TestSyncJoinFolderPrefixRefused(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	var source, dest []stubObject
	for i := range 6 {
		source = append(source, stubObject{fmt.Sprintf("p/a/%d", i), old})
		dest = append(dest, stubObject{fmt.Sprintf("mirror/a/%d", i), newer})
	}
	for _, f := range []string{"b", "c", "d", "e"} {
		for i := range 8 {
			source = append(source, stubObject{fmt.Sprintf("p/%s/%d", f, i), old})
			if i%2 == 0 {
				dest = append(dest, stubObject{fmt.Sprintf("mirror/%s/%d", f, i), newer})
			} else {
				dest = append(dest, stubObject{fmt.Sprintf("mirror/%s/x%d", f, i), newer}) // deleted
			}
		}
	}
	type result struct{ copied, deleted []string }
	results := map[string]result{}
	for _, run := range []string{"map path", "join, own prefixes", "join, refused"} {
		stub := &bucketsStub{pageSize: 5, buckets: map[string][]stubObject{"src": source, "dst": dest}}
		if run == "join, refused" {
			stub.noFolders = map[string]string{"src": "p/", "dst": "mirror/"}
		}
		rec := &recordingReporter{}
		sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", 4, rec, offlineSessionWith(t, stub.client()),
			uploadTemplate(), "", false)
		if err != nil {
			t.Fatal(err)
		}
		sy.noJoin = run == "map path"
		sy.withDelete(-1)
		waitOrFail(t, func() { err = sy.sync() })
		if err != nil {
			t.Fatalf("%s: %v (refused: %q)", run, err, stub.refused)
		}
		rec.check(t)
		slices.Sort(stub.copied)
		slices.Sort(stub.deleted)
		results[run] = result{stub.copied, stub.deleted}
		// Each side's folders are tried by their own prefix until the first refusal; the four workers may each have
		// one in flight then, so at most 4 a side, never one a folder for all of them.
		if run == "join, refused" && (len(stub.refused) == 0 || len(stub.refused) > 8) {
			t.Errorf("%s: %d listings refused (%q), want 1 to 8 (at most 4 a side)", run, len(stub.refused),
				stub.refused)
		}
		if run == "join, own prefixes" {
			for _, p := range []string{"src/p/b/", "dst/mirror/b/"} {
				if !slices.Contains(stub.prefixes, p) {
					t.Errorf("%s: no listing of %s; listed %q", run, p, stub.prefixes)
				}
			}
		}
	}
	want := results["map path"]
	if len(want.copied) != 16 || len(want.deleted) != 16 {
		t.Errorf("map path copied %d, deleted %d; want 16 and 16", len(want.copied), len(want.deleted))
	}
	for _, run := range []string{"join, own prefixes", "join, refused"} {
		if got := results[run]; !slices.Equal(got.copied, want.copied) || !slices.Equal(got.deleted, want.deleted) {
			t.Errorf("%s copied %q, deleted %q; map path copied %q, deleted %q", run, got.copied, got.deleted,
				want.copied, want.deleted)
		}
	}
}

// A folder that can't be read isn't an empty one: the walk reports it, so the run fails and deletes nothing for the
// folders below it, rather than finding them empty.
func TestLocalSideUnreadable(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a folder its owner can't read: not on Windows, nor as root")
	}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "d", "f"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o300); err != nil { // can go in, can't list
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	sy := &BucketSyncer{BucketCopier: &BucketCopier{errors: make(chan copyError, 10)}}
	side := localSide{sy: sy, root: dir, names: &folderNames{byDir: map[string]map[string]bool{}}}
	if err := side.span([]string{"d/"})(context.Background(), func([]joinEntry) bool { return true }); err != nil {
		t.Fatal(err)
	}
	select {
	case e := <-sy.errors:
		if !errors.Is(e.error, os.ErrPermission) {
			t.Errorf("walk error %v, want permission denied", e.error)
		}
	default:
		t.Error("an unreadable folder was walked as an empty one, with no error")
	}
}

// A folder gone down into that can't be read is reported once, though a join by key range is considered for it (ranges)
// before its level is listed.
func TestLocalSideUnreadableOnce(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a folder its owner can't read: not on Windows, nor as root")
	}
	dir := t.TempDir()
	d := filepath.Join(dir, "d")
	if err := os.Mkdir(d, 0o300); err != nil { // can go in, can't list
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(d, 0o755) })
	sy := &BucketSyncer{BucketCopier: &BucketCopier{errors: make(chan copyError, 10)}}
	for name, list := range map[string]func(side joinSide) joinProducer{
		"its level":   func(side joinSide) joinProducer { return side.level("d/") },
		"by a worker": func(side joinSide) joinProducer { return side.span([]string{"d/"}) },
	} {
		side := localSide{sy: sy, root: dir}.side()
		side.ranges("d/")
		if err := list(side)(context.Background(), func([]joinEntry) bool { return true }); err != nil {
			t.Fatal(err)
		}
		if n := len(sy.errors); n != 1 {
			t.Fatalf("%s: %d errors, want 1", name, n)
		}
		if e := <-sy.errors; !errors.Is(e.error, os.ErrPermission) {
			t.Errorf("%s: error %v, want permission denied", name, e.error)
		}
	}
}
