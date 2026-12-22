package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// writeTree writes each of files (with / between folders) below dir, one byte each.
func writeTree(t *testing.T, dir string, files []string) {
	t.Helper()
	for _, f := range files {
		p := filepath.Join(dir, filepath.FromSlash(f))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// aheadTree is a tree whose order trips a naive walk (a-c/ and a.b before a/), of folders in folders, some empty of
// files but for their folders.
func aheadTree() []string {
	var files []string
	for _, top := range []string{"a", "a-c", "a.b", "b", "z"} {
		files = append(files, top+".txt")
		for i := range 6 {
			for j := range 5 {
				files = append(files, fmt.Sprintf("%s/%d/f%d", top, i, j), fmt.Sprintf("%s/%d/sub/%d/f", top, i, j),
					fmt.Sprintf("%s/%d/sub-%d/f", top, i, j))
			}
		}
	}
	return files
}

// names runs a producer and gives the names it emits.
func names(t *testing.T, produce joinProducer) []string {
	t.Helper()
	var out []string
	if err := produce(context.Background(), func(batch []joinEntry) bool {
		for _, e := range batch {
			out = append(out, e.name)
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// A walk that reads ahead gives what the walk without does, in S3's byte order: everything, and a tail's.
func TestWalkAheadOrder(t *testing.T) {
	dir, files := t.TempDir(), aheadTree()
	writeTree(t, dir, files)
	slices.Sort(files)
	sy := &BucketSyncer{BucketCopier: &BucketCopier{errors: make(chan copyError, 10)}}
	from := slices.IndexFunc(files, func(f string) bool { return f >= "a/" })
	for range 20 { // the workers' timing differs run by run
		side := localSide{sy: sy, root: dir, ahead: 4}
		if got := names(t, side.span(nil)); !slices.Equal(got, files) {
			t.Fatalf("walked %q, want %q", got, files)
		}
		if got := names(t, side.tail("a/")); !slices.Equal(got, files[from:]) {
			t.Fatalf("tail walked %q, want %q", got, files[from:])
		}
	}
	if len(sy.errors) != 0 {
		t.Errorf("walk error: %v", (<-sy.errors).error)
	}
}

// The read-ahead reads the folders after the walk's, and stops at its bound while the walk waits; the walk then goes on
// to the end. A folder of more than maxEntries is left to the walk.
func TestWalkAheadBounded(t *testing.T) {
	const folders, perFolder, workers, maxHeld = 60, 5, 3, 20
	dir := t.TempDir()
	files := []string{"a/f"} // the walk's own next folder, not read ahead
	for i := range folders {
		for j := range perFolder {
			files = append(files, fmt.Sprintf("d%02d/%d", i, j))
		}
	}
	for j := range perFolder + 1 {
		files = append(files, fmt.Sprintf("b/%d", j)) // too many
	}
	writeTree(t, dir, files)
	sy := &BucketSyncer{BucketCopier: &BucketCopier{errors: make(chan copyError, 10)}}
	a := newWalkAhead(localSide{sy: sy, root: dir, ahead: workers})
	a.maxHeld, a.maxEntries = maxHeld, perFolder
	defer a.stop()

	a.take("")
	// The walk takes no more for now: the workers read on until the bound, and then all wait.
	deadline := time.Now().Add(30 * time.Second)
	for {
		a.mu.Lock()
		held, begun, settled := a.held, len(a.reads), !a.more() && a.idle == a.started && a.started > 0
		big := a.reads["b/"]
		a.mu.Unlock()
		if settled {
			if held < maxHeld || held > maxHeld+workers*(perFolder+1) {
				t.Errorf("%d held with the walk waiting, want from %d to %d", held, maxHeld, maxHeld+workers*(perFolder+1))
			}
			if begun >= folders {
				t.Errorf("all %d folders read ahead with the walk waiting", begun)
			}
			if big == nil || big.ok || big.entries != nil {
				t.Errorf("folder b/ of over %d entries: %+v, want begun and left to the walk", perFolder, big)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the read-ahead neither reached its bound nor stopped")
		}
		time.Sleep(time.Millisecond)
	}

	if got := a.take("a/"); len(got) != 1 {
		t.Errorf("a/: %d entries, want 1", len(got))
	}
	if got := a.take("b/"); len(got) != perFolder+1 {
		t.Errorf("b/: %d entries, want %d", len(got), perFolder+1)
	}
	for i := range folders {
		if got := a.take(fmt.Sprintf("d%02d/", i)); len(got) != perFolder {
			t.Errorf("d%02d/: %d entries, want %d", i, len(got), perFolder)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.held != 0 || len(a.reads) != 0 || len(a.open) != 0 {
		t.Errorf("after the walk: %d held, %d folders, %d queued; want none", a.held, len(a.reads), len(a.open))
	}
}

// A walk stopped part way, by its consumer or its context, ends its workers before it returns, those waiting for room
// too.
func TestWalkAheadStops(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, aheadTree())
	sy := &BucketSyncer{BucketCopier: &BucketCopier{errors: make(chan copyError, 10)}}
	a := newWalkAhead(localSide{sy: sy, root: dir, ahead: 4})
	a.maxHeld = 3
	a.take("")
	waitOrFail(t, a.stop)
	a.mu.Lock()
	if a.started == 0 {
		t.Error("no worker started")
	}
	a.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	side := localSide{sy: sy, root: dir, ahead: 4}
	waitOrFail(t, func() {
		cancel()
		err := side.span(nil)(ctx, func([]joinEntry) bool { return false })
		if !errors.Is(err, context.Canceled) {
			t.Errorf("a cancelled walk ended with %v, want %v", err, context.Canceled)
		}
	})
}

// Symbolic links are neither walked nor given by a walk that reads ahead, and onLink hears of each once, in order.
func TestWalkAheadLinks(t *testing.T) {
	dir := t.TempDir()
	files := []string{"a/f", "b/f", "c/f", "d/f"}
	writeTree(t, dir, files)
	for _, l := range []string{"b/loop", "c/loop", "e"} {
		if err := os.Symlink(filepath.Join(dir, "a"), filepath.Join(dir, filepath.FromSlash(l))); err != nil {
			t.Skip("no symbolic links here:", err)
		}
	}
	sy := &BucketSyncer{BucketCopier: &BucketCopier{errors: make(chan copyError, 10), rep: &recordingReporter{}}}
	var links []string // the walk's goroutine alone calls onLink: -race would say otherwise
	side := localSide{sy: sy, root: dir, source: true, ahead: 4,
		onLink: func(rel string) { links = append(links, filepath.ToSlash(rel)) }}
	if got := names(t, side.span(nil)); !slices.Equal(got, files) {
		t.Errorf("walked %q, want %q", got, files)
	}
	if want := []string{"b/loop", "c/loop", "e"}; !slices.Equal(links, want) {
		t.Errorf("links %q, want %q", links, want)
	}
}

// A folder the read-ahead can't read is the walk's to report, once: sync --delete then fails and deletes nothing, not
// even that folder's objects.
func TestWalkAheadUnreadableDeletesNothing(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a folder its owner can't read: not on Windows, nor as root")
	}
	const newer = "2099-01-01T00:00:00.000Z"
	dir := t.TempDir()
	files := []string{"a/f", "b/f", "c/f", "d/f", "e/f"}
	writeTree(t, dir, files)
	locked := filepath.Join(dir, "d")
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })

	sy := &BucketSyncer{BucketCopier: &BucketCopier{errors: make(chan copyError, 10)}}
	want := []string{"a/f", "b/f", "c/f", "e/f"}
	if got := names(t, localSide{sy: sy, root: dir, ahead: 4}.span(nil)); !slices.Equal(got, want) {
		t.Errorf("walked %q, want %q", got, want)
	}
	if len(sy.errors) != 1 {
		t.Fatalf("%d walk errors, want 1", len(sy.errors))
	}
	if e := <-sy.errors; !errors.Is(e.error, os.ErrPermission) {
		t.Errorf("walk error %v, want permission denied", e.error)
	}

	dest := []stubObject{{"mirror/gone", newer}}
	for _, f := range files {
		dest = append(dest, stubObject{"mirror/" + f, newer})
	}
	slices.SortFunc(dest, func(a, b stubObject) int { return strings.Compare(a.key, b.key) })
	stub := &bucketsStub{buckets: map[string][]stubObject{"dst": dest}}
	run := func() error {
		s, err := NewSync(false, dir+string(filepath.Separator), "s3://dst/mirror", 4, &recordingReporter{},
			offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
		if err != nil {
			t.Fatal(err)
		}
		s.withDelete(-1)
		if s.newJoin(nil) == nil {
			t.Fatal("no join")
		}
		waitOrFail(t, func() { err = s.sync() })
		return err
	}
	if err := run(); err == nil {
		t.Error("a sync with an unreadable source folder succeeded")
	}
	if len(stub.deleted) != 0 {
		t.Errorf("deleted %q after a folder couldn't be read, want nothing", stub.deleted)
	}
	// Readable again, the same sync deletes what the source hasn't, and only that.
	if err := os.Chmod(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := run(); err != nil {
		t.Error(err)
	}
	if want := []string{"dst/mirror/gone"}; !slices.Equal(stub.deleted, want) {
		t.Errorf("deleted %q, want %q", stub.deleted, want)
	}
}
