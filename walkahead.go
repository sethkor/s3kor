package main

import (
	"container/heap"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// A serial walk of a local side (syncjoin.go) reads one folder at a time, each with an Lstat per entry, which is slow
// where the disk answers slowly (cold, or on the network). walkAhead reads the folders the walk comes to next with a
// few goroutines, while the walk stays as it was:
//
//   - The walk alone gives entries, in its order, and alone reports errors and symbolic links. The read-ahead only has
//     folders ready: one it can't read, or finds anything wrong with, it leaves to the walk, which reads and reports it
//     as if there were no read-ahead.
//   - What is read and not yet walked is bounded (aheadEntries, aheadFolder), so a walk that waits, for a slow upload
//     or the other side's listing, stops the read-ahead.
//   - The walk never waits for more than a read already begun: a folder not begun, or one the read-ahead left to it,
//     it reads itself.
//
// A folder is so read some time before it is compared, up to the bound's worth of entries: a file that comes into it
// after that is missed, as one that comes into the folder being walked always was.

const (
	// aheadWorkers is how many folders are read ahead at once, at most, beside the one the walk reads itself: the
	// command's -c caps it.
	aheadWorkers = 8
	// aheadEntries is how many entries read ahead of the walk stop more folders being read. Those being read then
	// still finish, so at most aheadEntries + aheadWorkers*aheadFolder are held, some 20 MiB.
	aheadEntries = 16384
	// aheadFolder is the most entries of a folder read ahead: a larger one is left to the walk.
	aheadFolder = 4096
)

// walkAhead is a walk's read-ahead: take gives the walk its folders, stop ends it.
type walkAhead struct {
	side                         localSide
	workers, maxHeld, maxEntries int // aheadWorkers, aheadEntries and aheadFolder, but in tests
	stopped                      atomic.Bool
	wg                           sync.WaitGroup

	mu      sync.Mutex
	ready   *sync.Cond           // the walk's: a read has ended
	work    *sync.Cond           // the workers': there may be a folder to read, or the walk has stopped
	open    aheadQueue           // folders read that have folders not begun, the one the walk comes to first on top
	reads   map[string]*readFold // the folders begun and not yet taken, by path below the side's root
	at      string               // the folder the walk has come to: those up to it, in its order, are its own to read
	held    int                  // the entries read and not yet taken, and one for each folder begun
	started int                  // workers started
	idle    int                  // of those, the ones waiting on work
}

// readFold is a folder begun ahead of the walk: ok once done if it was read whole, with no error.
type readFold struct {
	done, ok bool
	entries  []localEntry
}

// aheadFrom is a folder's entries from the first folder not begun on, whose path is next.
type aheadFrom struct {
	rel, next string
	entries   []localEntry
}

// advance goes to the first folder of the entries left: false if there is none.
func (f *aheadFrom) advance() bool {
	i := slices.IndexFunc(f.entries, localEntry.isFolder)
	if i < 0 {
		return false
	}
	f.next, f.entries = f.rel+f.entries[i].name+"/", f.entries[i+1:]
	return true
}

// aheadQueue is a heap by next: the walk's order is its folders' paths' byte order, each with its "/".
type aheadQueue []*aheadFrom

func (q aheadQueue) Len() int           { return len(q) }
func (q aheadQueue) Less(i, j int) bool { return q[i].next < q[j].next }
func (q aheadQueue) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *aheadQueue) Push(x any)        { *q = append(*q, x.(*aheadFrom)) }
func (q *aheadQueue) Pop() any {
	last := len(*q) - 1
	f := (*q)[last]
	(*q)[last] = nil
	*q = (*q)[:last]
	return f
}

// reader is how a serial walk of entries, those of folder rel it walks, reads the folders below: ahead when the side
// has more than one worker for it. stop ends the read-ahead, and the walk must call it before it returns. entries
// leaves out what the walk skips: a folder read ahead and never taken would hold its room to the end.
func (l localSide) reader(rel string, entries []localEntry) (read func(rel string) []localEntry, stop func()) {
	if l.ahead < 2 {
		return l.read, func() {}
	}
	a := newWalkAhead(l)
	a.begin(rel, entries)
	return a.take, a.stop
}

func newWalkAhead(l localSide) *walkAhead {
	a := &walkAhead{side: l, workers: l.ahead, maxHeld: aheadEntries, maxEntries: aheadFolder,
		reads: map[string]*readFold{}}
	a.ready, a.work = sync.NewCond(&a.mu), sync.NewCond(&a.mu)
	return a
}

// begin queues the folders among entries, which the walk of folder rel has just read. It goes to the first one next,
// itself: only those after it are worth a worker, so a chain of single folders never wakes one.
func (a *walkAhead) begin(rel string, entries []localEntry) {
	f := &aheadFrom{rel: rel, entries: entries}
	if !f.advance() {
		return
	}
	if f.advance() { // past the first
		a.mu.Lock()
		heap.Push(&a.open, f)
		a.wake()
		a.mu.Unlock()
	}
}

// take is the entries of folder rel, as localSide.read gives them: read ahead, or read now. The walk takes every folder
// begin was given and every folder below those, in its order.
func (a *walkAhead) take(rel string) []localEntry {
	a.mu.Lock()
	a.at = rel
	r := a.reads[rel]
	for r != nil && !r.done {
		a.ready.Wait()
	}
	if r != nil {
		delete(a.reads, rel)
		a.held -= 1 + len(r.entries)
	}
	a.dropPassed()
	a.wake()
	a.mu.Unlock()
	if r != nil && r.ok {
		return r.entries
	}
	entries := a.side.read(rel)
	a.begin(rel, entries)
	return entries
}

// dropPassed takes the folders the walk has come to off the queue, so that it holds no entries the walk is done with.
func (a *walkAhead) dropPassed() {
	for len(a.open) > 0 && a.open[0].next <= a.at {
		a.advanceTop()
	}
}

// advanceTop moves the queue's top on from its next folder.
func (a *walkAhead) advanceTop() {
	if a.open[0].advance() {
		heap.Fix(&a.open, 0)
	} else {
		heap.Pop(&a.open)
	}
}

// more reports whether there is a folder to read ahead, and room for it.
func (a *walkAhead) more() bool { return len(a.open) > 0 && a.held < a.maxHeld }

// wake gets one more worker going if there is work for it; it wakes the next.
func (a *walkAhead) wake() {
	switch {
	case !a.more() || a.stopped.Load():
	case a.idle > 0:
		a.work.Signal()
	case a.started < a.workers:
		a.started++
		a.wg.Go(a.run)
	}
}

// run is a worker: it reads the folder the walk comes to first, of those not begun, until the walk stops.
func (a *walkAhead) run() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for {
		for !a.more() && !a.stopped.Load() {
			a.idle++
			a.work.Wait()
			a.idle--
		}
		if a.stopped.Load() {
			return
		}
		rel := a.open[0].next
		a.advanceTop()
		r := &readFold{}
		a.reads[rel] = r
		a.held++
		a.wake()
		a.mu.Unlock()

		entries, ok := a.readAhead(rel)
		f := &aheadFrom{rel: rel, entries: entries}
		folders := f.advance()

		a.mu.Lock()
		r.done, r.ok, r.entries = true, ok, entries
		a.held += len(entries)
		if folders {
			heap.Push(&a.open, f)
			a.dropPassed()
		}
		a.ready.Signal()
	}
}

// readAhead is localSide.read ahead of the walk: false, for the walk to read the folder itself, on any error, a folder
// of more than maxEntries, or the walk's stop. It reports nothing.
func (a *walkAhead) readAhead(rel string) ([]localEntry, bool) {
	dir := filepath.Join(a.side.root, filepath.FromSlash(rel))
	if info, err := a.side.stat(dir); err != nil || !info.IsDir() {
		return nil, false
	}
	f, err := os.Open(dir)
	if err != nil {
		return nil, false
	}
	defer func() { _ = f.Close() }()
	var found []os.DirEntry
	for {
		some, err := f.ReadDir(a.maxEntries + 1 - len(found))
		found = append(found, some...)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || len(found) > a.maxEntries {
			return nil, false
		}
	}
	out := make([]localEntry, 0, len(found))
	for _, d := range found {
		info, err := d.Info()
		if err != nil || a.stopped.Load() {
			return nil, false
		}
		out = append(out, a.side.follows(rel, localEntry{name: d.Name(), info: info}))
	}
	sortEntries(out)
	return out, true
}

// stop ends the read-ahead, and returns once its workers have ended.
func (a *walkAhead) stop() {
	a.mu.Lock()
	a.stopped.Store(true)
	a.work.Broadcast()
	a.mu.Unlock()
	a.wg.Wait()
}

// sortEntries puts a folder's entries in S3's order.
func sortEntries(entries []localEntry) {
	slices.SortFunc(entries, func(a, b localEntry) int { return strings.Compare(a.sortKey(), b.sortKey()) })
}
