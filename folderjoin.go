package main

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
)

// A join by folder (syncJoin.run) whose workers help with each other's folders
// (https://github.com/sethkor/s3kor/issues/188): each folder is joined by key range (joinranges.go), as one range to
// begin with, by the worker given it. A worker with no folder to take splits a range off a folder still being joined, so a
// few huge folders keep every worker busy, and not one each. Folders come first: none is split while one waits for a
// worker (one split just before the level gives out its next folder costs a few requests). A folder that can't be joined by range (startFolder) is left to its one worker (joinRun).

// folderJoin is one folder joined by key range, by whichever workers claim its ranges.
type folderJoin struct {
	sub     string
	rs      *joinRanges
	sides   [2]joinSide // the source's and the destination's, listing the folder alone (joinSide.inFolder)
	release []func()    // what the sides hold for the folder, let go once it is joined
	entries atomic.Int64
}

// folderPool is the work of a join by folder: the folders waiting, and those being joined, which can be split.
type folderPool struct {
	runs chan joinWork
	// wake holds a token when a folder being joined may have a range to split off. One is enough: a worker that splits
	// one off puts it back for the next, and every change to a folder's ranges puts it there again.
	wake chan struct{}
	over chan struct{} // closed once the level is listed and all of its work is done

	mu      sync.Mutex
	pending int // the work not done, and the level's listing
	joining []*folderJoin
}

func newFolderPool() *folderPool {
	return &folderPool{runs: make(chan joinWork), wake: make(chan struct{}, 1), over: make(chan struct{}), pending: 1}
}

// send gives w to a worker, waiting for one; false if ctx ended first.
func (p *folderPool) send(ctx context.Context, w joinWork) bool {
	p.mu.Lock()
	p.pending++ // before a worker has it, so the others don't take the join to be over
	p.mu.Unlock()
	select {
	case p.runs <- w:
		return true
	case <-ctx.Done():
		p.done()
		return false
	}
}

// done marks one piece of work, or the level's listing, done.
func (p *folderPool) done() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending--; p.pending == 0 {
		close(p.over)
	}
}

// notify tells an idle worker that there may be a range to split off.
func (p *folderPool) notify() {
	select {
	case p.wake <- struct{}{}:
	default: // one is told already
	}
}

// next waits for work: a folder or tail, or, only while none is waiting, a range l split off folder f. ok is false once
// there is no more, or ctx has ended.
func (p *folderPool) next(ctx context.Context) (w joinWork, f *folderJoin, l *joinRange, ok bool) {
	for {
		select {
		case w = <-p.runs:
			return w, nil, nil, true
		default:
		}
		select {
		case w = <-p.runs:
			return w, nil, nil, true
		case <-p.wake:
			if f, l = p.split(); l != nil {
				p.notify()
				return w, f, l, true
			}
		case <-p.over:
			return w, nil, nil, false
		case <-ctx.Done():
			return w, nil, nil, false
		}
	}
}

// split splits a range off a folder being joined, one with the fewest workers on it first; nil if none is worth it.
func (p *folderPool) split() (*folderJoin, *joinRange) {
	type candidate struct {
		f      *folderJoin
		active int
	}
	p.mu.Lock()
	all := make([]candidate, 0, len(p.joining))
	for _, f := range p.joining {
		all = append(all, candidate{f, f.rs.workers()})
	}
	p.mu.Unlock()
	slices.SortStableFunc(all, func(a, b candidate) int { return a.active - b.active })
	for _, c := range all {
		if l := c.f.rs.splitOff(); l != nil {
			return c.f, l
		}
	}
	return nil, nil
}

func (p *folderPool) add(f *folderJoin) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.joining = append(p.joining, f)
}

func (p *folderPool) remove(f *folderJoin) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.joining = slices.DeleteFunc(p.joining, func(g *folderJoin) bool { return g == f })
}

// joinFolders joins the first level's folders, up to workers of them, or of the ranges they are split into, at once.
func (j *syncJoin) joinFolders(pair func(src, dst *joinEntry)) {
	full := 0
	for _, side := range []joinSide{j.src, j.dst} {
		if side.pageKeys != nil {
			full = max(full, side.pageKeys())
		}
	}
	if full == 0 { // neither side's first page came back whole
		full = joinPage
	}
	p := newFolderPool()
	var wg sync.WaitGroup
	for range j.workers {
		wg.Go(func() {
			for w, f, l, ok := p.next(j.ctx); ok; w, f, l, ok = p.next(j.ctx) {
				switch {
				case l != nil:
					j.joinFolderRange(p, f, l, pair)
					continue // the folder is done, for the pool, with its last range
				case w.tail != "":
					j.joinTail(w.tail, pair)
				default:
					if f := j.startFolder(p, w.folders, full); f != nil {
						j.joinFolderRange(p, f, f.rs.claim(), pair)
						continue
					}
					j.joinRun(w.folders, pair)
				}
				p.done()
			}
		})
	}
	j.joinLevel(func(w joinWork) bool { return p.send(j.ctx, w) }, pair)
	p.done()
	wg.Wait()
}

// startFolder is the join by key range of folders, if they are one that can be: neither side is bounded by --start-after or
// --stop-at, as no listing by key range is (flat), and both can list the folder from any name. Otherwise nil.
func (j *syncJoin) startFolder(p *folderPool, folders []string, full int) *folderJoin {
	if len(folders) != 1 || (j.sy.sel != nil && j.sy.sel.keys.set()) || j.ctx.Err() != nil {
		return nil
	}
	f := &folderJoin{sub: folders[0], rs: newJoinRanges(j.ctx, full)}
	for i, side := range []joinSide{j.src, j.dst} {
		if side.inFolder == nil {
			return nil
		}
		in, release, ok := side.inFolder(f.sub, f.rs.stopSplitting)
		if !ok {
			return nil
		}
		in.fail = side.fail // for checkMeets
		f.sides[i] = in
		if release != nil {
			f.release = append(f.release, release)
		}
	}
	f.rs.notify = p.notify
	p.add(f)
	return f
}

// joinFolderRange joins range l of folder f. The worker that joins the last of a folder's ranges finishes the folder.
func (j *syncJoin) joinFolderRange(p *folderPool, f *folderJoin, l *joinRange, pair func(src, dst *joinEntry)) {
	if l != nil { // nil: the join has stopped
		var entries int64
		// Split at guesses only: looking for the folders inside each folder would be requests beside the workers', over -c.
		j.joinRange(f.rs, f.sub, f.sides, l, nil, pair, &entries)
		f.entries.Add(entries)
		if !f.rs.finish(l) {
			return
		}
	}
	p.remove(f)
	j.checkMeets(f.rs, f.sides)
	for _, release := range f.release {
		release()
	}
	j.judge(1, f.entries.Load())
	p.done()
}
