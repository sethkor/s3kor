package main

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
)

// Joining a flat key space by several key ranges at once (https://github.com/sethkor/s3kor/issues/188): thousands of
// keys in one level have no folders to share out among the join's workers, so joinRanges shares out ranges of names,
// each joined on both sides by one worker, as joinRun joins a folder.
//
// The ranges cut the names into half-open pieces: a range is the names after its after (exclusive) up to and including
// its end, which is the next range's after ("" for the last range: to both listings' ends). A worker with nothing to do
// takes the far part of a range being joined: that range's end comes down to the split point, and a new range is what
// was after it. A name is taken, on both sides at once (take), under the same lock as a range is split, and a range is split
// only at or after the last name taken. So whatever the split points are, each name is in exactly one range,
// on both sides, and a bad guess at one costs requests, never a key.
//
// On a store found to ignore start-after, a range that has taken no name is given back to the one before it, whose end
// moves out to that range's (misplaced): under the same lock, and only while that one's join and both its listings go on
// (stopped), so its listings still give every name up to the new end.
//
// That trusts the store to list in byte order, which each listing is checked for, key by key (open), and to have no key
// between where one range stops and the next began, which is checked once all are joined (s3Side.meets).
//
// Memory stays that of the join by folder: a few pages a side for each worker. A range's entries are handed to the copy
// as it gets to them, so nothing waits for the ranges before it.

// joinRange is one range of names, and what its join has seen of each side (0 the source, 1 the destination).
type joinRange struct {
	after, end string // exclusive ("" for the first range), and inclusive ("" for the last)
	pos        string // the last name taken: after, before any is
	started    bool
	done       bool
	taken      [2]int
	first      [2]string // the first name the side listed when asked for those after after, in the range or not; "" for none
	last       [2]string // the last name of the side's taken
	next       [2]string // the first name past the end, where the side's join stopped; "" if its listing ended first
	stopped    bool      // a side's listing, or the join, stopped for having got past the end: it can't move out again
	guesses    [2][]string
}

// joinRanges is the ranges of one join, under mu.
type joinRanges struct {
	ctx context.Context

	mu     sync.Mutex
	cond   *sync.Cond   // signalled when a range may be split, or the join end
	notify func()       // told of the same, where set, with mu held (folderPool)
	all    []*joinRange // in order: each one's end is the next one's after
	active int          // ranges not done
	full   int          // the keys of a full page
	limit  string       // the least after with no name past it on either side ("" for none known)
	off    bool         // no more splitting: the store gave a range a name from before it (misplaced)
	// folders is where each side's folders begin, split points used before the guesses (folderpoints.go).
	folders [2]folderPoints
}

func newJoinRanges(ctx context.Context, full int) *joinRanges {
	rs := &joinRanges{ctx: ctx, all: []*joinRange{{}}, active: 1, full: max(1, full)}
	rs.cond = sync.NewCond(&rs.mu)
	return rs
}

// changed tells the workers with nothing to do that a range may now be split. rs.mu is held.
func (rs *joinRanges) changed() {
	rs.cond.Broadcast()
	if rs.notify != nil {
		rs.notify()
	}
}

// rangeStep is what a range's merge does with the two sides' next entries.
type rangeStep int

const (
	joinable  rangeStep = iota // the lesser name is the range's, and its entries are selected: join it
	dropped                    // an entry was left out: look at the next
	rangeDone                  // neither side has another entry in the range
)

// rangeMerge is the merge of one range, l.
type rangeMerge struct {
	rs    *joinRanges
	l     *joinRange
	picks [2]func(e *joinEntry) bool // each side's joinSide.pick
}

// step takes the lesser of the two sides' next names for the range, and picks its entries, each once. The other side's
// next entry, a later name, isn't taken: a range can still be split before it, so one far-off key doesn't stop splitting.
func (m *rangeMerge) step(src, dst *joinStream) rangeStep {
	streams := [2]*joinStream{src, dst}
	var names [2]*string
	for i, s := range streams {
		if e := s.peek(); e != nil {
			if m.l.after != "" && e.name <= m.l.after {
				if m.rs.misplaced(m.l, i, e.name) {
					return rangeDone
				}
				s.pop()
				return dropped
			}
			names[i] = &e.name
		}
	}
	name, ok := m.rs.take(m.l, names)
	if !ok {
		return rangeDone
	}
	for i, s := range streams {
		if names[i] == nil || *names[i] != name || s.picked {
			continue
		}
		if !m.picks[i](s.peek()) {
			s.pop()
			return dropped
		}
		s.picked = true
	}
	return joinable
}

// misplaced is told of a name side gave range l from at or before its start: the store ignores start-after, or lists in
// some other order than bytes. It ends the splitting, and records the name as l's first if none is yet, for checkMeets: what the
// range before stopped at may be listed before that name, and missed by both.
//
// Such a listing of l may start from the bucket's start, so l is given back if it can be (true: l is over): the range
// before takes its names too, if it and both its listings are still going. That one lists on from where it is, every
// key checked for its order.
func (rs *joinRanges) misplaced(l *joinRange, side int, name string) bool {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.off = true
	if i := slices.Index(rs.all, l); i > 0 && l.pos == l.after && !rs.all[i-1].done && !rs.all[i-1].stopped {
		rs.all[i-1].end = l.end
		rs.all = slices.Delete(rs.all, i, i+1)
		l.first[side] = name // not empty: its start isn't past every name (finish)
		return true
	}
	if l.first[side] == "" {
		l.first[side] = name
	}
	return false
}

// take takes the lesser of the two sides' next names (nil: the side's listing has ended) for range l, if it is in it:
// once taken, no split can put it in another. false: l is done, both sides being past its end.
func (rs *joinRanges) take(l *joinRange, names [2]*string) (string, bool) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	var least *string
	for i, n := range names {
		if n == nil {
			continue
		}
		if l.first[i] == "" {
			l.first[i] = *n
		}
		if least == nil || *n < *least { // Go compares strings by bytes: S3's UTF-8 binary key order
			least = n
		}
	}
	if least == nil || (l.end != "" && *least > l.end) {
		for i, n := range names {
			if n != nil {
				l.next[i] = *n
			}
		}
		l.stopped = true
		return "", false
	}
	name := *least
	l.pos = name
	for i, n := range names {
		if n != nil && *n == name && l.last[i] != name {
			l.last[i] = name
			l.taken[i]++
			if l.taken[i] == (rs.full+1)/2 {
				rs.tried(l, true)
			}
			if l.taken[i]%rs.full == 0 {
				rs.changed() // a page more may be what a split waits for
			}
		}
	}
	return name, true
}

// listed is told of each page side lists of l: its last name, and where the names after it might be split (none for the
// listing's last page). It reports whether the listing has got past l's end, and so can stop.
func (rs *joinRanges) listed(l *joinRange, side int, last string, guesses []string) bool {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if !l.done {
		l.guesses[side] = guesses
		rs.changed()
	}
	past := l.end != "" && last > l.end
	l.stopped = l.stopped || past
	return past
}

// ask reports whether to look for the folders side has after name, the last of a page that ran into one.
func (rs *joinRanges) ask(side int, name string) bool {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return !rs.off && rs.folders[side].ask(name)
}

// tried takes whether range l gave half a page, if it was begun at a folder. rs.mu is held.
func (rs *joinRanges) tried(l *joinRange, big bool) {
	for i := range rs.folders {
		rs.folders[i].result(l.after, big)
	}
	rs.changed()
}

// found takes the folders side has after a name asked about.
func (rs *joinRanges) found(side int, names []string, err error) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.folders[side].add(names, err)
	rs.changed()
}

// claim waits for a range to join, the first or one split off another, and returns nil once every range is done or the
// join has stopped.
func (rs *joinRanges) claim() *joinRange {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	for rs.active > 0 && rs.ctx.Err() == nil {
		if l := rs.all[0]; !l.started {
			l.started = true
			return l
		}
		if l := rs.split(); l != nil {
			return l
		}
		rs.cond.Wait()
	}
	return nil
}

// workers is how many workers are joining the ranges.
func (rs *joinRanges) workers() int {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.active
}

// splitOff is split, for a worker that doesn't wait for a range (claim).
func (rs *joinRanges) splitOff() *joinRange {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.split()
}

// stopSplitting ends the splitting: a side can't be listed by key range after all.
func (rs *joinRanges) stopSplitting() {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.off = true
}

// split splits a new range off the one with the most split points left, at the middle of them; nil if none is worth it.
// A range's split points are the folders left in it on either side, and its guesses where there are none, or
// none to be used.
// As for a listing by key range (spans.split), it needs spanAfterPages pages first, and keeps the ranges that gave
// little, with those that have given nothing much yet, to spareRequests and one more for every 4 pages. There is no
// provenSpare here: a range is a request on each side, and with 8 more ranges, so 16 more requests, at once
// each request took longer, and the join no less.
// rs.mu is held.
func (rs *joinRanges) split() *joinRange {
	if rs.off {
		return nil
	}
	useful, spare := 0, 0
	for _, l := range rs.all {
		n := max(l.taken[0], l.taken[1])
		useful += n / rs.full
		if (l.done && 2*n < rs.full) || (!l.done && n < rs.full) {
			spare++
		}
	}
	if useful < spanAfterPages || spare >= spareRequests+useful/4 {
		return nil
	}
	best, at, most := "", 0, 0
	for i, l := range rs.all {
		if l.done {
			continue
		}
		upper := l.end
		if rs.limit != "" && (upper == "" || rs.limit < upper) {
			upper = rs.limit
		}
		middle, n := middleOf([2][]string{rs.folders[0].points(), rs.folders[1].points()}, l.pos, upper)
		if n == 0 {
			middle, n = middleOf(l.guesses, l.pos, upper)
		}
		if n > most {
			best, at, most = middle, i, n
		}
	}
	if most == 0 {
		return nil
	}
	l := rs.all[at]
	n := &joinRange{after: best, end: l.end, pos: best, started: true}
	l.end = best
	rs.all = slices.Insert(rs.all, at+1, n)
	rs.active++
	for i := range rs.folders {
		rs.folders[i].begin(best)
	}
	return n
}

// middleOf is the middle of the split points between pos and upper (both exclusive; "" for no upper bound), of the side
// with the most of them, and how many it has there.
func middleOf(points [2][]string, pos, upper string) (middle string, most int) {
	for _, g := range points {
		from := sort.Search(len(g), func(i int) bool { return g[i] > pos })
		to := len(g)
		if upper != "" {
			to = sort.SearchStrings(g, upper)
		}
		if to-from > most {
			middle, most = g[from+(to-from)/2], to-from
		}
	}
	return middle, most
}

// finish marks l done, and reports whether it was the last range not done.
func (rs *joinRanges) finish(l *joinRange) (last bool) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	l.done, l.guesses = true, [2][]string{}
	rs.active--
	rs.tried(l, 2*max(l.taken[0], l.taken[1]) >= rs.full)
	if l.after != "" && l.first == [2]string{} && (rs.limit == "" || l.after < rs.limit) {
		rs.limit = l.after
	}
	rs.changed()
	return rs.active == 0
}

// flat reports whether the join is to go by key range, all that either side holds being in folder sub ("": the root, not
// worth going folder by folder, as fanOut found): an S3 side has more than a page of keys, the first page's in no
// folder below sub, neither side's first page is worth going by folder below it, and both sides can be listed from any
// name (joinSide.ranges). A sync bounded by --start-after or --stop-at isn't, as no such listing is (listRange).
func (j *syncJoin) flat(sub string) bool {
	if j.workers == 1 || (j.sy.sel != nil && j.sy.sel.keys.set()) {
		return false
	}
	worth := false
	for _, side := range []joinSide{j.src, j.dst} {
		if side.flatPage == nil {
			continue
		}
		keys, byFolder := side.flatPage(sub)
		if byFolder {
			return false
		}
		worth = worth || keys > 0
	}
	if !worth {
		return false
	}
	for _, side := range []joinSide{j.src, j.dst} {
		if side.within == nil || (side.ranges != nil && !side.ranges(sub)) {
			return false
		}
	}
	return true
}

// joinByRange joins everything, all of it in folder sub, by key range, up to workers of them at once. The S3 listings keep
// the prefix the sync was given: it holds nothing else, they go on from the first page already listed, and a role may
// allow no other.
func (j *syncJoin) joinByRange(sub string, pair func(src, dst *joinEntry)) {
	full := 0
	for _, side := range []joinSide{j.src, j.dst} {
		if side.flatPage != nil {
			keys, _ := side.flatPage(sub)
			full = max(full, keys)
		}
	}
	rs := newJoinRanges(j.ctx, full)
	defer context.AfterFunc(j.ctx, func() { // idle workers wait on cond, not on ctx
		rs.mu.Lock()
		defer rs.mu.Unlock()
		rs.cond.Broadcast()
	})()
	var wg sync.WaitGroup
	lookCtx, stopLooking := context.WithCancel(j.ctx) // no lookup goes on once the ranges are joined
	defer stopLooking()
	sides := [2]joinSide{j.src, j.dst}
	look := func(side int, of joinSide, after string) {
		// run waits for it: the producer calling look has a place in streams, so the wait isn't over.
		j.streams.Go(func() {
			names, err := of.foldersAfter(lookCtx, sub, after)
			if err != nil && lookCtx.Err() == nil {
				zap.S().Debugf("joining: no key ranges split at folders: %v", err)
			}
			rs.found(side, names, err)
		})
	}
	for range j.workers {
		wg.Go(func() {
			for l := rs.claim(); l != nil; l = rs.claim() {
				j.joinRange(rs, sub, sides, l, look, pair, nil)
				rs.finish(l)
			}
		})
	}
	wg.Wait()
	j.checkMeets(rs, sides)
}

// joinRange joins range l on both sides, all they hold being in folder sub. look, where set, looks for a side's folders
// after a name, to split ranges at. counted, where set, counts the entries.
func (j *syncJoin) joinRange(rs *joinRanges, sub string, sides [2]joinSide, l *joinRange,
	look func(side int, of joinSide, after string), pair func(src, dst *joinEntry), counted *int64) {
	ctx, cancel := context.WithCancel(j.ctx)
	defer cancel() // a side's listing may be a page past the range's end, or the range given back
	open := func(side int, of joinSide) *joinStream {
		return j.openIn(ctx, of.within(sub, l.after, func(last string, guesses []string, intoFolder bool) bool {
			past := rs.listed(l, side, last, guesses)
			if look != nil && intoFolder && !past && rs.ask(side, last) {
				look(side, of, last)
			}
			return past
		}))
	}
	in := &rangeMerge{rs: rs, l: l, picks: [2]func(e *joinEntry) bool{sides[0].pick, sides[1].pick}}
	j.merge(open(0, sides[0]), open(1, sides[1]), nil, pair, counted, nil, in)
}

// checkMeets checks, once every range is joined, that on each S3 side each range stopped at the key the next one began
// with (s3Side.meets).
func (j *syncJoin) checkMeets(rs *joinRanges, sides [2]joinSide) {
	for i := 1; i < len(rs.all); i++ {
		l, n := rs.all[i-1], rs.all[i]
		for k, side := range sides {
			if j.ctx.Err() != nil {
				return
			}
			if side.meets == nil || l.next[k] == n.first[k] {
				continue
			}
			last := l.last[k]
			if last == "" {
				last = l.after
			}
			if err := side.meets(j.ctx, n.after, n.first[k], last, l.next[k]); err != nil {
				j.fail(side, err)
				return
			}
		}
	}
}

// pageHook is told of each page a side lists of a range (joinRanges.listed), and whether its names run into a folder
// with more to come (intoFolder); true: the listing can stop.
type pageHook func(last string, guesses []string, intoFolder bool) bool

// flatPage is how many keys the first page of the side's listing holds, if it isn't the whole listing and they are in
// no folder below folder sub ("": the root); otherwise 0. byFolder reports whether they are in few enough folders below
// sub to join by folder (fewBigFolders).
func (s s3Side) flatPage(sub string) (keys int, byFolder bool) {
	if s.first == nil || s.first.page == nil || !aws.ToBool(s.first.page.IsTruncated) {
		return 0, false
	}
	page, below := s.first.page, s.root+sub
	if firstLevelFolders(page.Contents, below, 1) == 0 {
		return len(page.Contents), false
	}
	return 0, fewBigFolders(page, below)
}

// within lists the side's keys after name after ("" for all) in pages as they come, telling page of each, until it says
// to stop. The entries are every key's, the source's not yet selected or counted (pick). The points to split at are
// inside folder sub.
func (s s3Side) within(sub, after string, page pageHook) joinProducer {
	return func(ctx context.Context, emit func([]joinEntry) bool) error {
		pages := newPager(s.api, s.listing(after))
		out, err := s.resume(pages, after == "")
		for begun := false; out != nil || (err == nil && pages.more()); begun = true {
			if out == nil {
				if out, err = pages.next(ctx); err != nil {
					if after == "" && !begun && s.parent != nil && accessDenied(err) {
						return s.refusedFolder(ctx, emit, err)
					}
					if after != "" && !begun {
						err = fmt.Errorf("listing a key range from a start-after: %w; --no-parallel-listing lists one page at a "+
							"time, with none", err)
					}
					break
				}
			}
			var guesses []string
			into := false
			if !pages.done {
				prefix := s.levelOf(sub)
				into = intoFolder(out.Contents, prefix)
				guesses = splitGuesses(prefix, out.Contents)
				for i := range guesses {
					guesses[i] = guesses[i][len(s.root):]
				}
			}
			batch := make([]joinEntry, 0, len(out.Contents))
			for _, o := range out.Contents {
				if strings.HasPrefix(aws.ToString(o.Key), s.root+s.q) {
					batch = append(batch, s.entry(o))
				}
			}
			out = nil
			if len(batch) == 0 {
				continue
			}
			last := batch[len(batch)-1].name
			stop := page(last, guesses, into)
			if !emit(batch) || stop {
				return nil
			}
		}
		return err
	}
}

// pageKeys is how many keys a page of the side's listing holds, by its first page: 0 where that is the whole listing.
func (s s3Side) pageKeys() int {
	if s.first == nil || s.first.page == nil || !aws.ToBool(s.first.page.IsTruncated) {
		return 0
	}
	return len(s.first.page.Contents)
}

// inFolder is the side listing folder (below root) alone, by its own prefix, for a join of it by key range. false once
// a folder's own prefix has been refused. If this one's is, noSplit is called before any of its keys are given.
func (s s3Side) inFolder(folder string, noSplit func()) (joinSide, func(), bool) {
	if s.ownRefused == nil || s.ownRefused.Load() {
		return joinSide{}, nil, false
	}
	parent := s
	s.parent, s.noSplit, s.q, s.first = &parent, noSplit, folder, nil
	return joinSide{within: s.within, pick: s.pick, meets: s.meets}, nil, true
}

// refusedFolder gives the keys of inFolder's folder from the listing it is part of, as span does, its own prefix having
// been refused (why). It gives all of them, so the join of it isn't to be split.
func (s s3Side) refusedFolder(ctx context.Context, emit func([]joinEntry) bool, why error) error {
	zap.S().Debugf("listing %q: refused, folders listed from %q instead: %v", s.root+s.q, s.root+s.parent.q, why)
	s.ownRefused.Store(true)
	s.noSplit()
	whole := *s.parent
	whole.unpicked = true
	return whole.list([]string{s.q}, "")(ctx, emit)
}

// levelOf is the prefix of the level in folder sub ("": the root's, of the names the side was asked for).
func (s s3Side) levelOf(sub string) string {
	if sub != "" {
		return s.root + sub
	}
	return s.root + s.q
}

// foldersAfter is the side's folders in the level in folder sub, after name after (the package's foldersAfter).
func (s s3Side) foldersAfter(ctx context.Context, sub, after string) ([]string, error) {
	names, err := foldersAfter(ctx, s.api, s.listing(""), s.levelOf(sub), s.root+after)
	for i := range names {
		names[i] = names[i][len(s.root):]
	}
	return names, err
}

// pick selects and counts an entry of within's: false for one the source's selection leaves out.
func (s s3Side) pick(e *joinEntry) bool {
	if s.source == nil {
		return true
	}
	if kept, _ := s.source.selectPage(append(make([]types.Object, 0, 1), e.obj)); len(kept) == 0 {
		return false
	}
	s.count(e)
	return true
}

// meets checks where two of the side's ranges meet, by their names: the second began after after, with first, and the
// first range stopped at end, after last (rangesMeet).
func (s s3Side) meets(ctx context.Context, after, first, last, end string) error {
	key := func(name string) string {
		if name == "" {
			return ""
		}
		return s.root + name
	}
	return rangesMeet(ctx, s.api, s.listing(""), s.root+after, key(first), s.root+last, key(end))
}

// ranges reports whether the side can be walked from any name: folder sub ("": the root), where all of it is, holds no
// folder, so that level, read once and shared by the ranges, is all of it. A folder would have to be walked, and its
// errors reported, once for each range that runs into it.
func (l localSide) ranges(sub string) bool {
	return !slices.ContainsFunc(l.top(sub), localEntry.isFolder)
}

// inFolder is the side in folder alone, for a join of it by key range: false if it holds a folder (ranges). Its level is
// read here, not under first's lock, so that workers read their folders at once, and kept until release, or until a walk of
// it takes it (readKept).
func (l localSide) inFolder(folder string, _ func()) (side joinSide, release func(), ok bool) {
	if l.first == nil {
		return joinSide{}, nil, false
	}
	var entries []localEntry
	if l.reached(folder) {
		entries = l.readKept(folder)
	}
	l.first.mu.Lock()
	l.first.levels[folder] = entries
	l.first.mu.Unlock()
	if slices.ContainsFunc(entries, localEntry.isFolder) {
		return joinSide{}, nil, false
	}
	return joinSide{within: l.within, pick: l.pick}, func() { l.takeTop(folder) }, true
}

// within gives the files after name after ("" for all), as s3Side.within does its keys: symbolic links and files not
// selected too, which pick leaves out.
func (l localSide) within(sub, after string, page pageHook) joinProducer {
	return func(_ context.Context, emit func([]joinEntry) bool) error {
		entries := l.top(sub)
		if after != "" {
			entries = entries[sort.Search(len(entries), func(i int) bool { return sub+entries[i].name > after }):]
		}
		for len(entries) > 0 {
			n := min(joinPage, len(entries))
			batch := make([]joinEntry, n)
			for i, e := range entries[:n] {
				batch[i] = joinEntry{name: sub + e.name, file: fileJob{info: e.info}}
			}
			entries = entries[n:]
			stop := page(batch[n-1].name, nil, false)
			if !emit(batch) || stop {
				return nil
			}
		}
		return nil
	}
}

// pick makes an entry of within's the one a walk gives: false for what a walk leaves out (entry).
func (l localSide) pick(e *joinEntry) bool {
	x, ok := l.entry("", localEntry{name: e.name, info: e.file.info})
	if ok {
		*e = x
	}
	return ok
}

// topLevel is a local side's first level, and the levels of the folders gone down into from it, each read once.
type topLevel struct {
	mu     sync.Mutex
	levels map[string][]localEntry // by folder: "" for the first level
}

// readKept is read, but of a level top has kept, that one, which is kept no longer: a folder that was considered for a
// join by key range, then left to a worker.
func (l localSide) readKept(rel string) []localEntry {
	if l.first != nil {
		l.first.mu.Lock()
		entries, ok := l.first.levels[rel]
		delete(l.first.levels, rel)
		l.first.mu.Unlock()
		if ok {
			return entries
		}
	}
	return l.read(rel)
}

// takeTop is top for the last time folder sub's level is wanted: it isn't kept for the rest of the join.
func (l localSide) takeTop(sub string) []localEntry {
	entries := l.top(sub)
	if l.first != nil {
		l.first.mu.Lock()
		defer l.first.mu.Unlock()
		delete(l.first.levels, sub)
	}
	return entries
}

// top is the side's first level (sub ""), those of its entries whose names start with q, or folder sub's: none if it isn't
// a folder here by that name (reached). It is shared: not to be changed.
func (l localSide) top(sub string) []localEntry {
	read := func() []localEntry {
		if sub != "" {
			if !l.reached(sub) {
				return nil
			}
			return l.read(sub)
		}
		return slices.DeleteFunc(l.read(""), func(e localEntry) bool { return !strings.HasPrefix(e.name, l.q) })
	}
	if l.first == nil {
		return read()
	}
	l.first.mu.Lock()
	defer l.first.mu.Unlock()
	entries, ok := l.first.levels[sub]
	if !ok {
		entries = read()
		l.first.levels[sub] = entries
	}
	return entries
}
