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
	guesses    [2][]string
}

// joinRanges is the ranges of one join, under mu.
type joinRanges struct {
	ctx context.Context

	mu     sync.Mutex
	cond   *sync.Cond   // signalled when a range may be split, or the join end
	all    []*joinRange // in order: each one's end is the next one's after
	active int          // ranges not done
	full   int          // the keys of a full page
	limit  string       // the least after with no name past it on either side ("" for none known)
	off    bool         // no more splitting: the store gave a range a name from before it (misplaced)
}

func newJoinRanges(ctx context.Context, full int) *joinRanges {
	rs := &joinRanges{ctx: ctx, all: []*joinRange{{}}, active: 1, full: max(1, full)}
	rs.cond = sync.NewCond(&rs.mu)
	return rs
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
				m.rs.misplaced(m.l, i, e.name)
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
func (rs *joinRanges) misplaced(l *joinRange, side int, name string) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.off = true
	if l.first[side] == "" {
		l.first[side] = name
	}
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
		return "", false
	}
	name := *least
	l.pos = name
	for i, n := range names {
		if n != nil && *n == name && l.last[i] != name {
			l.last[i] = name
			if l.taken[i]++; l.taken[i]%rs.full == 0 {
				rs.cond.Broadcast() // a page more may be what a split waits for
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
		rs.cond.Broadcast()
	}
	return l.end != "" && last > l.end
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

// split splits a new range off the one with the most split points left, at the middle of them; nil if none is worth it.
// As for a listing by key range (spans.split), it needs spanAfterPages pages first, and keeps the ranges that gave
// little, with those that have given nothing much yet, to spareRequests and one more for every 4 pages. rs.mu is held.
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
		for _, g := range l.guesses {
			from := sort.Search(len(g), func(i int) bool { return g[i] > l.pos })
			to := len(g)
			if upper != "" {
				to = sort.SearchStrings(g, upper)
			}
			if to-from > most {
				best, at, most = g[from+(to-from)/2], i, to-from
			}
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
	return n
}

// finish marks l done.
func (rs *joinRanges) finish(l *joinRange) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	l.done, l.guesses = true, [2][]string{}
	rs.active--
	if l.after != "" && l.first == [2]string{} && (rs.limit == "" || l.after < rs.limit) {
		rs.limit = l.after
	}
	rs.cond.Broadcast()
}

// flat reports whether the join, not worth going folder by folder (fanOut), is to go by key range: an S3 side has more
// than a page of keys, the first page's in no folder, and both sides can be listed from any name (joinSide.ranges). A sync
// bounded by --start-after or --stop-at isn't, as no such listing is (listRange).
func (j *syncJoin) flat() bool {
	if j.workers == 1 || (j.sy.sel != nil && j.sy.sel.keys.set()) {
		return false
	}
	worth := false
	for _, side := range []joinSide{j.src, j.dst} {
		worth = worth || (side.flatPage != nil && side.flatPage() > 0)
	}
	if !worth {
		return false
	}
	for _, side := range []joinSide{j.src, j.dst} {
		if side.within == nil || (side.ranges != nil && !side.ranges()) {
			return false
		}
	}
	return true
}

// joinByRange joins everything by key range, up to workers of them at once.
func (j *syncJoin) joinByRange(pair func(src, dst *joinEntry)) {
	full := 0
	for _, side := range []joinSide{j.src, j.dst} {
		if side.flatPage != nil {
			full = max(full, side.flatPage())
		}
	}
	rs := newJoinRanges(j.ctx, full)
	defer context.AfterFunc(j.ctx, func() { // idle workers wait on cond, not on ctx
		rs.mu.Lock()
		defer rs.mu.Unlock()
		rs.cond.Broadcast()
	})()
	var wg sync.WaitGroup
	for range j.workers {
		wg.Go(func() {
			for l := rs.claim(); l != nil; l = rs.claim() {
				j.joinRange(rs, l, pair)
				rs.finish(l)
			}
		})
	}
	wg.Wait()
	j.checkMeets(rs)
}

// joinRange joins range l on both sides.
func (j *syncJoin) joinRange(rs *joinRanges, l *joinRange, pair func(src, dst *joinEntry)) {
	ctx, cancel := context.WithCancel(j.ctx)
	defer cancel() // a side's listing may be a page past the range's end
	open := func(side int, of joinSide) *joinStream {
		return j.openIn(ctx, of.within(l.after, func(last string, guesses []string) bool {
			return rs.listed(l, side, last, guesses)
		}))
	}
	in := &rangeMerge{rs: rs, l: l, picks: [2]func(e *joinEntry) bool{j.src.pick, j.dst.pick}}
	j.merge(open(0, j.src), open(1, j.dst), nil, pair, nil, nil, in)
}

// checkMeets checks, once every range is joined, that on each S3 side each range stopped at the key the next one began
// with (s3Side.meets).
func (j *syncJoin) checkMeets(rs *joinRanges) {
	for i := 1; i < len(rs.all); i++ {
		l, n := rs.all[i-1], rs.all[i]
		for k, side := range []joinSide{j.src, j.dst} {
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

// pageHook is told of each page a side lists of a range (joinRanges.listed); true: the listing can stop.
type pageHook func(last string, guesses []string) bool

// flatPage is how many keys the first page of the side's listing holds, if it isn't the whole listing and they are in
// no folder; otherwise 0.
func (s s3Side) flatPage() int {
	if s.first == nil {
		return 0
	}
	return s.first.flat
}

// within lists the side's keys after name after ("" for all) in pages as they come, telling page of each, until it says
// to stop. The entries are every key's, the source's not yet selected or counted (pick).
func (s s3Side) within(after string, page pageHook) joinProducer {
	return func(ctx context.Context, emit func([]joinEntry) bool) error {
		pages := newPager(s.api, s.listing(after))
		out, err := s.resume(pages, after == "")
		for begun := false; out != nil || (err == nil && pages.more()); begun = true {
			if out == nil {
				if out, err = pages.next(ctx); err != nil {
					if after != "" && !begun {
						err = fmt.Errorf("listing a key range from a start-after: %w; --no-parallel-listing lists one page at a "+
							"time, with none", err)
					}
					break
				}
			}
			var guesses []string
			if !pages.done {
				guesses = splitGuesses(s.root+s.q, out.Contents)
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
			stop := page(last, guesses)
			if !emit(batch) || stop {
				return nil
			}
		}
		return err
	}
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

// ranges reports whether the side can be walked from any name: it holds no folder, so its first level, read once and
// shared by the ranges, is all of it. A folder would have to be walked, and its errors reported, once for each range that
// runs into it.
func (l localSide) ranges() bool { return !slices.ContainsFunc(l.top(), localEntry.isFolder) }

// within gives the files after name after ("" for all), as s3Side.within does its keys: symbolic links and files not
// selected too, which pick leaves out.
func (l localSide) within(after string, page pageHook) joinProducer {
	return func(_ context.Context, emit func([]joinEntry) bool) error {
		entries := l.top()
		if after != "" {
			entries = entries[sort.Search(len(entries), func(i int) bool { return entries[i].name > after }):]
		}
		for len(entries) > 0 {
			n := min(joinPage, len(entries))
			batch := make([]joinEntry, n)
			for i, e := range entries[:n] {
				batch[i] = joinEntry{name: e.name, file: fileJob{info: e.info}}
			}
			entries = entries[n:]
			stop := page(batch[n-1].name, nil)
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

// topLevel is a local side's first level, read once.
type topLevel struct {
	once    sync.Once
	entries []localEntry
}

// top is the side's first level, those of its entries whose names start with q. It is shared: not to be changed.
func (l localSide) top() []localEntry {
	read := func() []localEntry {
		return slices.DeleteFunc(l.read(""), func(e localEntry) bool { return !strings.HasPrefix(e.name, l.q) })
	}
	if l.first == nil {
		return read()
	}
	l.first.once.Do(func() { l.first.entries = read() })
	return l.first.entries
}
