package main

import (
	"context"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
)

// Listing by several key ranges at once, and printing in key order (ls; https://github.com/sethkor/s3kor/issues/425).
//
// The ranges are those of listspans.go, with its invariant: each key is in exactly one owned range, and the ranges are in
// key order. So printing each range whole, after the one before it, prints the keys in order, and a range listed ahead of
// its turn waits in memory. What differs is who lists what:
//
//   - A worker takes one page at a time, not a range to its end, and always the earliest there is to list: the next page
//     of the first range that no worker is on, or a new range about nearPages after the start of one. So the pages held are
//     those printed soon. Ranges far ahead, listed in full, would fill the memory allowed, and leave everything before
//     them to be listed one page after another.
//   - Only a worker with nothing of that to do splits as listspans.go does, in the middle of what is left, which gets a
//     listing of a few pages over soonest.
//   - Once maxHeldBytes of lines wait, only the first range goes on, and only while it has none waiting itself. So a reader
//     that has stopped reading stops the listing. A range that isn't the first stops at its share of that.
//   - A range that fails ends the output where it failed, once the ranges before it are printed: what is printed is what
//     listing one page at a time prints before the same failure, never keys with a gap in them.
//
// It takes any listing of more than spanAfterPages pages, whatever its folders: the lines are in key order, so there is no
// order for a listing by folder (listWithFolders) to give up.

// maxHeldBytes is how many bytes of lines may wait for their turn to be printed before the ranges ahead stop. Each
// request in flight then may still add its page. About 270 pages of 1,000 keys of 60 characters.
const maxHeldBytes = 16 << 20

// maxRangeBytes is how many of them may be one range's, unless it is the first.
const maxRangeBytes = maxHeldBytes / listWorkers

// nearPages is how many pages a new range should start after the one before it. A range's last request gives little, so
// shorter ones would soon use up the requests that may (spareRequests, and one for every 4 pages), and longer ones would
// need more pages held for the workers to have one each.
const nearPages = 8

// openGuesses is how many guesses may be in flight past the last range, where nothing says yet how far the keys go, for each
// range there has been. With no limit, the guesses past the last key of a listing of a few dozen pages use up all the
// requests that may be spare, and its ranges can't be split any more.
const openGuesses = 2

// A lookup of folders is one request for each level a listing goes through: at most maxFolderLookups to begin with, and one
// more for every lookupPages pages listed.
const lookupPages = 4

// orderedList is one listing in key order. Its spans' mu guards it all.
type orderedList struct {
	s      *spans
	ranges map[*span]*orderedRange
	held   int  // the bytes of every range's lines not yet written
	over   bool // everything is printed, or the listing has failed
	// placing is how many pages have come whose range hasn't its new points yet (place). Until there are none, no guess is
	// begun: the workers with nothing to do wake as soon as a range moves on, and would split at what the page before
	// gave, or, where a new range has just begun, somewhere else.
	placing int

	// folders is the folders found, sorted: starts for ranges, each with keys right after it (lookup). looked is the levels
	// looked in, or nil once a lookup has failed: the next would most likely fail too.
	folders []string
	looked  map[string]bool
	// passed is how many folders the ranges have come to the end of: with the pages listed, how big one is.
	passed int

	ctx       context.Context
	api, side s3.ListObjectsV2APIClient // the first range's, and the others' (sidePool)
	input     s3.ListObjectsV2Input
	level     string
	render    func([]types.Object) lsPage
	look      func(level, after string) // starts a lookup
}

// orderedRange is what an ordered listing keeps of a span.
type orderedRange struct {
	pages  *pager       // its listing, from the page after the last one taken
	busy   bool         // a worker has its next page in flight
	wait   []lsPage     // listed, and not yet printed
	held   int          // their bytes, and those being written
	points []splitPoint // where the rest of it might be split, from its last page
	folder string       // the folder its last key is in
	ended  bool         // listed to its end, and where it meets the next one checked (spans.joined)
	err    error        // why it goes no further
}

// listOrdered lists input's prefix from first, its first page, with up to workers listings at once beside the first
// range's, and gives put the pages render makes of their keys, in key order, from one goroutine. level is the prefix.
// It returns the listing's failure, or put's, or ctx's error.
func listOrdered(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	first *s3.ListObjectsV2Output, workers int, level string, render func([]types.Object) lsPage, put func(lsPage) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	serial := &span{owned: true}
	s := &spans{ctx: ctx, all: []*span{serial}, full: len(first.Contents), owned: 1, active: 1}
	s.cond = sync.NewCond(&s.mu)
	in := input
	in.ContinuationToken = first.NextContinuationToken
	o := &orderedList{s: s, ranges: map[*span]*orderedRange{serial: {pages: newPager(api, in), busy: true}}, placing: 1,
		looked: map[string]bool{}, ctx: ctx, api: api, side: sidePool(api), input: input, level: level, render: render}
	var wg sync.WaitGroup
	o.look = func(level, after string) { wg.Go(func() { o.lookup(level, after) }) }
	defer context.AfterFunc(ctx, func() { // workers and the printer wait on cond, not on ctx
		s.mu.Lock()
		defer s.mu.Unlock()
		s.cond.Broadcast()
	})()

	o.took(serial, first)
	for range workers + 1 {
		wg.Go(o.work)
	}
	err := o.print(put)
	cancel() // requests past a failure, or a lookup nothing waits for
	wg.Wait()
	return err
}

// lookup finds the folders of level after key after, a page of them. The names a level with more leaves out are found by a
// range that gets that far, or split at guesses.
func (o *orderedList) lookup(level, after string) {
	in := o.input
	in.Prefix, in.Delimiter, in.StartAfter = aws.String(level), aws.String("/"), aws.String(after)
	page, err := o.side.ListObjectsV2(o.ctx, &in)
	o.s.mu.Lock()
	defer o.s.mu.Unlock()
	if err != nil {
		if o.ctx.Err() == nil {
			zap.S().Debugf("listing: no more key ranges split at folders: listing %q with a delimiter: %v", level, err)
		}
		o.looked = nil
		return
	}
	if len(o.s.all) > 0 { // those listed past are no use any more
		o.folders = between(o.folders, o.s.all[0].pos, "")
	}
	for _, cp := range page.CommonPrefixes {
		if name := aws.ToString(cp.Prefix); name > after && strings.HasPrefix(name, level) {
			o.folders = append(o.folders, name)
		}
	}
	slices.Sort(o.folders)
	o.folders = slices.Compact(o.folders)
	o.s.changed()
}

// levels is the levels to look for folders in after key: the one that holds the folder key is in, and those above it down
// to the listing's prefix, that haven't been looked in. s.mu is held.
func (o *orderedList) levels(key string) []string {
	var levels []string
	level := key[:strings.LastIndexByte(key, '/')+1]
	for len(level) > len(o.level) && o.looked != nil && len(o.looked) < maxFolderLookups+o.s.useful/lookupPages {
		// Above it: to the / before, or to the prefix, which may end within a name.
		level = level[:max(strings.LastIndexByte(level[:len(level)-1], '/')+1, len(o.level))]
		if !o.looked[level] {
			o.looked[level] = true
			levels = append(levels, level)
		}
	}
	return levels
}

// work lists pages until there are none left to list.
func (o *orderedList) work() {
	for l, r := o.next(); l != nil; l, r = o.next() {
		api, guess := o.side, r.pages == nil
		if l.start == "" {
			api = o.api
		}
		ctx := o.ctx
		if guess {
			in := o.input
			in.StartAfter = aws.String(l.start)
			r.pages, ctx = newPager(api, in), l.ctx // cancelled if a range before it gets past its start first
		}
		page, err := r.pages.next(ctx)
		o.s.mu.Lock()
		o.placing++
		o.s.mu.Unlock()
		if guess {
			owned := o.s.own(l, page, err)
			l.stop()
			if !owned {
				o.place(l, nil)
				continue
			}
		}
		if err != nil {
			o.place(l, nil)
			o.note(l, orderedPage{err: err})
			continue
		}
		o.took(l, page)
	}
}

// place gives range l, whose page has come, the points its rest might be split at, or drops l if it is a guess given back.
func (o *orderedList) place(l *span, points []splitPoint) {
	o.s.mu.Lock()
	defer o.s.mu.Unlock()
	if l.owned {
		o.ranges[l].points = points
	} else {
		delete(o.ranges, l)
	}
	o.placing--
	o.s.changed()
}

// next waits for a page worth listing and claims it: range l's next, or the first of a guess, whose r has no pages yet. l is
// nil once there is no more to list.
func (o *orderedList) next() (l *span, r *orderedRange) {
	o.s.mu.Lock()
	defer o.s.mu.Unlock()
	for !o.over && o.ctx.Err() == nil {
		if l, r := o.claim(); l != nil {
			return l, r
		}
		o.s.cond.Wait()
	}
	return nil, nil
}

// claim is the earliest page to list, if there is one. s.mu is held.
func (o *orderedList) claim() (*span, *orderedRange) {
	s := o.s
	room := o.held < maxHeldBytes
	spare := spareRequests + s.useful/4
	if len(o.folders) > 0 {
		spare += provenSpare
	}
	split := room && o.placing == 0 && !s.off && s.useful >= spanAfterPages && s.probing+s.wasted < spare
	begin := func(start string) (*span, *orderedRange) {
		g, r := s.beginAt(start), &orderedRange{busy: true}
		o.ranges[g] = r
		return g, r
	}
	middle, most := "", 0
	for i, l := range s.all {
		if !l.owned {
			continue
		}
		r := o.ranges[l]
		if r.err != nil {
			break // nothing after it is printed
		}
		if !l.done && !r.busy && (room && (i == 0 || r.held < maxRangeBytes) || i == 0 && r.held == 0) {
			r.busy = true
			return l, r
		}
		if l.done || !split {
			continue
		}
		upper, inFlight := s.left(i)
		folders := between(o.folders, l.pos, upper)
		if upper == "" && len(inFlight) >= openGuesses*s.owned {
			if len(folders) == 0 {
				continue
			}
		} else if start := o.near(r, folders, l.pos, upper, inFlight); start != "" {
			return begin(start)
		}
		at, n := longestRun(folders, "", inFlight)
		if n == 0 {
			keys := make([]string, len(r.points))
			for i, p := range r.points {
				keys[i] = p.key
			}
			at, n = longestRun(between(keys, l.pos, upper), "", inFlight)
		}
		if n > most {
			middle, most = at, n
		}
	}
	// What is that far ahead waits longest, so it may have only half the memory.
	if most > 0 && o.held < maxHeldBytes/2 {
		return begin(middle)
	}
	return nil, nil
}

// near is a start about nearPages after the last guess in flight in what is left of range r, or, with none, after pos, the
// last key listed: "" if there is none before upper. folders is the folders there. Past the end of the folder pos is in,
// every guess comes to the next folder's start. So with folders to start at, a guess is used only before the first of them,
// only if it is nearer than folders have ended so far, and only one at a time: the next is at a folder. s.mu is held.
func (o *orderedList) near(r *orderedRange, folders []string, pos, upper string, inFlight []*span) string {
	guessed := len(inFlight) > 0
	if guessed {
		pos = max(pos, inFlight[len(inFlight)-1].start)
		folders = between(folders, pos, "")
	}
	size := float64(o.s.useful) / float64(o.passed+1) // a folder's pages
	if len(folders) > 0 {
		upper = folders[0]
	}
	from := 0.0
	for _, p := range r.points {
		switch {
		case p.key <= pos:
			from = p.pages
		case upper != "" && p.key >= upper:
		case p.pages-from >= nearPages && (len(folders) == 0 || !guessed && (o.passed == 0 || p.pages < size)):
			return p.key
		}
	}
	if n := max(1, int(math.Ceil(nearPages/size))); n <= len(folders) {
		return folders[n-1]
	}
	return ""
}

// between is those of points, sorted, after from and before upper ("" for no bound).
func between(points []string, from, upper string) []string {
	lo, found := slices.BinarySearch(points, from)
	if found {
		lo++
	}
	hi := len(points)
	if upper != "" {
		hi, _ = slices.BinarySearch(points, upper)
	}
	return points[min(lo, hi):hi]
}

// took takes the page of l just listed: its keys up to the next range, as lines.
func (o *orderedList) took(l *span, page *s3.ListObjectsV2Output) {
	more := aws.ToBool(page.IsTruncated)
	give, next, end, err := o.s.pass(l, page.Contents, more, nil)
	t := orderedPage{ended: err == nil && (next != nil || !more), err: err}
	var points []splitPoint
	if n := len(give); n > 0 { // before render, which filters the page in place
		t.last = aws.ToString(give[n-1].Key)
		t.passed, t.folders = o.foldersIn(give, t.last, end)
		if !t.ended {
			points = splitPoints(o.level, give)
		}
	}
	o.place(l, points)
	if len(give) > 0 {
		t.lines = o.render(give)
	}
	if next != nil {
		t.err = o.s.joined(o.ctx, o.side, o.input, l, next, end)
	}
	o.note(l, t)
}

// foldersIn is how many folders keys, a page's, come to the end of, and how many they are in: those of the level that holds
// the folder that last, the last of them, is in (0 if it is in none). end is the key after them, if it is the next range's.
func (o *orderedList) foldersIn(keys []types.Object, last, end string) (passed, folders int) {
	folder := o.folderOf(last)
	if folder == "" {
		return 0, 0
	}
	level := folder[:max(strings.LastIndexByte(folder[:len(folder)-1], '/')+1, len(o.level))]
	folders = firstLevelFolders(keys, level, len(keys))
	passed = folders - 1
	if end != "" && !strings.HasPrefix(end, folder) {
		passed++
	}
	return passed, folders
}

// folderOf is the folder key is in, or "" for one in none below the listing's prefix.
func (o *orderedList) folderOf(key string) string {
	if i := strings.LastIndexByte(key, '/') + 1; i > len(o.level) {
		return key[:i]
	}
	return ""
}

// orderedPage is what a page listed comes to: its lines, whether its range has ended with it, or why it goes no further.
type orderedPage struct {
	lines           lsPage
	last            string // its last key, "" for none
	passed, folders int    // foldersIn
	ended           bool
	err             error
}

// note adds a page to range l.
func (o *orderedList) note(l *span, p orderedPage) {
	s := o.s
	s.mu.Lock()
	defer s.mu.Unlock()
	r := o.ranges[l]
	r.busy, r.ended, r.err = false, p.ended && p.err == nil, p.err
	if n := len(p.lines.text); n > 0 {
		r.wait = append(r.wait, p.lines)
		r.held += n
		o.held += n
	}
	if p.last != "" {
		folder := o.folderOf(p.last)
		if r.folder != "" && r.folder != folder {
			p.passed++
		}
		r.folder = folder
		o.passed += p.passed
	}
	if !p.ended && p.err == nil && !s.off && p.folders > 0 && p.folders <= maxFanOutFolders { // big enough to split at
		for _, level := range o.levels(p.last) {
			o.look(level, p.last)
		}
	}
	s.changed()
}

// print gives put each range's pages, a range after the one before it, until all are printed, one has failed, put fails
// or ctx ends.
func (o *orderedList) print(put func(lsPage) error) error {
	s := o.s
	s.mu.Lock()
	defer s.mu.Unlock()
	defer func() {
		o.over = true
		s.changed()
	}()
	for len(s.all) > 0 {
		if err := o.ctx.Err(); err != nil {
			return err
		}
		// The first range is never a guess: those before the next range are given back once the first is done (spans.pass).
		r := o.ranges[s.all[0]]
		switch {
		case len(r.wait) > 0:
			p := r.wait[0]
			r.wait[0] = lsPage{} // printed: not kept by the array behind wait
			r.wait = r.wait[1:]
			s.mu.Unlock()
			err := put(p)
			s.mu.Lock()
			if err != nil {
				return err
			}
			r.held -= len(p.text)
			o.held -= len(p.text)
			s.changed()
		case r.err != nil:
			return r.err
		case r.ended:
			delete(o.ranges, s.all[0])
			s.all = slices.Delete(s.all, 0, 1)
			s.changed()
		default:
			s.cond.Wait()
		}
	}
	return nil
}
