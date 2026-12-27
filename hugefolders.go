package main

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
)

// A listing by folder (listWithFolders) whose workers help with each other's folders
// (https://github.com/sethkor/s3kor/issues/188), as a join's do (folderjoin.go): a folder of more than a page is listed as
// one key range to begin with (listspans.go), by the worker that took it, and a worker with no folder left to take splits
// a range off one still being listed. So a few huge folders keep every worker busy, not one each. Folders come first: no
// worker helps until every folder has been given out.
//
// The folder the serial listing is in can't be taken, as its keys are being given. Once every folder has been given out and
// a worker is idle, the serial listing hands over what is left of it (handOver), and jumps past it. The key
// it hands over at is the last it gave, so each key is still given once: up to that key by the serial listing, which drops
// the folder's later keys, as those of any folder taken, and after it by the folder's ranges.

// hugeFolder is one folder listed by key range, by whichever workers claim its ranges.
type hugeFolder struct {
	t     *taken
	s     *spans
	input s3.ListObjectsV2Input // lists the folder, by its own prefix
	// first is the range it begins as, from page, which pages gave.
	first *span
	page  *s3.ListObjectsV2Output
	pages *pager
	parts int // the workers on it, or about to be: folderHelp.mu guards it
}

// newHugeFolder is the folder input lists, taken as t, from page, which pages gave. pos is the last key already given of
// it ("" for none), and before how many full pages of it were. With a pos, a key out of order fails the listing, as it
// would the serial listing: it may be one given already.
func newHugeFolder(ctx context.Context, input s3.ListObjectsV2Input, t *taken, page *s3.ListObjectsV2Output, pages *pager,
	pos string, before int, notify func()) *hugeFolder {
	l := &span{owned: true, pos: pos}
	s := &spans{ctx: ctx, guess: splitGuesses, all: []*span{l}, full: len(page.Contents), owned: 1, active: 1,
		useful: before, notify: notify, strict: pos != ""}
	s.cond = sync.NewCond(&s.mu)
	return &hugeFolder{t: t, s: s, input: input, first: l, page: page, pages: pages, parts: 1}
}

// list lists range g of the folder, or, with none, the range it begins as.
func (f *hugeFolder) list(ctx context.Context, api s3.ListObjectsV2APIClient, g *span, emit func([]types.Object)) error {
	level := aws.ToString(f.input.Prefix)
	if g == nil {
		return f.s.list(ctx, api, f.input, level, f.first, f.page, f.pages, emit)
	}
	return f.s.probe(ctx, api, f.input, level, g, emit)
}

// folderHelp shares the ranges of the folders being listed among the workers with no folder left to take. Its lock is
// taken before a folder's (spans.mu), never after.
type folderHelp struct {
	// wake holds a token when there may be a range to split off, or a folder handed over. One is enough: a worker that
	// finds some puts it back for the next, and every change to a folder's ranges puts it there again.
	wake chan struct{}
	over chan struct{} // closed once nothing is left to list, nor can be

	mu       sync.Mutex
	folders  []*hugeFolder // being listed
	handed   []*hugeFolder // handed over by the serial listing, and waiting for a worker
	taking   int           // workers still taking folders, which may begin one
	helping  int           // workers listing a range
	idle     int           // workers waiting for one
	serial   bool          // the serial listing goes on, and may hand a folder over
	isClosed bool
}

func newFolderHelp(workers int) *folderHelp {
	return &folderHelp{wake: make(chan struct{}, 1), over: make(chan struct{}), taking: workers, serial: true}
}

// notify tells an idle worker that there may be something to list.
func (h *folderHelp) notify() {
	select {
	case h.wake <- struct{}{}:
	default: // one is told already
	}
}

// change makes a change to h under its lock, and ends the help if that leaves nothing to list.
func (h *folderHelp) change(f func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	f()
	if !h.serial && h.taking == 0 && h.helping == 0 && len(h.handed) == 0 && !h.isClosed {
		h.isClosed = true
		close(h.over)
	}
}

// begin adds a folder, listed by the worker that took it.
func (h *folderHelp) begin(f *hugeFolder) { h.change(func() { h.folders = append(h.folders, f) }) }

// hand adds a folder the serial listing has handed over, for an idle worker to begin.
func (h *folderHelp) hand(f *hugeFolder) {
	h.change(func() { h.handed = append(h.handed, f) })
	h.notify()
}

// hasIdle reports whether a worker is waiting for something to list.
func (h *folderHelp) hasIdle() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.idle > 0
}

// leave notes one worker done with a part of f, and reports whether f is listed: every range of it still being listed has
// a worker on it, so with none left there is no such range.
func (h *folderHelp) leave(f *hugeFolder) (listed bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if f.parts--; f.parts > 0 {
		return false
	}
	h.folders = slices.DeleteFunc(h.folders, func(g *hugeFolder) bool { return g == f })
	return true
}

// claim is something to list, if there is any: a folder handed over (g nil), or a range g split off a folder, the one with
// the fewest listings first.
func (h *folderHelp) claim() (f *hugeFolder, g *span) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.handed) > 0 {
		f, h.handed = h.handed[0], h.handed[1:]
		h.folders = append(h.folders, f)
		h.helping++
		return f, nil
	}
	slices.SortStableFunc(h.folders, func(a, b *hugeFolder) int { return a.parts - b.parts })
	for _, f := range h.folders {
		if g := f.s.claim(); g != nil {
			f.parts++
			h.helping++
			return f, g
		}
	}
	return nil, nil
}

// next waits for something to list (claim); f is nil once there is no more, or ctx has ended.
func (h *folderHelp) next(ctx context.Context) (f *hugeFolder, g *span) {
	h.change(func() { h.idle++ })
	defer h.change(func() { h.idle-- })
	for ctx.Err() == nil {
		if f, g := h.claim(); f != nil {
			h.notify()
			return f, g
		}
		select {
		case <-h.wake:
		case <-h.over:
			return nil, nil
		case <-ctx.Done():
		}
	}
	return nil, nil
}

// help lists what there is to share, until there is no more, for a worker with no folder left to take.
func (r *race) help(ctx context.Context, api s3.ListObjectsV2APIClient, emit func([]types.Object)) error {
	r.shared.change(func() { r.shared.taking-- })
	for {
		f, g := r.shared.next(ctx)
		if f == nil {
			return nil
		}
		if err := f.list(ctx, api, g, emit); err != nil {
			return err // the listing fails, so its ctx ends, which ends the others' help
		}
		r.leave(f)
		r.shared.change(func() { r.shared.helping-- })
	}
}

// leave notes a part of folder f listed, and the folder once all of it is.
func (r *race) leave(f *hugeFolder) {
	if r.shared.leave(f) {
		r.listedFolder(f.t, f.s.last(), false)
	}
}

// toHandOver is the folder the serial listing may hand over, with the last key it gave, or "". Its last pages were all in
// that folder, as many as a flat listing is split after (spanAfterPages), so there may be many more; every folder has been
// given out; and a folder's own prefix has been listed, so it is not refused (a policy on the prefix given), nor does the
// serial listing wait for the first answer to one.
func (r *race) toHandOver() (folder, seen string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.sent || r.stay || r.refused || r.owns == 0 || r.within == "" || r.pages < spanAfterPages ||
		r.taken[r.within] != nil || !canJump(r.within) {
		return "", ""
	}
	return r.within, r.seen
}

// handOver hands what is left of the folder the serial listing is in to an idle worker, if there is one, and returns where
// the serial listing goes on from, past it ("" if nothing was handed over: from its page's token, as ever).
//
// The serial listing asks for the folder's next page itself, by the folder's own prefix from the last key it gave, in place
// of its own next page. Only if that answers as it should is the folder handed over. If it fails, or gives a key out of
// order, as a store that ignores start-after does, or none at all, which may be the folder's end or a store that answers
// a start-after with nothing (rangesMeet), nothing has changed: the serial listing goes on, one page at a time (noJumps).
func (r *race) handOver(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	emit func([]types.Object)) (after string) {
	folder, seen := r.toHandOver()
	if folder == "" || !r.shared.hasIdle() {
		return ""
	}
	in := input
	in.Prefix, in.StartAfter, in.ContinuationToken = aws.String(folder), aws.String(seen), nil
	pages := newPager(api, in)
	page, err := pages.next(ctx)
	n := 0
	if err == nil {
		n = len(page.Contents)
	}
	switch {
	case err != nil:
	case n == 0:
		err = errNoKeys
	case !ascending(page.Contents, seen):
		err = errKeyOrder
	}
	if err != nil {
		r.noJumps(err)
		return ""
	}
	t := &taken{owned: true, more: pages.more(), done: !pages.more(),
		last: aws.ToString(page.Contents[n-1].Key)}
	r.mu.Lock()
	r.taken[folder] = t // only the serial listing gives this folder's keys, and it is here
	after = r.past(folder)
	r.mu.Unlock()
	if !t.more {
		emit(page.Contents)
		return after
	}
	in.StartAfter = nil // each range has its own
	r.shared.hand(newHugeFolder(ctx, in, t, page, pages, seen, spanAfterPages, r.shared.notify))
	return after
}

// ascending reports whether keys come in ascending order, all after after.
func ascending(keys []types.Object, after string) bool {
	for _, o := range keys {
		key := aws.ToString(o.Key)
		if key <= after {
			return false
		}
		after = key
	}
	return true
}

// lastChar is the greatest character there is: few keys of a folder, if any, sort after its name and this.
const lastChar = "\U0010FFFF"

// maxKeyBytes is the longest key S3 has, and so the longest start-after a store can be counted on to take.
const maxKeyBytes = 1024

// canJump reports whether the serial listing can jump past folder before it is listed: to its name and lastChar.
func canJump(folder string) bool { return len(folder)+len(lastChar) <= maxKeyBytes }

// Why there are no more jumps (noJumps), where the store answered: these, or errKeyOrder. They are only logged.
var (
	errNoKeys          = errors.New("no keys after the last one given in a huge folder")
	errJumpedToNothing = errors.New("a start-after answered with nothing, where there is more")
)

// noJumps ends the jumps past folders, and the handing over, for the rest of the listing: a listing from a start-after
// failed (why), or didn't answer as it should. Any failure counts, one that might have passed (throttling, after its
// retries) too: that costs speed, never a key.
func (r *race) noJumps(why error) {
	zap.S().Debugf("listing: no more jumps past folders: %v", why)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stay = true
}

// missing reports whether page, the answer to a jump to after, ends the listing though there is more after it: a store may
// answer a start-after with nothing at all (rangesMeet). Keys deleted since are taken for that too, and so is a jump past a
// level that wasn't read in full, whose end isn't known: either costs requests only.
func (r *race) missing(page *s3.ListObjectsV2Output, after string) bool {
	if len(page.Contents) > 0 || aws.ToBool(page.IsTruncated) {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.beside || !r.whole || r.greatest > after
}

// past is where the serial listing goes on from after folder, one taken: past it and the folders taken right after it, each
// if it is listed, or, once every folder has been given out, if it has more than a page. Those are listed in full by their
// own listings, or the whole listing fails, so paging through them would only drop their keys. "" if that is no further
// than it has got, or there are to be no jumps. r.mu is held.
func (r *race) past(folder string) (after string) {
	if r.stay {
		return ""
	}
	for f := folder; f != ""; f = r.next[f] {
		t := r.taken[f]
		if t == nil {
			break
		}
		if t.done {
			after = max(after, t.last)
		} else if r.sent && t.owned && t.more && canJump(f) {
			after = max(after, f+lastChar) // a key of it after that is dropped (sift)
		} else {
			break
		}
	}
	if after <= r.seen {
		return ""
	}
	return after
}
