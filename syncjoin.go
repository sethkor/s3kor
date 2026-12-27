package main

// sync's merge-join (https://github.com/sethkor/s3kor/issues/211): the source and the destination are listed in key
// order and compared as they come, a first-level folder at a time, rather than the whole destination being held in
// a map (destMap) first. Each side's first level (its loose keys and folders) is read once, the two merged by name;
// each folder on either side is then given to one of up to listWorkers workers (fewer with a lower -c), which lists it
// on both sides, a page at a time. A worker with no folder left to take helps with another's (folderjoin.go). Memory is
// then about the workers' pages, not the destination's size.
// Where a side has thousands of keys in no folder, the workers join a range of names each instead (joinranges.go).
//
// What isn't joined takes the map path, as before: a directory bucket on either side (its listings aren't in key
// order), a local source that isn't a folder, the keys an S3 to S3 copy renames out of order (joinKey drops a "/"
// that starts what is below the source), and --no-merge-join, for a store that doesn't list keys in order.
//
// What --delete and compare need of the destination is still held, but only what the source doesn't have:
// destOnly puts those entries in destMap, and deleteCandidates reads them as it reads the whole map. Of the source,
// a local destination's --delete holds only the paths of the keys it found no file for (seen), and folds their case:
// a source key that has a file of exactly its name is never folded, on the map path either (deleteCandidates).

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
)

// joinPage is about one listing page: the most entries a local side hands on at once.
const joinPage = 1000

// joinEntry is a key or file of one side, by its name below that side's root.
type joinEntry struct {
	name   string      // below the side's root; a folder's ends in "/"
	folder bool        // a first-level folder (a level's listing only)
	ods    objDateSize // the destination's modification time and size
	obj    types.Object
	file   fileJob
	// uncounted marks a source entry of a level listing, counted as found only when the level's merge reaches it:
	// the listing reads ahead, and a tail lists again what it read past the tail's folder.
	uncounted bool
}

// joinProducer lists a side's entries in name order, a batch at a time, to emit, until emit returns false.
type joinProducer func(ctx context.Context, emit func([]joinEntry) bool) error

// joinSide is one side of a join.
type joinSide struct {
	level func(sub string) joinProducer // a level: the first ("") or folder sub's, its loose entries and folders
	// count counts a source entry marked uncounted as found (nil: the destination's side).
	count func(e *joinEntry)
	// tail lists everything from folder from (its keys and the level's after it, loose ones too) to the listing's end.
	tail func(from string) joinProducer
	// listable, where set, reports whether folder sub's own prefix may be listed: a role may allow only the prefix
	// asked for, as PR 194's listing found (refused). The join then lists sub with the others, not as a level.
	listable func(ctx context.Context, sub string) bool
	// bigFolders, where set, lists the side's first page and reports whether its folders are worth a listing each
	// (fewBigFolders).
	bigFolders func(ctx context.Context) (bool, error)
	span       func(folders []string) joinProducer // the entries of the given folders, in the union's order
	// misses, where set, reports whether folder is wholly outside the side's key range, so that span has nothing of it.
	misses func(folder string) bool
	ahead  int // how many folders a serial walk of a local side reads ahead at once (localSide.ahead)
	// For a join by key range (joinranges.go):

	// flatPage, set for an S3 side, is how many keys its first page holds, if they are in no folder below folder sub ("":
	// the root) and more follow; otherwise 0. byFolder says that page is worth joining by the folders below sub instead.
	// Asked once bigFolders has listed that page, and before a listing starts from it.
	flatPage func(sub string) (keys int, byFolder bool)
	// ranges, where set, reports whether the side can be listed from any name, all it holds being in folder sub.
	ranges func(sub string) bool
	// within is the entries after a name, for pick to select, where all the side holds is in folder sub.
	within func(sub, after string, page pageHook) joinProducer
	// foldersAfter, set for an S3 side, is its folders in the level in folder sub after a name, to split ranges at. Only
	// such a side tells its pageHook that a page ran into a folder.
	foldersAfter func(ctx context.Context, sub, after string) ([]string, error)
	// inFolder, where set, is the side in one of its folders alone, for a join of that by key range (folderjoin.go): its
	// within, pick and meets. ok is false if it can't be listed from any name. The side calls noSplit if that
	// turns out so once its listing has begun. release, where set, is to be called once the folder is joined.
	inFolder func(folder string, noSplit func()) (side joinSide, release func(), ok bool)
	// pageKeys, set for an S3 side, is how many keys a page of its listing holds; 0 if not known.
	pageKeys func() int
	// pick selects and counts an entry within gave, once it is known to be the range's; false: it is left out.
	pick func(e *joinEntry) bool
	// meets, set for an S3 side, checks where two ranges meet.
	meets func(ctx context.Context, after, first, last, end string) error

	fail func(err error) // records the side's failure
}

// syncJoin joins a sync's source and destination.
type syncJoin struct {
	sy       *BucketSyncer
	ctx      context.Context
	cancel   context.CancelFunc
	src, dst joinSide
	workers  int
	// destKey is the destination's name for a name: a key, or a local path below the destination folder with /
	// between folders, as destMap keys them.
	destKey func(name string) string
	// srcKey is the name the copy gives a source entry at the destination, which must be destKey(entry.name).
	srcKey func(e *joinEntry) string
	// unmatched, where set, records a source entry the destination has no entry of its name for (seen).
	unmatched func(e *joinEntry)
	scope     string

	mu      sync.Mutex     // destMap and seen
	streams sync.WaitGroup // every producer, and lookup of folders to split ranges at: run returns once they have ended
	failed  atomic.Bool
	listed  atomic.Int64 // folders joined
	small   atomic.Int64 // of those, the ones with under smallFolderKeys entries
}

// newJoin is the sync's join, or nil when it takes the map path. onLink is told of each symbolic link in a local
// source that isn't followed, as walkSource tells it.
func (sy *BucketSyncer) newJoin(onLink func(string)) *syncJoin {
	if sy.noJoin {
		return nil
	}
	if (sy.source.Scheme == "s3" && isDirectoryBucket(sy.source.Host)) ||
		(sy.dest.Scheme == "s3" && isDirectoryBucket(sy.dest.Host)) {
		return nil
	}
	j := &syncJoin{sy: sy, workers: max(1, min(listWorkers, sy.concurrent())), scope: sy.deleteScope()}
	if sy.serialListing {
		j.workers = 1 // --no-parallel-listing: serially, as with -c 1 (fanOut)
	}
	switch {
	case sy.source.Scheme == "s3" && sy.dest.Scheme == "s3":
		src, ok := sy.s3SourceSide()
		if !ok {
			return nil
		}
		destRoot, ok := mappedRoot(src.root, sy.s3DestKey)
		if !ok || (strings.HasPrefix(src.root+"/", src.root+src.q) && sy.renamesOutOfOrder(src.root)) {
			return nil
		}
		j.src = src.side(sy.srcLister)
		j.dst = s3Side{api: sy.destLister.svc, bucket: sy.dest.Host, root: destRoot, q: src.q,
			ranged: sy.destRange(src.root, destRoot)}.side(sy.destLister)
		j.destKey = func(name string) string { return destRoot + name }
		j.srcKey = func(e *joinEntry) string { return sy.s3DestKey(aws.ToString(e.obj.Key)) }
	case sy.dest.Scheme == "s3": // from a local folder
		if info, err := sy.sourceInfo(); err != nil || !info.IsDir() {
			return nil
		}
		destRoot, ok := mappedRoot("", func(name string) string {
			_, key := sy.uploadPaths(fileJob{path: filepath.FromSlash(name)})
			return key
		})
		if !ok {
			return nil
		}
		j.src = localSide{sy: sy, root: sy.source.Path, source: true, follow: sy.links.follow, onLink: onLink,
			ahead: min(aheadWorkers, j.workers)}.side()
		j.dst = s3Side{api: sy.destLister.svc, bucket: sy.dest.Host, root: destRoot,
			ranged: sy.destRange("", destRoot)}.side(sy.destLister)
		j.destKey = func(name string) string { return destRoot + name }
		j.srcKey = func(e *joinEntry) string {
			_, key := sy.uploadPaths(e.file)
			return key
		}
	default: // to a local folder: a download keeps the key's whole path below it
		src, ok := sy.s3SourceSide()
		if !ok {
			return nil
		}
		if rel, ok := sy.localRel(src.root + "x"); !ok || rel != src.root+"x" {
			return nil // the root's own path isn't its key's: the map path matches as it can
		}
		if info, err := os.Lstat(sy.dest.Path); err == nil && info.Mode()&os.ModeSymlink != 0 {
			return nil
		}
		root := filepath.Join(sy.dest.Path, filepath.FromSlash(src.root))
		if _, err := os.Lstat(root); src.root != "" && err == nil && !linkedBelow(sy.dest.Path, src.root) &&
			!(localSide{root: sy.dest.Path}).reached(src.root) {
			// The folder is here spelled otherwise (P/ for the source's p/, on a file system that ignores case): the
			// join would walk it under the source's spelling, as it won't a folder below (reached).
			return nil
		}
		j.src = src.side(sy.srcLister)
		j.dst = localSide{sy: sy, root: root, q: src.q,
			missing: linkedBelow(sy.dest.Path, src.root), ahead: min(aheadWorkers, j.workers)}.side()
		j.destKey = func(name string) string { return src.root + name }
		j.srcKey = func(e *joinEntry) string { return aws.ToString(e.obj.Key) }
		if sy.seen != nil {
			j.unmatched = func(e *joinEntry) {
				if rel, ok := sy.localRel(aws.ToString(e.obj.Key)); ok {
					j.mu.Lock()
					sy.sawSource(rel)
					j.mu.Unlock()
				}
			}
		}
	}
	base := context.Background()
	if sy.srcLister != nil && sy.srcLister.ctx != nil {
		base = sy.srcLister.ctx // stop() stops the join too
	}
	j.ctx, j.cancel = context.WithCancel(base)
	return j
}

// concurrent is the sync's -c, which caps its listings and deletes. A server-side sync's own semaphore holds many times
// that (serverSideCopies), for its copies alone, so the S3 source's lister says what -c is.
func (sy *BucketSyncer) concurrent() int {
	if sy.srcLister != nil {
		return sy.srcLister.threads
	}
	return cap(sy.threads)
}

// destRange is the source's key range as the S3 destination's keys, to bound its listings by: the destination's keys
// outside it are never compared, nor deleted (selectedAtDest). srcRoot and destRoot are the two sides' roots; a local
// source's is "", as its range is of paths below its folder. nil: no range.
func (sy *BucketSyncer) destRange(srcRoot, destRoot string) *selection {
	if sy.sel == nil || !sy.sel.keys.set() {
		return nil
	}
	return &selection{keys: sy.sel.keys.rebase(srcRoot, destRoot)}
}

// mappedRoot is the destination's root for a source root: rename maps root+name to it plus name for any name, a
// constant prefix, so keys keep their order. false if it doesn't.
func mappedRoot(root string, rename func(string) string) (string, bool) {
	const probe = "x"
	destRoot, ok := strings.CutSuffix(rename(root+probe), probe)
	return destRoot, ok && rename(root+"y/z") == destRoot+"y/z"
}

// renamesOutOfOrder reports whether the S3 to S3 source has a key just below root that starts with "/": joinKey drops
// that "/", which moves the key out of order among the destination's (and can give two source keys one name). One
// request finds out; one that fails takes the map path too, which reports the failure.
func (sy *BucketSyncer) renamesOutOfOrder(root string) bool {
	out, err := sy.srcLister.svc.ListObjectsV2(sy.srcLister.ctx, &s3.ListObjectsV2Input{Bucket: aws.String(sy.source.Host),
		Prefix: aws.String(root + "/"), MaxKeys: aws.Int32(1)})
	return err != nil || len(out.Contents) > 0
}

// linkedBelow reports whether a folder from dir down to dir/rel is a symbolic link (or a Windows junction): the map
// path's walk doesn't go into one, so the join takes what is below it as missing too.
func linkedBelow(dir, rel string) bool {
	for _, part := range strings.Split(strings.TrimSuffix(rel, "/"), "/") {
		if part == "" {
			continue
		}
		dir = filepath.Join(dir, part)
		info, err := os.Lstat(dir)
		if err != nil {
			return false // missing: an empty side anyway
		}
		if info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 {
			return true
		}
	}
	return false
}

// s3SourceSide is the S3 source's side: its root (the listing prefix up to its last "/") and q (the rest, which a
// first-level name starts with). Its key range bounds its listings, except for --delete to a local folder, whose
// listing has every key (listObjects says why).
func (sy *BucketSyncer) s3SourceSide() (s3Side, bool) {
	bl := sy.srcLister
	if bl == nil || bl.versionID != "" || bl.onlyKey != "" {
		return s3Side{}, false
	}
	prefix := bl.sel.listPrefix(bl.source)
	root := prefix[:strings.LastIndex(prefix, "/")+1]
	s := s3Side{api: bl.svc, bucket: sy.source.Host, root: root, q: prefix[len(root):], source: bl,
		countBytes: sy.dest.Scheme == "s3"}
	if bl.onExcluded == nil {
		s.ranged = bl.sel
	}
	s.found = sy.rep.found
	return s, true
}

// run joins the two sides, calling pair for each source entry with the destination's entry of its name, nil if it
// has none, from up to workers goroutines at once.
func (j *syncJoin) run(pair func(src, dst *joinEntry)) {
	if !j.fanOut() {
		if j.flat("") {
			j.joinByRange("", pair)
		} else {
			j.joinRun(nil, pair) // everything, one page at a time on each side
		}
		j.cancel()
		j.streams.Wait()
		return
	}
	j.joinFolders(pair)
	j.cancel()
	j.streams.Wait()
}

// listable reports whether both sides may list folder sub's own prefix (joinSide.listable).
func (j *syncJoin) listable(sub string) bool {
	for _, side := range []joinSide{j.src, j.dst} {
		if side.listable != nil && !side.listable(j.ctx, sub) {
			return false
		}
	}
	return true
}

// fanOut reports whether the join goes folder by folder, as PR 194's listing decides it: an S3 side's first page is
// truncated and falls in few folders, so they are big enough to list one at a time. Otherwise (small folders, or few
// keys) it joins everything serially, or by key range (flat), which takes fewer requests: a folder's listing costs a request however few keys
// it has. A first page that fails goes folder by folder, whose listings report the failure.
// With one worker (-c 1, --no-parallel-listing) it is always serial: folder by folder would only cost more requests.
func (j *syncJoin) fanOut() bool {
	if j.workers == 1 {
		return false
	}
	var wg sync.WaitGroup
	var big [2]bool
	for i, side := range []joinSide{j.src, j.dst} { // both at once: each is a full page's listing
		if side.bigFolders == nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			b, err := side.bigFolders(j.ctx)
			big[i] = err != nil || b
		}()
	}
	wg.Wait()
	return big[0] || big[1]
}

// open starts produce in a goroutine, checking that its names ascend.
func (j *syncJoin) open(produce joinProducer) *joinStream { return j.openIn(j.ctx, produce) }

// openIn is open, for a stream that ends with ctx, one of j.ctx's.
func (j *syncJoin) openIn(ctx context.Context, produce joinProducer) *joinStream {
	s := &joinStream{ch: make(chan []joinEntry)}
	j.streams.Add(1)
	go func() {
		defer j.streams.Done()
		defer close(s.ch)
		last, first, stopped := "", true, false
		err := produce(ctx, func(batch []joinEntry) bool {
			for _, e := range batch {
				if !first && e.name <= last {
					s.err = fmt.Errorf("%w: %q after %q", errKeyOrder, e.name, last)
					stopped = true
					return false
				}
				first, last = false, e.name
			}
			select {
			case s.ch <- batch:
				return true
			case <-ctx.Done():
				stopped = true
				return false
			}
		})
		if s.err == nil {
			s.err = err
		}
		if s.err == nil && stopped {
			s.err = ctx.Err()
		}
	}()
	return s
}

// joinStream is a side's entries as its producer lists them. err, once the stream has ended, says why it ended
// early: nil if it listed everything.
type joinStream struct {
	ch     chan []joinEntry
	buf    []joinEntry
	err    error
	picked bool // buf[0] is taken for its range and selected (rangeMerge)
}

// peek is the stream's next entry, nil at its end.
func (s *joinStream) peek() *joinEntry {
	for len(s.buf) == 0 {
		b, ok := <-s.ch
		if !ok {
			return nil
		}
		s.buf = b
	}
	return &s.buf[0]
}

func (s *joinStream) pop() {
	s.buf[0] = joinEntry{} // the entry's object can go now, before the rest of its page
	s.buf = s.buf[1:]
	s.picked = false
}

// joinLevel merges the sides' first levels: a loose key or file is joined here, and each folder either side has
// goes to a worker, until the folders joined have proved mostly small: then the rest of the level, from the next
// folder on, goes to one worker's serial listing (a tail), as PR 194's listing stays serial for such a layout. A level of a single folder and nothing else is gone down into,
// up to maxDescend levels, so that there are folders for the workers to share (as PR 194's listing goes down), or until
// one is flat: then everything is joined by key range (joinranges.go).
// send gives work to a worker: false if the join has stopped.
func (j *syncJoin) joinLevel(send func(joinWork) bool, pair func(src, dst *joinEntry)) {
	var run []string
	flush := func() bool {
		if len(run) == 0 {
			return true
		}
		w := joinWork{folders: run}
		run = nil
		return send(w)
	}
	// tail is the folder from which the rest of the level goes to one serial listing, once the folders have proved
	// small: each folder's listing costs a request a side, where a serial listing has hundreds of them in a page.
	var tail string
	add := func(name string) bool {
		if j.mostlySmall() {
			tail = name
			return false // stops the level's listing here
		}
		run = append(run, name)
		return flush()
	}
	for sub, depth := "", 0; ; depth++ {
		// held is the level's first folder, kept back while it may be the level's only entry; alone marks it so.
		held, alone := "", true
		folder := func(name string) bool {
			if held == "" && alone && depth < maxDescend {
				held = name
				return true
			}
			if held != "" {
				h := held
				held = ""
				if !add(h) {
					return false
				}
			}
			alone = false
			return add(name)
		}
		loose := func() { alone = false }
		if !j.merge(j.open(j.src.level(sub)), j.open(j.dst.level(sub)), folder, pair, nil, loose, nil) {
			if tail != "" && j.ctx.Err() == nil && flush() {
				send(joinWork{tail: tail}) // the level's streams, left part way, end with the join
			}
			return
		}
		if held == "" {
			break
		}
		if alone && j.flat(held) {
			j.joinByRange(held, pair)
			return
		}
		if !alone || !j.listable(held) {
			if !add(held) {
				if tail != "" && flush() {
					send(joinWork{tail: tail})
				}
				return
			}
			break
		}
		sub = held // the level's only folder: its own level next
	}
	flush()
}

// joinWork is a worker's job: a run of folders, or the tail of a level from folder tail on.
type joinWork struct {
	folders []string
	tail    string
}

// joinTail joins everything from folder from to the end of the listing, serially.
func (j *syncJoin) joinTail(from string, pair func(src, dst *joinEntry)) {
	if j.ctx.Err() != nil {
		return
	}
	j.merge(j.open(j.src.tail(from)), j.open(j.dst.tail(from)), nil, pair, nil, nil, nil)
}

// joinRun joins the given folders on both sides; nil: everything, serially.
func (j *syncJoin) joinRun(folders []string, pair func(src, dst *joinEntry)) {
	if j.ctx.Err() != nil {
		return
	}
	var entries int64
	j.merge(j.open(j.src.span(folders)), j.open(j.dst.span(folders)), nil, pair, &entries, nil, nil)
	// A local source's level gives the folders outside the key range too. They join as empty, which says nothing of the
	// size of those in it, so they aren't judged.
	judged := int64(len(folders))
	for _, f := range folders {
		if j.dst.misses != nil && j.dst.misses(f) {
			judged--
		}
	}
	j.judge(judged, entries)
}

// judge counts folders just joined, with entries between them, for mostlySmall.
func (j *syncJoin) judge(folders, entries int64) {
	j.listed.Add(folders)
	if entries < smallFolderKeys*folders {
		j.small.Add(folders)
	}
}

// mostlySmall reports whether, of at least minFoldersToJudge folders joined so far, three quarters have proved small,
// as PR 194's listing judges them (race.mostlySmall).
func (j *syncJoin) mostlySmall() bool {
	listed := j.listed.Load()
	return listed >= minFoldersToJudge && j.small.Load()*4 >= listed*3
}

// merge joins two streams in name order: pair for each source entry, with the destination's entry of its name or
// nil; destOnly for each destination entry the source hasn't; folder (a level's merge only) for each folder either
// side has, once. counted, where set, counts the entries; loose, where set, hears of each key or file; in, where set, is
// the range of names to join, out of streams that may start before it or run past it. false if the join stopped early: a side failed, or the join was stopped.
func (j *syncJoin) merge(src, dst *joinStream, folder func(string) bool, pair func(src, dst *joinEntry),
	counted *int64, loose func(), in *rangeMerge) bool {
	for j.ctx.Err() == nil {
		s, d := src.peek(), dst.peek()
		if s == nil && src.err != nil {
			j.fail(j.src, src.err)
			return false
		}
		if d == nil && dst.err != nil {
			j.fail(j.dst, dst.err)
			return false
		}
		if in != nil {
			switch in.step(src, dst) {
			case rangeDone:
				return true
			case dropped:
				continue
			case joinable:
			}
		}
		var ok = true
		var folderEntry bool // read before pop clears the entry
		switch {
		case s == nil && d == nil:
			return true
		case d == nil || (s != nil && s.name < d.name):
			folderEntry = s.folder
			j.counted(s)
			if s.folder {
				ok = folder(s.name)
			} else {
				ok = j.pairOne(s, nil, pair)
			}
			src.pop()
		case s == nil || d.name < s.name:
			folderEntry = d.folder
			if d.folder {
				ok = folder(d.name)
			} else {
				j.destOnly(d)
			}
			dst.pop()
		default: // the same name: a folder on both sides, or a key or file on both
			folderEntry = s.folder
			j.counted(s)
			if s.folder {
				ok = folder(s.name)
			} else {
				ok = j.pairOne(s, d, pair)
			}
			src.pop()
			dst.pop()
		}
		if counted != nil {
			*counted++
		}
		if loose != nil && !folderEntry {
			loose()
		}
		if !ok {
			return false
		}
	}
	return false
}

// counted counts a source entry a level listing marked uncounted as found, now the merge has reached it.
func (j *syncJoin) counted(s *joinEntry) {
	if s.uncounted && j.src.count != nil {
		j.src.count(s)
	}
}

// pairOne hands a source entry and the destination's of its name (nil: none) to pair.
func (j *syncJoin) pairOne(s, d *joinEntry, pair func(src, dst *joinEntry)) bool {
	if got, want := j.srcKey(s), j.destKey(s.name); got != want {
		j.fail(j.src, fmt.Errorf("%w: %q is copied to %q, not %q", errKeyMismatch, s.name, got, want))
		return false
	}
	if d == nil && j.unmatched != nil {
		j.unmatched(s)
	}
	pair(s, d)
	return true
}

// destOnly records a destination entry the source has nothing of its name for, for --delete and compare (seen set):
// only one deleteCandidates would keep looking at, inside the delete scope and selected.
func (j *syncJoin) destOnly(d *joinEntry) {
	sy := j.sy
	if sy.seen == nil {
		return
	}
	k := j.destKey(d.name)
	if !strings.HasPrefix(k, j.scope) || !sy.selectedAtDest(k) {
		return
	}
	j.mu.Lock()
	sy.destMap[k] = d.ods
	j.mu.Unlock()
}

// fail records the first failure of the join, on its side, and stops the join. A stop the failure caused isn't
// another failure, nor is one the join was told to make (stop).
func (j *syncJoin) fail(side joinSide, err error) {
	stopped := j.ctx.Err() != nil
	j.cancel()
	if stopped && errors.Is(err, context.Canceled) {
		return
	}
	if !j.failed.CompareAndSwap(false, true) {
		return
	}
	if errors.Is(err, errKeyOrder) || errors.Is(err, errKeyMismatch) {
		err = fmt.Errorf("%w; give --no-merge-join to compare through the destination's whole listing instead, "+
			"with --no-parallel-listing if the store doesn't list keys in byte order", err)
	}
	side.fail(err)
}

// errKeyMismatch is a source entry the copy would name otherwise than the join does: the join can't compare it.
var errKeyMismatch = errors.New("a key's destination isn't where the join looks for it")

// s3Side is a bucket's side of a join: keys below root whose first level starts with q.
type s3Side struct {
	api        s3.ListObjectsV2APIClient
	bucket     string
	root, q    string
	source     *BucketLister // the source's lister, whose selection picks its keys; nil: the destination, all of them
	ranged     *selection    // the key range that bounds the listings, in this side's keys (destRange); nil: none
	found      func(objects, bytes int64)
	countBytes bool // found counts the bytes too (S3 to S3)
	// first holds the first page bigFolders listed, for a serial join's listing to start from rather than list again.
	first *firstPage
	// ownRefused is set once a folder's own prefix is refused (AccessDenied): from then on the side's folders are
	// listed from its own prefix, as span's comment says.
	ownRefused *atomic.Bool
	// For a folder joined by key range (inFolder), q being the folder: the side it is a folder of, and how to stop the join
	// of it being split.
	parent  *s3Side
	noSplit func()
	// unpicked leaves the source's selection and count of the keys listed to pick.
	unpicked bool
}

// firstPage is the first page of an S3 side's listing, kept from bigFolders for the listing of all of it, or of its
// first key range.
type firstPage struct {
	page *s3.ListObjectsV2Output
}

func (s s3Side) side(lister *BucketLister) joinSide {
	s.first = &firstPage{}
	s.ownRefused = &atomic.Bool{}
	return joinSide{
		level:        s.level,
		span:         s.span,
		tail:         s.tail,
		count:        s.count,
		bigFolders:   s.bigFolders,
		listable:     s.listable,
		misses:       s.misses,
		flatPage:     s.flatPage,
		within:       s.within,
		foldersAfter: s.foldersAfter,
		inFolder:     s.inFolder,
		pageKeys:     s.pageKeys,
		pick:         s.pick,
		meets:        s.meets,
		fail: func(err error) {
			lister.setListError(fmt.Errorf("listing s3://%s: %w", s.bucket, err))
		},
	}
}

// misses reports whether folder (below root) is wholly outside the side's key range.
func (s s3Side) misses(folder string) bool {
	return s.ranged != nil && s.ranged.keys.misses(s.root+folder)
}

// listable asks for one key of folder sub's own prefix: false if it is refused (AccessDenied). Any other failure is
// left to the level's listing to report.
func (s s3Side) listable(ctx context.Context, sub string) bool {
	_, err := s.api.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(s.root + sub),
		Delimiter: aws.String("/"), MaxKeys: aws.Int32(1)})
	return !accessDenied(err)
}

// bigFolders lists the first page of the side's keys, from its key range's start, and reports whether it is worth
// joining by folder as PR 194's listing judges it (fewBigFolders): truncated, its keys in 1 to maxFanOutFolders
// first-level folders below root. A page that reaches the end of the key range is all there is to list.
func (s s3Side) bigFolders(ctx context.Context) (bool, error) {
	in := &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(s.root + s.q)}
	if a := s.ranged.startAfter(); a != "" {
		in.StartAfter = aws.String(a)
	}
	page, err := s.api.ListObjectsV2(ctx, in)
	if err != nil {
		return false, err
	}
	if s.first != nil {
		s.first.page = page
	}
	if n := len(page.Contents); n > 0 && s.ranged.pastRange(aws.ToString(page.Contents[n-1].Key)) {
		return false, nil
	}
	return fewBigFolders(page, s.root), nil
}

// level lists a level below root: the first (sub "", keys starting with q) or folder sub's. Its keys are its loose
// entries, its CommonPrefixes its folders. A store that ignores the delimiter lists every key below: a key with a
// "/" below the level then stands for its folder, given once, and its folder's listing (span) lists it.
func (s s3Side) level(sub string) joinProducer {
	return func(ctx context.Context, emit func([]joinEntry) bool) error {
		prefix := s.root + s.q
		if sub != "" {
			prefix = s.root + sub
		}
		in := s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(prefix), Delimiter: aws.String("/")}
		if a := s.ranged.startAfter(); a != "" && strings.HasPrefix(a, prefix) {
			// --start-after: from it, or from just before its folder at this level, which still has keys after it.
			if i := strings.IndexByte(a[len(prefix):], '/'); i >= 0 {
				a = a[:len(prefix)+i] + ".\U0010FFFF"
			}
			in.StartAfter = aws.String(a)
		} else if a > prefix {
			in.StartAfter = aws.String(a) // after every key of the level: it has none in range
		}
		pages := newPager(s.api, in)
		lastFolder := ""
		var keyOrd, prefixOrd keyOrder
		for pages.more() {
			page, err := pages.next(ctx)
			if err != nil {
				return err
			}
			var past bool
			var folders []string
			keys := page.Contents[:0]
			for _, o := range page.Contents {
				k := aws.ToString(o.Key)
				// Every key is checked, those after the stop too: the stop relies on the order.
				if err := keyOrd.next(k); err != nil {
					return err
				}
				past = past || s.ranged.pastRange(k)
				if past || !strings.HasPrefix(k, prefix) {
					continue
				}
				if i := strings.IndexByte(k[len(prefix):], '/'); i >= 0 { // the delimiter ignored
					folders = append(folders, k[:len(prefix)+i+1])
					continue
				}
				keys = append(keys, o)
			}
			batch := s.entriesCounted(keys, false)
			for _, p := range page.CommonPrefixes {
				if err := prefixOrd.next(aws.ToString(p.Prefix)); err != nil {
					return err
				}
				folders = append(folders, aws.ToString(p.Prefix))
			}
			for _, f := range folders {
				if s.ranged.pastRange(f) {
					past = true // and so is every key and folder after it
					continue
				}
				name, ok := strings.CutPrefix(f, s.root)
				if ok && strings.HasPrefix(f, prefix) && f != lastFolder {
					batch = append(batch, joinEntry{name: name, folder: true})
					lastFolder = f
				}
			}
			slices.SortFunc(batch, func(a, b joinEntry) int { return strings.Compare(a.name, b.name) })
			if len(batch) > 0 && !emit(batch) {
				return nil
			}
			if past {
				return nil
			}
		}
		return nil
	}
}

// span lists the keys of folders, which follow each other in the union of both sides' folders. A single folder is
// listed by its own prefix (folder), so a folder of a few keys costs a request of a few keys, not a page of 1,000
// that runs on into the folders after it, and a folder of 1,000 keys one request, not two. Several folders, or one
// once a folder's own prefix has been refused (AccessDenied: an IAM policy that limits s3:ListBucket to the prefix
// given), are listed with the listing's own prefix from the first, up to the end of the last. The keys between them
// (loose keys, which level joins) are left out. Folders all outside the key range cost no request.
func (s s3Side) span(folders []string) joinProducer {
	if len(folders) > 0 && !slices.ContainsFunc(folders, func(f string) bool { return !s.misses(f) }) {
		return func(context.Context, func([]joinEntry) bool) error { return nil }
	}
	whole := s.list(folders, "")
	if len(folders) != 1 || s.ownRefused == nil {
		return whole
	}
	return func(ctx context.Context, emit func([]joinEntry) bool) error {
		if s.ownRefused.Load() {
			return whole(ctx, emit)
		}
		gave, err := s.folder(ctx, folders[0], emit)
		if err != nil && !gave && accessDenied(err) {
			zap.S().Debugf("listing %q: refused, folders listed from %q instead: %v", s.root+folders[0],
				s.root+s.q, err)
			s.ownRefused.Store(true)
			return whole(ctx, emit)
		}
		return err
	}
}

// folder lists the keys of folder (below root) by its own prefix, from the key range's start, up to its end. gave
// says whether a page was listed, so a failure after it can't be listed again another way.
func (s s3Side) folder(ctx context.Context, folder string, emit func([]joinEntry) bool) (gave bool, err error) {
	in := s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(s.root + folder)}
	if a := s.ranged.startAfter(); a != "" {
		in.StartAfter = aws.String(a)
	}
	pages := newPager(s.api, in)
	var order keyOrder
	for pages.more() {
		page, err := pages.next(ctx)
		if err != nil {
			return gave, err
		}
		gave = true
		keep := page.Contents[:0]
		past := false
		for _, o := range page.Contents {
			k := aws.ToString(o.Key)
			if err := order.next(k); err != nil {
				return gave, err
			}
			if past || s.ranged.pastRange(k) {
				past = true
				continue
			}
			keep = append(keep, o)
		}
		if batch := s.entries(keep); len(batch) > 0 && !emit(batch) {
			return gave, nil
		}
		if past {
			return gave, nil
		}
	}
	return gave, nil
}

// count counts the source's level entry e as found.
func (s s3Side) count(e *joinEntry) {
	if s.found == nil {
		return
	}
	var bytes int64
	if s.countBytes {
		bytes = aws.ToInt64(e.obj.Size)
	}
	s.found(1, bytes)
}

// tail lists the keys from folder from to the end of the listing: its own and every one after it.
func (s s3Side) tail(from string) joinProducer { return s.list(nil, from) }

// list lists the given folders' keys; with none, every key below root+q from folder from on ("": all of them).
func (s s3Side) list(folders []string, from string) joinProducer {
	return func(ctx context.Context, emit func([]joinEntry) bool) error {
		all := len(folders) == 0 // everything below root+q from from, its loose keys too
		var first, last, after string
		if all && from != "" {
			first = s.root + from
			after = strings.TrimSuffix(first, "/") + ".\U0010FFFF"
		}
		if !all {
			first, last = s.root+folders[0], s.root+folders[len(folders)-1]
			// The greatest key before the first folder's that a listing is likely to hold: one starting with the
			// folder's name and "." (just below "/") then U+10FFFF, the greatest character. Keys after it and before
			// the folder are left out below: this is only where the listing starts.
			after = strings.TrimSuffix(first, "/") + ".\U0010FFFF"
		}
		if a := s.ranged.startAfter(); a > after {
			after = a
		}
		in := s.listing("")
		if after != "" {
			in.StartAfter = aws.String(after)
		}
		pages := newPager(s.api, in)
		kept, err := s.resume(pages, all && from == "")
		if err != nil {
			return err
		}
		var order keyOrder
		for kept != nil || pages.more() {
			page := kept
			if kept != nil {
				kept = nil
			} else {
				var err error
				if page, err = pages.next(ctx); err != nil {
					return err
				}
			}
			var done bool
			keep := page.Contents[:0]
			for _, o := range page.Contents {
				k := aws.ToString(o.Key)
				// Every key is checked, those after the stop too: the stop relies on the order.
				if err := order.next(k); err != nil {
					return err
				}
				if done {
					continue
				}
				if (!all && k > last && !strings.HasPrefix(k, last)) || s.ranged.pastRange(k) {
					done = true
					continue
				}
				if k < first || !strings.HasPrefix(k, s.root+s.q) {
					continue
				}
				if !all && !inFolders(folders, k[len(s.root):]) {
					continue
				}
				keep = append(keep, o)
			}
			if batch := s.entries(keep); len(batch) > 0 && !emit(batch) {
				return nil
			}
			if done {
				return nil
			}
		}
		return nil
	}
}

// listing is the request that lists the side's keys, those after name after ("" for all of them).
func (s s3Side) listing(after string) s3.ListObjectsV2Input {
	in := s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(s.root + s.q)}
	if after != "" {
		in.StartAfter = aws.String(s.root + after)
	}
	return in
}

// resume has a listing of everything (whole) start from the first page bigFolders listed with the same request, if it
// did: it returns that page, and pages goes on from it.
func (s s3Side) resume(pages *pager, whole bool) (*s3.ListObjectsV2Output, error) {
	if !whole || s.first == nil || s.first.page == nil {
		return nil, nil
	}
	kept := s.first.page
	s.first.page = nil
	if !aws.ToBool(kept.IsTruncated) {
		pages.done = true
		return kept, nil
	}
	if aws.ToString(kept.NextContinuationToken) == "" {
		return nil, fmt.Errorf("%w (prefix %q)", errNoContinuation, aws.ToString(pages.input.Prefix))
	}
	pages.input.ContinuationToken = kept.NextContinuationToken
	return kept, nil
}

// entries makes listed objects entries: the source's, those its selection keeps (counted as found), the
// destination's, all of them, by modification time and size.
func (s s3Side) entries(objects []types.Object) []joinEntry { return s.entriesCounted(objects, true) }

// entriesCounted is entries; a source's not yet counted unless count (marked uncounted, for a level's merge to count).
func (s s3Side) entriesCounted(objects []types.Object, count bool) []joinEntry {
	if s.source != nil && !s.unpicked {
		objects, _ = s.source.selectPage(objects)
		if count && len(objects) > 0 && s.found != nil {
			var bytes int64
			if s.countBytes {
				for _, o := range objects {
					bytes += aws.ToInt64(o.Size)
				}
			}
			s.found(int64(len(objects)), bytes)
		}
	}
	out := make([]joinEntry, 0, len(objects))
	for _, o := range objects {
		e := s.entry(o)
		e.uncounted = s.source != nil && !count
		out = append(out, e)
	}
	return out
}

// entry is a listed object's entry.
func (s s3Side) entry(o types.Object) joinEntry {
	e := joinEntry{name: aws.ToString(o.Key)[len(s.root):]}
	if s.source != nil {
		e.obj = o
	} else {
		e.ods = newObjDateSize(aws.ToTime(o.LastModified), aws.ToInt64(o.Size))
	}
	return e
}

// keyOrder checks that a listing's keys (or its folders) ascend, across its pages. A listing stops early on a key
// past where it is wanted, so each key is checked before it is used for that, and the rest of its page after: a
// store that doesn't list in byte order then fails, rather than having keys after the stop left out unseen. Keys the
// listing never reads, after the stop, can't be checked.
type keyOrder struct {
	last    string
	started bool
}

func (o *keyOrder) next(k string) error {
	if o.started && k <= o.last {
		return fmt.Errorf("%w: %q after %q", errKeyOrder, k, o.last)
	}
	o.started, o.last = true, k
	return nil
}

// inFolders reports whether name is in one of folders (sorted, none inside another): the greatest folder up to name
// is its folder, if name starts with it.
func inFolders(folders []string, name string) bool {
	i, found := slices.BinarySearch(folders, name)
	return found || (i > 0 && strings.HasPrefix(name, folders[i-1]))
}

// localSide is a local folder's side of a join: the files below root, by their paths below it with / between
// folders, whose first level starts with q. The walk is in S3's key order, by each path's bytes: a folder's entries
// are sorted with "/" after each folder's name, so a.b comes before a/b, as S3 lists them.
type localSide struct {
	sy     *BucketSyncer
	root   string
	q      string
	source bool             // the source: sync's selection picks its files, which are counted as found
	onLink func(rel string) // the source's: told of each symbolic link not followed, by its path below root
	follow bool             // the source's: --follow-symlinks (follows)
	// onLeftOut, where set (mv), is told of each file or link the walk leaves out, and of each folder it can't read all
	// of, by a path below root in the same folder.
	onLeftOut func(rel string)
	missing   bool         // the side is empty: root is below a symbolic link, which the walk doesn't go into
	names     *folderNames // the names each folder reached holds, as reached (nil: read them each time)
	ahead     int          // how many folders a serial walk reads ahead at once (walkAhead); under 2: none
	first     *topLevel    // the first level, and those gone down into, once read whole (top); nil: read each time
}

func (l localSide) side() joinSide {
	l.first = &topLevel{levels: map[string][]localEntry{}}
	l.names = &folderNames{byDir: map[string]map[string]bool{}}
	return joinSide{
		level:    l.level,
		inFolder: l.inFolder,
		span:     l.span,
		tail:     l.tail,
		count:    l.count,
		ahead:    l.ahead,
		ranges:   l.ranges,
		within:   l.within,
		pick:     l.pick,
		fail:     func(err error) { l.sy.errors <- copyError{error: err} },
	}
}

// localEntry is a folder's entry, by its name and its Lstat, or what a link followed points to (follows).
type localEntry struct {
	name string
	info os.FileInfo
}

// sortKey is the entry's name as S3 orders it among its folder's: a folder's with its "/".
func (e localEntry) sortKey() string {
	if e.isFolder() {
		return e.name + "/"
	}
	return e.name
}

// read is the folder rel's entries (rel is "" or ends in "/"), in S3's order. A folder that isn't there, or isn't a
// folder, has none; a folder or entry that can't be read is reported as the walk reports it, and left out.
func (l localSide) read(rel string) []localEntry {
	if l.missing {
		return nil
	}
	dir := filepath.Join(l.root, filepath.FromSlash(rel))
	if info, err := l.stat(dir); err != nil || !info.IsDir() {
		// Not an empty folder: the run fails, and deletes nothing. With follow, one that is gone isn't either: what a link
		// leads to may be a disk no longer mounted.
		if err != nil && (l.follow || !os.IsNotExist(err)) {
			l.unread(rel, err)
		}
		return nil
	}
	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		l.unread(rel, err)
	}
	out := make([]localEntry, 0, len(dirEntries))
	var gone error
	for _, d := range dirEntries {
		if isTempName(d.Name()) {
			l.leaveOut(filepath.FromSlash(rel + d.Name()))
			continue
		}
		info, err := d.Info()
		if os.IsNotExist(err) {
			gone = err
			continue
		}
		if err != nil {
			l.unread(rel, err)
			continue
		}
		out = append(out, l.follows(rel, localEntry{name: d.Name(), info: info}))
	}
	if gone != nil && l.follow && linkAbove(l.root, rel) != "" {
		// Removed since the folder was listed, or all of what the link leads to has gone: which can't be told, so it is a
		// failure, once for the folder.
		l.unread(rel, gone)
	}
	sortEntries(out)
	return out
}

// dir is the path of folder rel ("" or ending in "/") as reached makes it, for names.
func (l localSide) dir(rel string) string {
	if rel == "" {
		return l.root
	}
	return filepath.Join(l.root, filepath.FromSlash(rel))
}

// unread reports a failure to read folder rel, or an entry in it.
func (l localSide) unread(rel string, err error) {
	l.leaveOut(filepath.FromSlash(rel))
	l.sy.errors <- copyError{error: err}
}

func (l localSide) leaveOut(path string) {
	if l.onLeftOut != nil {
		l.onLeftOut(path)
	}
}

// stat is the Lstat of folder dir, or with follow its Stat: it may have been reached through a link.
func (l localSide) stat(dir string) (os.FileInfo, error) {
	if l.follow {
		return os.Stat(dir)
	}
	return os.Lstat(dir)
}

// follows is folder rel's entry e as the walk takes it: with follow, a link is the file or folder it points to, by the
// link's name (followLink). One that can't be followed stays a link, which entry gives to onLink to report.
func (l localSide) follows(rel string, e localEntry) localEntry {
	if l.follow && isLink(e.info) {
		if target, err := followLink(l.root, filepath.FromSlash(rel+e.name)); err == nil {
			e.info = target
		}
	}
	return e
}

// entry is a file's entry, false for anything else: a folder, a symbolic link (the source's goes to onLink), a file
// the source's selection leaves out.
func (l localSide) entry(rel string, e localEntry) (joinEntry, bool) {
	return l.entryCounted(rel, e, true)
}

// entryCounted is entry; a source file not yet counted unless count (marked uncounted, for a level's merge to count).
func (l localSide) entryCounted(rel string, e localEntry, count bool) (joinEntry, bool) {
	path := filepath.FromSlash(rel + e.name)
	if isLink(e.info) {
		if l.onLink != nil {
			l.onLink(path)
		}
		l.leaveOut(path)
		return joinEntry{}, false
	}
	if !e.info.Mode().IsRegular() {
		l.leaveOut(path)
		return joinEntry{}, false
	}
	if !l.source {
		return joinEntry{name: rel + e.name, ods: newObjDateSize(e.info.ModTime(), e.info.Size())}, true
	}
	if !fileSelected(l.sy.sel, l.root, path, e.info) {
		l.leaveOut(path)
		return joinEntry{}, false
	}
	if count {
		l.sy.rep.found(1, e.info.Size())
	}
	return joinEntry{name: rel + e.name, file: fileJob{path: path, info: e.info}, uncounted: !count}, true
}

// count counts the source's level entry e as found.
func (l localSide) count(e *joinEntry) { l.sy.rep.found(1, e.file.info.Size()) }

// isFolder reports whether the entry is a folder the walk goes into: not a link to one, unless it is followed.
func (e localEntry) isFolder() bool { return e.info.IsDir() && !isLink(e.info) }

// level lists a level of root: its own files and folders (sub ""), whose names start with q, or folder sub's.
func (l localSide) level(sub string) joinProducer {
	return func(ctx context.Context, emit func([]joinEntry) bool) error {
		b := batcher{emit: emit}
		if sub != "" && !l.reached(sub) {
			return nil // not a folder here by that name, or only through a link: nothing
		}
		read := l.read
		if sub != "" {
			read = l.takeTop // as ranges may have read it, so that what can't be read is reported once
		}
		entries := read(sub)
		if l.follow {
			l.names.keep(l.dir(sub), entries) // before any is handed on, for reached to know what was here
		}
		for _, e := range entries {
			if sub == "" && !strings.HasPrefix(e.name, l.q) {
				continue
			}
			if e.isFolder() {
				if !b.add(joinEntry{name: sub + e.name + "/", folder: true}) {
					return nil
				}
			} else if x, ok := l.entryCounted(sub, e, false); ok && !b.add(x) {
				return nil
			}
		}
		b.flush()
		return nil
	}
}

// reached reports whether rel, a folder the other side has (ending in "/"), is a folder here by that same name: clean
// (cleanFolder), not below a symbolic link (linkedBelow; with follow, one not followed), and spelled so in each folder
// above it. On a file system that ignores case (macOS's and Windows's by default), root/B would otherwise open folder
// b, whose files the walk would then give as B/..., beside the b/... the walk of b gives, so --delete could remove a
// file the source has.
//
// With follow, a folder the source had when its level was read may be gone by now, as when a link leads to a disk no
// longer mounted. That isn't an empty side, or --delete would remove all its keys: the link is given to onLink, which
// reports one that can't be followed, and a folder that has gone since its name was read is a failure.
func (l localSide) reached(rel string) bool {
	if !cleanFolder(rel) {
		return false
	}
	if l.follow {
		if blocked, refused := linkBlocks(l.root, rel); blocked {
			if refused != "" && l.onLink != nil {
				l.onLink(refused)
			}
			return false
		}
	} else if linkedBelow(l.root, rel) {
		return false
	}
	dir := l.root
	for _, part := range strings.Split(strings.TrimSuffix(rel, "/"), "/") {
		has, err := l.names.has(dir, part)
		if err != nil && l.sy != nil && (l.follow || !os.IsNotExist(err)) {
			// A folder that can't be read isn't an empty one: the run fails, so nothing is deleted for it.
			l.sy.errors <- copyError{error: err}
		}
		if !has {
			return false
		}
		dir = filepath.Join(dir, part)
	}
	return true
}

// folderNames keeps the names each folder holds, read once each: reached checks every folder a run names against its
// parent's names, and a run may name thousands of folders of one parent.
type folderNames struct {
	mu    sync.Mutex
	byDir map[string]map[string]bool
}

// has reports whether folder dir holds an entry spelled name, byte for byte.
// The error, if dir can't be read, is given once, when it is read.
func (n *folderNames) has(dir, name string) (bool, error) {
	if n == nil {
		names, err := readNames(dir)
		return names[name], err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	names, ok := n.byDir[dir]
	var err error
	if !ok {
		names, err = readNames(dir)
		n.byDir[dir] = names
	}
	return names[name], err
}

// keep adds the folders among entries, folder dir's level, to the names it holds, so that has knows one that has gone
// since.
func (n *folderNames) keep(dir string, entries []localEntry) {
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	names, ok := n.byDir[dir]
	if !ok {
		names = make(map[string]bool)
		n.byDir[dir] = names
	}
	for _, e := range entries {
		if e.isFolder() {
			names[e.name] = true
		}
	}
}

// readNames reads the names folder dir holds: none if it is a file, or can't be read (the error).
func readNames(dir string) (map[string]bool, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, syscall.ENOTDIR) {
		err = nil // nothing there: an empty side
	}
	names := make(map[string]bool, len(entries))
	for _, e := range entries {
		names[e.Name()] = true
	}
	return names, err
}

// cleanFolder reports whether rel (ending in "/") names a folder below the root by the same path: no part of it is
// empty, "." or "..", or holds a \ on Windows. An S3 folder that isn't (a//, ../) has nothing here.
func cleanFolder(rel string) bool {
	for _, part := range strings.Split(strings.TrimSuffix(rel, "/"), "/") {
		if part == "" || part == "." || part == ".." || strings.ContainsRune(part, filepath.Separator) {
			return false
		}
	}
	return true
}

// span walks the given folders; one that can't be a folder here (cleanFolder) has nothing.
func (l localSide) span(folders []string) joinProducer {
	return func(ctx context.Context, emit func([]joinEntry) bool) error {
		b := batcher{emit: emit}
		if len(folders) == 0 { // everything: the first level's files and folders whose names start with q
			entries := l.top("")
			read, stop := l.reader("", entries)
			defer stop()
			for _, e := range entries {
				if e.isFolder() {
					if !l.walk(ctx, e.name+"/", &b, read) {
						return ctx.Err()
					}
				} else if x, ok := l.entry("", e); ok && !b.add(x) {
					return ctx.Err()
				}
			}
			b.flush()
			return nil
		}
		for _, f := range folders {
			if !l.reached(f) {
				continue
			}
			if !l.walk(ctx, f, &b, l.readKept) {
				return ctx.Err()
			}
		}
		b.flush()
		return nil
	}
}

// tail walks the first level from folder from (ending in "/") on: its files and folders whose names start with q, from
// it in S3's order. A level gone down into (from below a folder) has only that folder, so its tail is from's own
// level's from from on.
func (l localSide) tail(from string) joinProducer {
	return func(ctx context.Context, emit func([]joinEntry) bool) error {
		b := batcher{emit: emit}
		rel := from[:strings.LastIndexByte(strings.TrimSuffix(from, "/"), '/')+1] // the level from is in
		if rel != "" && !l.reached(rel) {
			return nil
		}
		entries := slices.DeleteFunc(l.read(rel), func(e localEntry) bool {
			return rel+e.sortKey() < from || (rel == "" && !strings.HasPrefix(e.name, l.q))
		})
		read, stop := l.reader(rel, entries)
		defer stop()
		for _, e := range entries {
			if e.isFolder() {
				if !l.walk(ctx, rel+e.name+"/", &b, read) {
					return ctx.Err()
				}
			} else if x, ok := l.entry(rel, e); ok && !b.add(x) {
				return ctx.Err()
			}
		}
		b.flush()
		return nil
	}
}

// walk walks the folder rel (ending in "/") and the folders below it, in S3's order, their entries as read gives them.
func (l localSide) walk(ctx context.Context, rel string, b *batcher, read func(rel string) []localEntry) bool {
	if ctx.Err() != nil {
		return false
	}
	for _, e := range read(rel) {
		if e.isFolder() {
			if !l.walk(ctx, rel+e.name+"/", b, read) {
				return false
			}
		} else if x, ok := l.entry(rel, e); ok && !b.add(x) {
			return false
		}
	}
	return true
}

// batcher hands entries on in batches of joinPage.
type batcher struct {
	emit  func([]joinEntry) bool
	batch []joinEntry
}

func (b *batcher) add(e joinEntry) bool {
	b.batch = append(b.batch, e)
	if len(b.batch) < joinPage {
		return true
	}
	return b.flush()
}

func (b *batcher) flush() bool {
	if len(b.batch) == 0 {
		return true
	}
	ok := b.emit(b.batch)
	b.batch = nil
	return ok
}
