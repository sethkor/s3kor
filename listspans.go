package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
)

// Listing a flat key space by several key ranges at once (https://github.com/sethkor/s3kor/issues/188, step 2): many
// keys in one level (the prefix's own, or the one folder's that holds them all) have no folders to share out, so
// listWithSpans shares out ranges of keys instead.
//
// The invariant: the owned spans cut the listing into half-open ranges. A span is the keys after its start (exclusive),
// up to and including the next owned span's start, or to the listing's end; the first span starts before every key.
// Whatever the starts are, each key is in exactly one owned span, so a start is only a guess, and a bad one costs a
// request, never a key:
//
//   - A span is owned only once its own listing (start-after its start) has given a key after its start, and only if no
//     span before it has yet given a key after that start. One that has is ahead of the guess: the guess is given back
//     (revoked), its request cancelled, and whatever it returned dropped.
//   - A span's listing goes on until it reaches a key after the next owned span's start, which it doesn't give, or the
//     listing's end. It never stops because of a span not owned.
//   - Both happen under one lock, a page at a time, so no key is given by two spans or by none.
//
// That trusts the store to list in byte order, which each span's listing is checked for, key by key, and to have no
// key between where one span stops and the next began: joined checks that.
//
// The first span is the listing one page at a time, as it always was, and never waits for the others: it goes on past
// every start not owned by the time it gets there, and ends early only where another listing, already ahead of it, has
// taken over.

const (
	// spanAfterPages is how many pages a flat listing has listed, with more to come, before it is split: one of up to
	// two pages costs no request more than it did.
	spanAfterPages = 2
	// spanPages is the least a split point should be worth, in pages, as far as the last page can tell (splitGuesses):
	// a span costs one request more than its keys need, the one that shows it has reached the next span.
	spanPages = 2
	// spareRequests is how many requests that gave little (a guess past the last key, one given back, a span's last
	// page) a listing may make, with one more for every 4 that gave a page, before it makes no more guesses. The one or
	// two of a join that differs (joined) aren't counted.
	spareRequests = 8
	// guessPositions and guessChars bound the split points of one page: the characters of its last key to change, from
	// the first that changed within the page towards the key's start, and the characters to change each to.
	guessPositions, guessChars = 8, 64
)

// serialHint ends the error of a store whose order a listing by spans can't go on with.
const serialHint = "; give --no-parallel-listing, which lists one page at a time, for such a store"

// span is a range of the listing: the keys after start.
type span struct {
	start string // exclusive; "" for the first span
	// owned once its listing has given a key after start (the first span always is); until then it is a guess, and
	// revoked if a span before it gets past start first: stop cancels its request.
	owned, revoked bool
	ctx            context.Context
	stop           context.CancelFunc
	done           bool     // owned, and listed to its end
	first          string   // the first key its listing gave after start
	pos            string   // the last key given: every key of the span up to it has been
	guesses        []string // where the rest of it might be split, ascending, from its last page (splitGuesses)
}

// guesser gives where the keys after a page of a listing of prefix might be split: any strings, ascending, all after the
// page's last key.
type guesser func(prefix string, page []types.Object) []string

// spans is what the listings of a flat key space's spans share, under mu.
type spans struct {
	mu    sync.Mutex
	cond  *sync.Cond // signalled when a page or an answer may let an idle worker split a span, or end
	ctx   context.Context
	guess guesser
	// folders is where the level's folders begin, split points used before the guesses; look starts a lookup for those
	// after a key.
	folders folderPoints
	look    func(after string) // nil: none is made
	notify  func()             // where set, told of each change that cond is; it must not take mu
	all     []*span            // the spans owned and the guesses in flight, by start

	limit   string // the least start with no key after it ("" for none known): no use guessing from there on
	strict  bool   // a key out of order is an error even before a split: keys before the first span were given elsewhere
	off     bool   // no more guesses: one failed, or the store doesn't list as S3 does
	full    int    // the keys of a full page
	owned   int    // spans owned so far, done or not
	active  int    // spans owned and not done
	probing int    // guesses in flight
	useful  int    // pages that gave at least half a full page of keys
	wasted  int    // requests that gave less, and guesses given back
}

// listWithSpans lists input's prefix, a flat key space (above), serially from first, and alongside it lists with up
// to workers at once the rest of its key space, a range of keys each, split where guess says (splitGuesses; tests give
// others). It returns the first failure, after cancelling the rest. emit is called from several goroutines at once.
// before is how many full pages were listed, and given, before first, which then has only keys after theirs. level is
// the level the keys are in, the prefix's own or a folder's: once they run into folders of it, the ranges are split at
// those (folderpoints.go). If input has a delimiter (listRange's level), a page may hold folders, which are passed over.
func listWithSpans(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	first *s3.ListObjectsV2Output, before, workers int, level string, guess guesser, emit func([]types.Object)) error {
	if aws.ToString(first.NextContinuationToken) == "" {
		return listSerially(ctx, api, input, first, emit) // its first page, and the failure
	}
	side := sidePool(api) // the requests alongside the serial listing: not on its connection
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		errOnce  sync.Once
		firstErr error
	)
	fail := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	serial := &span{owned: true}
	s := &spans{ctx: ctx, guess: guess, all: []*span{serial}, full: len(first.Contents), owned: 1, active: 1,
		useful: before}
	s.cond = sync.NewCond(&s.mu)
	var lookups sync.WaitGroup
	lookCtx, stopLooking := context.WithCancel(ctx) // no lookup outlives the listing
	defer stopLooking()
	s.look = func(after string) {
		lookups.Go(func() {
			names, err := foldersAfter(lookCtx, side, input, level, after)
			if err != nil && lookCtx.Err() == nil {
				zap.S().Debugf("listing: no key ranges split at folders: %v", err)
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			s.folders.add(names, err)
			s.cond.Broadcast()
		})
	}
	defer context.AfterFunc(ctx, func() { // idle workers wait on cond, not on ctx
		s.mu.Lock()
		defer s.mu.Unlock()
		s.cond.Broadcast()
	})()
	var wg sync.WaitGroup
	wg.Go(func() {
		in := input
		in.ContinuationToken = first.NextContinuationToken
		if err := s.list(ctx, api, input, level, serial, first, newPager(api, in), emit); err != nil {
			fail(err)
		}
	})
	for range workers {
		wg.Go(func() {
			for g := s.next(); g != nil; g = s.next() {
				if err := s.probe(ctx, side, input, level, g, emit); err != nil {
					fail(err)
				}
			}
		})
	}
	wg.Wait()
	stopLooking()
	lookups.Wait()

	if firstErr == nil {
		return ctx.Err() // the caller's cancel; nil when the listing finished
	}
	return firstErr
}

// list lists span l to its end, from page, which pages gave (or whose next page it gives), giving its keys to emit.
func (s *spans) list(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input, level string,
	l *span, page *s3.ListObjectsV2Output, pages *pager, emit func([]types.Object)) error {
	for {
		more := aws.ToBool(page.IsTruncated)
		var guesses []string
		if more {
			guesses = s.guess(aws.ToString(input.Prefix), page.Contents)
		}
		give, next, end, err := s.pass(l, page.Contents, more, guesses)
		if err != nil {
			return err
		}
		if len(give) > 0 {
			emit(give)
		}
		if next != nil {
			return s.joined(ctx, api, input, l, next, end)
		}
		if !more {
			return nil
		}
		if intoFolder(page.Contents, level) {
			s.lookAfter(aws.ToString(page.Contents[len(page.Contents)-1].Key))
		}
		if page, err = pages.next(ctx); err != nil {
			return err
		}
	}
}

// lookAfter looks for the folders after key, unless that has been done or the splitting is over.
func (s *spans) lookAfter(key string) {
	s.mu.Lock()
	ask := s.look != nil && !s.off && s.folders.ask(key)
	s.mu.Unlock()
	if ask {
		s.look(key)
	}
}

// pass takes a page of span l's listing: the keys to give, which are those up to the next owned span's start. Each guess
// it gets past is given back. Once l has reached the next owned span, or the listing's end, it is done; next is then
// that span (nil if there is none) and end the key that l reached it with ("" for the listing's end), for joined.
//
// Keys must come in ascending order. One that doesn't, while nothing has been split, only means the store isn't listed by
// spans: the serial listing gives every key, in whatever order. After that, or if strict, it is an error.
func (s *spans) pass(l *span, keys []types.Object, more bool, guesses []string) (give []types.Object, next *span,
	end string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.changed()
	s.full = max(s.full, len(keys)) // the page the listing by spans began at may have been a short one
	at := slices.Index(s.all, l)
	give = keys
	for i, o := range keys {
		key := aws.ToString(o.Key)
		if key <= l.pos && l.pos != "" {
			if s.owned > 1 || s.strict {
				return nil, nil, "", fmt.Errorf("%w: %q after %q%s", errKeyOrder, key, l.pos, serialHint)
			}
			s.unsplit(fmt.Errorf("%w: %q after %q", errKeyOrder, key, l.pos))
		}
		for at+1 < len(s.all) && key > s.all[at+1].start { // Go compares strings by bytes: S3's UTF-8 binary key order
			if n := s.all[at+1]; n.owned {
				next = n
				break
			}
			s.giveBack(at + 1)
		}
		if next != nil {
			give, end = keys[:i], key
			break
		}
		l.pos = key
	}
	s.folders.result(l.start, 2*len(give) >= s.full)
	if 2*len(give) < s.full {
		s.wasted++
	} else {
		s.useful++
	}
	if next == nil && more {
		l.guesses = guesses
		return give, nil, "", nil
	}
	// Done. At the listing's end no guess after it has a key to give.
	for at+1 < len(s.all) && !s.all[at+1].owned {
		s.giveBack(at + 1)
	}
	if next == nil && at+1 < len(s.all) {
		next = s.all[at+1]
	}
	l.done, l.guesses = true, nil
	s.active--
	return give, next, end, nil
}

// giveBack drops the guess s.all[i], not owned: the span before it gives its keys. s.mu is held.
func (s *spans) giveBack(i int) {
	g := s.all[i]
	g.revoked = true
	g.stop()
	delete(s.folders.trying, g.start)
	s.all = slices.Delete(s.all, i, i+1)
	s.probing--
	s.wasted++
}

// unsplit ends the guessing, and gives back every guess in flight. s.mu is held.
func (s *spans) unsplit(why error) {
	if !s.off {
		zap.S().Debugf("listing: no more key ranges listed alongside: %v", why)
	}
	s.off = true
	for i := len(s.all) - 1; i > 0; i-- {
		if !s.all[i].owned {
			s.giveBack(i)
		}
	}
}

// joined checks the join between span l, done, and next, the span after it (rangesMeet). end is the key l stopped at.
func (s *spans) joined(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input, l, next *span,
	end string) error {
	s.mu.Lock()
	first, start, pos := next.first, next.start, l.pos
	s.mu.Unlock()
	err := rangesMeet(ctx, api, input, start, first, pos, end)
	if errors.Is(err, errKeyOrder) {
		err = fmt.Errorf("%w%s", err, serialHint)
	}
	return err
}

// rangesMeet checks where two ranges of input's keys, listed at once, meet: the key the one before stopped at (end, or
// "" for the listing's end), after its last key (pos), must be the first after the start of the one after it, which that
// one's listing began with (first, or "" for none). In a store that lists in some other order than its keys' bytes, a
// listing could stop at a key that sorts after the next one's start but is listed before it, and the keys listed between
// the two would be missed without a word, though neither listing had one out of order.
//
// In a bucket that is being written to, or whose keys are being deleted as they are listed (rm, mv), the two can
// differ too, so only then is the start listed again: if its first key is still first, and end is still what follows
// pos, the store's order is at fault, and that is an error.
//
// If one of those requests fails, after its retries, the listing fails too, though it may have been complete: a join
// that can't be checked may be one where keys were missed, and a listing short of keys passed off as whole would have
// sync --delete delete files whose source is there, or rm and mv leave objects behind and exit 0.
func rangesMeet(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input, start, first, pos,
	end string) error {
	if end == first {
		return nil
	}
	checks := []struct{ after, was string }{{start, first}, {pos, end}}
	if first == "" { // nothing after start, though end is: listed again below without a start-after
		checks = checks[:1]
	}
	for _, side := range checks {
		now, err := firstAfter(ctx, api, input, side.after)
		if err != nil {
			return uncheckedMeet(side.after, err)
		}
		if now != side.was {
			return nil // changed since
		}
	}
	if first == "" {
		// A store may answer a start-after with nothing at all, and would then answer pos's with nothing too, as if end
		// had gone. Its own prefix says whether it has.
		in := input
		in.Prefix, in.MaxKeys = aws.String(end), aws.Int32(1)
		page, err := api.ListObjectsV2(ctx, &in)
		if err != nil {
			return uncheckedMeet(start, err)
		}
		if len(page.Contents) == 0 || aws.ToString(page.Contents[0].Key) != end {
			return nil // deleted since
		}
	}
	return fmt.Errorf("%w: after %q comes %q, but after %q comes %q", errKeyOrder, pos, end, start, first)
}

// uncheckedMeet is the failure of a request that checks where two ranges meet, after key after.
func uncheckedMeet(after string, err error) error {
	return fmt.Errorf("checking where two key ranges listed at once meet, after %q: %w; --no-parallel-listing "+
		"lists one page at a time, with nothing to check", after, err)
}

// firstAfter is the first key of input's prefix after after, or "" if there is none.
func firstAfter(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input, after string) (
	string, error) {
	input.StartAfter, input.MaxKeys = aws.String(after), aws.Int32(1)
	page, err := api.ListObjectsV2(ctx, &input)
	if err == nil && len(page.CommonPrefixes) > 0 { // folders come first (listRange's level): whole pages, to get past them
		input.MaxKeys = nil
		for pages := newPager(api, input); err == nil && len(page.Contents) == 0 && pages.more(); {
			page, err = pages.next(ctx)
		}
	}
	if err != nil || len(page.Contents) == 0 {
		return "", err
	}
	return aws.ToString(page.Contents[0].Key), nil
}

// next waits for a guess worth making and claims it, or returns nil once every span is done or the listing cancelled.
func (s *spans) next() *span {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.active > 0 && s.ctx.Err() == nil {
		if g := s.begin(); g != nil {
			return g
		}
		s.cond.Wait()
	}
	return nil
}

// claim is next without the wait: nil if there is no guess worth making now.
func (s *spans) claim() *span {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == 0 || s.ctx.Err() != nil {
		return nil
	}
	return s.begin()
}

// begin claims the guess most worth making, if any is. s.mu is held.
func (s *spans) begin() *span {
	if start := s.split(); start != "" {
		return s.beginAt(start)
	}
	return nil
}

// beginAt claims a guess at start, where no span starts. s.mu is held.
func (s *spans) beginAt(start string) *span {
	g := &span{start: start, pos: start}
	g.ctx, g.stop = context.WithCancel(s.ctx)
	at, _ := slices.BinarySearchFunc(s.all, start, func(l *span, k string) int {
		return strings.Compare(l.start, k)
	})
	s.all = slices.Insert(s.all, at, g)
	s.probing++
	s.folders.begin(start)
	return g
}

// changed wakes what waits for a guess to make. s.mu is held.
func (s *spans) changed() {
	s.cond.Broadcast()
	if s.notify != nil {
		s.notify()
	}
}

// last is the greatest key given, once every span is done.
func (s *spans) last() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	last := ""
	for _, l := range s.all {
		last = max(last, l.pos)
	}
	return last
}

// split is the best start for a new span, or "": the middle of the longest run of split points that no guess in flight
// divides, in what is left of any span. A span's split points are the folders left in it (folderpoints.go), and its
// guesses where there are none, or none to be used. s.mu is held.
func (s *spans) split() string {
	if s.off || s.useful < spanAfterPages || s.probing+s.wasted >= spareRequests+s.folders.spare()+s.useful/4 {
		return ""
	}
	best, most := "", 0
	for i, l := range s.all {
		if !l.owned || l.done {
			continue
		}
		upper, rest := s.left(i)
		at, n := longestRun(s.folders.after(l.pos), upper, rest)
		if n == 0 {
			at, n = longestRun(l.guesses, upper, rest)
		}
		if n > most {
			best, most = at, n
		}
	}
	return best
}

// left is what a split of span s.all[i], owned and not done, must stay before ("" for no bound), and the guesses in flight
// in it. s.mu is held.
func (s *spans) left(i int) (upper string, guesses []*span) {
	upper, guesses = s.limit, s.all[i+1:]
	if n := slices.IndexFunc(guesses, func(n *span) bool { return n.owned }); n >= 0 {
		if upper == "" || guesses[n].start < upper {
			upper = guesses[n].start
		}
		guesses = guesses[:n]
	}
	return upper, guesses
}

// longestRun is the middle of the longest run of points before upper ("" for no bound) that none of the guesses
// divides, and how long that run is: 0 if there is none.
func longestRun(points []string, upper string, guesses []*span) (middle string, most int) {
	from := 0 // the run is points[from:j]
	run := func(j int) {
		if j-from > most {
			middle, most = points[from+(j-from)/2], j-from
		}
	}
	j := 0
	for ; j < len(points); j++ {
		g := points[j]
		if upper != "" && g >= upper {
			break
		}
		for len(guesses) > 0 && guesses[0].start <= g {
			run(j)
			from = j
			if guesses[0].start == g {
				from = j + 1
			}
			guesses = guesses[1:]
		}
	}
	run(j)
	return middle, most
}

// probe lists guess g, and the rest of its span if it comes to own it. Until its first page is owned it has given
// nothing, so any failure of it, a store that ignores start-after included, only ends the guessing: the span before
// it gives its keys. After that a failure fails the listing.
func (s *spans) probe(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input, level string,
	g *span, emit func([]types.Object)) error {
	defer g.stop()
	in := input
	in.StartAfter = aws.String(g.start)
	pages := newPager(api, in)
	page, err := pages.next(g.ctx) // cancelled if a span before it gets past its start first
	if !s.own(g, page, err) {
		return nil
	}
	return s.list(ctx, api, input, level, g, page, pages, emit)
}

// own takes g's first page, or its failure, and says whether g is owned: its keys, from now on, are its listing's.
func (s *spans) own(g *span, page *s3.ListObjectsV2Output, err error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.changed()
	if g.revoked {
		return false
	}
	at := slices.Index(s.all, g)
	switch {
	case err != nil:
		s.unsplit(err)
	case len(page.Contents) == 0:
		s.giveBack(at)
		if !aws.ToBool(page.IsTruncated) && (s.limit == "" || g.start < s.limit) {
			s.limit = g.start
		}
	case aws.ToString(page.Contents[0].Key) <= g.start:
		s.unsplit(fmt.Errorf("start-after %q gave %q", g.start, aws.ToString(page.Contents[0].Key)))
	default:
		g.owned, g.first = true, aws.ToString(page.Contents[0].Key)
		s.probing--
		s.owned++
		s.active++
		return true
	}
	return false
}

// splitGuesses is where the keys after a page might be split, ascending: each is the page's last key, cut short at one
// character with a later one in its place, so it sorts after the last key and is valid UTF-8 of the kind the keys
// hold. Any would do (the invariant above); these suit keys that count up (numbers, dates) and keys spread evenly
// (hashes, UUIDs) alike, whatever they share before that.
//
// The character that changed within the page (the first in which its first and last keys differ) says how fast the keys
// move: a page is worth as many steps of it as it took. One step of the character before it is worth a whole turn of
// the alphabet, and so on towards the key's start. Points closer than spanPages to each other or to the last key are
// left out. The alphabet is what the page's keys hold at that character and the two after it, with every digit if
// there is one; a character outside it (the "-" of a date, a name before a number) is left as it is.
func splitGuesses(prefix string, keys []types.Object) []string {
	points := splitPoints(prefix, keys)
	guesses := make([]string, len(points))
	for i, p := range points {
		guesses[i] = p.key
	}
	return guesses
}

// splitPoint is one of splitGuesses' points, with how many pages after the page's last key it should be, by the same
// reckoning.
type splitPoint struct {
	key   string
	pages float64
}

// splitPoints is splitGuesses, with each point's distance.
func splitPoints(prefix string, keys []types.Object) []splitPoint {
	if len(keys) < 2 {
		return nil
	}
	first, last := aws.ToString(keys[0].Key), aws.ToString(keys[len(keys)-1].Key)
	if first >= last || !strings.HasPrefix(last, prefix) || !utf8.ValidString(first) || !utf8.ValidString(last) {
		return nil
	}
	c := 0 // the byte offset of the character that changed: before the end of last, which sorts after first
	for c < len(first) && first[c] == last[c] {
		c++
	}
	for !utf8.RuneStart(last[c]) {
		c--
	}

	seen := map[rune]bool{}
	for _, o := range keys {
		key := aws.ToString(o.Key)
		if !strings.HasPrefix(key, last[:c]) {
			continue // out of order
		}
		n := 0
		for _, r := range key[c:] {
			if n++; n > 3 || r == utf8.RuneError {
				break
			}
			seen[r] = true
		}
	}
	for r := '0'; r <= '9'; r++ {
		if seen[r] {
			for d := '0'; d <= '9'; d++ {
				seen[d] = true
			}
			break
		}
	}
	alphabet := make([]rune, 0, len(seen))
	for r := range seen {
		alphabet = append(alphabet, r)
	}
	slices.Sort(alphabet)
	if every := (len(alphabet) + guessChars - 1) / guessChars; every > 1 {
		kept := alphabet[:0]
		for i := 0; i < len(alphabet); i += every {
			kept = append(kept, alphabet[i])
		}
		alphabet = kept
	}
	// rank is how many characters of the alphabet are up to the one at offset i of key: 0 for a key that ends there.
	rank := func(key string, i int) int {
		if i >= len(key) {
			return 0
		}
		r, _ := utf8.DecodeRuneInString(key[i:])
		n, found := slices.BinarySearch(alphabet, r)
		if found {
			n++
		}
		return n
	}

	var points []splitPoint
	worth := 1 / float64(max(1, rank(last, c)-rank(first, c))) // a step's pages
	for i, n := c, 0; n < guessPositions && i >= len(prefix); {
		if r, _ := utf8.DecodeRuneInString(last[i:]); seen[r] {
			step := int(math.Ceil(spanPages / worth))
			at := rank(last, i) - 1
			for a := at + step; a < len(alphabet); a += step {
				if g := last[:i] + string(alphabet[a]); len(g) <= 1024 { // S3's longest key
					points = append(points, splitPoint{key: g, pages: float64(a-at) * worth})
				}
			}
			worth *= float64(len(alphabet))
			n++
		}
		if i == 0 {
			break
		}
		_, size := utf8.DecodeLastRuneInString(last[:i])
		i -= size
	}
	return points
}
