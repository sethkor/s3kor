package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// rangeJoin is a join of two buckets, with what it found: each source name with whether the destination has it, and the
// names only the destination has.
type rangeJoin struct {
	j                    *syncJoin
	srcLister, dstLister *BucketLister
	mu                   sync.Mutex
	pairs                map[string][]bool
}

func newRangeJoin(ctx context.Context, src, dst s3.ListObjectsV2APIClient, workers int, sel *selection,
	rep reporter) *rangeJoin {
	r := &rangeJoin{srcLister: &BucketLister{sel: sel}, dstLister: &BucketLister{}, pairs: map[string][]bool{}}
	sy := &BucketSyncer{BucketCopier: &BucketCopier{rep: rep}, destMap: map[string]objDateSize{},
		seen: map[string]struct{}{}}
	r.j = &syncJoin{sy: sy, workers: workers,
		destKey: func(name string) string { return name },
		srcKey:  func(e *joinEntry) string { return aws.ToString(e.obj.Key) }}
	r.j.src = s3Side{api: src, bucket: "src", source: r.srcLister, found: rep.found}.side(r.srcLister)
	r.j.dst = s3Side{api: dst, bucket: "dst"}.side(r.dstLister)
	r.j.ctx, r.j.cancel = context.WithCancel(ctx)
	return r
}

func (r *rangeJoin) run() {
	r.j.run(func(s, d *joinEntry) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.pairs[s.name] = append(r.pairs[s.name], d != nil)
	})
}

// check checks that each of src's names was paired once, with dst's if it has it, and the rest of dst's were held.
func (r *rangeJoin) check(t *testing.T, src, dst []string) {
	t.Helper()
	if err := errors.Join(r.srcLister.listError(), r.dstLister.listError()); err != nil {
		t.Fatal(err)
	}
	has := map[string]bool{}
	for _, k := range dst {
		has[k] = true
	}
	for _, k := range src {
		if got := r.pairs[k]; len(got) != 1 || got[0] != has[k] {
			t.Fatalf("%q paired %v, want once, with the destination's: %v", k, got, has[k])
		}
		delete(has, k)
	}
	if len(r.pairs) != len(src) {
		t.Errorf("%d names paired, want %d", len(r.pairs), len(src))
	}
	for k := range has {
		if _, ok := r.j.sy.destMap[k]; !ok {
			t.Fatalf("%q, only the destination's, wasn't held", k)
		}
	}
	if len(r.j.sy.destMap) != len(has) {
		t.Errorf("%d destination names held, want %d", len(r.j.sy.destMap), len(has))
	}
}

// some is the keys keep says to keep.
func some(keys []string, keep func(i int) bool) []string {
	var out []string
	for i, k := range keys {
		if keep(i) {
			out = append(out, k)
		}
	}
	return out
}

// A flat key space is joined by several ranges at once: the same pairs as one page at a time, in less time than its
// pages would take, without many more requests. On the synctest bubble's clock, as TestListSpans.
func TestJoinRanges(t *testing.T) {
	const pageSize, delay = 100, 5 * time.Millisecond
	keys := numbered("k", 3000)
	for _, c := range []struct {
		name     string
		src, dst []string
		faster   bool // in at most half the time of its pages one at a time
	}{
		{"the same keys", keys, keys, true},
		{"half the keys gone from the source", some(keys, func(i int) bool { return i%2 == 0 }), keys, true},
		{"an empty destination", keys, nil, true},
		{"an empty source", nil, keys, true},
		{"a destination of one part", keys, keys[1000:1300], true},
		{"other names altogether", keys, numbered("p", 3000), false},
		{"one far-off key in the destination", keys, []string{"zzz"}, true},
		{"several shapes", oddKeys(3000), some(oddKeys(3000), func(i int) bool { return i%3 > 0 }), false},
		{"folders after a flat start", append(slices.Clone(keys), folderKeys("", []string{"x", "y"}, 300)...),
			append(slices.Clone(keys[:500]), folderKeys("", []string{"x", "z"}, 200)...), false},
	} {
		for _, workers := range []int{1, 2, 16} {
			t.Run(fmt.Sprintf("%s, %d workers", c.name, workers), func(t *testing.T) {
				if !slices.IsSorted(c.src) || !slices.IsSorted(c.dst) {
					t.Fatal("the test's keys aren't in key order")
				}
				synctest.Test(t, func(t *testing.T) {
					src := &flatBucket{keys: c.src, pageSize: pageSize, delay: delay}
					dst := &flatBucket{keys: c.dst, pageSize: pageSize, delay: delay}
					rep := &recordingReporter{}
					r := newRangeJoin(t.Context(), src, dst, workers, nil, rep)
					start := time.Now()
					r.run()
					took := time.Since(start)
					r.check(t, c.src, c.dst)
					if rep.objects != int64(len(c.src)) {
						t.Errorf("%d objects counted as found, want each of the %d once", rep.objects, len(c.src))
					}
					plain := max(len(c.src), len(c.dst))/pageSize + 1
					srcAll, _, srcBegun := src.counts()
					dstAll, _, dstBegun := dst.counts()
					t.Logf("%s, %d and %d requests, for at most %d pages a side; %d ranges begun", took, srcAll, dstAll, plain,
						max(srcBegun, dstBegun))
					if workers == 1 && srcBegun+dstBegun > 0 {
						t.Errorf("%d and %d ranges begun by one worker, want none", srcBegun, dstBegun)
					}
					// A range costs each side up to two pages past its end, and one that gives little is one of spareRequests.
					if most := 2 * spanRequests(max(len(c.src), len(c.dst)), pageSize, workers, 0); max(srcAll, dstAll) > most {
						t.Errorf("%d and %d requests, want at most %d a side", srcAll, dstAll, most)
					}
					if workers == 16 && c.faster && took > time.Duration(plain)*delay/2 {
						t.Errorf("took %s, want at most half of %d pages' %s", took, plain, time.Duration(plain)*delay)
					}
				})
			})
		}
	}
}

// Whatever the split points and the keys, each name is joined once. The joins run on the real clock, so -race sees them.
func TestJoinRangesRandom(t *testing.T) {
	t.Run("in key order", func(t *testing.T) { testJoinRangesRandom(t, 300, 50, false) })
	t.Run("start-after ignored", func(t *testing.T) { testJoinRangesRandom(t, 150, 25, true) })
}

// testJoinRangesRandom joins runs pairs of buckets, of which at least splits must be split into ranges. With ignores, the
// source, the destination or both ignore start-after.
func testJoinRangesRandom(t *testing.T, runs, splits int, ignores bool) {
	rng := rand.New(rand.NewPCG(188, 3))
	chars := []string{"a", "b", "0", "9", "z", "-", " ", "é", "日", "😀", "\uffff"}
	name := func() string {
		var sb strings.Builder
		for range 1 + rng.IntN(5) {
			sb.WriteString(chars[rng.IntN(len(chars))])
		}
		return sb.String()
	}
	split := 0
	for run := range runs {
		folders := !ignores && run%2 == 0 // some names in folders, after a page and more in none: split at folders too
		all := make([]string, 30+rng.IntN(600))
		for i := range all {
			all[i] = name()
			if folders && rng.IntN(4) > 0 {
				all[i] = chars[rng.IntN(len(chars))] + "/" + all[i]
			}
		}
		slices.Sort(all)
		all = slices.Compact(all)
		inSrc, inDst := rng.IntN(101), rng.IntN(101)
		pick := func(percent int) []string { return some(all, func(int) bool { return rng.IntN(100) < percent }) }
		size := 2 + rng.IntN(20)
		src := &flatBucket{keys: pick(inSrc), pageSize: size, delay: time.Duration(rng.IntN(300)) * time.Microsecond}
		dst := &flatBucket{keys: pick(inDst), pageSize: size, delay: time.Duration(rng.IntN(300)) * time.Microsecond}
		if folders {
			loose := numbered("      ", 2*size) // before the others
			for _, b := range []*flatBucket{src, dst} {
				b.keys = append(slices.Clone(loose), b.keys...)
				slices.Sort(b.keys)
				withDelimiter(b)
			}
		}
		if ignores {
			ignore := func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				in.StartAfter = nil
				return nil, nil
			}
			which := rng.IntN(3)
			if which != 0 {
				src.before = ignore
			}
			if which != 1 {
				dst.before = ignore
			}
		}
		r := newRangeJoin(t.Context(), src, dst, 2+rng.IntN(15), nil, silentReporter{})
		waitOrFail(t, r.run)
		t.Logf("run %d: %d and %d keys in pages of %d", run, len(src.keys), len(dst.keys), size)
		r.check(t, src.keys, dst.keys)
		if _, _, begun := src.counts(); begun > 0 {
			split++
		}
	}
	if split < splits {
		t.Errorf("%d joins split, want many more", split)
	}
}

// A range is split only after what has been taken of it, and never gives a name to two ranges. A later name one side is
// waiting at doesn't count.
func TestJoinRangesSplit(t *testing.T) {
	rs := newJoinRanges(t.Context(), 1)
	l := rs.claim()
	next := func(src, dst string) [2]*string { // "": the side has ended
		var out [2]*string
		for i, n := range []string{src, dst} {
			if n != "" {
				out[i] = &n
			}
		}
		return out
	}
	for _, name := range []string{"a", "b", "c"} {
		if got, ok := rs.take(l, next(name, "zzz")); got != name || !ok {
			t.Fatalf("take %q: %q, %v; want it taken", name, got, ok)
		}
	}
	rs.listed(l, 0, "c", []string{"b5", "c", "d", "e", "f"})
	n := rs.claim() // the split points past c, the last name taken, are d, e and f
	if n == nil || n.after != "e" || n.end != "" || l.end != "e" {
		t.Fatalf("split %+v off %+v, want it at e", n, l)
	}
	at, past := n.after, n.after+"1"
	if got, ok := rs.take(l, next(at, past)); got != at || !ok {
		t.Errorf("take %q, the range's end: %q, %v; want it taken", at, got, ok)
	}
	if got, ok := rs.take(l, next(past, "zzz")); ok {
		t.Errorf("take %q, past the range's end %q: %q, want it refused", past, l.end, got)
	}
	if got, ok := rs.take(n, next(past, "zzz")); got != past || !ok {
		t.Errorf("take %q for the next range: %q, %v; want it taken", past, got, ok)
	}
	if l.next != n.first || l.next != [2]string{past, "zzz"} {
		t.Errorf("the ranges meet at %q and %q, want %q and zzz twice", l.next, n.first, past)
	}
	rs.listed(n, 0, past, []string{"f", "g", "h"})
	rs.misplaced(rs.all[0], 0, "a")
	if got := rs.split(); got != nil { // no other goroutine: rs.mu needn't be held
		t.Errorf("split %+v for a store that ignores start-after, want no more ranges", got)
	}
}

// A range whose first name comes from before it is given back to the range before, which then ends where it did; not once
// it has taken a name, or once a listing of the range before has stopped at its end.
func TestJoinRangesGiveBack(t *testing.T) {
	for _, c := range []struct {
		name          string
		taken         bool // the range has taken a name
		passed, ended bool // the range before has listed a page past its end, or joined its last name
		want          bool
	}{
		{name: "nothing taken", want: true},
		{name: "a name taken", taken: true},
		{name: "the range before has listed past its end", passed: true},
		{name: "the range before is over, not yet marked done", ended: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			rs := newJoinRanges(t.Context(), 1)
			l := rs.claim()
			for _, name := range []string{"a", "b", "c"} {
				if _, ok := rs.take(l, [2]*string{&name, &name}); !ok {
					t.Fatalf("%q not taken", name)
				}
			}
			rs.listed(l, 0, "c", []string{"e"})
			n := rs.claim()
			if n == nil || n.after != "e" || l.end != "e" {
				t.Fatalf("split %+v off %+v, want it at e", n, l)
			}
			if name := "f"; c.taken {
				if _, ok := rs.take(n, [2]*string{&name, &name}); !ok {
					t.Fatal("f not taken")
				}
			}
			if stop := rs.listed(l, 1, map[bool]string{false: "d", true: "g"}[c.passed], nil); stop != c.passed {
				t.Fatalf("the range before told to stop: %v, want %v", stop, c.passed)
			}
			if name := "g"; c.ended {
				if _, ok := rs.take(l, [2]*string{&name, &name}); ok {
					t.Fatal("g taken by the range before it")
				}
			}
			if got := rs.misplaced(n, 0, "a"); got != c.want {
				t.Fatalf("given back: %v, want %v", got, c.want)
			}
			if len(rs.all) == 1 != c.want || (l.end == "") != c.want {
				t.Errorf("%d ranges, the first to %q; given back: %v", len(rs.all), l.end, c.want)
			}
			rs.finish(n)
			rs.finish(l)
			if rs.active != 0 || rs.limit != "" {
				t.Errorf("%d ranges active and limit %q once done, want none", rs.active, rs.limit)
			}
		})
	}
}

// Ranges given back one after another each move the end of the one before out to their own end, and no further.
func TestJoinRangesGiveBackMiddle(t *testing.T) {
	for _, lastTaken := range []bool{false, true} {
		t.Run(fmt.Sprintf("the last range has taken a name: %v", lastTaken), func(t *testing.T) {
			rs := newJoinRanges(t.Context(), 1)
			take := func(l *joinRange, name string) bool {
				_, ok := rs.take(l, [2]*string{&name, &name})
				return ok
			}
			l := rs.claim()
			for _, name := range []string{"a", "b", "c"} {
				if !take(l, name) {
					t.Fatalf("%q not taken", name)
				}
			}
			rs.listed(l, 0, "c", []string{"e", "k", "p"})
			last, middle := rs.claim(), rs.claim()
			if last == nil || middle == nil || l.end != "e" || middle.after != "e" || middle.end != "k" || last.after != "k" {
				t.Fatalf("split %+v, %+v, %+v; want them to meet at e and k", l, middle, last)
			}
			if lastTaken && !take(last, "m") {
				t.Fatal("m not taken")
			}
			if !rs.misplaced(middle, 0, "a") || l.end != "k" {
				t.Fatalf("the middle range given back, and the first to %q; want it given back, to k", l.end)
			}
			if got := rs.misplaced(last, 0, "a"); got == lastTaken {
				t.Errorf("the last range given back: %v, having taken a name: %v", got, lastTaken)
			}
			if !take(l, "f") || !take(l, "k") {
				t.Error("the first range didn't take f and k, of the range given back")
			}
			if take(l, "m") == lastTaken {
				t.Errorf("m, of the last range, taken by the first: %v", !lastTaken)
			}
		})
	}
}

// What a store may do to a range's listing: the join is right, or it fails and says why.
func TestJoinRangesStores(t *testing.T) {
	begins := func(in *s3.ListObjectsV2Input) bool { return in.StartAfter != nil && in.ContinuationToken == nil }
	for _, c := range []struct {
		name   string
		before func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error)
		want   string // in the error; "" for every name joined once
		most   int    // requests of the store's, if set
	}{
		// Each range begun is given back at its first page, with at most one more page asked for by then.
		{name: "start-after ignored", most: 20000/1000 + 1 + 2*spareRequests,
			before: func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				in.StartAfter = nil
				return nil, nil
			}},
		{name: "start-after answered with nothing", want: errKeyOrder.Error(),
			before: func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				if begins(in) {
					return &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}, nil
				}
				return nil, nil
			}},
		{name: "a range's listing fails", want: "InternalError",
			before: func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				if begins(in) {
					return nil, &smithy.GenericAPIError{Code: "InternalError"}
				}
				return nil, nil
			}},
		// As TestListSpansStores has it: the store sorts the split points after some keys that sort after them, so
		// neither of two ranges that meet there lists those.
		{name: "split points sorted otherwise", want: errKeyOrder.Error(),
			before: func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				if a := aws.ToString(in.StartAfter); a != "" && len(a) < len("k00000") {
					in.StartAfter = aws.String(a + "4999"[:len("k00000")-len(a)])
				}
				return nil, nil
			}},
		// The store lists a key after the split point that sorts before it, and the keys just past the split point before
		// that: the range before stops at those, and the range after never sees them. It answers late, once the range before
		// is done and can't take the range back.
		{name: "a key from before the split point after it", want: errKeyOrder.Error(),
			before: func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				if a := aws.ToString(in.StartAfter); begins(in) && a != "" && len(a) < len("k00000") {
					time.Sleep(time.Second)
					return &s3.ListObjectsV2Output{Contents: []types.Object{{Key: aws.String("j"), Size: aws.Int64(1)}},
						IsTruncated:           aws.Bool(true),
						NextContinuationToken: aws.String(a + "4999"[:len("k00000")-len(a)])}, nil
				}
				return nil, nil
			}},
	} {
		for _, bad := range []string{"source", "destination"} {
			t.Run(c.name+", "+bad, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					keys := numbered("k", 20000)
					src := &flatBucket{keys: keys, pageSize: 1000, delay: 5 * time.Millisecond}
					dst := &flatBucket{keys: keys, pageSize: 1000, delay: 5 * time.Millisecond}
					before := func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
						return c.before(in)
					}
					r := newRangeJoin(t.Context(), src, dst, 8, nil, silentReporter{})
					lister, store := r.srcLister, src
					if bad == "destination" {
						lister, store = r.dstLister, dst
					}
					store.before = before
					r.run()
					if c.want == "" {
						r.check(t, keys, keys)
						if all, _, _ := store.counts(); c.most > 0 && all > c.most {
							t.Errorf("%d requests, want at most %d", all, c.most)
						}
						return
					}
					if err := lister.listError(); err == nil || !strings.Contains(err.Error(), c.want) {
						t.Errorf("listing error %v, want %s", err, c.want)
					}
				})
			})
		}
	}
}

// Keys written to the destination as it is listed, as the sync's own copies are, change where its ranges meet: that is no
// error, and no name is missed.
func TestJoinRangesWhileCopying(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		keys := numbered("k", 5000)
		// None is the first key after a split point (k03, k012), which each range so sees absent and then written.
		have := some(keys, func(i int) bool { return i%5 == 1 })
		src := &flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond}
		dst := &flatBucket{keys: slices.Clone(have), pageSize: 100, delay: 5 * time.Millisecond}
		r := newRangeJoin(t.Context(), src, dst, 8, nil, silentReporter{})
		var paired atomic.Int64
		r.j.run(func(s, d *joinEntry) {
			paired.Add(1)
			if d == nil {
				dst.mu.Lock()
				defer dst.mu.Unlock()
				if at, found := slices.BinarySearch(dst.keys, s.name); !found {
					dst.keys = slices.Insert(slices.Clone(dst.keys), at, s.name)
				}
			}
		})
		if err := errors.Join(r.srcLister.listError(), r.dstLister.listError()); err != nil {
			t.Fatal(err)
		}
		if paired.Load() != int64(len(keys)) || len(r.j.sy.destMap) != 0 {
			t.Errorf("%d names paired and %d held, want %d and none", paired.Load(), len(r.j.sy.destMap), len(keys))
		}
		if !slices.ContainsFunc(dst.reqs, func(in *s3.ListObjectsV2Input) bool { return aws.ToInt32(in.MaxKeys) == 1 }) {
			t.Error("where the destination's ranges meet was never looked at again: the test's keys didn't change it")
		}
	})
}

// Filters pick each range's keys, and don't stop the join going by range; a key range (--start-after) does.
func TestJoinRangesSelected(t *testing.T) {
	keys := numbered("k", 3000)
	want := some(keys, func(i int) bool { return i%10 != 7 })
	for _, bounded := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			sel := &selection{rules: []filterRule{{pattern: "*7", glob: mustGlob(t, "*7", true)}}}
			src := &flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond}
			dst := &flatBucket{keys: want, pageSize: 100, delay: 5 * time.Millisecond}
			rep := &recordingReporter{}
			r := newRangeJoin(t.Context(), src, dst, 8, sel, rep)
			if bounded {
				r.j.sy.sel = &selection{keys: keyRange{startAfter: "k"}}
			}
			r.run()
			r.check(t, want, want)
			if rep.objects != int64(len(want)) {
				t.Errorf("bounded %v: %d found, want %d", bounded, rep.objects, len(want))
			}
			if _, _, begun := src.counts(); (begun > 0) == bounded {
				t.Errorf("%d ranges begun, bounded by a key range: %v", begun, bounded)
			}
		})
	}
}

// stop() ends a join by key range, whose workers may all be waiting.
func TestJoinRangesStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		keys := numbered("k", 5000)
		src := &flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond}
		ctx, cancel := context.WithTimeout(t.Context(), 18*time.Millisecond)
		defer cancel()
		r := newRangeJoin(ctx, src, &flatBucket{pageSize: 100}, 8, nil, silentReporter{})
		r.run() // returns, with every goroutine ended: the bubble says so
		if len(r.pairs) == len(keys) {
			t.Error("everything joined, want it stopped part way")
		}
	})
}

// A flat local folder is joined by range with a flat bucket, either way round: each file once, those the selection leaves
// out never, and each symbolic link told of once. A folder in it, and it is walked serially.
func TestJoinRangesLocal(t *testing.T) {
	const n, pageSize = 1500, 50
	dir := t.TempDir()
	keys := numbered("k", n)
	for i, k := range keys {
		if i%3 == 0 {
			continue // only the bucket's
		}
		if err := os.WriteFile(filepath.Join(dir, k), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	link := os.Symlink(filepath.Join(dir, keys[1]), filepath.Join(dir, "k00700-link")) == nil // not on every Windows
	local := some(keys, func(i int) bool { return i%3 > 0 })
	for _, folder := range []bool{false, true} {
		if folder {
			if err := os.Mkdir(filepath.Join(dir, "sub"), 0o700); err != nil {
				t.Fatal(err)
			}
		}
		for _, source := range []bool{true, false} {
			t.Run(fmt.Sprintf("local source %v, with a folder %v", source, folder), func(t *testing.T) {
				bucket := &flatBucket{keys: keys, pageSize: pageSize, delay: time.Millisecond}
				rep := &recordingReporter{}
				r := newRangeJoin(t.Context(), bucket, bucket, 8, nil, rep)
				r.j.sy.errors = make(chan copyError, 10)
				r.j.sy.source = url.URL{Path: dir}
				var links atomic.Int64
				side := localSide{sy: r.j.sy, root: dir, source: source}
				if source {
					side.onLink = func(string) { links.Add(1) }
					r.j.src = side.side()
					r.j.srcKey = func(e *joinEntry) string { return e.name }
				} else {
					r.j.dst = side.side()
				}
				waitOrFail(t, r.run)
				if source {
					r.check(t, local, keys)
					if want := int64(1); link && links.Load() != want {
						t.Errorf("told of %d links, want %d", links.Load(), want)
					}
				} else {
					r.check(t, keys, local)
				}
				want := len(keys)
				if source {
					want = len(local)
				}
				if rep.objects != int64(want) {
					t.Errorf("%d found, want %d", rep.objects, want)
				}
				if _, _, begun := bucket.counts(); (begun > 0) == folder {
					t.Errorf("%d ranges begun, with a folder in the local side: %v", begun, folder)
				}
				if len(r.j.sy.errors) > 0 {
					t.Error(<-r.j.sy.errors)
				}
			})
		}
	}
}

// withDelimiter has b answer a listing with a delimiter too, in one page, untimed by the pages it would take.
func withDelimiter(b *flatBucket) *flatBucket {
	b.before = func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
		if aws.ToString(in.Delimiter) == "" {
			return nil, nil
		}
		out, prefix, last := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}, aws.ToString(in.Prefix), ""
		left := 0 // entries after the start-after
		for _, k := range b.keys {
			rest, ok := strings.CutPrefix(k, prefix)
			if !ok {
				continue
			}
			i := strings.IndexByte(rest, '/')
			if i < 0 {
				out.Contents = append(out.Contents, types.Object{Key: aws.String(k), Size: aws.Int64(1)})
				if k > aws.ToString(in.StartAfter) {
					left++
				}
			} else if f := prefix + rest[:i+1]; f != last {
				out.CommonPrefixes = append(out.CommonPrefixes, types.CommonPrefix{Prefix: aws.String(f)})
				last = f
				if f > aws.ToString(in.StartAfter) {
					left++
				}
			}
		}
		if b.truncate && in.StartAfter != nil {
			out.IsTruncated = aws.Bool(left > b.pageSize)
		}
		return out, nil
	}
	return b
}

// Flat keys in the one folder that holds everything are joined by key range as well, from the prefix the sync was given;
// not where there is another folder, or a side's keys are in folders inside it: those are joined folder by folder
// (folderjoin.go).
func TestJoinRangesOneFolder(t *testing.T) {
	const pageSize, delay = 100, 5 * time.Millisecond
	keys, deep := numbered("logs/k", 3000), numbered("a/b/k", 3000)
	for _, c := range []struct {
		name     string
		src, dst []string
		folders  []string // joined folder by folder: these; nil: all of it by key range, from the prefix given
	}{
		{"the same keys", keys, keys, nil},
		{"half the keys gone from the source", some(keys, func(i int) bool { return i%2 == 0 }), keys, nil},
		{"an empty destination", keys, nil, nil},
		{"an empty source", nil, keys, nil},
		{"a folder marker", append([]string{"logs/"}, keys...), keys, nil},
		{"two levels down", deep, deep, nil},
		{"folders after a flat start", append(slices.Clone(keys), folderKeys("logs/", []string{"x", "y"}, 300)...), keys, nil},
		{"another folder", append(slices.Clone(keys), folderKeys("", []string{"z"}, 300)...), keys, []string{"logs/", "z/"}},
		{"a key beside it", append(slices.Clone(keys), "z"), keys, []string{"logs/"}},
		{"the destination's in folders inside it", keys, folderKeys("logs/", []string{"a", "b", "c"}, 300),
			[]string{"logs/a/", "logs/b/", "logs/c/"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if !slices.IsSorted(c.src) || !slices.IsSorted(c.dst) {
				t.Fatal("the test's keys aren't in key order")
			}
			synctest.Test(t, func(t *testing.T) {
				src := withDelimiter(&flatBucket{keys: c.src, pageSize: pageSize, delay: delay})
				dst := withDelimiter(&flatBucket{keys: c.dst, pageSize: pageSize, delay: delay})
				rep := &recordingReporter{}
				r := newRangeJoin(t.Context(), src, dst, 16, nil, rep)
				start := time.Now()
				r.run()
				took := time.Since(start)
				r.check(t, c.src, c.dst)
				if rep.objects != int64(len(c.src)) {
					t.Errorf("%d objects counted as found, want each of the %d once", rep.objects, len(c.src))
				}
				if c.folders != nil {
					checkByFolder(t, "source", src, c.folders)
					checkByFolder(t, "destination", dst, c.folders)
					return
				}
				_, _, srcBegun := src.counts()
				_, _, dstBegun := dst.counts()
				if srcBegun+dstBegun == 0 {
					t.Error("no ranges begun")
				}
				plain := time.Duration(max(len(c.src), len(c.dst))/pageSize+1) * delay
				t.Logf("%s, against %s for its pages", took, plain)
				if took > plain/2 {
					t.Errorf("took %s, want at most half of its pages' %s", took, plain)
				}
				for _, b := range []*flatBucket{src, dst} {
					for _, in := range b.reqs {
						if aws.ToString(in.Delimiter) == "" && aws.ToString(in.Prefix) != "" {
							t.Errorf("listed prefix %q, want only the one the sync was given", aws.ToString(in.Prefix))
						}
					}
				}
			})
		})
	}
}

// checkByFolder checks that a side was joined folder by folder: each folder's keys were listed by its own prefix, and none
// from the prefix given, "", but for the first page, which the choice is made from. Ranges may be begun in a folder.
func checkByFolder(t *testing.T, side string, b *flatBucket, folders []string) {
	t.Helper()
	listed := map[string]bool{}
	for _, in := range b.reqs {
		if aws.ToString(in.Delimiter) != "" {
			continue
		}
		prefix := aws.ToString(in.Prefix)
		if prefix != "" {
			listed[prefix] = true
		} else if in.StartAfter != nil || in.ContinuationToken != nil {
			t.Errorf("%s: listed from the prefix given after %q, want only its first page", side,
				max(aws.ToString(in.StartAfter), aws.ToString(in.ContinuationToken)))
		}
	}
	if got := slices.Sorted(maps.Keys(listed)); !slices.Equal(got, folders) {
		t.Errorf("%s: folders %q listed by their own prefix, want %q", side, got, folders)
	}
}

// A key beside the one folder that the filters leave out doesn't stop the join by key range, whose listings give it again:
// it is left out there too, neither paired nor counted.
func TestJoinRangesOneFolderSelected(t *testing.T) {
	keys := numbered("logs/k", 3000)
	synctest.Test(t, func(t *testing.T) {
		sel := &selection{rules: []filterRule{{pattern: "a.txt", glob: mustGlob(t, "a.txt", true)}}}
		src := withDelimiter(&flatBucket{keys: append([]string{"a.txt"}, keys...), pageSize: 100, delay: 5 * time.Millisecond})
		dst := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
		rep := &recordingReporter{}
		r := newRangeJoin(t.Context(), src, dst, 8, sel, rep)
		r.run()
		r.check(t, keys, keys)
		if rep.objects != int64(len(keys)) {
			t.Errorf("%d found, want %d", rep.objects, len(keys))
		}
		if _, _, begun := src.counts(); begun == 0 {
			t.Error("no ranges begun")
		}
	})
}

// A local side whose files are all in one folder is joined with it by key range, unless that holds a folder.
func TestJoinRangesLocalOneFolder(t *testing.T) {
	const pageSize = 50
	keys := numbered("logs/k", 1500)
	local := some(keys, func(i int) bool { return i%3 > 0 })
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "logs"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, k := range local {
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(k)), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, folder := range []bool{false, true} {
		if folder {
			if err := os.Mkdir(filepath.Join(dir, "logs", "sub"), 0o700); err != nil {
				t.Fatal(err)
			}
		}
		for _, source := range []bool{true, false} {
			t.Run(fmt.Sprintf("local source %v, with a folder inside %v", source, folder), func(t *testing.T) {
				bucket := withDelimiter(&flatBucket{keys: keys, pageSize: pageSize, delay: time.Millisecond})
				rep := &recordingReporter{}
				r := newRangeJoin(t.Context(), bucket, bucket, 8, nil, rep)
				r.j.sy.errors = make(chan copyError, 10)
				r.j.sy.source = url.URL{Path: dir}
				side := localSide{sy: r.j.sy, root: dir, source: source}.side()
				src, dst := keys, local
				if source {
					src, dst = local, keys
					r.j.src = side
					r.j.srcKey = func(e *joinEntry) string { return e.name }
				} else {
					r.j.dst = side
				}
				waitOrFail(t, r.run)
				r.check(t, src, dst)
				if rep.objects != int64(len(src)) {
					t.Errorf("%d found, want %d", rep.objects, len(src))
				}
				if _, _, begun := bucket.counts(); (begun > 0) == folder {
					t.Errorf("%d ranges begun, with a folder inside the local side's: %v", begun, folder)
				}
				if len(r.j.sy.errors) > 0 {
					t.Error(<-r.j.sy.errors)
				}
			})
		}
	}
}

// sync --delete of a flat prefix copies and deletes the same keys by key range as through the map path, given with its /
// or, the prefix then holding the one folder, without.
func TestSyncJoinRangesMatchesMapPath(t *testing.T) {
	t.Run("the folder", func(t *testing.T) { testSyncRangesMatchMapPath(t, "s3://src/p/", "mirror/") })
	t.Run("from above it", func(t *testing.T) { testSyncRangesMatchMapPath(t, "s3://src/p", "mirror/p/") })
}

func testSyncRangesMatchMapPath(t *testing.T, from, to string) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	var source, dest []stubObject
	for i := range 600 {
		if i%4 != 1 {
			source = append(source, stubObject{fmt.Sprintf("p/k%05d", i), old})
		}
		if i%4 != 2 {
			dest = append(dest, stubObject{fmt.Sprintf("%sk%05d", to, i), newer})
		}
	}
	type result struct{ copied, deleted []string }
	results := map[bool]result{}
	for _, noJoin := range []bool{false, true} {
		stub := &bucketsStub{pageSize: 10, buckets: map[string][]stubObject{"src": source, "dst": dest}}
		rec := &recordingReporter{}
		sy, err := NewSync(false, from, "s3://dst/mirror", 8, rec, offlineSessionWith(t, stub.client()),
			uploadTemplate(), "", false, withParallelListing(!noJoin)) // the map path's listings go by key range too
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
		if want := int64(len(source) + len(stub.deleted)); rec.objects != want {
			t.Errorf("noJoin %v: found %d objects, want %d", noJoin, rec.objects, want)
		}
		if ranged := stub.ranged > 0; ranged == noJoin {
			t.Errorf("noJoin %v: %d listings from a start-after", noJoin, stub.ranged)
		}
		slices.Sort(stub.copied)
		slices.Sort(stub.deleted)
		results[noJoin] = result{stub.copied, stub.deleted}
	}
	join, mapped := results[false], results[true]
	if len(mapped.copied) != 150 || len(mapped.deleted) != 150 {
		t.Fatalf("map path copied %d, deleted %d; want 150 each", len(mapped.copied), len(mapped.deleted))
	}
	if !slices.Equal(join.copied, mapped.copied) || !slices.Equal(join.deleted, mapped.deleted) {
		t.Errorf("by key range copied %q, deleted %q; map path copied %q, deleted %q", join.copied, join.deleted,
			mapped.copied, mapped.deleted)
	}
}
