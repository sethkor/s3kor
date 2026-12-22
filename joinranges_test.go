package main

import (
	"context"
	"errors"
	"fmt"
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
					if most := 2 * (spanRequests(max(len(c.src), len(c.dst)), pageSize, workers)); max(srcAll, dstAll) > most {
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
	for run := range 300 {
		all := make([]string, 30+rng.IntN(600))
		for i := range all {
			all[i] = name()
		}
		slices.Sort(all)
		all = slices.Compact(all)
		inSrc, inDst := rng.IntN(101), rng.IntN(101)
		pick := func(percent int) []string { return some(all, func(int) bool { return rng.IntN(100) < percent }) }
		size := 2 + rng.IntN(20)
		src := &flatBucket{keys: pick(inSrc), pageSize: size, delay: time.Duration(rng.IntN(300)) * time.Microsecond}
		dst := &flatBucket{keys: pick(inDst), pageSize: size, delay: time.Duration(rng.IntN(300)) * time.Microsecond}
		r := newRangeJoin(t.Context(), src, dst, 2+rng.IntN(15), nil, silentReporter{})
		waitOrFail(t, r.run)
		t.Logf("run %d: %d and %d keys in pages of %d", run, len(src.keys), len(dst.keys), size)
		r.check(t, src.keys, dst.keys)
		if _, _, begun := src.counts(); begun > 0 {
			split++
		}
	}
	if split < 50 {
		t.Errorf("%d joins split, want many more", split)
	}
}

// A range is split only after what either side has had taken of it, and never gives a name to two ranges.
func TestJoinRangesSplit(t *testing.T) {
	rs := newJoinRanges(t.Context(), 1)
	l := rs.claim()
	for _, name := range []string{"a", "b", "c"} {
		if got := rs.admit(l, 0, name); got != admitted {
			t.Fatalf("admit %q: %v, want it taken", name, got)
		}
	}
	rs.listed(l, 1, "c", []string{"b5", "c", "d", "e", "f"}) // c is taken: the split points left are d, e and f
	n := rs.claim()
	if n == nil || n.after != "e" || n.end != "" || l.end != "e" {
		t.Fatalf("split %+v off %+v, want it at e", n, l)
	}
	for _, c := range []struct {
		l    *joinRange
		side int
		name string
		want admission
	}{{l, 1, "e", admitted}, {l, 0, "e1", tooLate}, {n, 0, "e", tooEarly}, {n, 0, "e1", admitted}} {
		if got := rs.admit(c.l, c.side, c.name); got != c.want {
			t.Errorf("admit %q to the names after %q up to %q: %v, want %v", c.name, c.l.after, c.l.end, got, c.want)
		}
	}
	if l.next[0] != "e1" || n.first[0] != "e1" {
		t.Errorf("the ranges meet at %q and %q, want e1 twice", l.next[0], n.first[0])
	}
	if !rs.off {
		t.Error("still splitting for a store that ignores start-after")
	}
}

// What a store may do to a range's listing: the join is right, or it fails and says why.
func TestJoinRangesStores(t *testing.T) {
	begins := func(in *s3.ListObjectsV2Input) bool { return in.StartAfter != nil && in.ContinuationToken == nil }
	for _, c := range []struct {
		name   string
		before func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error)
		want   string // in the error; "" for every name joined once
	}{
		{name: "start-after ignored",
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
					lister := r.srcLister
					if bad == "source" {
						src.before = before
					} else {
						dst.before, lister = before, r.dstLister
					}
					r.run()
					if c.want == "" {
						r.check(t, keys, keys)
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
		have := some(keys, func(i int) bool { return i%5 == 0 })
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
	})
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

// sync --delete of a flat prefix copies and deletes the same keys by key range as through the map path.
func TestSyncJoinRangesMatchesMapPath(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	var source, dest []stubObject
	for i := range 600 {
		if i%4 != 1 {
			source = append(source, stubObject{fmt.Sprintf("p/k%05d", i), old})
		}
		if i%4 != 2 {
			dest = append(dest, stubObject{fmt.Sprintf("mirror/k%05d", i), newer})
		}
	}
	type result struct{ copied, deleted []string }
	results := map[bool]result{}
	for _, noJoin := range []bool{false, true} {
		stub := &bucketsStub{pageSize: 10, buckets: map[string][]stubObject{"src": source, "dst": dest}}
		rec := &recordingReporter{}
		sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", 8, rec, offlineSessionWith(t, stub.client()),
			uploadTemplate(), "", false)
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
