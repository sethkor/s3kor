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
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// A join by folder shares a few huge folders among all of its workers: the same pairs as with a worker for each, in much
// less time than the largest folder's pages take, without many more requests. On the synctest bubble's clock, as
// TestListSpans.
func TestJoinHugeFolders(t *testing.T) {
	const pageSize, delay = 100, 5 * time.Millisecond
	huge := append(numbered("a/k", 4000), numbered("b/k", 4000)...)
	small := folderKeys("", []string{"c", "d", "e"}, 150)
	for _, c := range []struct {
		name     string
		src, dst []string
		faster   bool // with 16 workers, in at most 0.6 of the time of a huge folder's pages
	}{
		{"the same keys", huge, huge, true},
		{"half the keys gone from the source", some(huge, func(i int) bool { return i%2 == 0 }), huge, true},
		{"an empty destination", huge, nil, true},
		{"an empty source", nil, huge, true},
		{"one of them not in the destination", huge, huge[:4000], true},
		{"small folders after them", append(slices.Clone(huge), small...), huge, true},
		{"one huge folder, then small ones", append(slices.Clone(huge[:4000]), small...), huge[:4000], true},
		{"loose keys after them", append(slices.Clone(huge), "y", "z"), append(slices.Clone(huge), "z"), true},
		{"folders inside each", append(folderKeys("a/", []string{"x", "y"}, 2000), folderKeys("b/", []string{"x", "y"}, 2000)...),
			append(folderKeys("a/", []string{"x", "y"}, 2000), folderKeys("b/", []string{"x", "y"}, 2000)...), false},
		{"folders inside one", append(folderKeys("a/", []string{"x", "y"}, 1500), huge[4000:]...), huge, false},
	} {
		for _, workers := range []int{1, 2, 3, 16} {
			t.Run(fmt.Sprintf("%s, %d workers", c.name, workers), func(t *testing.T) {
				if !slices.IsSorted(c.src) || !slices.IsSorted(c.dst) {
					t.Fatal("the test's keys aren't in key order")
				}
				synctest.Test(t, func(t *testing.T) {
					src := withDelimiter(&flatBucket{keys: c.src, pageSize: pageSize, delay: delay})
					dst := withDelimiter(&flatBucket{keys: c.dst, pageSize: pageSize, delay: delay})
					rep := &recordingReporter{}
					r := newRangeJoin(t.Context(), src, dst, workers, nil, rep)
					start := time.Now()
					r.run()
					took := time.Since(start)
					r.check(t, c.src, c.dst)
					if rep.objects != int64(len(c.src)) {
						t.Errorf("%d objects counted as found, want each of the %d once", rep.objects, len(c.src))
					}
					srcAll, _, srcBegun := src.counts()
					dstAll, _, dstBegun := dst.counts()
					plain := 4000 / pageSize * delay
					t.Logf("%s, against %s for a huge folder's pages; %d and %d requests, %d and %d ranges begun", took, plain,
						srcAll, dstAll, srcBegun, dstBegun)
					if workers == 1 && srcBegun+dstBegun > 0 {
						t.Errorf("%d and %d ranges begun by one worker, want none", srcBegun, dstBegun)
					}
					if workers > 2 && srcBegun+dstBegun == 0 {
						t.Error("no ranges begun, with more workers than huge folders")
					}
					if most := 2 * 2 * spanRequests(4000, pageSize, workers, 0); max(srcAll, dstAll) > most {
						t.Errorf("%d and %d requests, want at most %d a side", srcAll, dstAll, most)
					}
					// The level's listing, and one that a worker has just given up, may be beside the workers' own.
					if most := 2*workers + 1; src.top > most || dst.top > most {
						t.Errorf("%d and %d requests at once, want at most %d", src.top, dst.top, most)
					}
					if n := max(src.lookups(), dst.lookups()); n > 2 { // the level's, and whether one folder may be gone down into
						t.Errorf("%d listings with a delimiter on a side, want none inside the folders", n)
					}
					if workers == 16 && c.faster && took > plain*6/10 {
						t.Errorf("took %s, want at most 0.6 of %s", took, plain)
					}
				})
			})
		}
	}
}

// While a folder waits for a worker, none is split: with many more folders than workers, all the same size, few ranges are
// begun but the last folders', so there are few requests beside one for each page.
func TestJoinFoldersFirst(t *testing.T) {
	const pageSize, delay, workers, perFolder = 50, 5 * time.Millisecond, 4, 500
	var names []string
	for i := range 40 {
		names = append(names, fmt.Sprintf("f%02d", i))
	}
	keys := folderKeys("", names, perFolder)
	synctest.Test(t, func(t *testing.T) {
		src := withDelimiter(&flatBucket{keys: keys, pageSize: pageSize, delay: delay})
		dst := withDelimiter(&flatBucket{keys: keys, pageSize: pageSize, delay: delay})
		r := newRangeJoin(t.Context(), src, dst, workers, nil, silentReporter{})
		r.run()
		r.check(t, keys, keys)
		pages := 2 + len(names)*perFolder/pageSize // the first page and the level's, then the folders'
		all, _, begun := src.counts()
		t.Logf("%d requests for %d pages, %d ranges begun", all, pages, begun)
		if most := pages * 5 / 4; all > most {
			t.Errorf("%d requests, want at most %d", all, most)
		}
	})
}

// Whatever the keys, the folders and the split points, each name is joined once, on a store that ignores start-after too.
// The joins run on the real clock, so -race sees them.
func TestJoinFoldersRandom(t *testing.T) {
	rng := rand.New(rand.NewPCG(188, 4))
	chars := []string{"a", "b", "0", "9", "z", "-", "é", "日", "😀", "\uffff"}
	split := 0
	for run := range 300 {
		all := make([]string, 0, 700)
		for range 50 + rng.IntN(600) {
			var sb strings.Builder
			sb.WriteString([]string{"a/", "b/", "b0/"}[rng.IntN(3)])
			if run%3 == 0 && rng.IntN(3) == 0 {
				sb.WriteString(chars[rng.IntN(len(chars))] + "/")
			}
			for range 1 + rng.IntN(5) {
				sb.WriteString(chars[rng.IntN(len(chars))])
			}
			all = append(all, sb.String())
		}
		for range rng.IntN(4) {
			all = append(all, chars[rng.IntN(len(chars))]) // loose, beside the folders
		}
		slices.Sort(all)
		all = slices.Compact(all)
		inSrc, inDst := rng.IntN(101), rng.IntN(101)
		pick := func(percent int) []string { return some(all, func(int) bool { return rng.IntN(100) < percent }) }
		size := 2 + rng.IntN(20)
		src := withDelimiter(&flatBucket{keys: pick(inSrc), pageSize: size, delay: time.Duration(rng.IntN(300)) * time.Microsecond})
		dst := withDelimiter(&flatBucket{keys: pick(inDst), pageSize: size, delay: time.Duration(rng.IntN(300)) * time.Microsecond})
		if run%5 == 0 { // the source, the destination or both ignore start-after
			which := rng.IntN(3)
			for i, b := range []*flatBucket{src, dst} {
				if which == 1-i {
					continue
				}
				delimited := b.before
				b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
					in.StartAfter = nil
					return delimited(ctx, in)
				}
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
	if split < 50 {
		t.Errorf("%d joins split, want many more", split)
	}
}

// The source's filters pick a split folder's keys, each counted once.
func TestJoinHugeFoldersSelected(t *testing.T) {
	keys := append(numbered("a/k", 3000), numbered("b/k", 3000)...)
	synctest.Test(t, func(t *testing.T) {
		sel := &selection{rules: []filterRule{{pattern: "*7", glob: mustGlob(t, "*7", true)}}}
		src := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
		dst := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
		rep := &recordingReporter{}
		r := newRangeJoin(t.Context(), src, dst, 8, sel, rep)
		r.run()
		want := some(keys, func(i int) bool { return i%10 != 7 })
		r.check(t, want, keys)
		if rep.objects != int64(len(want)) {
			t.Errorf("%d found, want %d", rep.objects, len(want))
		}
		if _, _, begun := src.counts(); begun == 0 {
			t.Error("no ranges begun")
		}
	})
}

// Where one side's folders can't be listed by their own prefix (AccessDenied), they are listed from the side's, each by one
// worker, and each key is still joined and counted once.
func TestJoinHugeFoldersRefused(t *testing.T) {
	keys := append(numbered("a/k", 1500), numbered("b/k", 1500)...)
	half := some(keys, func(i int) bool { return i%2 == 0 })
	for _, refused := range []string{"source", "destination", "both"} {
		t.Run(refused, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				src := withDelimiter(&flatBucket{keys: half, pageSize: 100, delay: 5 * time.Millisecond})
				dst := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
				refuse := func(b *flatBucket) {
					delimited := b.before
					b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
						if aws.ToString(in.Prefix) != "" {
							return nil, &smithy.GenericAPIError{Code: "AccessDenied", Message: "not that prefix"}
						}
						return delimited(ctx, in)
					}
				}
				if refused != "destination" {
					refuse(src)
				}
				if refused != "source" {
					refuse(dst)
				}
				rep := &recordingReporter{}
				r := newRangeJoin(t.Context(), src, dst, 8, nil, rep)
				r.run()
				r.check(t, half, keys)
				if rep.objects != int64(len(half)) {
					t.Errorf("%d found, want %d", rep.objects, len(half))
				}
			})
		})
	}
}

// A split folder fails the join, on the side at fault, where a range's listing fails, where a key is missing between two
// ranges, and where the request that checks for one fails.
func TestJoinHugeFoldersFail(t *testing.T) {
	keys := append(numbered("a/k", 3000), numbered("b/k", 3000)...)
	boom := errors.New("boom")
	begins := func(in *s3.ListObjectsV2Input) bool {
		return in.StartAfter != nil && in.ContinuationToken == nil && aws.ToString(in.Delimiter) == ""
	}
	nothing := func() *s3.ListObjectsV2Output { return &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)} }
	for _, c := range []struct {
		name  string
		after func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) // the answer from a start-after
		want  error
	}{
		{"a range's listing", func(*s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) { return nil, boom }, boom},
		{"a key missing where two ranges meet", func(*s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
			return nothing(), nil
		}, errKeyOrder},
		{"the check of where two ranges meet", func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
			if aws.ToInt32(in.MaxKeys) == 1 { // the check's (firstAfter)
				return nil, boom
			}
			return nothing(), nil
		}, boom},
	} {
		for _, bad := range []string{"source", "destination"} {
			t.Run(c.name+", "+bad, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					src := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
					dst := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
					r := newRangeJoin(t.Context(), src, dst, 8, nil, silentReporter{})
					store, lister, other := src, r.srcLister, r.dstLister
					if bad == "destination" {
						store, lister, other = dst, r.dstLister, r.srcLister
					}
					delimited := store.before
					store.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
						if begins(in) {
							return c.after(in)
						}
						return delimited(ctx, in)
					}
					r.run()
					if err := lister.listError(); !errors.Is(err, c.want) {
						t.Errorf("the %s's error is %v, want %v", bad, err, c.want)
					}
					if err := other.listError(); err != nil {
						t.Errorf("the other side's error is %v, want none", err)
					}
				})
			})
		}
	}
}

// A local side's folder is split too, unless it holds a folder.
func TestJoinHugeFoldersLocal(t *testing.T) {
	keys := append(numbered("a/k", 1000), numbered("b/k", 1000)...)
	local := some(keys, func(i int) bool { return i%3 > 0 })
	dir := t.TempDir()
	for _, f := range []string{"a", "b"} {
		if err := os.Mkdir(filepath.Join(dir, f), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range local {
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(k)), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, inside := range []bool{false, true} {
		if inside {
			for _, f := range []string{"a", "b"} {
				if err := os.Mkdir(filepath.Join(dir, f, "sub"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
		}
		for _, source := range []bool{true, false} {
			t.Run(fmt.Sprintf("local source %v, with folders inside %v", source, inside), func(t *testing.T) {
				bucket := withDelimiter(&flatBucket{keys: keys, pageSize: 50, delay: time.Millisecond})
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
				if _, _, begun := bucket.counts(); (begun > 0) == inside {
					t.Errorf("%d ranges begun, with folders inside the local side's: %v", begun, inside)
				}
				if len(r.j.sy.errors) > 0 {
					t.Error(<-r.j.sy.errors)
				}
			})
		}
	}
}
