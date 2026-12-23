package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// looseFirst is the listing benchmark's loosefirst layout, a tenth of its size: 150 keys in no folder, then 16 folders of
// 250, under prefix.
func looseFirst(prefix string) []string {
	folders := make([]string, 16)
	for i := range folders {
		folders[i] = fmt.Sprintf("m%04d", i)
	}
	return append(numbered(prefix+"k", 150), folderKeys(prefix, folders, 250)...)
}

// lookups counts the listings with a delimiter from a start-after: only a lookup of folders makes one.
func lookups(b *flatBucket) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, in := range b.reqs {
		if aws.ToString(in.Delimiter) != "" && in.StartAfter != nil {
			n++
		}
	}
	return n
}

// A flat start with big folders after it is listed, and joined, by key ranges split at the folders: faster than where the
// store refuses the listing that finds them, which costs nothing else. On the synctest bubble's clock, as TestListSpans.
func TestSplitAtFolders(t *testing.T) {
	const pageSize, delay = 100, 5 * time.Millisecond
	bucket := func(keys []string, delimiter bool) *flatBucket {
		b := &flatBucket{keys: keys, pageSize: pageSize, delay: delay}
		if delimiter {
			return withDelimiter(b)
		}
		return b // it answers a listing with a delimiter with an error
	}
	t.Run("list", func(t *testing.T) {
		keys := looseFirst("")
		var took [2]time.Duration
		for i, delimiter := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				b := bucket(keys, delimiter)
				start := time.Now()
				got, err := listed(t.Context(), b, "", 16)
				took[i] = time.Since(start)
				if err != nil || !slices.Equal(got, keys) {
					t.Fatalf("delimiter %v: error %v, listed %d keys, want %d, each once", delimiter, err, len(got), len(keys))
				}
				if n := lookups(b); n == 0 || n > maxFolderLookups {
					t.Errorf("delimiter %v: %d lookups of folders, want 1 to %d", delimiter, n, maxFolderLookups)
				}
			})
		}
		t.Logf("%s split at guesses, %s at folders", took[0], took[1])
		if took[1] >= took[0] {
			t.Errorf("took %s split at the folders, want less than %s without", took[1], took[0])
		}
	})
	for _, sub := range []string{"", "logs/"} {
		t.Run("join "+sub, func(t *testing.T) {
			keys := looseFirst(sub)
			var took [2]time.Duration
			for i, delimiter := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					src, dst := bucket(keys, true), bucket(keys, true)
					if !delimiter {
						refuseLookups(src)
						refuseLookups(dst)
					}
					r := newRangeJoin(t.Context(), src, dst, 16, nil, silentReporter{})
					start := time.Now()
					r.run()
					took[i] = time.Since(start)
					r.check(t, keys, keys)
					for _, b := range []*flatBucket{src, dst} {
						if n := lookups(b); n > maxFolderLookups {
							t.Errorf("delimiter %v: %d lookups of folders, want at most %d", delimiter, n, maxFolderLookups)
						}
					}
					if lookups(src)+lookups(dst) == 0 {
						t.Errorf("delimiter %v: no lookup of folders", delimiter)
					}
				})
			}
			t.Logf("%s split at guesses, %s at folders", took[0], took[1])
			if took[1] >= took[0] {
				t.Errorf("took %s split at the folders, want less than %s without", took[1], took[0])
			}
		})
	}
}

// Small folders after big ones cost at most a few rounds of requests more than where no folder is looked up: they don't
// use up the ranges that may give little, nor keep the big ones from being split at their keys. The small ones are tried
// first in one layout, and once a big one has been in the other.
//
// Listings whose requests end at the same instant go on in any order, which decides the ranges begun next, so the time
// varies by some rounds from run to run. Each run with folders must be split well; the two ways are compared by their medians.
func TestSplitAtFoldersSmall(t *testing.T) {
	oneBig := append(numbered("k", 150), folderKeys("", []string{"m"}, 5000)...)
	for i := range 90 {
		oneBig = append(oneBig, fmt.Sprintf("n%04d/x", i))
	}
	someBig := numbered("k", 150)
	for i := range 16 {
		n := 500
		if i%4 == 3 {
			n = 1
		}
		someBig = append(someBig, folderKeys("", []string{fmt.Sprintf("m%02d", i)}, n)...)
	}
	for _, how := range []string{"list", "join", "list, some big", "join, some big"} {
		t.Run(how, func(t *testing.T) {
			how, some := strings.CutSuffix(how, ", some big")
			keys := oneBig
			if some {
				keys = someBig
			}
			const runs = 9
			serial := time.Duration(len(keys)/100) * 5 * time.Millisecond
			var all [2][]time.Duration
			for n := range 2 * runs {
				i := n % 2
				var took time.Duration
				synctest.Test(t, func(t *testing.T) {
					src := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
					dst := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
					if i == 0 {
						refuseLookups(src)
						refuseLookups(dst)
					}
					start := time.Now()
					if how == "list" {
						got, err := listed(t.Context(), src, "", 16)
						took = time.Since(start)
						if err != nil || !slices.Equal(got, keys) {
							t.Fatalf("error %v, listed %d keys, want %d, each once", err, len(got), len(keys))
						}
					} else {
						r := newRangeJoin(t.Context(), src, dst, 16, nil, silentReporter{})
						r.run()
						took = time.Since(start)
						r.check(t, keys, keys)
					}
					if lookups(src)+lookups(dst) == 0 {
						t.Error("no lookup of folders")
					}
				})
				if i == 1 && took > serial/2 {
					t.Errorf("took %s, want at most half of the %s one page at a time takes", took, serial)
				}
				all[i] = append(all[i], took)
			}
			for _, times := range all {
				slices.Sort(times)
			}
			t.Logf("%s without folders, %s with", all[0], all[1])
			if without, with := all[0][runs/2], all[1][runs/2]; with > without+6*5*time.Millisecond {
				t.Errorf("a median of %s, want at most 6 requests' time more than the %s without folders", with, without)
			}
		})
	}
}

// refuseLookups has b, which takes a delimiter, refuse one from a start-after.
func refuseLookups(b *flatBucket) {
	answer := b.before
	b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
		if aws.ToString(in.Delimiter) != "" && in.StartAfter != nil {
			return nil, fmt.Errorf("no delimiter with a start-after")
		}
		return answer(ctx, in)
	}
}

// Keys in no folder are listed with no lookup of folders, and so are many small ones but where a page has the first few.
func TestNoFolderLookup(t *testing.T) {
	small := func(loose int) []string {
		keys := numbered("a", loose)
		for i := range 2000 {
			keys = append(keys, fmt.Sprintf("b%05d/x", i))
		}
		return keys
	}
	for name, c := range map[string]struct {
		keys []string
		most int
	}{
		"flat":          {numbered("k", 3000), 0},
		"small folders": {small(300), 0},
		// The page that leaves the loose keys has two folders, which could be big. Too many come after it to split at.
		"small folders from within a page": {small(298), maxFolderLookups},
	} {
		t.Run(name, func(t *testing.T) {
			keys := c.keys
			synctest.Test(t, func(t *testing.T) {
				b := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond, truncate: true})
				got, err := listed(t.Context(), b, "", 16)
				if err != nil || !slices.Equal(got, keys) {
					t.Fatalf("error %v, listed %d keys, want %d, each once", err, len(got), len(keys))
				}
				if n := lookups(b); n > c.most {
					t.Errorf("%d lookups of folders, want at most %d", n, c.most)
				}
			})
		})
	}
}

// A lookup that never answers holds nothing up: it is cancelled once every key is listed, or joined.
func TestFolderLookupStuck(t *testing.T) {
	keys := looseFirst("")
	bucket := func(cancelled *atomic.Int64) *flatBucket {
		b := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
		answer := b.before
		b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
			if aws.ToString(in.Delimiter) != "" && in.StartAfter != nil {
				<-ctx.Done()
				cancelled.Add(1)
				return nil, ctx.Err()
			}
			return answer(ctx, in)
		}
		return b
	}
	t.Run("list", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var cancelled atomic.Int64
			got, err := listed(t.Context(), bucket(&cancelled), "", 16)
			if err != nil || !slices.Equal(got, keys) || cancelled.Load() != 1 {
				t.Errorf("error %v, listed %d keys, want %d; %d lookups cancelled, want 1", err, len(got), len(keys),
					cancelled.Load())
			}
		})
	})
	t.Run("join", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var cancelled atomic.Int64
			r := newRangeJoin(t.Context(), bucket(&cancelled), bucket(&cancelled), 16, nil, silentReporter{})
			r.run()
			r.check(t, keys, keys)
			if n := cancelled.Load(); n < 1 || n > 2 {
				t.Errorf("%d lookups cancelled, want one a side at most", n)
			}
		})
	})
}

func TestFolderPoints(t *testing.T) {
	var f folderPoints
	for _, c := range []struct {
		key  string
		want bool
	}{{"m5/k", true}, {"m5/k", false}, {"m7/k", false}, {"m2/k", true}, {"m3/k", false}, {"m1/k", true}, {"m0/k", false}} {
		if got := f.ask(c.key); got != c.want { // the last: past maxFolderLookups
			t.Errorf("ask(%q) = %v, want %v", c.key, got, c.want)
		}
		if c.want && f.ask("a") {
			t.Errorf("a lookup while the one after %q is in flight", c.key)
		}
		f.add(nil, nil)
	}
	f.add([]string{"m6/", "m7/"}, nil)
	f.add([]string{"m3/", "m6/", "m7/"}, nil)
	if got, want := f.after("m3/"), []string{"m6/", "m7/"}; !slices.Equal(got, want) {
		t.Errorf("after m3/: %q, want %q", got, want)
	}
	if got, want := f.after("m3"), []string{"m3/", "m6/", "m7/"}; !slices.Equal(got, want) {
		t.Errorf("after m3: %q, want %q", got, want)
	}
}

// Folders are split at a few at a time until one proves big, and no more once one proves small; a lookup that failed is
// the last.
func TestFolderPointsTried(t *testing.T) {
	names := []string{"a/", "b/", "c/", "d/", "e/", "f/"}
	usable := func(f *folderPoints, want bool, when string) {
		t.Helper()
		if got := len(f.after("")) > 0; got != want {
			t.Errorf("%s: folders to split at %v, want %v", when, got, want)
		}
	}
	var f folderPoints
	f.add(names, nil)
	f.begin("a/guess")
	for _, n := range names[:maxFolderTries] {
		usable(&f, true, "before "+n)
		f.begin(n)
	}
	usable(&f, false, "as many as may be tried")
	f.result("a/guess", false)
	f.result("a/", true)
	usable(&f, true, "one big")
	f.result("a/", false) // its result is in
	usable(&f, true, "one big, at its end")
	f.result("b/", false)
	usable(&f, false, "one small")
	if f.spare() != provenSpare {
		t.Error("the requests to spare went with a small folder after a big one")
	}
	if f.ask("a") {
		t.Error("another lookup with a small folder found")
	}

	f = folderPoints{}
	if !f.ask("b") {
		t.Fatal("no first lookup")
	}
	if f.spare() != 0 {
		t.Error("requests to spare before a folder has proved big")
	}
	f.add(nil, errors.New("denied"))
	if f.ask("a") {
		t.Error("another lookup after one failed")
	}
}

// Only folders of the level after the key come back, and none from a level with more than a page of them.
func TestFoldersAfter(t *testing.T) {
	for _, truncated := range []bool{false, true} {
		b := &flatBucket{before: func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
			if aws.ToString(in.Prefix) != "a/" || aws.ToString(in.Delimiter) != "/" || aws.ToString(in.StartAfter) != "a/m1/k" ||
				in.ContinuationToken != nil {
				t.Errorf("asked %+v", in)
			}
			out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(truncated)}
			for _, f := range []string{"a/m1/", "a/m2/", "a/m3/", "b/"} { // S3 gives m1/ again: it holds keys after a/m1/k
				out.CommonPrefixes = append(out.CommonPrefixes, types.CommonPrefix{Prefix: aws.String(f)})
			}
			return out, nil
		}}
		got, err := foldersAfter(t.Context(), b, s3.ListObjectsV2Input{Bucket: aws.String("bkt"), Prefix: aws.String("a"),
			ContinuationToken: aws.String("t")}, "a/", "a/m1/k")
		want := "a/m2/ a/m3/"
		if truncated {
			want = ""
		}
		if err != nil || strings.Join(got, " ") != want {
			t.Errorf("truncated %v: %q, error %v; want %q", truncated, got, err, want)
		}
	}
}
