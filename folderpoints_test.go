package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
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

// A big folder with many small ones after it takes about as long as where no folder is looked up: the small ones don't
// use up the ranges that may give little, nor keep the big one from being split at its keys.
func TestSplitAtFoldersSmall(t *testing.T) {
	keys := append(numbered("k", 150), folderKeys("", []string{"m"}, 5000)...)
	for i := range 90 {
		keys = append(keys, fmt.Sprintf("n%04d/x", i))
	}
	for _, how := range []string{"list", "join"} {
		t.Run(how, func(t *testing.T) {
			var took [2]time.Duration
			for i := range took {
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
						took[i] = time.Since(start)
						if err != nil || !slices.Equal(got, keys) {
							t.Fatalf("error %v, listed %d keys, want %d, each once", err, len(got), len(keys))
						}
					} else {
						r := newRangeJoin(t.Context(), src, dst, 16, nil, silentReporter{})
						r.run()
						took[i] = time.Since(start)
						r.check(t, keys, keys)
					}
					if lookups(src)+lookups(dst) == 0 {
						t.Error("no lookup of folders")
					}
				})
			}
			t.Logf("%s without folders, %s with", took[0], took[1])
			if serial := time.Duration(len(keys)/100) * 5 * time.Millisecond; took[1] > serial/2 {
				t.Errorf("took %s, want at most half of the %s one page at a time takes", took[1], serial)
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

// Keys in no folder, or in many small ones, are listed with no lookup of folders.
func TestNoFolderLookup(t *testing.T) {
	small := numbered("a", 300)
	for i := range 2000 {
		small = append(small, fmt.Sprintf("b%05d/x", i))
	}
	for name, keys := range map[string][]string{"flat": numbered("k", 3000), "small folders": small} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
				got, err := listed(t.Context(), b, "", 16)
				if err != nil || !slices.Equal(got, keys) {
					t.Fatalf("error %v, listed %d keys, want %d, each once", err, len(got), len(keys))
				}
				if n := lookups(b); n != 0 {
					t.Errorf("%d lookups of folders, want none", n)
				}
			})
		})
	}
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
	if f.ask("a") {
		t.Error("another lookup with a small folder found")
	}

	f = folderPoints{}
	if !f.ask("b") {
		t.Fatal("no first lookup")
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
