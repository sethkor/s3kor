package main

import (
	"context"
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
	f.add([]string{"m6/", "m7/"})
	f.add([]string{"m3/", "m6/", "m7/"})
	if got, want := f.after("m3/"), []string{"m6/", "m7/"}; !slices.Equal(got, want) {
		t.Errorf("after m3/: %q, want %q", got, want)
	}
	if got, want := f.after("m3"), []string{"m3/", "m6/", "m7/"}; !slices.Equal(got, want) {
		t.Errorf("after m3: %q, want %q", got, want)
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
