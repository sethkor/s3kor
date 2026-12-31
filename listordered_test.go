package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ordered lists b under prefix through listOrdered, giving put each page, and returns its error.
func ordered(ctx context.Context, b *flatBucket, prefix string, workers int, put func(lsPage) error) error {
	input := s3.ListObjectsV2Input{Bucket: aws.String("bkt"), Prefix: nonEmpty(prefix)}
	first, err := b.ListObjectsV2(ctx, &input)
	if err != nil {
		return err
	}
	return listOrdered(ctx, b, input, first, workers, prefix, new(BucketLister).objectPage, put)
}

// orderedKeys is the lines ordered prints, and its error.
func orderedKeys(ctx context.Context, b *flatBucket, prefix string, workers int) ([]string, error) {
	var out bytes.Buffer
	err := ordered(ctx, b, prefix, workers, func(p lsPage) error {
		out.Write(p.text)
		return nil
	})
	if out.Len() == 0 {
		return nil, err
	}
	return strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n"), err
}

// The keys come out in key order, in much less time than one page at a time where there are many, for few requests more.
// In a synctest bubble, so the times are those of the requests alone. The layouts are the listing benchmark's
// (internal/stagingset), in pages of 100 where they have 1,000 there, and some longer ones.
func TestListOrdered(t *testing.T) {
	folders := func(pre string, n, keys int) []string {
		names := make([]string, n)
		for i := range names {
			names[i] = fmt.Sprintf("%s%04d", pre, i)
		}
		return folderKeys("p/", names, keys)
	}
	var days []string
	for m := range 12 {
		for d := range 28 {
			days = append(days, folderKeys("p/2026/", []string{fmt.Sprintf("%02d/%02d", m+1, d+1)}, 50)...)
		}
	}
	for _, c := range []struct {
		name   string
		keys   []string
		faster float64 // how many times as fast as one page at a time it must be
	}{
		{"flat", numbered("p/k", 2000), 1.8},
		{"flat, long", numbered("p/k", 60000), 8},
		{"big", folders("f", 16, 625), 5},
		{"mixed", append(folders("0big", 1, 200), folders("f", 300, 1)...), 0.9},
		{"tiny", folders("f", 500, 2), 0.9},
		{"smallfirst", slices.Concat(folders("0big", 1, 200), folders("f", 12, 1), folders("g", 24, 100)), 1.5},
		{"medium", append(folders("0big", 1, 200), folders("f", 200, 15)...), 2},
		{"loosefirst", append(numbered("p/k", 150), folders("m", 16, 250)...), 2.5},
		{"twohuge", folders("f", 2, 2000), 2.5},
		{"days", days, 3},
	} {
		// From above, by the prefix without its /, the listing is the same.
		for _, prefix := range []string{"p/", "p", ""} {
			t.Run(c.name+" under "+prefix, func(t *testing.T) {
				if !slices.IsSorted(c.keys) {
					t.Fatal("the test's keys aren't in key order")
				}
				synctest.Test(t, func(t *testing.T) {
					b := withDelimiter(&flatBucket{keys: c.keys, pageSize: 100, delay: 50 * time.Millisecond})
					start := time.Now()
					got, err := orderedKeys(t.Context(), b, prefix, listWorkers)
					took := time.Since(start)
					if err != nil || !slices.Equal(got, c.keys) {
						t.Fatalf("error %v, %d lines; want the %d keys, in order", err, len(got), len(c.keys))
					}
					pages := (len(c.keys) + b.pageSize - 1) / b.pageSize
					all, _, _ := b.counts()
					faster := float64(time.Duration(pages)*b.delay) / float64(took)
					t.Logf("%d requests for %d pages, %.1f times as fast as one page at a time", all, pages, faster)
					if faster < c.faster {
						t.Errorf("%.1f times as fast as one page at a time, want at least %.1f", faster, c.faster)
					}
					// A lookup may be one more than lookupPages allows for each level gone through at once.
					if most := spanRequests(len(c.keys), b.pageSize, listWorkers, 0) + provenSpare + maxFolderLookups +
						2*pages/lookupPages; all > most {
						t.Errorf("%d requests, want at most %d", all, most)
					}
					if b.top > 2*listWorkers {
						t.Errorf("%d requests at once", b.top)
					}
				})
			})
		}
	}
}

// Whatever the keys, and however long each request takes, every key is printed once, in key order.
func TestListOrderedRandom(t *testing.T) {
	rng := rand.New(rand.NewPCG(425, 1))
	chars := []string{"a", "b", "0", "9", "z", "/", "-", " ", "é", "日", "😀", "\uffff"}
	for run := range 300 {
		var keys []string
		for range 30 + rng.IntN(600) {
			var sb strings.Builder
			for range 1 + rng.IntN(6) {
				sb.WriteString(chars[rng.IntN(len(chars))])
			}
			keys = append(keys, sb.String())
		}
		slices.Sort(keys)
		keys = slices.Compact(keys)
		delays := make([]time.Duration, 64)
		for i := range delays {
			delays[i] = time.Duration(rng.IntN(2000)) * time.Microsecond
		}
		prefix, size, workers := []string{"", "a", "é"}[rng.IntN(3)], 2+rng.IntN(20), 1+rng.IntN(listWorkers)
		var want []string
		for _, k := range keys {
			if strings.HasPrefix(k, prefix) {
				want = append(want, k)
			}
		}
		synctest.Test(t, func(t *testing.T) {
			b := withDelimiter(&flatBucket{keys: keys, pageSize: size})
			answer := b.before
			b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				b.mu.Lock()
				d := delays[len(b.reqs)%len(delays)]
				b.mu.Unlock()
				time.Sleep(d)
				return answer(ctx, in)
			}
			if got, err := orderedKeys(t.Context(), b, prefix, workers); err != nil || !slices.Equal(got, want) {
				t.Errorf("run %d: error %v, %d lines; want the %d keys, in order", run, err, len(got), len(want))
			}
		})
	}
}

// A reader that stops reading stops the listing, with no more than maxHeldBytes waiting beside the pages then in flight,
// and one that goes on again gets the rest.
func TestListOrderedHoldsBounded(t *testing.T) {
	long := strings.Repeat("x", 1000)
	keys := make([]string, 60000)
	for i := range keys {
		keys[i] = fmt.Sprintf("%05d%s", i, long)
	}
	synctest.Test(t, func(t *testing.T) {
		b := withDelimiter(&flatBucket{keys: keys, pageSize: 1000, delay: 50 * time.Millisecond})
		printed, stopped := 0, 0
		err := ordered(t.Context(), b, "", listWorkers, func(p lsPage) error {
			if printed == 0 {
				time.Sleep(time.Hour)
				stopped, _, _ = b.counts()
				time.Sleep(time.Hour)
				if all, _, _ := b.counts(); all != stopped {
					t.Errorf("%d requests an hour after the reader stopped, %d after two: want none more", stopped, all)
				}
			}
			for line := range bytes.Lines(p.text) {
				if printed >= len(keys) || string(line) != keys[printed]+"\n" {
					return fmt.Errorf("line %d is %.10q, not that key", printed, line)
				}
				printed++
			}
			return nil
		})
		if err != nil || printed != len(keys) {
			t.Errorf("error %v, %d lines, want %d", err, printed, len(keys))
		}
		page := len(keys[0]+"\n") * b.pageSize
		if most := maxHeldBytes/page + listWorkers + 2 + spareRequests; stopped > most || stopped < 4 {
			t.Errorf("%d requests before it stopped, want 4 to %d", stopped, most)
		}
	})
}

// A line that can't be written, as on a closed pipe, ends the listing at once: the requests in flight are cancelled, and
// no more are made or lines tried.
func TestListOrderedStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := withDelimiter(&flatBucket{keys: numbered("k", 60000), pageSize: 100, delay: time.Second})
		closed := errors.New("closed pipe")
		puts, made := 0, 0
		var at time.Time
		err := ordered(t.Context(), b, "", listWorkers, func(lsPage) error {
			if puts++; puts < 20 {
				return nil
			}
			at = time.Now()
			made, _, _ = b.counts()
			return closed
		})
		if !errors.Is(err, closed) || puts != 20 {
			t.Errorf("error %v after %d writes, want the 20th's", err, puts)
		}
		// Workers waiting for the lock as the write fails may each begin one more.
		if all, _, _ := b.counts(); all > made+listWorkers+1 || time.Since(at) != 0 {
			t.Errorf("%d requests made after it, over %v; want it to end at once", all-made, time.Since(at))
		}
	})
	synctest.Test(t, func(t *testing.T) { // a stop from outside
		b := withDelimiter(&flatBucket{keys: numbered("k", 60000), pageSize: 100, delay: time.Second})
		ctx, cancel := context.WithTimeout(t.Context(), 5500*time.Millisecond)
		defer cancel()
		start := time.Now()
		if _, err := orderedKeys(ctx, b, "", listWorkers); !errors.Is(err, context.DeadlineExceeded) ||
			time.Since(start) != 5500*time.Millisecond {
			t.Errorf("error %v after %v, want the context's at once", err, time.Since(start))
		}
	})
}

// A range that fails ends the output where listing one page at a time would: every key before it is printed, none after.
func TestListOrderedFails(t *testing.T) {
	keys := numbered("k", 20000)
	refused := errors.New("refused")
	for _, bad := range []string{"k00950", "k07777", "k19999"} {
		synctest.Test(t, func(t *testing.T) {
			b := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 50 * time.Millisecond})
			failed := ""
			b.after = func(in *s3.ListObjectsV2Input, out *s3.ListObjectsV2Output) {
				if in.ContinuationToken != nil && slices.ContainsFunc(out.Contents, func(o types.Object) bool {
					return aws.ToString(o.Key) == bad
				}) {
					failed = aws.ToString(in.ContinuationToken) // the last key before the page
					*out = s3.ListObjectsV2Output{IsTruncated: aws.Bool(true)}
				}
			}
			got, err := orderedKeys(t.Context(), b, "", listWorkers)
			if failed == "" { // a range began at the page, so nothing failed
				if err != nil || !slices.Equal(got, keys) {
					t.Errorf("%s: error %v, %d lines, want every key", bad, err, len(got))
				}
				return
			}
			if !errors.Is(err, errNoContinuation) || len(got) == 0 || !slices.Equal(got, keys[:len(got)]) ||
				got[len(got)-1] != failed {
				t.Errorf("%s: error %v after %d lines; want a missing token's, after every key to %s", bad, err, len(got), failed)
			}
		})
	}

	// A guess, or a lookup of folders, that is refused costs speed only.
	for name, refuse := range map[string]func(*s3.ListObjectsV2Input) bool{
		"start-after": func(in *s3.ListObjectsV2Input) bool { return in.StartAfter != nil && in.Delimiter == nil },
		"delimiter":   func(in *s3.ListObjectsV2Input) bool { return in.Delimiter != nil },
	} {
		all := folderKeys("", []string{"a", "b", "c"}, 1500)
		b := withDelimiter(&flatBucket{keys: all, pageSize: 100})
		answer := b.before
		b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
			if refuse(in) {
				return nil, refused
			}
			return answer(ctx, in)
		}
		if got, err := orderedKeys(t.Context(), b, "", listWorkers); err != nil || !slices.Equal(got, all) {
			t.Errorf("%s refused: error %v, %d lines, want every key", name, err, len(got))
		}
	}
}

// ls prints the same with --no-parallel-listing as without, plain, with --long and as JSON, with its filters, and for a
// pattern of one level.
func TestLsSameInParallel(t *testing.T) {
	b := &fakeBucket{keys: append(folderKeys("d/", []string{"a", "b", "c"}, 45), numbered("d/k", 90)...), pageSize: 10,
		serialDelay: -1}
	for _, c := range []struct {
		name, uri string
		sf        *selectFlags
		view      lsView
		json      bool
	}{
		{name: "plain", uri: "s3://bkt/d/"},
		{name: "the whole bucket", uri: "s3://bkt"},
		{name: "long", uri: "s3://bkt/d/", view: lsView{long: true}},
		{name: "json", uri: "s3://bkt/d/", json: true},
		{name: "a filter", uri: "s3://bkt/d/", sf: &selectFlags{rules: []filterRule{{pattern: "*3", glob: mustGlob(t, "*3", true)}}}},
		{name: "one level", uri: "s3://bkt/d/*", sf: &selectFlags{}},
	} {
		run := func(serial bool) string {
			b.mu.Lock()
			b.lists = nil
			b.mu.Unlock()
			bl, out := lsLister(t, &fakeS3{answer: b.answer}, c.uri, c.sf, false, c.view)
			bl.serial, bl.threads = serial, 30
			if c.json {
				bl.json = newReporter(outputJSON, out, out, false).(*jsonReporter)
			}
			if err := bl.List(false); err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			if b.ranged() == serial {
				t.Errorf("%s, serial %v: listings %v", c.name, serial, b.lists)
			}
			if c.json {
				if n, lines := bl.json.t.objects.Load(), strings.Count(out.String(), "\n"); int(n) != lines {
					t.Errorf("%s: %d objects counted, %d lines", c.name, n, lines)
				}
			}
			return out.String()
		}
		if one, many := run(true), run(false); one != many || one == "" {
			t.Errorf("%s: one page at a time printed\n%s\nand in parallel\n%s", c.name, one, many)
		}
	}
}
