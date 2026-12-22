package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// flatBucket is a bucket of keys, sorted, for listings without a delimiter. Its tokens are the last key given, as
// S3's in effect are, so keys can be deleted as they are listed. Each request takes delay.
type flatBucket struct {
	mu       sync.Mutex
	keys     []string
	pageSize int
	delay    time.Duration
	truncate bool // a lookup of folders is truncated where more than a page of entries is left (withDelimiter)
	reqs     []*s3.ListObjectsV2Input
	now, top int // requests in flight, and the most at once
	// before, when set, may answer a request itself (an output or an error), after its delay, or change it.
	before func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error)
	// after, when set, may change an answer.
	after func(in *s3.ListObjectsV2Input, out *s3.ListObjectsV2Output)
}

func (b *flatBucket) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	asked := *in
	b.mu.Lock()
	b.reqs = append(b.reqs, &asked)
	b.now++
	b.top = max(b.top, b.now)
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.now--
		b.mu.Unlock()
	}()
	select {
	case <-time.After(b.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	in = &s3.ListObjectsV2Input{Prefix: in.Prefix, Delimiter: in.Delimiter, StartAfter: in.StartAfter,
		ContinuationToken: in.ContinuationToken, MaxKeys: in.MaxKeys}
	if b.before != nil {
		if out, err := b.before(ctx, in); out != nil || err != nil {
			return out, err
		}
	}
	if aws.ToString(in.Delimiter) != "" {
		return nil, errors.New("flatBucket takes no delimiter")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	from := max(aws.ToString(in.StartAfter), aws.ToString(in.ContinuationToken))
	at := sort.Search(len(b.keys), func(i int) bool { return b.keys[i] > from })
	size := b.pageSize
	if n := aws.ToInt32(in.MaxKeys); n > 0 {
		size = min(size, int(n))
	}
	out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}
	for _, k := range b.keys[at:] {
		if !strings.HasPrefix(k, aws.ToString(in.Prefix)) {
			continue
		}
		if len(out.Contents) == size {
			out.IsTruncated, out.NextContinuationToken = aws.Bool(true), out.Contents[size-1].Key
			break
		}
		out.Contents = append(out.Contents, types.Object{Key: aws.String(k), Size: aws.Int64(1)})
	}
	if b.after != nil {
		b.after(in, out)
	}
	return out, nil
}

// remove deletes objects from the bucket.
func (b *flatBucket) remove(objects []types.Object) {
	b.mu.Lock()
	defer b.mu.Unlock()
	gone := map[string]bool{}
	for _, o := range objects {
		gone[aws.ToString(o.Key)] = true
	}
	b.keys = slices.DeleteFunc(slices.Clone(b.keys), func(k string) bool { return gone[k] })
}

// counts is the requests made: all of them, the serial listing's (never from a start-after), and the ranges begun (not
// the lookups of folders, with a delimiter from a start-after).
func (b *flatBucket) counts() (all, serial, begun int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, r := range b.reqs {
		switch {
		case r.StartAfter == nil:
			serial++
		case r.ContinuationToken == nil && aws.ToString(r.Delimiter) == "":
			begun++
		}
	}
	return len(b.reqs), serial, begun
}

// spanRequests is the most requests listing n keys by key range may make: each that gives less than half a page is
// one of spareRequests, or of one more for every 4 that gave a page, or a range's last (a range for each worker and the
// serial listing); each other gives at least half a page. Only a listing that made lookups of the level's folders may
// make those as well, and provenSpare more.
func spanRequests(n, pageSize, workers, lookups int) int {
	pages := 2 * n / pageSize
	most := pages + pages/4 + spareRequests + workers + 1
	if lookups > 0 {
		most += lookups + provenSpare
	}
	return most
}

// lookups is the listings asked for with a delimiter.
func (b *flatBucket) lookups() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, r := range b.reqs {
		if aws.ToString(r.Delimiter) != "" {
			n++
		}
	}
	return n
}

// listed lists api under prefix through listAllObjects, and returns the keys given, sorted.
func listed(ctx context.Context, api s3.ListObjectsV2APIClient, prefix string, workers int) ([]string, error) {
	var (
		mu   sync.Mutex
		keys []string
	)
	err := listAllObjects(ctx, api, "bkt", prefix, workers, func(objects []types.Object) {
		mu.Lock()
		defer mu.Unlock()
		for _, o := range objects {
			keys = append(keys, aws.ToString(o.Key))
		}
	})
	slices.Sort(keys)
	return keys, err
}

// numbered is n keys that count up from 0 after prefix, zero-padded to 5 digits.
func numbered(prefix string, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s%05d", prefix, i)
	}
	return keys
}

// oddKeys is n keys in one level, in key order: IMG_00000.JPG and so on for the first 8 in 11, then names of several
// shapes with characters that sort and encode awkwardly. The integration tests list 3,300 on real servers: the second
// page of 1,000, all of one shape, has split points, and the ranges from them run through the other shapes.
func oddKeys(n int) []string {
	shapes := []string{"k%05d", "a b+%05d&=", "é%05d", "日本%05d", "z~%05d", "😀%05d"}
	var keys []string
	for i := range n {
		shape := "IMG_%05d.JPG"
		if i >= n*8/11 {
			shape = shapes[i%len(shapes)]
		}
		keys = append(keys, fmt.Sprintf(shape, i))
	}
	slices.Sort(keys)
	return keys
}

// Each case runs in a synctest bubble: the fake's delays pass on the bubble's clock, which moves only once every goroutine
// is waiting, so how far the ranges get ahead of the serial listing doesn't depend on how busy the machine is.
func TestListSpans(t *testing.T) {
	hash := func(i int) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(i))))[:32] }
	each := func(n int, key func(i int) string) []string {
		keys := make([]string, n)
		for i := range keys {
			keys[i] = key(i)
		}
		slices.Sort(keys)
		return slices.Compact(keys)
	}
	day := time.Date(2023, 11, 5, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name, prefix string
		keys         []string
		split        bool // the serial listing must have been spared at least a third of a plain one's pages
	}{
		{"sequential, as the benchmark's flat layout", "listing/flat/", numbered("listing/flat/k", 2000), true},
		{"numbers without padding", "", each(2000, func(i int) string { return fmt.Sprint(i) }), true},
		{"numbers with a suffix", "p/", each(2000, func(i int) string { return fmt.Sprintf("p/%06d.txt", i*7) }), true},
		{"dates", "", each(2000, func(i int) string {
			return day.Add(time.Duration(i)*5*time.Hour).Format("2006-01-02T15:04:05Z") + ".log"
		}), true},
		{"hashes", "", each(2000, hash), true},
		{"UUIDs", "u/", each(2000, func(i int) string {
			h := hash(i)
			return "u/" + h[:8] + "-" + h[8:12] + "-4" + h[13:16] + "-" + h[16:20] + "-" + h[20:]
		}), true},
		{"a long shared prefix", "", numbered(strings.Repeat("backup of a very long name ", 20), 2000), true},
		{"a long shared prefix of the alphabet's characters", "", numbered(strings.Repeat("0123456789", 50), 2000), true},
		{"not ASCII", "", each(2000, func(i int) string {
			return string([]rune{'日', rune(0x3042 + i%80), rune(0x4e00 + i*13)})
		}), false},
		{"beyond the basic plane", "", each(2000, func(i int) string { return "😀" + string(rune(0x1F300+i%500)) + hash(i)[:4] }),
			false},
		{"several shapes", "", oddKeys(2000), false},
		{"skewed: a few keys everywhere, the rest under one start", "",
			slices.Compact(slices.Sorted(slices.Values(append(each(60, hash), numbered("7fff-", 2000)...)))), true},
		{"no split point suits", "", each(400, func(i int) string { return strings.Repeat("x", i+1) }), false},
		{"folders after a flat start", "", append(numbered("a", 300), folderKeys("", []string{"b", "c", "d"}, 500)...), false},
	} {
		for _, workers := range []int{2, 16} {
			t.Run(fmt.Sprintf("%s, %d workers", c.name, workers), func(t *testing.T) {
				if !slices.IsSorted(c.keys) {
					t.Fatal("the test's keys aren't in key order")
				}
				synctest.Test(t, func(t *testing.T) {
					b := &flatBucket{keys: c.keys, pageSize: 100, delay: 5 * time.Millisecond}
					b.before = func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
						if in.StartAfter == nil { // slower than the ranges, so that they get ahead of it
							time.Sleep(3 * b.delay)
						}
						return nil, nil
					}
					got, err := listed(t.Context(), b, c.prefix, workers)
					if err != nil {
						t.Fatal(err)
					}
					if !slices.Equal(got, c.keys) {
						t.Fatalf("listed %d keys, want %d, each once", len(got), len(c.keys))
					}
					plain := (len(c.keys) + b.pageSize - 1) / b.pageSize
					all, serial, begun := b.counts()
					t.Logf("%d requests (%d the serial listing's, %d ranges begun) for %d pages", all, serial, begun, plain)
					if most := spanRequests(len(c.keys), b.pageSize, workers, b.lookups()); all > most || serial > plain {
						t.Errorf("%d requests, %d of them the serial listing's; want at most %d, and %d", all, serial, most, plain)
					}
					if b.top > workers+2 { // the serial listing's, and a lookup of folders
						t.Errorf("%d requests at once, want at most %d", b.top, workers+2)
					}
					if c.split && serial*3 > plain*2 {
						t.Errorf("the serial listing made %d requests of a plain one's %d; want it spared a third", serial, plain)
					}
				})
			})
		}
	}
}

// Whatever the split points, each key is given once: here they are random strings, some of them keys, some past every
// key, over keys of odd characters, some in folders.
func TestListSpansAnySplit(t *testing.T) {
	rng := rand.New(rand.NewPCG(188, 2))
	chars := []string{"a", "b", "0", "9", "z", "/", "-", " ", "é", "日", "😀", "\uffff"}
	name := func() string {
		var sb strings.Builder
		for range 1 + rng.IntN(5) {
			sb.WriteString(chars[rng.IntN(len(chars))])
		}
		return sb.String()
	}
	split := 0
	for run := range 300 {
		var keys, starts []string
		for range 30 + rng.IntN(400) {
			keys = append(keys, name())
		}
		slices.Sort(keys)
		keys = slices.Compact(keys)
		for range rng.IntN(60) {
			starts = append(starts, name())
			starts = append(starts, keys[rng.IntN(len(keys))])
		}
		slices.Sort(starts)
		starts = slices.Compact(starts)
		b := &flatBucket{keys: keys, pageSize: 2 + rng.IntN(20), delay: time.Duration(50+rng.IntN(300)) * time.Microsecond}
		if run%2 == 0 {
			b = withDelimiter(b) // split at folders too
		}
		guess := func(_ string, page []types.Object) []string {
			last := aws.ToString(page[len(page)-1].Key)
			at, found := slices.BinarySearch(starts, last)
			if found {
				at++
			}
			return starts[at:]
		}
		var (
			mu  sync.Mutex
			got []string
		)
		input := s3.ListObjectsV2Input{Bucket: aws.String("bkt")}
		first, err := b.ListObjectsV2(t.Context(), &input)
		if err != nil {
			t.Fatal(err)
		}
		if !aws.ToBool(first.IsTruncated) {
			continue
		}
		workers := 1 + rng.IntN(16)
		err = listWithSpans(t.Context(), b, input, first, 0, workers, "", guess, func(objects []types.Object) {
			mu.Lock()
			defer mu.Unlock()
			for _, o := range objects {
				got = append(got, aws.ToString(o.Key))
			}
		})
		if err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		slices.Sort(got)
		all, _, begun := b.counts()
		if !slices.Equal(got, keys) {
			t.Fatalf("run %d, %d workers, pages of %d: listed %d keys, want %d, each once\nkeys %q\nstarts %q", run, workers,
				b.pageSize, len(got), len(keys), keys, starts)
		}
		if most := spanRequests(len(keys), b.pageSize, workers, b.lookups()); all > most {
			t.Errorf("run %d: %d requests, want at most %d", run, all, most)
		}
		if begun > 0 {
			split++
		}
	}
	if split < 100 {
		t.Errorf("%d listings split, want most", split)
	}
}

func TestListSpansSmall(t *testing.T) {
	for n, want := range map[int]int{0: 1, 1: 1, 100: 1, 101: 2, 200: 2} { // keys to requests, in pages of 100
		b := &flatBucket{keys: numbered("k", n), pageSize: 100}
		got, err := listed(t.Context(), b, "", 16)
		if all, _, _ := b.counts(); err != nil || len(got) != n || all != want {
			t.Errorf("%d keys: error %v, listed %d in %d requests, want %d", n, err, len(got), all, want)
		}
	}
}

func TestListSpansStores(t *testing.T) {
	begins := func(in *s3.ListObjectsV2Input) bool { return in.StartAfter != nil && in.ContinuationToken == nil }
	swap := func(out *s3.ListObjectsV2Output) {
		if c := out.Contents; len(c) > 1 {
			c[0], c[1] = c[1], c[0]
		}
	}
	sortSplitsLate := func(in *s3.ListObjectsV2Input) {
		if a := aws.ToString(in.StartAfter); a != "" && len(a) < len("k00000") {
			in.StartAfter = aws.String(a + "4999"[:len("k00000")-len(a)])
		}
	}
	for _, c := range []struct {
		name   string
		before func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error)
		after  func(in *s3.ListObjectsV2Input, out *s3.ListObjectsV2Output)
		want   string // in the error; "" for every key once
		hint   bool   // the error names --no-parallel-listing
		plain  bool   // the serial listing gave every key
	}{
		{name: "a range refused", plain: true,
			before: func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				if begins(in) {
					return nil, &smithy.GenericAPIError{Code: "AccessDenied"}
				}
				return nil, nil
			}},
		{name: "a range's first page fails", plain: true,
			before: func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				if begins(in) {
					return nil, &smithy.GenericAPIError{Code: "InternalError"}
				}
				return nil, nil
			}},
		{name: "a range's later page fails", want: "InternalError",
			before: func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				if in.StartAfter != nil && in.ContinuationToken != nil {
					return nil, &smithy.GenericAPIError{Code: "InternalError"}
				}
				return nil, nil
			}},
		{name: "ranges that never answer aren't waited for", plain: true,
			before: func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				if begins(in) {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return nil, nil
			}},
		{name: "start-after ignored", plain: true,
			before: func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				in.StartAfter = nil
				return nil, nil
			}},
		{name: "start-after answered with nothing", plain: true,
			before: func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				if begins(in) {
					return &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}, nil
				}
				return nil, nil
			}},
		{name: "keys out of order from the start", plain: true,
			after: func(_ *s3.ListObjectsV2Input, out *s3.ListObjectsV2Output) { swap(out) }},
		{name: "keys out of order in a range", want: errKeyOrder.Error(), hint: true,
			after: func(in *s3.ListObjectsV2Input, out *s3.ListObjectsV2Output) {
				if in.StartAfter != nil && in.ContinuationToken != nil {
					swap(out)
				}
			}},
		// Every listing's keys ascend, but the store sorts the split points (short names) after some keys that sort
		// after them: k05000 to k05499 come before "k05". Neither the listing that stops at k05000 nor the one that
		// starts after k05 gives them.
		{name: "split points sorted otherwise", want: errKeyOrder.Error(), hint: true,
			before: func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				sortSplitsLate(in)
				return nil, nil
			}},
		// The same, and every one-key request that would show it fails: the command fails too, rather than take the
		// ranges' keys for all of them (joined).
		{name: "where two ranges meet can't be checked", want: "InternalError", hint: true,
			before: func(_ context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				if aws.ToInt32(in.MaxKeys) == 1 {
					return nil, &smithy.GenericAPIError{Code: "InternalError"}
				}
				sortSplitsLate(in)
				return nil, nil
			}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { // on the bubble's clock, as TestListSpans
				b := &flatBucket{keys: numbered("k", 20000), pageSize: 1000, delay: 5 * time.Millisecond, before: c.before,
					after: c.after}
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				got, err := listed(ctx, b, "", 8)
				all, serial, _ := b.counts()
				if c.want != "" {
					if err == nil || !strings.Contains(err.Error(), c.want) {
						t.Fatalf("error %v, %d keys listed; want an error, %s", err, len(got), c.want)
					}
					if named := strings.Contains(err.Error(), "--no-parallel-listing"); named != c.hint {
						t.Errorf("error %v; want it to name --no-parallel-listing: %v", err, c.hint)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(got, b.keys) {
					t.Errorf("listed %d keys, want %d, each once", len(got), len(b.keys))
				}
				if c.plain && (serial != 20 || all > 20+spareRequests+20/4) {
					t.Errorf("%d requests, %d of them the serial listing's; want its 20 pages and at most %d more", all, serial,
						spareRequests+20/4)
				}
			})
		})
	}
}

// Keys deleted as they are listed (rm, mv): the ranges no longer join where they did, and that is no error.
func TestListSpansWhileDeleting(t *testing.T) {
	keys := numbered("k", 20000)
	b := &flatBucket{keys: keys, pageSize: 500, delay: 2 * time.Millisecond}
	var (
		mu  sync.Mutex
		got []string
	)
	err := listAllObjects(t.Context(), b, "bkt", "", 16, func(objects []types.Object) {
		b.remove(objects)
		mu.Lock()
		defer mu.Unlock()
		for _, o := range objects {
			got = append(got, aws.ToString(o.Key))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if _, _, begun := b.counts(); !slices.Equal(got, keys) || len(b.keys) != 0 || begun == 0 {
		t.Errorf("listed %d of %d keys, %d left, %d ranges begun; want each once, none left, some", len(got), len(keys),
			len(b.keys), begun)
	}
}

func TestListSpansCancel(t *testing.T) {
	b := &flatBucket{keys: numbered("k", 20000), pageSize: 100, delay: time.Millisecond}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var mu sync.Mutex
	pages := 0
	err := listAllObjects(ctx, b, "bkt", "", 4, func([]types.Object) {
		mu.Lock()
		defer mu.Unlock()
		if pages++; pages == 10 {
			cancel()
		}
	})
	if all, _, _ := b.counts(); !errors.Is(err, context.Canceled) || all > 60 {
		t.Errorf("error %v after %d requests; want context.Canceled, soon after the tenth page", err, all)
	}
}

func TestSplitGuesses(t *testing.T) {
	page := func(keys ...string) []types.Object {
		out := make([]types.Object, len(keys))
		for i, k := range keys {
			out[i].Key = aws.String(k)
		}
		return out
	}
	// The second page of the benchmark's flat layout: a step of the third character is worth just over a page, so two
	// are taken at a time; one of the second is worth 11. "k" isn't a digit: left alone.
	got := splitGuesses("p/", page(numbered("p/k", 2000)[1000:]...))
	want := []string{"p/k03", "p/k05", "p/k07", "p/k09", "p/k1", "p/k2", "p/k3", "p/k4", "p/k5", "p/k6", "p/k7", "p/k8",
		"p/k9"}
	if !slices.Equal(got, want) {
		t.Errorf("numbers: %q, want %q", got, want)
	}

	many := make([]string, 1000) // more characters than guessChars
	for i := range many {
		many[i] = "日" + string(rune(0x4e00+i*3)) + string(rune(0x4e00+(i*7)%997))
	}
	for name, c := range map[string]struct {
		prefix string
		keys   []string
	}{
		"numbers":              {"", numbered("", 1000)},
		"many characters":      {"日", many},
		"a prefix mid-rune":    {"\xe6\x97", many},
		"odd shapes":           {"", oddKeys(1000)},
		"one key ends":         {"", []string{"ab", "abc"}},
		"a key of 1,024 bytes": {"", []string{strings.Repeat("a", 1023) + "a", strings.Repeat("a", 1023) + "b"}},
		"one key":              {"", []string{"a"}},
		"no keys":              {"", nil},
		"not in order":         {"", []string{"b", "a"}},
		"the same key twice":   {"", []string{"a", "a"}},
		"not UTF-8":            {"", []string{"a\xff", "b\xff"}},
	} {
		got := splitGuesses(c.prefix, page(c.keys...))
		if len(got) > guessPositions*guessChars || !slices.IsSorted(got) || len(slices.Compact(slices.Clone(got))) != len(got) {
			t.Errorf("%s: %d split points %.200q; want them ascending, at most %d", name, len(got), got,
				guessPositions*guessChars)
		}
		for _, g := range got {
			if g <= c.keys[len(c.keys)-1] || !utf8.ValidString(g) || !strings.HasPrefix(g, c.prefix) || len(g) > 1024 {
				t.Errorf("%s: split point %q; want valid UTF-8 under the prefix, after the last key", name, g)
			}
		}
	}
}
