package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// collect lists bucket b (named bucket) under prefix through listAllObjects with workers, and returns the keys it gave,
// sorted, and its error.
func collect(t *testing.T, b *fakeBucket, bucket, prefix string, workers int) ([]string, error) {
	t.Helper()
	var (
		mu   sync.Mutex
		keys []string
	)
	emit := func(objects []types.Object) {
		mu.Lock()
		defer mu.Unlock()
		for _, o := range objects {
			keys = append(keys, aws.ToString(o.Key))
		}
	}
	var err error
	if strings.HasSuffix(bucket, "--x-s3") {
		err = listAllObjects(context.Background(), b, bucket, prefix, workers, emit)
	} else {
		err = listAllObjects(context.Background(), offlineSessionWith(t, &fakeS3{answer: b.answer}).s3Client(), bucket,
			prefix, workers, emit)
	}
	slices.Sort(keys)
	return keys, err
}

// wantUnder is b's keys under prefix: every one listed once.
func wantUnder(b *fakeBucket, prefix string) []string {
	var keys []string
	for _, k := range b.keys {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	return keys
}

func TestListAllObjects(t *testing.T) {
	// Three folders of 25 keys, two keys at the top level and one under a deeper folder: pages of 10.
	bucketKeys := func() []string {
		keys := append(folderKeys("", []string{"a", "b", "c"}, 25), "a/deep/x", "top1", "top2")
		slices.Sort(keys)
		return keys
	}
	// never slower: the serial listing made no more requests than listing prefix one page after another would.
	neverSlower := func(t *testing.T, b *fakeBucket, prefix string) {
		t.Helper()
		if made, plain := b.serialPages(prefix); made > plain {
			t.Errorf("the serial listing made %d requests, more than the %d of a plain one: %v", made, plain, b.lists)
		}
	}

	t.Run("folders alongside the serial listing: every key once, past them in a jump", func(t *testing.T) {
		b := &fakeBucket{keys: bucketKeys(), pageSize: 10}
		got, err := collect(t, b, "bkt", "", 4)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, b.keys) {
			t.Errorf("listed %d keys, want the bucket's %d, each once", len(got), len(b.keys))
		}
		// a/ holds the first page: the serial listing has it. b/ and c/ are listed on their own before it gets there,
		// and it jumps past both at once: no key between them.
		if b.delimited() != 1 || b.listed("a/") || !b.listed("b/") || !b.listed("c/") || !b.resumed() {
			t.Errorf("listings %v; want one delimited, b/ and c/ on their own, a jump past them", b.lists)
		}
		if made, _ := b.serialPages(""); made > 4 {
			t.Errorf("the serial listing made %d requests; want at most 4 (3 pages of a/, 1 after c/): %v", made, b.lists)
		}
		neverSlower(t, b, "")
	})

	t.Run("a prefix ending mid-name", func(t *testing.T) {
		b := &fakeBucket{keys: folderKeys("logs/", []string{"2024-01", "2024-02", "2025-01"}, 15), pageSize: 10}
		got, err := collect(t, b, "bkt", "logs/2024-", 4)
		if err != nil {
			t.Fatal(err)
		}
		if want := wantUnder(b, "logs/2024-"); !slices.Equal(got, want) {
			t.Errorf("listed %d keys, want %d", len(got), len(want))
		}
		if b.delimited() != 1 || !b.listed("logs/2024-02/") {
			t.Errorf("listings %v; want logs/2024-02/ listed on its own", b.lists)
		}
		neverSlower(t, b, "logs/2024-")
	})

	t.Run("a level of one folder is gone down into", func(t *testing.T) {
		for _, c := range []struct{ name, prefix string }{
			{"a prefix without its /", "data"},
			{"a bucket under one folder", ""},
		} {
			b := &fakeBucket{keys: append(folderKeys("data/", []string{"a", "b", "c"}, 15), "data.txt"), pageSize: 10}
			slices.Sort(b.keys)
			got, err := collect(t, b, "bkt", c.prefix, 4)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, b.keys) {
				t.Errorf("%s: listed %d keys, want %d", c.name, len(got), len(b.keys))
			}
			for _, f := range []string{"data/b/", "data/c/"} {
				if !b.listed(f) {
					t.Errorf("%s: listings %v; want %s listed on its own", c.name, b.lists, f)
				}
			}
			neverSlower(t, b, c.prefix)
		}
	})

	t.Run("one flat folder that holds everything is listed by key range", func(t *testing.T) {
		flat := numbered("data/k", 2000)
		for _, c := range []struct {
			name, prefix string
			keys         []string
			delimited    int // the delimited listings: one a level, and no more of the flat one than its first page
			lookups      int // the most of them made for the folders after its flat start, and at least one if any
		}{
			{"a bucket", "", flat, 2, 0},
			{"a prefix without its /", "data", append([]string{"data.txt"}, flat...), 2, 0},
			{"a folder named in digits, as the keys are", "", numbered("20261222/", 2000), 2, 0},
			{"three levels down", "", numbered("a/b/data/k", 2000), 4, 0},
			{"keys beside it", "", append(append([]string{"a.txt"}, flat...), "readme.txt"), 2, 0},
			{"folders after its flat start", "", append(slices.Clone(flat), folderKeys("data/", []string{"x", "y"}, 300)...),
				2, maxFolderLookups},
		} {
			for _, workers := range []int{2, 16} {
				t.Run(fmt.Sprintf("%s, %d workers", c.name, workers), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) { // as TestListSpans: the fake's delays pass on the bubble's clock
						b := &fakeBucket{keys: c.keys, pageSize: 100}
						got, err := listed(t.Context(), b, c.prefix, workers)
						if err != nil {
							t.Fatal(err)
						}
						if !slices.Equal(got, c.keys) {
							t.Fatalf("listed %d keys, want %d, each once", len(got), len(c.keys))
						}
						if n := b.delimited() - c.delimited; n < min(c.lookups, 1) || n > c.lookups || b.folderListed() {
							t.Errorf("listings %v; want %d delimited and up to %d lookups, and no folder's own", b.lists, c.delimited,
								c.lookups)
						}
						folder := c.keys[1000][:strings.LastIndex(c.keys[1000], "/")+1]
						serial := 0
						for _, l := range b.lists {
							if _, after, ok := strings.Cut(l, "|after="); ok && !strings.HasPrefix(after, folder) {
								t.Errorf("a key range begun at %q, outside the folder %s", after, folder)
							}
							if !strings.Contains(l, "|after=") && strings.Split(l, "|")[1] == "" {
								serial++
							}
						}
						// With 2 workers, as slow as the serial listing, a few poor guesses leave it most of the pages.
						if _, plain := b.serialPages(c.prefix); serial >= plain || (workers == 16 && serial*3 > plain*2) {
							t.Errorf("the serial listing made %d requests of a plain one's %d; want it spared pages, a third of "+
								"them with 16 workers", serial, plain)
						}
						made := len(b.lists) - b.delimited() + b.lookups() // all but the levels' own delimited listings
						if most := spanRequests(len(got), b.pageSize, workers, b.lookups()); made > most {
							t.Errorf("%d requests, want at most %d", made, most)
						}
					})
				})
			}
		}

		// Two pages: the serial listing ends before there is anything to split.
		b := &fakeBucket{keys: numbered("data/k", 200), pageSize: 100}
		if got, err := listed(t.Context(), b, "", 16); err != nil || !slices.Equal(got, b.keys) || b.resumed() {
			t.Errorf("two pages: error %v, listed %d keys in %v; want all 200, no key ranges", err, len(got), b.lists)
		}
	})

	t.Run("many small folders: no more listed on their own, the serial listing goes on", func(t *testing.T) {
		// a/ of 150 keys, then 300 one-key folders, with keys at the level between them and at the end.
		b := &fakeBucket{keys: folderKeys("", []string{"a"}, 150), pageSize: 10, serialDelay: 2 * time.Millisecond}
		for i := range 300 {
			b.keys = append(b.keys, fmt.Sprintf("b%03d/x", i))
			if i%15 == 5 {
				b.keys = append(b.keys, fmt.Sprintf("b%03dk", i)) // sorts after b%03d/x, before the next folder
			}
		}
		b.keys = append(b.keys, "zz")
		slices.Sort(b.keys)
		for _, workers := range []int{2, 4, 16} {
			b.lists = nil
			got, err := collect(t, b, "bkt", "", workers)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, b.keys) {
				t.Errorf("%d workers: listed %d keys, want %d, each once", workers, len(got), len(b.keys))
			}
			folders := 0
			for _, l := range b.lists {
				if strings.HasPrefix(l, "b") {
					folders++
				}
			}
			if folders > minFoldersToJudge+workers {
				t.Errorf("%d workers: %d folders listed on their own; want them to stop at about %d", workers, folders,
					minFoldersToJudge)
			}
			neverSlower(t, b, "")
		}
	})

	t.Run("keys beside a level gone down into", func(t *testing.T) {
		// data/big/ of 150 keys, then 100 one-key folders, all under data/; beside data/, keys that sort before and
		// after it (readme.txt and datax after every key under data/).
		under := folderKeys("data/", []string{"big"}, 150)
		for i := range 100 {
			under = append(under, fmt.Sprintf("data/s%03d/x", i))
		}
		for _, c := range []struct {
			prefix string
			beside []string
		}{
			{"", []string{"a.txt", "readme.txt"}},
			{"data", []string{"data.txt", "datax"}},
		} {
			b := &fakeBucket{keys: append(slices.Clone(under), c.beside...), pageSize: 10,
				serialDelay: 2 * time.Millisecond}
			slices.Sort(b.keys)
			for _, workers := range []int{2, 16} {
				b.lists = nil
				got, err := collect(t, b, "bkt", c.prefix, workers)
				if err != nil {
					t.Fatal(err)
				}
				if want := wantUnder(b, c.prefix); !slices.Equal(got, want) {
					t.Errorf("prefix %q, %d workers: listed %d keys, want %d, each once", c.prefix, workers, len(got),
						len(want))
				}
				neverSlower(t, b, c.prefix)
			}
		}
	})

	t.Run("a folder outside the level is an error, never taken", func(t *testing.T) {
		b := strayFolder{&fakeBucket{keys: folderKeys("x/", []string{"a", "b"}, 30), pageSize: 10}}
		err := listAllObjects(context.Background(), b, "bkt", "x/", 4, func([]types.Object) {})
		if err == nil || !strings.Contains(err.Error(), "isn't one level below it") {
			t.Errorf("error %v; want the stray folder refused", err)
		}
	})

	t.Run("keys out of order are an error, never a listing", func(t *testing.T) {
		b := unordered{&fakeBucket{keys: folderKeys("", []string{"a", "b", "c"}, 30), pageSize: 10}}
		err := listAllObjects(context.Background(), b, "bkt", "", 4, func([]types.Object) {})
		if !errors.Is(err, errKeyOrder) {
			t.Errorf("error %v; want errKeyOrder", err)
		}
	})

	t.Run("the level's own keys go out a page at a time", func(t *testing.T) {
		// Two big folders, then 300 keys at the level and no folder after them: none may wait for the level's end.
		b := &fakeBucket{keys: folderKeys("", []string{"a", "b"}, 30), pageSize: 10, serialDelay: time.Millisecond}
		for i := range 300 {
			b.keys = append(b.keys, fmt.Sprintf("k%03d", i))
		}
		var (
			mu      sync.Mutex
			n, most int
		)
		err := listAllObjects(context.Background(), b, "bkt", "", 4, func(objects []types.Object) {
			mu.Lock()
			defer mu.Unlock()
			n += len(objects)
			most = max(most, len(objects))
		})
		if err != nil || n != len(b.keys) || most > b.pageSize {
			t.Errorf("error %v, %d keys given, at most %d at once, listings %v; want all %d, a page at a time",
				err, n, most, b.lists, len(b.keys))
		}
	})

	t.Run("big folders: listed on their own, the serial listing jumps past them", func(t *testing.T) {
		var folders []string // 40 folders of 2 pages each, none small
		for i := range 40 {
			folders = append(folders, fmt.Sprintf("f%02d", i))
		}
		b := &fakeBucket{keys: folderKeys("", folders, 120), pageSize: 100}
		got, err := collect(t, b, "bkt", "", 4)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, b.keys) || !b.listed("f39/") || !b.resumed() {
			t.Errorf("listed %d keys in listings %v; want all %d, f39/ on its own, a jump", len(got), b.lists,
				len(b.keys))
		}
		if made, plain := b.serialPages(""); made*4 > plain {
			t.Errorf("the serial listing made %d requests of a plain one's %d; want it to jump past the folders", made,
				plain)
		}
	})

	t.Run("the serial listing never waits for the folders", func(t *testing.T) {
		// Every folder listed on its own waits until the serial listing has given its last page: a serial listing that
		// waited for a folder would never get there, and the folders give up after 5 s.
		b := &serialFirst{fakeBucket: &fakeBucket{keys: bucketKeys(), pageSize: 10, serialDelay: -1},
			end: make(chan struct{})}
		var (
			mu  sync.Mutex
			got []string
		)
		err := listAllObjects(context.Background(), b, "bkt", "", 4, func(objects []types.Object) {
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
		if !slices.Equal(got, b.keys) {
			t.Errorf("listed %d keys, want %d, each once", len(got), len(b.keys))
		}
	})

	t.Run("a refused delimited listing only stops the folders listed alongside", func(t *testing.T) {
		// An IAM policy can refuse s3:ListBucket with a delimiter: the serial listing still gives every key.
		// The serial listing's second page waits until a delimited listing has been refused, so the refusal comes
		// while the serial listing is still going, when it used to fail the listing.
		b := &noDelimiter{fakeBucket: &fakeBucket{keys: folderKeys("", []string{"a", "b", "c"}, 30), pageSize: 10,
			serialDelay: -1}, refused: make(chan struct{})}
		var (
			mu  sync.Mutex
			got []string
		)
		err := listAllObjects(context.Background(), b, "bkt", "", 4, func(objects []types.Object) {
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
		if !slices.Equal(got, b.keys) || b.delimitedTried == 0 {
			t.Errorf("listed %d keys (%d delimited listings tried), want all %d, each once", len(got),
				b.delimitedTried, len(b.keys))
		}
	})

	t.Run("a delimited listing refused on its second page, after folders were taken", func(t *testing.T) {
		// Pages of 4 entries: the level's 9 folders span 3 delimited pages, and the first page's folders are taken
		// before the second is refused. Folders taken are listed in full, the rest by the serial listing.
		b := &noDelimiter{fakeBucket: &fakeBucket{
			keys: folderKeys("", []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}, 6), pageSize: 4,
			serialDelay: -1}, refused: make(chan struct{}), afterFirst: true}
		var (
			mu  sync.Mutex
			got []string
		)
		err := listAllObjects(context.Background(), b, "bkt", "", 4, func(objects []types.Object) {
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
		if !slices.Equal(got, b.keys) || b.delimitedTried == 0 {
			t.Errorf("listed %d keys (%d delimited listings refused), want all %d, each once", len(got),
				b.delimitedTried, len(b.keys))
		}
		if b.delimited() != 1 {
			t.Errorf("the delimited listing gave %d pages, want its first only, then a refusal", b.delimited())
		}
	})

	t.Run("exactly 4 folders in the first page fan out", func(t *testing.T) {
		b := &fakeBucket{keys: folderKeys("", []string{"a", "b", "c", "d", "e"}, 2), pageSize: 8}
		got, err := collect(t, b, "bkt", "", 4)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, b.keys) || b.delimited() != 1 {
			t.Errorf("listed %d keys in listings %v; want all %d, by folder", len(got), b.lists, len(b.keys))
		}
	})

	t.Run("mixed: one big folder, then thousands of one-key folders", func(t *testing.T) {
		// The benchmark's listing/mixed/ shape (s3kor issue 199): mixed/big/ of 2,000 keys, then 3,000 one-key
		// folders, pages of 1,000. The serial listing must make no more than its 5 pages, and the folders listed on
		// their own stop once they turn out mostly small.
		const workers = 16
		keys := folderKeys("mixed/", []string{"big"}, 2000)
		for i := range 3000 {
			keys = append(keys, fmt.Sprintf("mixed/s%04d/x", i))
		}
		b := &fakeBucket{keys: keys, pageSize: 1000}
		got, err := collect(t, b, "bkt", "mixed/", workers)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, keys) {
			t.Fatalf("listed %d keys, want %d, each once", len(got), len(keys))
		}
		neverSlower(t, b, "mixed/")
		folders := 0
		for _, l := range b.lists {
			if strings.HasPrefix(l, "mixed/s") {
				folders++
			}
		}
		if folders > minFoldersToJudge+workers {
			t.Errorf("%d one-key folders listed on their own; want them to stop at about %d", folders, minFoldersToJudge)
		}
	})

	serial := []struct {
		name    string
		b       *fakeBucket
		bucket  string
		workers int
	}{
		{"one page", &fakeBucket{keys: bucketKeys(), pageSize: 1000}, "bkt", 16},
		{"one worker", &fakeBucket{keys: bucketKeys(), pageSize: 10}, "bkt", 1},
		{"two pages in no folder", &fakeBucket{keys: []string{"k01", "k02", "k03", "k04", "k05", "k06", "k07", "k08",
			"k09", "k10"}, pageSize: 5}, "bkt", 16},
		{"over 4 folders in the first page", &fakeBucket{keys: folderKeys("",
			[]string{"a", "b", "c", "d", "e", "f"}, 2), pageSize: 10}, "bkt", 16},
		{"a directory bucket", &fakeBucket{keys: bucketKeys(), pageSize: 10}, "bkt--usw2-az1--x-s3", 16},
	}
	for _, c := range serial {
		t.Run("serial: "+c.name, func(t *testing.T) {
			got, err := collect(t, c.b, c.bucket, "", c.workers)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, c.b.keys) {
				t.Errorf("listed %v, want %v", got, c.b.keys)
			}
			if c.b.delimited() != 0 {
				t.Errorf("listings %v; want one paginator, no delimiter", c.b.lists)
			}
			for i, l := range c.b.lists {
				if (i == 0) != strings.HasSuffix(l, "|") {
					t.Errorf("listings %v; want the first page once, then each page after it from its token", c.b.lists)
					break
				}
			}
		})
	}

	t.Run("a folder's failure is the listing's", func(t *testing.T) {
		for _, c := range []struct {
			name, code string
			later      bool
		}{
			{"any but a refusal", "InternalError", false},
			{"refused after its first page", "AccessDenied", true},
		} {
			t.Run(c.name, func(t *testing.T) {
				b := &refusing{fakeBucket: &fakeBucket{keys: folderKeys("", []string{"a", "b", "c", "d"}, 30),
					pageSize: 10}, code: c.code, later: c.later}
				err := listAllObjects(context.Background(), b, "bkt", "", 4, func([]types.Object) {})
				if err == nil || !strings.Contains(err.Error(), c.code) {
					t.Errorf("error %v, want a folder's %s", err, c.code)
				}
			})
		}
	})

	t.Run("a folder refused by a policy on the prefix given goes back to the serial listing", func(t *testing.T) {
		// s3:ListBucket limited to exactly "x/" (s3:prefix, StringEquals): every folder's listing is refused. Refused at
		// once, the serial listing (100 ms a page) hasn't reached the folder and gives its keys; refused only once the
		// serial listing has had its last page, it has reached the folder first and taken it back (revoked), cancelling
		// its request, and gives its keys all the same. Either way nothing is listed from "x/" again. Ten folders and
		// four workers: once one is refused, no more are taken, so no more than four are refused.
		folders := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
		for _, late := range []bool{false, true} {
			t.Run(fmt.Sprint("refused after the serial listing: ", late), func(t *testing.T) {
				fb := &fakeBucket{keys: append(folderKeys("x/", folders, 30), "x/top"), pageSize: 10}
				if !late {
					fb.serialDelay = 100 * time.Millisecond
				}
				b := &refusing{fakeBucket: fb, only: "x/", code: "AccessDenied", late: late,
					serialDone: make(chan struct{})}
				var (
					mu  sync.Mutex
					got []string
				)
				err := listAllObjects(context.Background(), b, "bkt", "x/", 4, func(objects []types.Object) {
					mu.Lock()
					defer mu.Unlock()
					for _, o := range objects {
						got = append(got, aws.ToString(o.Key))
					}
				})
				if err != nil {
					t.Fatalf("error %v; want the listing to go on without the folders", err)
				}
				slices.Sort(got)
				if want := wantUnder(fb, "x/"); !slices.Equal(got, want) {
					t.Errorf("got %v; want every key once: %v", got, want)
				}
				// The serial listing makes no jump here (no folder is ever listed before it ends): no listing of "x/"
				// from a start-after.
				if slices.ContainsFunc(fb.lists, func(l string) bool {
					return strings.HasPrefix(l, "x/||") && strings.Contains(l, "|after=")
				}) {
					t.Errorf("listings %v: x/ listed from a start-after; want the serial listing's pages only", fb.lists)
				}
				// Late, the requests of the folders the serial listing reached first are cancelled, not refused.
				if n := b.refused.Load(); n > 4 || (!late && n == 0) {
					t.Errorf("%d folder listings refused; want 1 to 4 (late, 0 to 4): none taken after the first refusal",
						n)
				}
			})
		}
	})

	t.Run("a folder the serial listing reaches before its listing answers is given back, not waited for", func(t *testing.T) {
		// Every folder's own listing hangs until it is cancelled: the serial listing reaches each folder taken first,
		// gives its keys itself and cancels its request, so the listing ends, with every key once, and no folder's
		// listing gives a key.
		fb := &fakeBucket{keys: folderKeys("", []string{"a", "b", "c", "d", "e", "f"}, 30), pageSize: 10}
		b := &hangingFolders{fakeBucket: fb}
		var (
			mu  sync.Mutex
			got []string
		)
		done := make(chan error, 1)
		go func() {
			done <- listAllObjects(context.Background(), b, "bkt", "", 4, func(objects []types.Object) {
				mu.Lock()
				defer mu.Unlock()
				for _, o := range objects {
					got = append(got, aws.ToString(o.Key))
				}
			})
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the listing waited for folders whose listing never answered")
		}
		slices.Sort(got)
		if want := wantUnder(fb, ""); !slices.Equal(got, want) {
			t.Errorf("got %d keys; want every key once: %d", len(got), len(want))
		}
		if n := b.hung.Load(); n == 0 {
			t.Error("no folder was listed on its own: the test proves nothing")
		}
	})

	t.Run("a folder whose first page comes after the serial listing passed it gives nothing", func(t *testing.T) {
		// Every folder's own listing answers, in full, only once the serial listing has had its last page, whatever
		// its cancel: the folders were given back by then, so their pages are dropped, and each key comes once, from
		// the serial listing.
		fb := &fakeBucket{keys: folderKeys("", []string{"a", "b", "c", "d", "e", "f"}, 30), pageSize: 10}
		b := &lateFolders{fakeBucket: fb, serialDone: make(chan struct{})}
		var (
			mu  sync.Mutex
			got []string
		)
		err := listAllObjects(context.Background(), b, "bkt", "", 4, func(objects []types.Object) {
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
		if want := wantUnder(fb, ""); !slices.Equal(got, want) {
			t.Errorf("got %d keys; want every key once: %d", len(got), len(want))
		}
		if b.late.Load() == 0 {
			t.Error("no folder was listed on its own: the test proves nothing")
		}
	})

	t.Run("delimited pages out of order, or read in part, never make a jump past a key", func(t *testing.T) {
		// The delimited listing gives a/ b/ d/, then c/ e/: linked as it gave them, b/ and d/ (both taken) would have
		// the serial listing jump from b/ past d/, and c/ would be missed. The second page is out of order, or never
		// comes (it waits until the listing is done), or one page gives every folder but b/ twice, which would link b/
		// to itself.
		for _, c := range []struct {
			name         string
			hang, repeat bool
		}{
			{"out of order", false, false}, {"second page never comes", true, false}, {"an entry repeated", false, true},
		} {
			t.Run(c.name, func(t *testing.T) {
				fb := &fakeBucket{keys: folderKeys("", []string{"a", "b", "c", "d", "e"}, 30), pageSize: 10}
				b := overlapping{fakeBucket: fb, hang: c.hang, repeat: c.repeat}
				var (
					mu  sync.Mutex
					got []string
				)
				err := listAllObjects(context.Background(), b, "bkt", "", 4, func(objects []types.Object) {
					mu.Lock()
					defer mu.Unlock()
					for _, o := range objects {
						got = append(got, aws.ToString(o.Key))
					}
				})
				if err != nil {
					t.Fatalf("error %v; want the listing to go on without the links", err)
				}
				slices.Sort(got)
				if want := wantUnder(fb, ""); !slices.Equal(got, want) {
					t.Errorf("got %d keys; want every key once (%d): %v", len(got), len(want), fb.lists)
				}
			})
		}
	})

	t.Run("a cancel ends it with the context's error", func(t *testing.T) {
		b := &fakeBucket{keys: bucketKeys(), pageSize: 10}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// "0top" sorts first, so it is on the first page, which the serial listing gives before anything else.
		b.keys = append([]string{"0top"}, folderKeys("", []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}, 3)...)
		b.pageSize = 3
		err := listAllObjects(ctx, b, "bkt", "", 2, func(objects []types.Object) {
			if aws.ToString(objects[0].Key) == "0top" {
				cancel()
			}
		})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("error %v, want context.Canceled", err)
		}
		if b.listed("j/") {
			t.Errorf("listings %v; want the last folder never listed after the cancel", b.lists)
		}
	})
}

func TestListObjectsParallel(t *testing.T) {
	keys := folderKeys("", []string{"a", "b", "c"}, 25)

	// list runs bl's listObjects, calling stop after the first page when stop is set, and returns the keys it gave.
	list := func(t *testing.T, bl *BucketLister, stop bool) ([]string, error) {
		t.Helper()
		var got []string
		done := make(chan error, 1)
		go func() { done <- bl.listObjects(false) }()
		for page := range bl.objects {
			for _, o := range page {
				got = append(got, aws.ToString(o.Key))
			}
			if stop {
				bl.stop()
			}
		}
		return got, <-done
	}
	lister := func(t *testing.T, b *fakeBucket) *BucketLister {
		return NewBucketListerWithSvc(url.URL{Scheme: "s3", Host: "bkt", Path: "/"}, nil, false, 30,
			offlineSessionWith(t, &fakeS3{answer: b.answer}).s3Client())
	}

	t.Run("cp, rm and sync list folders in parallel", func(t *testing.T) {
		b := &fakeBucket{keys: keys, pageSize: 10}
		got, err := list(t, lister(t, b), false)
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(got)
		if !slices.Equal(got, keys) || b.delimited() != 1 {
			t.Errorf("listed %d keys in listings %v; want all %d, by folder", len(got), b.lists, len(keys))
		}
	})

	t.Run("ls lists in parallel and keeps key order", func(t *testing.T) {
		b := &fakeBucket{keys: keys, pageSize: 10}
		bl := lister(t, b)
		var out bytes.Buffer
		bl.json = newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
		if err := bl.List(false); err != nil {
			t.Fatal(err)
		}
		var got []string
		for dec := json.NewDecoder(&out); dec.More(); {
			var rec jsonRecord
			if err := dec.Decode(&rec); err != nil {
				t.Fatal(err)
			}
			got = append(got, rec.Key)
		}
		if !slices.Equal(got, keys) || !b.ranged() {
			t.Errorf("listed %d keys in listings %v; want all %d in key order, by key range", len(got), b.lists, len(keys))
		}
	})

	t.Run("serial, for --no-parallel-listing, lists one page at a time", func(t *testing.T) {
		for name, all := range map[string][]string{"folders": keys, "a flat key space": numbered("k", 100)} {
			b := &fakeBucket{keys: all, pageSize: 10, serialDelay: -1}
			bl := lister(t, b)
			bl.serial = true
			got, err := list(t, bl, false)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, all) || b.delimited() != 0 || b.resumed() || len(b.lists) != (len(all)+9)/10 {
				t.Errorf("%s: listed %d keys in listings %v; want all %d, a page at a time", name, len(got), b.lists, len(all))
			}
		}
	})

	t.Run("mv of one key lists serially", func(t *testing.T) {
		b := &fakeBucket{keys: keys, pageSize: 10}
		bl := lister(t, b)
		bl.onlyKey = "b/0003"
		got, err := list(t, bl, false)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, []string{"b/0003"}) || b.delimited() != 0 {
			t.Errorf("listed %v in listings %v; want b/0003, serially", got, b.lists)
		}
	})

	t.Run("the listing waits for its consumer", func(t *testing.T) {
		var flat []string // 50 pages of keys in no folder: listed by key range
		for i := range 500 {
			flat = append(flat, fmt.Sprintf("k%04d", i))
		}
		b := &fakeBucket{keys: flat, pageSize: 10}
		bl := lister(t, b) // its channel is unbuffered: one page handed on, the next waiting to be
		done := make(chan error, 1)
		go func() { done <- bl.listObjects(false) }()
		time.Sleep(200 * time.Millisecond) // time enough to list every page, if nothing held the listing back
		b.mu.Lock()
		n := len(b.lists)
		b.mu.Unlock()
		if n > 3 {
			t.Errorf("%d pages listed with nothing read; want the listing to wait for its consumer", n)
		}
		var got []string
		for page := range bl.objects {
			for _, o := range page {
				got = append(got, aws.ToString(o.Key))
			}
		}
		slices.Sort(got)
		if err := <-done; err != nil || !slices.Equal(got, flat) {
			t.Errorf("error %v, listed %d keys; want all %d once read", err, len(got), len(flat))
		}
	})

	t.Run("a flat listing's ranges hold a page each while the consumer waits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := &flatBucket{keys: numbered("k", 20000), pageSize: 100, delay: time.Millisecond}
			page, held := make(chan struct{}), make(chan struct{})
			var once sync.Once
			done := make(chan error, 1)
			go func() {
				n := 0
				var mu sync.Mutex
				done <- listAllObjects(t.Context(), b, "bkt", "", 4, func([]types.Object) {
					mu.Lock()
					n++
					stuck := n > 10
					mu.Unlock()
					if stuck {
						once.Do(func() { close(held) })
						<-page
					}
				})
			}()
			<-held
			// A minute on the bubble's clock, which moves only once every goroutine waits: time to list every page, if
			// nothing held the listings back, however busy the machine.
			time.Sleep(time.Minute)
			b.mu.Lock()
			n := len(b.reqs)
			b.mu.Unlock()
			// The 10 pages taken, a page for each of the 5 listings, and the requests that gave nothing.
			if most := 10 + 5 + spareRequests + (10+5)/4 + 5; n > most {
				t.Errorf("%d requests with no page taken after the tenth; want at most %d", n, most)
			}
			close(page)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("cp, rm and sync list a flat key space by key range, and a stop is no error", func(t *testing.T) {
		b := &fakeBucket{keys: numbered("k", 500), pageSize: 10, serialDelay: time.Millisecond}
		got, err := list(t, lister(t, b), false)
		if slices.Sort(got); err != nil || !slices.Equal(got, b.keys) || !b.resumed() || b.delimited() != 0 {
			t.Errorf("error %v, listed %d keys in listings %v; want all %d, by key range", err, len(got), b.lists,
				len(b.keys))
		}
		bl := lister(t, b)
		if _, err := list(t, bl, true); err != nil || bl.listError() != nil {
			t.Errorf("error %v, listError %v; want none after stop", err, bl.listError())
		}
	})

	t.Run("key order and mv of one key list a flat key space serially", func(t *testing.T) {
		b := &fakeBucket{keys: numbered("k", 100), pageSize: 10, serialDelay: -1}
		bl := lister(t, b)
		bl.keyOrder = true
		if got, err := list(t, bl, false); err != nil || !slices.Equal(got, b.keys) || b.resumed() {
			t.Errorf("key order: error %v, listed %d keys in listings %v; want all in key order, serially", err, len(got), b.lists)
		}
		bl = lister(t, b)
		bl.onlyKey = "k00050"
		if got, err := list(t, bl, false); err != nil || !slices.Equal(got, []string{"k00050"}) || b.resumed() {
			t.Errorf("mv: error %v, listed %v in listings %v; want k00050, serially", err, got, b.lists)
		}
	})

	t.Run("a stop is no error", func(t *testing.T) {
		b := &fakeBucket{keys: keys, pageSize: 10}
		bl := lister(t, b)
		if _, err := list(t, bl, true); err != nil || bl.listError() != nil {
			t.Errorf("error %v, listError %v; want none after stop", err, bl.listError())
		}
	})
}

func TestCountObjectsParallel(t *testing.T) {
	b := &fakeBucket{keys: folderKeys("dir/", []string{"a", "b", "c"}, 25), pageSize: 10}
	tot, err := countObjects(context.Background(), offlineSessionWith(t, &fakeS3{answer: b.answer}).s3Client(), "bkt",
		"dir/", nil, false, listWorkers)
	if err != nil {
		t.Fatal(err)
	}
	if tot.total != (duCount{75, 75}) || b.delimited() != 1 {
		t.Errorf("got %+v in listings %v; want 75 objects of 1 byte, by folder", tot.total, b.lists)
	}
}

// Every command that lists in parallel lists one page at a time with --no-parallel-listing, whatever its -c.
func TestNoParallelListing(t *testing.T) {
	defer func() { // the flags' defaults again, for the tests that read them
		for _, args := range [][]string{{"du", "s3://b"}, {"cp", "a", "s3://b"}, {"mv", "a", "s3://b"}, {"rm", "s3://b/k"},
			{"rb", "s3://b"}, {"restore", "s3://b/k"}, {"sync", "a", "s3://b"}, {"compare", "a", "s3://b"}, {"ls"}} {
			if _, err := app.Parse(args); err != nil {
				t.Error(err)
			}
		}
	}()
	for _, args := range [][]string{
		{"du", "s3://bkt"},
		{"cp", "-r", "s3://bkt/", "DIR"},
		{"cp", "-r", "s3://bkt/", "--tar", "DIR/a.tar"},
		{"mv", "-r", "s3://bkt/", "DIR"},
		{"rm", "-r", "s3://bkt/"},
		{"rb", "--force", "s3://bkt"},
		{"restore", "-r", "--yes", "s3://bkt/"},
		{"sync", "s3://bkt/", "DIR"},                          // joined
		{"sync", "--no-merge-join", "s3://bkt/", "s3://dst/"}, // each side's whole listing
		{"compare", "s3://bkt/", "s3://dst/"},
		{"compare", "--no-merge-join", "s3://bkt/", "s3://dst/"},
		{"ls", "s3://bkt/"},
	} {
		for _, parallel := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, parallel %v", strings.Join(args, " "), parallel), func(t *testing.T) {
				line := slices.Clone(args)
				dir := t.TempDir()
				defer func() { *cpTar = "" }() // it has no default, so the next parse would keep it
				for i := range line {
					line[i] = strings.Replace(line[i], "DIR", dir, 1)
				}
				if !parallel {
					line = append(line, "--no-parallel-listing")
				}
				name, err := app.Parse(line)
				if err != nil {
					t.Fatal(err)
				}
				// Only the listings are answered: every copy, delete and multipart listing fails, which doesn't matter here.
				b := &fakeBucket{keys: folderKeys("", []string{"a", "b", "c"}, 25), pageSize: 10}
				fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
					if r.URL.Query().Has("versioning") { // rb --force: never versioned, so it lists objects
						return 200, nil, "<VersioningConfiguration/>"
					}
					return b.answer(r)
				}}
				rep := reporter(silentReporter{})
				if name == "ls" { // which would print to stdout
					rep = newReporter(outputJSON, io.Discard, io.Discard, false)
				}
				waitOrFail(t, func() { _ = commands[name].run(offlineSessionWith(t, fake), rep) })
				b.mu.Lock()
				lists := slices.Clone(b.lists)
				b.mu.Unlock()
				if len(lists) < 8 {
					t.Fatalf("listings %v; want at least the 8 pages of one bucket", lists)
				}
				if got := b.delimited() > 0 || b.resumed(); got != parallel {
					t.Errorf("listed in parallel: %v, want %v; listings %v", got, parallel, lists)
				}
			})
		}
	}
}

// TestListAllObjectsRandomLayouts lists random layouts, with a fixed seed, and checks each gives every key under its
// prefix exactly once, with a serial listing that never makes more requests than a plain one: going down levels,
// listing folders alongside the serial listing and jumping past them, with keys of awkward shapes (markers ending in
// /, //, multi-byte UTF-8, keys between folders and beside them), and the serial listing slowed by a random amount. A
// layout that starts with keys in no folder is listed by key range instead, within its own bound on requests
// (spanRequests), and so is one that starts so in the one folder that holds it all, once that is found.
func TestListAllObjectsRandomLayouts(t *testing.T) {
	rng := rand.New(rand.NewPCG(188, 1))
	segs := []string{"a", "b", "d", "x", "0", "z", ".", "é", "日", "-"}
	seg := func() string {
		var sb strings.Builder
		for range 1 + rng.IntN(2) {
			sb.WriteString(segs[rng.IntN(len(segs))])
		}
		return sb.String()
	}
	fanned, resumed, ranged, handed := 0, 0, 0, 0
	for run := range 450 {
		set := map[string]bool{}
		base := []string{"", "d/", "d/sub/"}[rng.IntN(3)]
		switch rng.IntN(3) {
		case 0: // many keys in no folder first, so the listing goes by key range
			for i := range 20 + rng.IntN(200) {
				set[fmt.Sprintf("%s!%s%03d", base, []string{"", "é", "日-", "😀"}[rng.IntN(4)], i)] = true
			}
		case 1: // a big folder first, so the listing fans out
			for i := range 20 + rng.IntN(40) {
				set[fmt.Sprintf("%sbig/%03d", base, i)] = true
			}
		}
		for range rng.IntN(120) { // small folders, often enough to switch
			set[fmt.Sprintf("%ss%s%02d/x", base, seg(), rng.IntN(100))] = true
		}
		for range 5 + rng.IntN(60) {
			k := base
			for range 1 + rng.IntN(3) {
				k += seg() + []string{"/", "/", "//"}[rng.IntN(3)]
			}
			if rng.IntN(4) != 0 {
				k = strings.TrimSuffix(k, "/") + seg() // most keys aren't folder markers
			}
			set[k] = true
		}
		for range rng.IntN(4) { // keys beside base, before and after it
			set[seg()] = true
		}
		b := &fakeBucket{pageSize: 2 + rng.IntN(9), serialDelay: time.Duration(100+rng.IntN(900)) * time.Microsecond}
		for k := range set {
			b.keys = append(b.keys, k)
		}
		slices.Sort(b.keys)
		prefixes := []string{"", strings.TrimSuffix(base, "/"), base}
		if k := b.keys[rng.IntN(len(b.keys))]; len(k) > 1 {
			prefixes = append(prefixes, k[:1+rng.IntN(len(k)-1)]) // may end mid-name, or mid-rune
		}
		prefix := prefixes[rng.IntN(len(prefixes))]
		workers := 1 + rng.IntN(16)
		var (
			mu  sync.Mutex
			got []string
		)
		err := listAllObjects(context.Background(), b, "bkt", prefix, workers, func(objects []types.Object) {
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
		if want := wantUnder(b, prefix); !slices.Equal(got, want) {
			t.Fatalf("run %d, prefix %q, %d workers, pages of %d: listed %d keys, want %d, each once\nkeys %q",
				run, prefix, workers, b.pageSize, len(got), len(want), b.keys)
		}
		if b.resumed() && !b.folderListed() { // no folder to jump past: a listing from a start-after is a key range's
			ranged++
			if b.delimited() > 0 {
				handed++
			}
			made := len(b.lists) - b.delimited() + b.lookups() // all but the levels' own delimited listings
			if most := spanRequests(len(got), b.pageSize, workers, b.lookups()); made > most {
				t.Fatalf("run %d, prefix %q: %d requests by key range, want at most %d", run, prefix, made, most)
			}
			continue
		}
		if made, plain := b.serialPages(prefix); made > plain {
			t.Fatalf("run %d, prefix %q: the serial listing made %d requests, more than a plain one's %d", run, prefix,
				made, plain)
		}
		if b.delimited() > 0 {
			fanned++
		}
		if b.resumed() {
			resumed++
		}
	}
	if fanned < 30 || resumed < 5 || ranged < 30 || handed < 10 {
		t.Errorf("%d layouts listed by folder, %d with a jump past folders, %d by key range, %d of those in one folder: want "+
			"the layouts to reach all", fanned, resumed, ranged, handed)
	}
}

// serialFirst is a bucket whose folder listings (a prefix other than the bucket's top, no delimiter) wait until the
// serial listing (the top, no delimiter) has been given its last page, or 5 s, which fails them.
type serialFirst struct {
	*fakeBucket
	end  chan struct{}
	once sync.Once
}

func (b *serialFirst) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	if in.Delimiter == nil && aws.ToString(in.Prefix) != "" {
		select {
		case <-b.end:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
			return nil, errors.New("a folder listing waited 5 s for the serial listing to end")
		}
	}
	out, err := b.fakeBucket.ListObjectsV2(ctx, in, opts...)
	if err == nil && in.Delimiter == nil && aws.ToString(in.Prefix) == "" && !aws.ToBool(out.IsTruncated) {
		b.once.Do(func() { close(b.end) })
	}
	return out, err
}

// noDelimiter is a bucket that refuses every listing with a delimiter, as an IAM policy on s3:delimiter can, or (with
// afterFirst) only those past the first page. Its serial listing's pages after the first wait until one is refused.
type noDelimiter struct {
	*fakeBucket
	refused    chan struct{}
	once       sync.Once
	afterFirst bool
}

func (b *noDelimiter) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	if in.Delimiter != nil && (!b.afterFirst || in.ContinuationToken != nil) {
		b.mu.Lock()
		b.delimitedTried++
		b.mu.Unlock()
		b.once.Do(func() { close(b.refused) })
		return nil, errors.New("AccessDenied")
	}
	if in.Delimiter == nil && aws.ToString(in.Prefix) == "" && (in.ContinuationToken != nil || in.StartAfter != nil) {
		select {
		case <-b.refused:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
			return nil, errors.New("the serial listing waited 5 s for a delimited listing to be refused")
		}
	}
	return b.fakeBucket.ListObjectsV2(ctx, in, opts...)
}

// hangingFolders is a bucket whose listings of a folder of its top (a prefix other than "") wait until they are
// cancelled.
type hangingFolders struct {
	*fakeBucket
	hung atomic.Int32
}

func (b *hangingFolders) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	if aws.ToString(in.Prefix) != "" {
		b.hung.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return b.fakeBucket.ListObjectsV2(ctx, in, opts...)
}

// lateFolders is a bucket whose listings of a folder of its top (a prefix other than "") answer only once the serial
// listing of its top has had its last page, cancelled or not.
type lateFolders struct {
	*fakeBucket
	serialDone chan struct{}
	once       sync.Once
	late       atomic.Int32
}

func (b *lateFolders) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	if aws.ToString(in.Prefix) != "" {
		b.late.Add(1)
		select {
		case <-b.serialDone:
		case <-time.After(5 * time.Second):
			return nil, errors.New("a folder's listing waited 5 s for the serial listing to end")
		}
		return b.fakeBucket.ListObjectsV2(context.Background(), in, opts...)
	}
	out, err := b.fakeBucket.ListObjectsV2(context.Background(), in, opts...)
	if err == nil && in.Delimiter == nil && !aws.ToBool(out.IsTruncated) {
		b.once.Do(func() { close(b.serialDone) })
	}
	return out, err
}

// refusing is a bucket that refuses with code (AccessDenied: an IAM policy that limits s3:ListBucket to exactly the
// prefix given, with s3:prefix and StringEquals) every listing of a prefix other than only; with later, only their
// pages after the first; with late, only once the serial listing of only (no delimiter) has had its last page.
type refusing struct {
	*fakeBucket
	only, code  string
	later, late bool
	serialDone  chan struct{} // closed at the serial listing's last page; needed with late
	once        sync.Once
	refused     atomic.Int32
}

func (b *refusing) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	if aws.ToString(in.Prefix) != b.only && (!b.later || in.ContinuationToken != nil) {
		if b.late {
			select {
			case <-b.serialDone:
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(5 * time.Second):
				return nil, errors.New("a refusal waited 5 s for the serial listing to end")
			}
		}
		b.refused.Add(1)
		return nil, &smithy.GenericAPIError{Code: b.code, Message: "refused by the fake"}
	}
	out, err := b.fakeBucket.ListObjectsV2(ctx, in, opts...)
	if err == nil && b.serialDone != nil && in.Delimiter == nil && in.StartAfter == nil &&
		!aws.ToBool(out.IsTruncated) {
		b.once.Do(func() { close(b.serialDone) })
	}
	return out, err
}

// overlapping is a bucket whose "/"-delimited listing of its top gives a/, b/ and d/ on its first page, then c/ and
// e/, as no S3 does: in order on each page, out of order across them. With hang, the second page waits until the
// listing is cancelled; with repeat, one page gives a/ b/ b/ c/ d/ e/ instead.
type overlapping struct {
	*fakeBucket
	hang, repeat bool
}

func (b overlapping) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	if aws.ToString(in.Delimiter) == "" || aws.ToString(in.Prefix) != "" {
		return b.fakeBucket.ListObjectsV2(ctx, in, opts...)
	}
	folders := func(names ...string) []types.CommonPrefix {
		var out []types.CommonPrefix
		for _, n := range names {
			out = append(out, types.CommonPrefix{Prefix: aws.String(n)})
		}
		return out
	}
	if b.repeat {
		return &s3.ListObjectsV2Output{CommonPrefixes: folders("a/", "b/", "b/", "c/", "d/", "e/"),
			IsTruncated: aws.Bool(false)}, nil
	}
	if in.ContinuationToken == nil {
		return &s3.ListObjectsV2Output{CommonPrefixes: folders("a/", "b/", "d/"), IsTruncated: aws.Bool(true),
			NextContinuationToken: aws.String("3")}, nil
	}
	if b.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &s3.ListObjectsV2Output{CommonPrefixes: folders("c/", "e/"), IsTruncated: aws.Bool(false)}, nil
}

// unordered is a bucket whose listings without a delimiter give their first two keys the wrong way round, as no S3
// does.
type unordered struct{ *fakeBucket }

func (b unordered) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	out, err := b.fakeBucket.ListObjectsV2(ctx, in, opts...)
	if err == nil && in.Delimiter == nil && len(out.Contents) > 1 {
		out.Contents[0], out.Contents[1] = out.Contents[1], out.Contents[0]
	}
	return out, err
}

// brokenTokens is a bucket whose listing of prefix breaks its pages' tokens: a truncated page with none, or with the
// one it was asked with.
type brokenTokens struct {
	*fakeBucket
	prefix string
	repeat bool // the same token again, rather than none
}

func (b brokenTokens) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	out, err := b.fakeBucket.ListObjectsV2(ctx, in, opts...)
	if err != nil || aws.ToString(in.Prefix) != b.prefix || !aws.ToBool(out.IsTruncated) {
		return out, err
	}
	switch {
	case !b.repeat:
		out.NextContinuationToken = nil
	case in.ContinuationToken != nil: // a later page: give back the token it was asked with
		out.NextContinuationToken = in.ContinuationToken
	}
	return out, err
}

func TestListAllObjectsBrokenContinuation(t *testing.T) {
	keys := append(folderKeys("", []string{"a", "b", "c"}, 25), "top")
	for _, c := range []struct {
		name, prefix string
		workers      int
		repeat       bool
	}{
		{"serial, the first page", "", 1, false},
		{"serial, a token repeated", "", 1, true},
		{"a folder listed on its own", "b/", 4, false},
		{"a folder, a token repeated", "b/", 4, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := brokenTokens{fakeBucket: &fakeBucket{keys: keys, pageSize: 10}, prefix: c.prefix, repeat: c.repeat}
			err := listAllObjects(context.Background(), b, "bkt", "", c.workers, func([]types.Object) {})
			if !errors.Is(err, errNoContinuation) {
				t.Errorf("error %v; want errNoContinuation, never a listing that ends early without one", err)
			}
		})
	}
}

// strayFolder is a bucket whose "/"-delimited listings also give a folder outside the prefix listed, as no S3 does.
type strayFolder struct{ *fakeBucket }

func (b strayFolder) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	out, err := b.fakeBucket.ListObjectsV2(ctx, in, opts...)
	if err == nil && aws.ToString(in.Delimiter) != "" {
		out.CommonPrefixes = append(out.CommonPrefixes, types.CommonPrefix{Prefix: aws.String("y/")})
	}
	return out, err
}

func TestSidePool(t *testing.T) {
	fake := &fakeBucket{}
	if got := sidePool(fake); got != s3.ListObjectsV2APIClient(fake) {
		t.Errorf("sidePool(a fake) = %T, want the fake itself", got)
	}
	c := s3.New(s3.Options{Region: "ap-southeast-2", HTTPClient: insecureHTTPClient()})
	w, ok := sidePool(c).(withOptions)
	if !ok {
		t.Fatalf("sidePool(an S3 client on a BuildableClient) = %T, want withOptions", sidePool(c))
	}
	var o s3.Options
	w.opt(&o)
	own, ok := o.HTTPClient.(*awshttp.BuildableClient)
	if !ok || own == c.Options().HTTPClient {
		t.Fatalf("the side pool's HTTP client is %T, want a BuildableClient of its own", o.HTTPClient)
	}
	tr := own.GetTransport()
	if tr.TLSClientConfig == nil || !tr.TLSClientConfig.InsecureSkipVerify {
		t.Error("the side pool lost the client's TLS settings (InsecureSkipVerify)")
	}
	if tr.IdleConnTimeout != sideIdleTimeout {
		t.Errorf("the side pool's idle timeout is %v, want %v", tr.IdleConnTimeout, sideIdleTimeout)
	}
	other := s3.New(s3.Options{Region: "ap-southeast-2", HTTPClient: http.DefaultClient})
	if got := sidePool(other); got != s3.ListObjectsV2APIClient(other) {
		t.Errorf("sidePool(a client on another HTTP client) = %T, want the client itself", got)
	}
}
