package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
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

	t.Run("folders in parallel: every key once", func(t *testing.T) {
		b := &fakeBucket{keys: bucketKeys(), pageSize: 10}
		got, err := collect(t, b, "bkt", "", 4)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, b.keys) {
			t.Errorf("listed %d keys, want the bucket's %d, each once", len(got), len(b.keys))
		}
		if b.delimited() != 1 {
			t.Errorf("listings %v; want one with a delimiter, then the folders", b.lists)
		}
		for _, f := range []string{"a/", "b/", "c/"} {
			if !slices.Contains(b.lists, f+"||") {
				t.Errorf("listings %v; want folder %s listed on its own", b.lists, f)
			}
		}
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
		if b.delimited() != 1 {
			t.Errorf("listings %v; want the folders listed in parallel", b.lists)
		}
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
			for _, f := range []string{"data/a/", "data/b/", "data/c/"} {
				if !b.listed(f) {
					t.Errorf("%s: listings %v; want %s listed on its own", c.name, b.lists, f)
				}
			}
		}
	})

	t.Run("a level gone down into with many small folders lists serially", func(t *testing.T) {
		b := &fakeBucket{pageSize: 10}
		for i := range 200 { // data/000/x to data/199/x: one key a folder
			b.keys = append(b.keys, fmt.Sprintf("data/%03d/x", i))
		}
		got, err := collect(t, b, "bkt", "", 4)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, b.keys) {
			t.Errorf("listed %d keys, want %d", len(got), len(b.keys))
		}
		if b.listed("data/000/") || b.delimited() != 1 || len(b.lists) > 25 {
			t.Errorf("%d listings %v; want data/ sampled and then listed a page at a time, not a request a folder",
				len(b.lists), b.lists)
		}
	})

	t.Run("many small folders after a big one: the rest of the level serially", func(t *testing.T) {
		// a/ of 150 keys, then 100 one-key folders, with keys at the level between them and at the end.
		b := &fakeBucket{keys: folderKeys("", []string{"a"}, 150), pageSize: 10}
		for i := range 100 {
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
			if !b.resumed() || b.listed("b099/") {
				t.Errorf("%d workers: listings %v; want a switch to a serial listing before the last folder", workers,
					b.lists)
			}
		}
	})

	t.Run("a switch in a level gone down into, beside keys of the level above", func(t *testing.T) {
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
			b := &fakeBucket{keys: append(slices.Clone(under), c.beside...), pageSize: 10}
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
				if !b.resumed() || b.listed("data/s099/") {
					t.Errorf("prefix %q, %d workers: listings %v; want a switch inside data/", c.prefix, workers, b.lists)
				}
			}
		}
	})

	t.Run("a folder outside the level is an error, never skipped", func(t *testing.T) {
		b := strayFolder{&fakeBucket{keys: folderKeys("x/", []string{"a", "b"}, 30), pageSize: 10}}
		err := listAllObjects(context.Background(), b, "bkt", "x/", 4, func([]types.Object) {})
		if err == nil || !strings.Contains(err.Error(), "isn't below it") {
			t.Errorf("error %v; want the stray folder refused", err)
		}
	})

	t.Run("a resume key outside the level is an error, never a listing", func(t *testing.T) {
		p := &folderPool{lastSent: "data/s031/", lastLevelKey: "readme.txt"}
		if after, err := p.restAfter("data/", "data/s032/"); err == nil {
			t.Errorf("restAfter gave %q; want an error for a key outside data/", after)
		}
		p.lastLevelKey = "data/s031"
		if after, err := p.restAfter("data/", "data/s032/"); err != nil || after != "data/s031/" {
			t.Errorf("restAfter gave %q, %v; want data/s031/", after, err)
		}
		if after, err := p.restAfter("data/", "data/s030/"); err == nil {
			t.Errorf("restAfter gave %q; want an error for a start past the folder stopped at", after)
		}
		if after, err := (&folderPool{}).restAfter("data/", "data/s032/"); err == nil {
			t.Errorf("restAfter gave %q; want an error with nothing sent or given", after)
		}
	})

	t.Run("mixed: one big folder, then thousands of one-key folders", func(t *testing.T) {
		// The benchmark's listing/mixed/ shape (s3kor issue 199): big/ of 2,000 keys, then 3,000 one-key folders,
		// pages of 1,000. Serially that is 5 pages; by folder it must stay close to that, and the serial listing of the
		// rest must start without waiting for the folders still being listed.
		const workers = 16
		keys := folderKeys("mixed/", []string{"big"}, 2000)
		for i := range 3000 {
			keys = append(keys, fmt.Sprintf("mixed/s%04d/x", i))
		}
		b := &tailFirst{fakeBucket: &fakeBucket{keys: keys, pageSize: 1000}, free: minFoldersToJudge,
			tail: make(chan struct{})}
		var (
			mu  sync.Mutex
			got []string
		)
		err := listAllObjects(context.Background(), b, "bkt", "mixed/", workers, func(objects []types.Object) {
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
		if !slices.Equal(got, keys) {
			t.Fatalf("listed %d keys, want %d, each once", len(got), len(keys))
		}
		folders, tail := 0, 0
		for _, l := range b.lists {
			switch {
			case strings.Contains(l, "|after="):
				tail++
			case strings.HasPrefix(l, "mixed/s"):
				folders++
			}
		}
		// 1 first page, 1 delimited page, big/'s 2 pages, the one-key folders judged and those in flight, and the
		// rest (under 3,000 keys) in 3 pages.
		if b.delimited() != 1 || tail > 3 || folders > minFoldersToJudge+workers || len(b.lists) > 4+folders+tail {
			t.Errorf("%d listings (%d one-key folders, %d pages of the rest); want 1 delimited page, at most %d "+
				"folders and 3 pages of the rest", len(b.lists), folders, tail, minFoldersToJudge+workers)
		}
	})

	t.Run("a level's own keys go out a page at a time", func(t *testing.T) {
		// Two big folders, then 300 keys at the level and no folder after them: none may wait for the level's end.
		b := &fakeBucket{keys: folderKeys("", []string{"a", "b"}, 30), pageSize: 10}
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
		if err != nil || n != len(b.keys) || most > b.pageSize || b.delimited() == 0 {
			t.Errorf("error %v, %d keys given, at most %d at once, listings %v; want all %d, by folder, a page at a time",
				err, n, most, b.lists, len(b.keys))
		}
	})

	t.Run("big folders keep fanning out", func(t *testing.T) {
		var folders []string // 40 folders of 2 pages each: more than minFoldersToJudge, none small
		for i := range 40 {
			folders = append(folders, fmt.Sprintf("f%02d", i))
		}
		b := &fakeBucket{keys: folderKeys("", folders, 120), pageSize: 100}
		got, err := collect(t, b, "bkt", "", 4)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, b.keys) || b.resumed() || !b.listed("f39/") {
			t.Errorf("listed %d keys in listings %v; want all %d, every folder on its own", len(got), b.lists,
				len(b.keys))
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

	serial := []struct {
		name    string
		b       *fakeBucket
		bucket  string
		workers int
	}{
		{"one page", &fakeBucket{keys: bucketKeys(), pageSize: 1000}, "bkt", 16},
		{"one worker", &fakeBucket{keys: bucketKeys(), pageSize: 10}, "bkt", 1},
		{"no folders in the first page", &fakeBucket{keys: append(folderKeys("", []string{"z"}, 5),
			"k01", "k02", "k03", "k04", "k05", "k06", "k07", "k08", "k09", "k10", "k11")[5:], pageSize: 5}, "bkt", 16},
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
		b := &fakeBucket{keys: bucketKeys(), pageSize: 10, failPrefix: "b/"}
		_, err := collect(t, b, "bkt", "", 4)
		if err == nil || !strings.Contains(err.Error(), "AccessDenied") {
			t.Errorf("error %v, want b/'s AccessDenied", err)
		}
	})

	t.Run("a cancel ends it with the context's error", func(t *testing.T) {
		b := &fakeBucket{keys: bucketKeys(), pageSize: 10}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// Many folders and 2 workers: a cancel on the level's first key stops the folders not yet listed.
		// "0top" sorts first, so it is on the level's first page, which is given once that page's two folders (a/, b/)
		// are sent: the cancel then comes before the later pages, and their folders, are listed.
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

	t.Run("ls keeps key order", func(t *testing.T) {
		b := &fakeBucket{keys: keys, pageSize: 10}
		bl := lister(t, b)
		var out bytes.Buffer
		bl.json = &jsonReporter{enc: json.NewEncoder(&out), errOut: io.Discard}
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
		if !slices.Equal(got, keys) || b.delimited() != 0 {
			t.Errorf("listed %d keys in listings %v; want all %d in key order, serially", len(got), b.lists, len(keys))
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
		var flat []string // 50 pages of keys in no folder: listed serially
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
		if err := <-done; err != nil || !slices.Equal(got, flat) {
			t.Errorf("error %v, listed %d keys; want all %d in order once read", err, len(got), len(flat))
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
		"dir/", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if tot.total != (duCount{75, 75}) || b.delimited() != 1 {
		t.Errorf("got %+v in listings %v; want 75 objects of 1 byte, by folder", tot.total, b.lists)
	}
}

// TestListAllObjectsRandomLayouts lists random layouts, with a fixed seed, and checks each gives every key under its
// prefix exactly once: going down levels, fanning out, and switching to a serial listing part way through a level,
// with keys of awkward shapes (markers ending in /, //, multi-byte UTF-8, keys between folders and beside them).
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
	fanned, resumed := 0, 0
	for run := range 300 {
		set := map[string]bool{}
		base := []string{"", "d/", "d/sub/"}[rng.IntN(3)]
		if rng.IntN(2) == 0 { // a big folder first, so the listing fans out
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
		b := &fakeBucket{pageSize: 2 + rng.IntN(9)}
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
		if b.delimited() > 0 {
			fanned++
		}
		if b.resumed() {
			resumed++
		}
	}
	if fanned < 30 || resumed < 5 {
		t.Errorf("%d layouts listed by folder, %d switched part way: want the layouts to reach both", fanned, resumed)
	}
}

func TestTraceListing(t *testing.T) {
	b := &fakeBucket{keys: folderKeys("", []string{"a", "b"}, 30), pageSize: 10}
	if got := traceListing(b, zap.NewNop().Sugar()); got != s3.ListObjectsV2APIClient(b) {
		t.Errorf("traceListing without debug gave %T; want the client itself", got)
	}
	core, logs := observer.New(zapcore.DebugLevel)
	api := traceListing(b, zap.New(core).Sugar())
	n := 0
	err := listAllObjects(context.Background(), api, "bkt", "", 4, func(objects []types.Object) {})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range logs.FilterMessage("list request").All() {
		n++
		f := e.ContextMap()
		for _, k := range []string{"at_ms", "ms", "prefix", "delimiter", "start_after", "continued", "keys", "folders",
			"truncated"} {
			if _, ok := f[k]; !ok {
				t.Errorf("trace line %v has no %s", f, k)
			}
		}
	}
	if n == 0 || n != len(b.lists) {
		t.Errorf("%d trace lines for %d listings %v; want one each", n, len(b.lists), b.lists)
	}
	b.failPrefix = "b/"
	logs.TakeAll()
	if err := listAllObjects(context.Background(), api, "bkt", "", 4, func([]types.Object) {}); err == nil {
		t.Fatal("want b/'s failure")
	}
	failed := logs.FilterMessage("list request").FilterField(zap.String("prefix", "b/")).All()
	if len(failed) == 0 || failed[0].ContextMap()["error"] == nil {
		t.Errorf("trace of b/'s listing %v; want its error", failed)
	}
}

// tailFirst is a bucket whose one-key folder listings (prefixes containing "/s") after the first free wait for a
// StartAfter listing, the serial listing of the rest of a level, to start: a listing that waits for the folders in
// flight before listing the rest fails after 5 s instead of hanging.
type tailFirst struct {
	*fakeBucket
	free  int // one-key folder listings that don't wait
	smu   sync.Mutex
	small int
	tail  chan struct{}
	once  sync.Once
}

func (b *tailFirst) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	if aws.ToString(in.StartAfter) != "" {
		b.once.Do(func() { close(b.tail) })
	} else if in.Delimiter == nil && strings.Contains(aws.ToString(in.Prefix), "/s") {
		b.smu.Lock()
		b.small++
		wait := b.small > b.free
		b.smu.Unlock()
		if wait {
			select {
			case <-b.tail:
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(5 * time.Second):
				return nil, errors.New("a folder listing waited 5 s for the serial listing of the rest to start")
			}
		}
	}
	return b.fakeBucket.ListObjectsV2(ctx, in, opts...)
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
