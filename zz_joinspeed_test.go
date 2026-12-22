package main

// Temporary: the before and after measurements for the pull request. Not for merging.

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/sethkor/s3kor/internal/stagingset"
)

// keysAPI lists sorted keys as S3 does, each request taking base + perKey a key.
type keysAPI struct {
	keys         []string
	base, perKey time.Duration
	requests     atomic.Int64
}

func (k *keysAPI) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	k.requests.Add(1)
	prefix, delim := aws.ToString(in.Prefix), aws.ToString(in.Delimiter)
	after := max(aws.ToString(in.StartAfter), aws.ToString(in.ContinuationToken))
	limit := 1000
	if in.MaxKeys != nil {
		limit = int(*in.MaxKeys)
	}
	i := sort.Search(len(k.keys), func(i int) bool { return k.keys[i] > after && k.keys[i] >= prefix })
	out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}
	n, last, now := 0, "", time.Unix(4e9, 0)
	for i < len(k.keys) && strings.HasPrefix(k.keys[i], prefix) {
		if n == limit {
			out.IsTruncated, out.NextContinuationToken = aws.Bool(true), aws.String(last)
			break
		}
		key := k.keys[i]
		n++
		if j := strings.Index(key[len(prefix):], "/"); delim != "" && j >= 0 {
			p := key[:len(prefix)+j+1]
			out.CommonPrefixes = append(out.CommonPrefixes, types.CommonPrefix{Prefix: aws.String(p)})
			last = p + "\U0010FFFF"
			i = sort.Search(len(k.keys), func(i int) bool { return k.keys[i] > last })
			continue
		}
		out.Contents = append(out.Contents, types.Object{Key: aws.String(key), Size: aws.Int64(1), LastModified: aws.Time(now)})
		last = key
		i++
	}
	time.Sleep(k.base + time.Duration(n)*k.perKey)
	return out, nil
}

func medianOf(ds []time.Duration) time.Duration { slices.Sort(ds); return ds[len(ds)/2] }

func dropCaches(t *testing.T) {
	if out, err := exec.Command("sudo", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
}

func TestZZWalk(t *testing.T) {
	if os.Getenv("JOINSPEED") == "" {
		t.Skip()
	}
	add := func(out []string, dir string, n int) []string {
		for i := range n {
			out = append(out, fmt.Sprintf("%sfile-%05d.dat", dir, i))
		}
		return out
	}
	trees := map[string][]string{}
	sc := 1
	if runtime.GOOS == "windows" {
		sc = 10
	}
	for i := range 10000 / sc {
		trees["wide 10,000x10"] = add(trees["wide 10,000x10"], fmt.Sprintf("d%05d/", i), 10)
	}
	var deep func(dir string, depth int)
	deep = func(dir string, depth int) {
		trees["deep 4^6x10"] = add(trees["deep 4^6x10"], dir, 10)
		for i := 0; depth > 0 && i < 4; i++ {
			deep(fmt.Sprintf("%ssub%d/", dir, i), depth-1)
		}
	}
	deep("", 6-sc/5)
	chain := ""
	for range 800 / sc / 2 {
		chain += "c/"
		trees["chain x10"] = add(trees["chain x10"], chain, 10)
	}
	trees["flat 100,000"] = add(nil, "", 100000/sc)
	for i := range 100 / sc {
		trees["100x1,000"] = add(trees["100x1,000"], fmt.Sprintf("d%05d/", i), 1000)
	}
	for i := range 16/sc + 1 {
		trees["over the folder limit, x6,000"] = add(trees["over the folder limit, x6,000"], fmt.Sprintf("d%05d/", i), 6000)
	}
	for i := range 10 {
		trees["small 10x3"] = add(trees["small 10x3"], fmt.Sprintf("d%05d/", i), 3)
	}
	var order []string
	for n := range trees {
		order = append(order, n)
	}
	slices.Sort(order)
	root := t.TempDir()
	for i, n := range order {
		writeTree(t, filepath.Join(root, fmt.Sprint(i)), trees[n])
		slices.Sort(trees[n])
	}
	aheads := []int{0, -1, 4, 8} // -1: as 0, a control
	for _, sc := range []struct {
		name string
		cold bool
		dst  bool
		base time.Duration
		reps int
	}{{"empty S3 side, cold cache", true, false, 0, 8},
		{"unchanged, 60 ms a page, cold", true, true, 60 * time.Millisecond, 6}} {
		if sc.cold && os.Getenv("JOINSPEED") != "cold" {
			continue
		}
		aheads := aheads
		if sc.dst {
			aheads = []int{0, -1, 8}
		}
		for i, n := range order {
			if sc.dst && !strings.HasPrefix(n, "wide") && !strings.HasPrefix(n, "deep") {
				continue
			}
			got := map[int][]time.Duration{}
			for rep := range sc.reps {
				for k := range aheads {
					ahead := aheads[(rep+k)%len(aheads)] // each goes first in turn
					if sc.cold {
						dropCaches(t)
					}
					sy := &BucketSyncer{BucketCopier: &BucketCopier{rep: silentReporter{}, errors: make(chan copyError, 10)}, destMap: map[string]objDateSize{}}
					var keys []string
					if sc.dst {
						keys = trees[n]
					}
					j := &syncJoin{sy: sy, workers: 16, destKey: func(n string) string { return n },
						srcKey: func(e *joinEntry) string { return filepath.ToSlash(e.file.path) }}
					j.src = localSide{sy: sy, root: filepath.Join(root, fmt.Sprint(i)), source: true, ahead: ahead}.side()
					j.dst = s3Side{api: &keysAPI{keys: keys, base: sc.base}, bucket: "dst"}.side(&BucketLister{})
					j.ctx, j.cancel = context.WithCancel(context.Background())
					var pairs atomic.Int64
					start := time.Now()
					j.run(func(s, d *joinEntry) {
						if (d != nil) == sc.dst {
							pairs.Add(1)
						}
					})
					got[ahead] = append(got[ahead], time.Since(start))
					if pairs.Load() != int64(len(trees[n])) || j.failed.Load() {
						t.Fatalf("%s ahead %d: %d pairs", n, ahead, pairs.Load())
					}
				}
			}
			line := fmt.Sprintf("WALK | %s | %s | %d files", sc.name, n, len(trees[n]))
			for _, ahead := range aheads {
				m := medianOf(got[ahead])
				line += fmt.Sprintf(" | ahead %d: %d ms (%d-%d)", ahead, m.Milliseconds(), got[ahead][0].Milliseconds(), got[ahead][len(got[ahead])-1].Milliseconds())
			}
			fmt.Println(line)
		}
	}
}

func TestZZMixed(t *testing.T) {
	if os.Getenv("JOINSPEED") == "" {
		t.Skip()
	}
	for _, lat := range []struct{ base, perKey time.Duration }{{50 * time.Millisecond, 0}, {15 * time.Millisecond, 50 * time.Microsecond}} {
		for _, l := range stagingset.Layouts() {
			keys := l.Keys()
			slices.Sort(keys)
			line := fmt.Sprintf("JOIN | %v+%v a key | %s", lat.base, lat.perKey, l.Name)
			for _, workers := range []int{16, 1} { // 1: always serial
				var ds []time.Duration
				var requests int64
				for range 5 {
					src, dst := &keysAPI{keys: keys, base: lat.base, perKey: lat.perKey}, &keysAPI{keys: keys, base: lat.base, perKey: lat.perKey}
					sy := &BucketSyncer{BucketCopier: &BucketCopier{rep: silentReporter{}}, destMap: map[string]objDateSize{}}
					j := &syncJoin{sy: sy, workers: workers, destKey: func(n string) string { return l.Prefix() + n },
						srcKey: func(e *joinEntry) string { return aws.ToString(e.obj.Key) }}
					j.src = s3Side{api: src, bucket: "src", root: l.Prefix(), source: &BucketLister{}}.side(&BucketLister{})
					j.dst = s3Side{api: dst, bucket: "dst", root: l.Prefix()}.side(&BucketLister{})
					j.ctx, j.cancel = context.WithCancel(context.Background())
					var pairs atomic.Int64
					start := time.Now()
					j.run(func(_, d *joinEntry) {
						if d != nil {
							pairs.Add(1)
						}
					})
					ds = append(ds, time.Since(start))
					requests = src.requests.Load() + dst.requests.Load()
					if pairs.Load() != int64(len(keys)) {
						t.Fatalf("%s: %d pairs", l.Name, pairs.Load())
					}
				}
				m := medianOf(ds)
				line += fmt.Sprintf(" | workers %d: %d requests, %d ms (depth about %.1f)", workers, requests, m.Milliseconds(), float64(m)/float64(lat.base))
			}
			fmt.Println(line)
		}
	}
}
