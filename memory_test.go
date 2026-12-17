package main

import (
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// listingStub serves a ListObjectsV2 of n 10-byte keys, in pages of 1,000, and their body to any GetObject, so no
// request leaves the process.
func listingStub(n int) httpClientFunc {
	return func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		if q.Get("list-type") != "2" {
			h := http.Header{}
			h.Set("Content-Length", "10")
			h.Set("Content-Range", "bytes 0-9/10") // as S3 answers the transfer manager's ranged GET
			return &http.Response{StatusCode: http.StatusOK, Header: h, ContentLength: 10,
				Body: io.NopCloser(strings.NewReader("0123456789"))}, nil
		}
		start, _ := strconv.Atoi(q.Get("continuation-token"))
		end := min(start+1000, n)
		var b strings.Builder
		b.WriteString(`<ListBucketResult><Name>bucket</Name>`)
		if end < n {
			fmt.Fprintf(&b, "<IsTruncated>true</IsTruncated><NextContinuationToken>%d</NextContinuationToken>", end)
		} else {
			b.WriteString("<IsTruncated>false</IsTruncated>")
		}
		for i := start; i < end; i++ {
			fmt.Fprintf(&b, `<Contents><Key>d%02d/obj-%06d</Key><ETag>"e"</ETag><Size>10</Size></Contents>`, i%50, i)
		}
		fmt.Fprintf(&b, "<KeyCount>%d</KeyCount></ListBucketResult>", end-start)
		return okResponse(b.String()), nil
	}
}

// sethkor/s3kor#85: cp -r of many small objects held a 5 MiB transfer manager buffer per download in flight (about
// 1 GB at --concurrent 200), and the progress bars leaked a goroutine per synced column on each render. The live heap,
// sampled after a GC, stays small, and no goroutine outlives the copy.
func TestCopyS3ToFileMemoryBounded(t *testing.T) {
	const objects, concurrent = 10000, 50
	const maxHeap = 64 << 20 // the old code peaked at about concurrent × 5 MiB = 250 MiB

	before := runtime.NumGoroutine()
	cp, err := NewBucketCopier(false, "s3://bucket/", t.TempDir(), concurrent, false,
		offlineSessionWith(t, listingStub(objects)), uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}

	stop, peak := make(chan struct{}), make(chan uint64)
	go func() {
		var ms runtime.MemStats
		var top uint64
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				peak <- top
				return
			case <-tick.C:
				runtime.GC()
				runtime.ReadMemStats(&ms)
				top = max(top, ms.HeapAlloc)
			}
		}
	}()
	err = cp.copy()
	close(stop)
	heap := <-peak
	if err != nil {
		t.Fatal(err)
	}
	if got := cp.bars.count.Current(); got != objects {
		t.Errorf("copied %d objects, want %d", got, objects)
	}
	if heap > maxHeap {
		t.Errorf("live heap peaked at %d MiB, want at most %d MiB", heap>>20, maxHeap>>20)
	}

	// The copy's goroutines, the progress bars' included, end with it: allow a moment for them to return.
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before+5 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before+5 {
		t.Errorf("%d goroutines after the copy, %d before", n, before)
	}
}
