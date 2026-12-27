package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// remoteCopyStub serves a listing of sizes, and zeros for each object, and passes everything else, the uploads, to put.
func remoteCopyStub(sizes map[string]int64, put httpClientFunc) httpClientFunc {
	return func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("list-type") == "2" {
			var b strings.Builder
			b.WriteString(`<ListBucketResult><IsTruncated>false</IsTruncated>`)
			for key, size := range sizes {
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>"e"</ETag><Size>%d</Size></Contents>`, key, size)
			}
			b.WriteString(`</ListBucketResult>`)
			return okResponse(b.String()), nil
		}
		size, ok := sizes[strings.TrimPrefix(r.URL.Path, "/")]
		if !ok || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
			return put(r)
		}
		if r.Method == http.MethodHead {
			resp := okResponse("")
			resp.ContentLength = size
			resp.Header.Set("Content-Length", strconv.FormatInt(size, 10))
			return resp, nil
		}
		var first, last int64
		if n, _ := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &first, &last); n == 2 {
			part := last - first + 1
			resp := objectResponse(int(part), io.LimitReader(zeros{}, part))
			resp.StatusCode = http.StatusPartialContent
			resp.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, size))
			return resp, nil
		}
		return objectResponse(int(size), io.LimitReader(zeros{}, size)), nil
	}
}

// remoteCopierFor is a --dest-profile copy of everything client lists, with concurrent threads.
func remoteCopierFor(t *testing.T, concurrent int, client httpClientFunc) *BucketCopier {
	t.Helper()
	cp, err := NewBucketCopier(false, "s3://bucket/", "s3://dest/", concurrent, nil, offlineSessionWith(t, client),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	cp.serverSide = false // as --dest-profile sets it
	return cp
}

// gate holds requests until it's opened. One held for 10 s opens it for all and notes that it timed out, for the test
// to fail on: an error returned to the client instead would only be retried.
type gate struct {
	once     sync.Once
	opened   chan struct{}
	timedOut atomic.Bool
}

func newGate() *gate { return &gate{opened: make(chan struct{})} }

func (g *gate) open() { g.once.Do(func() { close(g.opened) }) }

func (g *gate) wait() {
	select {
	case <-g.opened:
	case <-time.After(10 * time.Second):
		g.timedOut.Store(true)
		g.open()
	}
}

// Small objects run at the full --concurrent, not 5 at a time: each upload is held until as many as -c allows are
// in flight, which never happens with a lower limit (https://github.com/sethkor/s3kor/issues/331).
func TestDestProfileSmallObjectsUseConcurrent(t *testing.T) {
	const concurrent = 40
	sizes := map[string]int64{}
	for i := range concurrent {
		sizes[fmt.Sprintf("s-%03d", i)] = 10
	}
	var now, most atomic.Int32
	all := newGate()
	stub := newMultipartStub(0)
	cp := remoteCopierFor(t, concurrent, remoteCopyStub(sizes, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPut {
			n := now.Add(1)
			defer now.Add(-1)
			raiseTo(&most, n)
			if n == concurrent {
				all.open()
			}
			all.wait()
		}
		return stub.Do(r)
	}))
	var err error
	waitOrFail(t, func() { err = cp.copy() })
	if err != nil {
		t.Fatal(err)
	}
	checkUploaded(t, stub.uploaded(), "", sizes)
	if all.timedOut.Load() {
		t.Errorf("%d uploads at once, want %d", most.Load(), concurrent)
	}
}

// Objects copied whole stay within smallCopies' bytes, whatever -c allows: with room for four of 5 MiB, no more than
// four are in flight, and the live heap stays bounded. Without it, 32 at once would hold about 320 MiB.
func TestDestProfileSmallObjectsMemoryBounded(t *testing.T) {
	const objects, atOnce = 32, 4
	const size = transferPartSize
	// The budget is 40 MiB, and an object briefly takes about half as much again. What is allocated while a GC marks counts
	// too (liveHeap), more so on a slow machine: CI has seen up to 120 MiB with four in flight
	// (https://github.com/sethkor/s3kor/issues/357).
	const maxHeap = 200 << 20

	var now, most atomic.Int32
	sizes := map[string]int64{}
	for i := range objects {
		sizes[fmt.Sprintf("s-%03d", i)] = size
	}
	stub := newMultipartStub(60 * time.Millisecond) // over peakHeap's 50 ms, so that it samples them in flight
	serve := remoteCopyStub(sizes, stub.Do)
	cp := remoteCopierFor(t, objects, func(r *http.Request) (*http.Response, error) {
		switch r.Method {
		case http.MethodGet: // in flight from its download to the end of its upload
			raiseTo(&most, now.Add(1))
		case http.MethodPut:
			defer now.Add(-1)
		}
		return serve(r)
	})
	rp := newRemoteCopier(cp)
	rp.smallCopies = newPartSemaphore(atOnce * cp.sizes.smallCopySlots(size))

	// Given its objects here rather than by a listing, so that rp's budget can be the test's.
	var page []types.Object
	for key := range sizes {
		page = append(page, types.Object{Key: aws.String(key), Size: aws.Int64(size), ETag: aws.String(`"e"`)})
	}
	cp.srcObjects <- page
	close(cp.srcObjects)
	cp.wg.Add(1)
	heap, err := peakHeap(func() error {
		var failed error
		go rp.remoteCopy()
		for e := range cp.errors {
			failed = errors.Join(failed, e)
		}
		return failed
	})
	if err != nil {
		t.Fatal(err)
	}
	checkUploaded(t, stub.uploaded(), "", sizes)
	if got := most.Load(); got != atOnce {
		t.Errorf("%d objects in flight at most, want %d", got, atOnce)
	}
	if heap > maxHeap {
		t.Errorf("live heap peaked at %d MiB, want at most %d MiB", heap>>20, maxHeap>>20)
	}
}

// The parts of large objects keep their own limit of remoteCopyParts, and small objects don't share it: the small
// uploads are held until remoteCopyParts parts are in flight, then the parts until every small object is copied.
func TestDestProfileSmallNotBehindLargeParts(t *testing.T) {
	const small = 20
	sizes := map[string]int64{"large-a": 4 * transferPartSize, "large-b": 4 * transferPartSize}
	for i := range small {
		sizes[fmt.Sprintf("s-%03d", i)] = 10
	}
	var smallLeft sync.WaitGroup
	smallLeft.Add(small)
	partsFull, smallDone := newGate(), newGate()
	go func() {
		smallLeft.Wait()
		smallDone.open()
	}()

	var parts, most atomic.Int32
	stub := newMultipartStub(20 * time.Millisecond)
	cp := remoteCopierFor(t, len(sizes), remoteCopyStub(sizes, func(r *http.Request) (*http.Response, error) {
		switch {
		case r.Method == http.MethodPut && r.URL.Query().Has("partNumber"):
			n := parts.Add(1)
			defer parts.Add(-1)
			raiseTo(&most, n)
			if n == remoteCopyParts {
				partsFull.open()
			}
			smallDone.wait()
		case r.Method == http.MethodPut:
			defer smallLeft.Done()
			partsFull.wait()
		}
		return stub.Do(r)
	}))
	var err error
	waitOrFail(t, func() { err = cp.copy() })
	if err != nil {
		t.Fatal(err)
	}
	checkUploaded(t, stub.uploaded(), "", sizes)
	if partsFull.timedOut.Load() || smallDone.timedOut.Load() {
		t.Error("small objects and large ones' parts waited for each other")
	}
	if got := most.Load(); got != remoteCopyParts {
		t.Errorf("%d parts at once, want %d", got, remoteCopyParts)
	}
}

func TestSmallCopySlots(t *testing.T) {
	for _, tt := range []struct {
		size int64
		want int
	}{
		{0, 1}, {10, 1}, {smallUploadSlot, 2}, {1 << 20, 32}, {transferPartSize, 160},
		{maxPartSize, smallUploadSlotsTotal},
	} {
		if got := (transferSizes{}).smallCopySlots(tt.size); got != tt.want {
			t.Errorf("smallCopySlots(%d) = %d, want %d", tt.size, got, tt.want)
		}
	}
	// README, Concurrency: every object of up to 1 MiB at the default --concurrent.
	if got := smallUploadSlotsTotal / (transferSizes{}).smallCopySlots(1<<20); got != DefaultTransferConcurrent {
		t.Errorf("%d objects of 1 MiB at once, want %d", got, DefaultTransferConcurrent)
	}
}
