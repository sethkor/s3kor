package main

import (
	"bytes"
	"encoding/binary"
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

	heap, err := peakHeap(func() error { return startRemoteCopy(rp, sizes) })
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

// Small objects and large ones' parts don't wait for each other: the small uploads are held until every part is in
// flight, more than the 5 there once were in all, then the parts until every small object is copied.
func TestDestProfileSmallNotBehindLargeParts(t *testing.T) {
	const small, largeParts = 20, 8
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
			if n == largeParts {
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
	if got := most.Load(); got != largeParts {
		t.Errorf("%d parts at once, want %d", got, largeParts)
	}
}

// startRemoteCopy runs rp over objects given to it here rather than by a listing, so that rp's budgets can be the
// test's.
func startRemoteCopy(rp *remoteCopy, sizes map[string]int64) error {
	var page []types.Object
	for key, size := range sizes {
		page = append(page, types.Object{Key: aws.String(key), Size: aws.Int64(size), ETag: aws.String(`"e"`)})
	}
	rp.srcObjects <- page
	close(rp.srcObjects)
	rp.wg.Add(1)
	go rp.remoteCopy()
	var failed error
	for e := range rp.errors {
		failed = errors.Join(failed, e)
	}
	return failed
}

// One large object has up to remoteObjectParts parts in flight, and several share partBuffers' slots, however many -c
// allows (https://github.com/sethkor/s3kor/issues/420), and no more buffers are made than there are slots. Each upload is
// held until as many are in flight as the test wants, and a moment more, for one too many to show.
func TestDestProfileLargePartsAtOnce(t *testing.T) {
	const fewSlots = 12
	for _, tt := range []struct {
		name                string
		objects, concurrent int
		parts               int64
		slots               int
		limited             bool // --max-bandwidth, too high to slow the test
		want                int32
	}{
		{"one object", 1, DefaultTransferConcurrent, 30, remoteCopySlots, false, remoteObjectParts},
		{"one object, -c 1", 1, 1, 10, remoteCopySlots, false, transferConcurrency},
		{"one object, --max-bandwidth", 1, DefaultTransferConcurrent, 10, remoteCopySlots, true, transferConcurrency},
		{"many objects", 20, DefaultTransferConcurrent, 3, fewSlots, false, fewSlots},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sizes := map[string]int64{}
			for i := range tt.objects {
				sizes[fmt.Sprintf("large-%d", i)] = (tt.parts-1)*transferPartSize + 1 // the last part is one byte
			}
			var now, most atomic.Int32
			full := newGate()
			stub := newMultipartStub(0)
			cp := remoteCopierFor(t, tt.concurrent, remoteCopyStub(sizes, func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPut {
					n := now.Add(1)
					defer now.Add(-1)
					raiseTo(&most, n)
					if n == tt.want {
						time.AfterFunc(100*time.Millisecond, full.open)
					}
					full.wait()
				}
				return stub.Do(r)
			}))
			if tt.limited {
				cp.bandwidth = &bandwidth{}
			}
			rp := newRemoteCopier(cp)
			rp.partBuffers = newPartSemaphore(tt.slots)
			var err error
			waitOrFail(t, func() { err = startRemoteCopy(rp, sizes) })
			if err != nil {
				t.Fatal(err)
			}
			checkUploaded(t, stub.uploaded(), "", sizes)
			if got := most.Load(); got != tt.want || full.timedOut.Load() {
				t.Errorf("%d parts at once, want %d", got, tt.want)
			}
			if got := len(rp.idleBuffers); got == 0 || got > int(tt.want) { // all that were made
				t.Errorf("%d buffers made for %d parts at once", got, tt.want)
			}
		})
	}
}

// A part's buffer is used again for later parts, so each must still upload its own range's bytes, whatever order they
// end in: the source's bytes are its offset, eight bytes at a time.
func TestDestProfilePartsKeepTheirBytes(t *testing.T) {
	const parts = 3 * remoteObjectParts
	const size = parts*transferPartSize - 8 // the last part is shorter
	fill := func(b []byte, first int64) {
		for i := 0; i < len(b); i += 8 {
			binary.BigEndian.PutUint64(b[i:], uint64(first+int64(i)))
		}
	}
	sizes := map[string]int64{"large": size}
	stub := newMultipartStub(0)
	serve := remoteCopyStub(sizes, stub.Do)
	var wrong atomic.Int32
	cp := remoteCopierFor(t, DefaultTransferConcurrent, func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodGet && r.Header.Get("Range") != "":
			resp, err := serve(r)
			if err != nil {
				return nil, err
			}
			var first, last int64
			_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &first, &last)
			b := make([]byte, last-first+1)
			fill(b, first)
			resp.Body = io.NopCloser(bytes.NewReader(b))
			return resp, nil
		case r.Method == http.MethodPut && q.Has("partNumber"):
			num, _ := strconv.ParseInt(q.Get("partNumber"), 10, 64)
			first := (num - 1) * transferPartSize
			want := make([]byte, min(transferPartSize, size-first))
			fill(want, first)
			var got bytes.Buffer
			if _, err := copyBody(&got, r); err != nil {
				return nil, err
			}
			if !bytes.Equal(got.Bytes(), want) {
				wrong.Add(1)
			}
			resp := okResponse("")
			resp.Header.Set("ETag", `"e"`)
			return resp, nil
		}
		return serve(r)
	})
	var err error
	waitOrFail(t, func() { err = cp.copy() })
	if err != nil {
		t.Fatal(err)
	}
	if n := wrong.Load(); n != 0 {
		t.Errorf("%d of %d parts uploaded another range's bytes", n, parts)
	}
}

func TestRemotePartSlots(t *testing.T) {
	const mib = int64(1) << 20
	for _, tt := range []struct {
		part int64
		want int
	}{
		{5 * mib, 1}, {5*mib + 1, 2}, {64 * mib, 13}, {100 * mib, 20}, {5 << 30, 20},
	} {
		if got := remotePartSlots(tt.part); got != tt.want {
			t.Errorf("remotePartSlots(%d MiB) = %d, want %d", tt.part/mib, got, tt.want)
		}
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
	// docs/concurrency.md: every object of up to 1 MiB at the default --concurrent.
	if got := smallUploadSlotsTotal / (transferSizes{}).smallCopySlots(1<<20); got != DefaultTransferConcurrent {
		t.Errorf("%d objects of 1 MiB at once, want %d", got, DefaultTransferConcurrent)
	}
}

// Buffers of the run's part size are used again, and a part of another size drops as many idle ones as it has slots, so
// that both kinds stay inside the budget.
func TestRemotePartBuffers(t *testing.T) {
	rp := newRemoteCopier(&BucketCopier{})
	for range remoteCopySlots {
		rp.keepBuffer(make([]byte, transferPartSize))
	}
	if buf := rp.partBuffer(transferPartSize); len(buf) != transferPartSize || len(rp.idleBuffers) != remoteCopySlots-1 {
		t.Errorf("a part's buffer: %d bytes, %d idle after; want an idle one", len(buf), len(rp.idleBuffers))
	}
	const larger = 3 * transferPartSize
	buf := rp.partBuffer(larger)
	if want := remoteCopySlots - 1 - 3; len(buf) != larger || len(rp.idleBuffers) != want {
		t.Errorf("a larger part's buffer: %d bytes, %d idle after; want %d and %d", len(buf), len(rp.idleBuffers), larger, want)
	}
	rp.keepBuffer(buf)
	if want := remoteCopySlots - 1 - 3; len(rp.idleBuffers) != want {
		t.Errorf("%d idle once the larger part ended, want %d: its buffer isn't kept", len(rp.idleBuffers), want)
	}
}
