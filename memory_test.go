package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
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

// peakHeap runs f and returns the most live heap it added, sampled while it ran: what a GC every 50 ms found live, less
// what one before it started did, so what other tests in the package left behind doesn't count.
func peakHeap(f func() error) (uint64, error) {
	before := liveHeap()
	stop, peak := make(chan struct{}), make(chan uint64)
	go func() {
		var top uint64
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				peak <- top
				return
			case <-tick.C:
				top = max(top, liveHeap())
			}
		}
	}()
	err := f()
	close(stop)
	top := <-peak
	if top < before {
		return 0, err
	}
	return top - before, err
}

// liveHeap runs a GC and returns the bytes it found live. Not MemStats.HeapAlloc read after it: that also counts what
// other goroutines allocate, garbage included, between the GC and the read, which a loaded machine can make long. What
// they allocate while the GC is marking still counts.
func liveHeap() uint64 {
	runtime.GC()
	live := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(live)
	return live[0].Value.Uint64()
}

// https://github.com/sethkor/s3kor/issues/85: cp -r of many small objects held a 5 MiB transfer manager buffer per download in flight (about
// 1 GB at --concurrent 200), and the progress bars leaked a goroutine per synced column on each render. The live heap,
// sampled after a GC, stays small, and no goroutine outlives the copy.
func TestCopyS3ToFileMemoryBounded(t *testing.T) {
	const objects, concurrent = 10000, 50
	const maxHeap = 64 << 20 // the old code peaked at about concurrent × 5 MiB = 250 MiB

	before := runtime.NumGoroutine()
	dest := t.TempDir()
	cp, err := NewBucketCopier(false, "s3://bucket/", dest, concurrent, discardPretty(),
		offlineSessionWith(t, listingStub(objects)), uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}

	heap, err := peakHeap(cp.copy)
	if err != nil {
		t.Fatal(err)
	}
	// Counted on disk: the progress bar can mark itself complete when the downloads catch up with the listing.
	copied := 0
	err = filepath.WalkDir(dest, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			copied++
		}
		return err
	})
	if err != nil || copied != objects {
		t.Errorf("copied %d files (%v), want %d", copied, err, objects)
	}
	if heap > maxHeap {
		t.Errorf("live heap peaked at %d MiB, want at most %d MiB", heap>>20, maxHeap>>20)
	}

	// The copy's goroutines, the progress bars' included, end with it: allow a moment for them to return. The
	// integration tests (build tag integration) call t.Parallel, but they are paused until every test that doesn't has
	// ended, so their goroutines are already in before and don't change the count.
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before+5 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before+5 {
		t.Errorf("%d goroutines after the copy, %d before", n, before)
	}
}

// failingBody returns data, then a read error, as a connection dropped part way.
type failingBody struct{ data *strings.Reader }

func (b failingBody) Read(p []byte) (int, error) {
	if b.data.Len() == 0 {
		return 0, errors.New("connection reset")
	}
	return b.data.Read(p)
}

// objectResponse is a GetObject answer of length bytes whose body is body.
func objectResponse(length int, body io.Reader) *http.Response {
	h := http.Header{}
	h.Set("Content-Length", strconv.Itoa(length))
	h.Set("ETag", `"v1"`)
	return &http.Response{StatusCode: http.StatusOK, Header: h, ContentLength: int64(length), Body: io.NopCloser(body)}
}

// downloadWhole reads a body that fails part way again from the start, pinned to the first ETag, and the file holds only
// the good copy.
func TestDownloadWholeRetriesBrokenBody(t *testing.T) {
	var ifMatch []string
	svc := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
		ifMatch = append(ifMatch, r.Header.Get("If-Match"))
		if len(ifMatch) == 1 {
			return objectResponse(10, failingBody{strings.NewReader("01234")}), nil
		}
		return objectResponse(10, strings.NewReader("0123456789")), nil
	})).s3Client()
	path := filepath.Join(t.TempDir(), "obj")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	n, _, err := downloadWhole(context.Background(), svc, "bucket", "obj", f)
	if err != nil || n != 10 {
		t.Fatalf("downloadWhole: %d, %v; want 10, nil", n, err)
	}
	if got, _ := os.ReadFile(path); string(got) != "0123456789" {
		t.Errorf("file %q, want 0123456789", got)
	}
	if len(ifMatch) != 2 || ifMatch[0] != "" || ifMatch[1] != `"v1"` {
		t.Errorf("If-Match per request %q, want none then the first ETag", ifMatch)
	}
}

// A body shorter than its Content-Length fails after downloadWholeAttempts reads.
func TestDownloadWholeShortBody(t *testing.T) {
	requests := 0
	svc := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
		requests++
		return objectResponse(10, strings.NewReader("01234")), nil
	})).s3Client()
	f, err := os.Create(filepath.Join(t.TempDir(), "obj"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	if _, _, err := downloadWhole(context.Background(), svc, "bucket", "obj", f); err == nil {
		t.Error("downloadWhole of a short body: want an error, got nil")
	}
	if requests != downloadWholeAttempts {
		t.Errorf("%d requests, want %d", requests, downloadWholeAttempts)
	}
}

// A failed write to the file (here a file opened read-only, as a full disk would fail) isn't read again.
func TestDownloadWholeWriteErrorNotRetried(t *testing.T) {
	requests := 0
	svc := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
		requests++
		return objectResponse(10, strings.NewReader("0123456789")), nil
	})).s3Client()
	path := filepath.Join(t.TempDir(), "obj")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	if _, _, err := downloadWhole(context.Background(), svc, "bucket", "obj", f); err == nil {
		t.Error("downloadWhole into a read-only file: want an error, got nil")
	}
	if requests != 1 {
		t.Errorf("%d requests, want 1", requests)
	}
}

// An object of up to one part is fetched whole with one GetObject; a larger one goes to the transfer manager, which
// asks for ranges.
func TestDownloadObjectsPathBySize(t *testing.T) {
	for _, tt := range []struct {
		size      int64
		wantRange bool
	}{{10, false}, {transferPartSize, false}, {transferPartSize + 1, true}} {
		var ranges []string
		client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			ranges = append(ranges, r.Header.Get("Range"))
			body := strings.Repeat("x", int(tt.size))
			resp := objectResponse(len(body), strings.NewReader(body))
			if rng := r.Header.Get("Range"); rng != "" {
				var s, e int64
				_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &s, &e)
				e = min(e, tt.size-1)
				resp = objectResponse(int(e-s+1), strings.NewReader(body[s:e+1]))
				resp.StatusCode = http.StatusPartialContent
				resp.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, tt.size))
			}
			resp.Header.Set("ETag", `"read"`)
			return resp, nil
		})
		dest := t.TempDir()
		rec := &doneRecorder{}
		cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, client), uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		d := cp.newDownloader()
		d.start(types.Object{Key: aws.String("obj"), Size: aws.Int64(tt.size)})
		waitOrFail(t, d.wait)
		select {
		case err := <-cp.errors:
			t.Fatalf("size %d: %v", tt.size, err)
		default:
		}
		if info, err := os.Stat(filepath.Join(dest, "obj")); err != nil || info.Size() != tt.size {
			t.Errorf("size %d: file %v, %v", tt.size, info, err)
		}
		if gotRange := len(ranges) > 0 && ranges[0] != ""; gotRange != tt.wantRange {
			t.Errorf("size %d: Range headers %q, want ranged %v", tt.size, ranges, tt.wantRange)
		}
		// The event carries the ETag of the version read, whole or in parts, for mv's conditional delete
		// (https://github.com/sethkor/s3kor/issues/142): the listing here gave none.
		if len(rec.events) != 1 || rec.events[0].etag != `"read"` {
			t.Errorf("size %d: events %+v, want one with the ETag read", tt.size, rec.events)
		}
	}
}

// A folder marker's download event carries its listed ETag, which mv's delete of it is conditional on.
func TestDownloadFolderMarkerETag(t *testing.T) {
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
	})
	rec := &doneRecorder{}
	cp, err := NewBucketCopier(false, "s3://bucket/", t.TempDir(), 2, rec, offlineSessionWith(t, client), uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	d := cp.newDownloader()
	d.start(types.Object{Key: aws.String("dir/"), Size: aws.Int64(0), ETag: aws.String(`"marker"`)})
	waitOrFail(t, d.wait)
	if len(rec.events) != 1 || rec.events[0].etag != `"marker"` {
		t.Errorf("events %+v, want one with the listed ETag", rec.events)
	}
}

// zeros reads as an endless run of zero bytes, a body that costs no memory of its own.
type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// largeListingStub serves a ListObjectsV2 of n keys of size bytes each, in one page, and any GetObject or ranged
// GetObject of their body, so no request leaves the process.
func largeListingStub(n int, size int64) httpClientFunc {
	return func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("list-type") == "2" {
			var b strings.Builder
			b.WriteString(`<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>`)
			for i := range n {
				fmt.Fprintf(&b, `<Contents><Key>big-%03d</Key><ETag>"e"</ETag><Size>%d</Size></Contents>`, i, size)
			}
			fmt.Fprintf(&b, "<KeyCount>%d</KeyCount></ListBucketResult>", n)
			return okResponse(b.String()), nil
		}
		rng := r.Header.Get("Range")
		first, last := int64(0), size-1
		if rng != "" {
			_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &first, &last)
			last = min(last, size-1)
		}
		resp := objectResponse(int(last-first+1), io.LimitReader(zeros{}, last-first+1))
		if rng != "" {
			resp.StatusCode = http.StatusPartialContent
			resp.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, size))
		}
		return resp, nil
	}
}

// https://github.com/sethkor/s3kor/issues/87: cp -r of objects over one part goes through the transfer manager, whose
// parts each hold a part-sized buffer while in flight. Before cp.downloadParts, these 40 objects at -c 40 peaked at
// 182 to 308 MiB on CI's runners, growing with --concurrent. With 8 slots (two objects of three parts at once) the
// part buffers in use are 40 MiB at most, and the pool's idle ones, kept across a GC, at most as many again: the heap
// stays far below the old figure. The default, downloadPartsFor(40) = 200 slots, wouldn't bind here (these objects
// need 120), which is why the test sets 8: the cap only binds past 40 large objects in flight.
func TestCopyS3ToFileLargeObjectsMemoryBounded(t *testing.T) {
	const objects, concurrent, slots = 40, 40, 8
	const size = 2*transferPartSize + 1<<20 // three parts
	const maxHeap = 112 << 20

	dest := t.TempDir()
	cp, err := NewBucketCopier(false, "s3://bucket/", dest, concurrent, discardPretty(),
		offlineSessionWith(t, largeListingStub(objects, size)), uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}

	cp.downloadParts = newPartSemaphore(slots)

	// The closure writes only its own locals and a buffered channel: after a timeout it may still be running, so it
	// mustn't write anything the test reads.
	type result struct {
		heap uint64
		err  error
	}
	results := make(chan result, 1)
	waitOrFail(t, func() {
		heap, err := peakHeap(cp.copy)
		results <- result{heap, err}
	})
	r := <-results // waitOrFail returned, so the closure has sent
	heap, err := r.heap, r.err
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("live heap peaked at %d MiB", heap>>20)
	copied := 0
	err = filepath.WalkDir(dest, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err == nil && info.Size() == size {
			copied++
		}
		return err
	})
	if err != nil || copied != objects {
		t.Errorf("copied %d files of %d bytes (%v), want %d", copied, size, err, objects)
	}
	if heap > maxHeap {
		t.Errorf("live heap peaked at %d MiB, want at most %d MiB", heap>>20, maxHeap>>20)
	}
}

// A download takes a slot per part, at most transferConcurrency, and the most when the listing gave no size.
func TestDownloadPartSlots(t *testing.T) {
	for _, tt := range []struct {
		size int64
		want int
	}{
		{0, transferConcurrency},
		{transferPartSize + 1, 2},
		{2 * transferPartSize, 2},
		{3*transferPartSize + 1, 4},
		{100 * transferPartSize, transferConcurrency},
	} {
		if got := (transferSizes{}).downloadPartSlots(tt.size); got != tt.want {
			t.Errorf("downloadPartSlots(%d) = %d, want %d", tt.size, got, tt.want)
		}
	}
}

// The part cap grows with --concurrent, transferConcurrency parts per object, up to maxDownloadParts.
func TestDownloadPartsFor(t *testing.T) {
	for _, tt := range []struct{ threads, want int }{
		{0, transferConcurrency},
		{1, transferConcurrency},
		{8, 40},
		{40, maxDownloadParts},
		{DefaultTransferConcurrent, maxDownloadParts},
		{1000, maxDownloadParts},
	} {
		if got := (transferSizes{}).downloadPartsFor(tt.threads); got != tt.want {
			t.Errorf("downloadPartsFor(%d) = %d, want %d", tt.threads, got, tt.want)
		}
	}
}

// countingBody counts down the GetObjects in flight when the downloader closes it.
type countingBody struct {
	io.Reader
	inFlight *atomic.Int32
}

func (b countingBody) Close() error {
	b.inFlight.Add(-1)
	return nil
}

// Large-object downloads hold at most cap(downloadParts) ranged GETs at once, however many objects --concurrent lets
// start (https://github.com/sethkor/s3kor/issues/87).
func TestDownloadObjectsBoundsParts(t *testing.T) {
	const objects, concurrent, slots = 10, 10, 4
	const size = transferPartSize + 1 // two parts: two slots each
	var inFlight, most atomic.Int32
	stub := largeListingStub(objects, size)
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		resp, err := stub(r)
		if err != nil || r.URL.Query().Get("list-type") == "2" {
			return resp, err
		}
		n := inFlight.Add(1)
		for {
			if m := most.Load(); n <= m || most.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond) // long enough for the others to start, were they allowed to
		resp.Body = countingBody{Reader: resp.Body, inFlight: &inFlight}
		return resp, nil
	})
	dest := t.TempDir()
	cp, err := NewBucketCopier(false, "s3://bucket/", dest, concurrent, nil, offlineSessionWith(t, client),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	cp.downloadParts = newPartSemaphore(slots)

	d := cp.newDownloader()
	for i := range objects {
		d.start(types.Object{Key: aws.String(fmt.Sprintf("big-%03d", i)), Size: aws.Int64(size)})
	}
	waitOrFail(t, d.wait)
	select {
	case err := <-cp.errors:
		t.Fatal(err)
	default:
	}
	if got := most.Load(); got > slots {
		t.Errorf("%d ranged GETs at once, want at most %d", got, slots)
	}
}

// A large download waiting for part slots hasn't created its file yet, so an existing one is left as it was until the
// slots are free (https://github.com/sethkor/s3kor/issues/90).
func TestDownloadLargeWaitsBeforeCreatingFile(t *testing.T) {
	const slots = transferConcurrency
	const size = transferPartSize + 1
	const old = "the existing file"
	dest := t.TempDir()
	cp, err := NewBucketCopier(false, "s3://bucket/", dest, 1, nil, offlineSessionWith(t, largeListingStub(1, size)),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	cp.downloadParts = newPartSemaphore(slots)
	path := filepath.Join(dest, "big-000")
	if err := os.WriteFile(path, []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}

	cp.downloadParts.acquire(slots) // every slot taken: the download must wait
	d := cp.newDownloader()
	d.start(types.Object{Key: aws.String("big-000"), Size: aws.Int64(size)})
	waitForSlotWaiter(t, cp.downloadParts)
	got, err := os.ReadFile(path)
	cp.downloadParts.release(slots)
	waitOrFail(t, d.wait)
	if err != nil || string(got) != old {
		t.Errorf("while waiting for slots the file held %q (%v), want %q", got, err, old)
	}
	select {
	case err := <-cp.errors:
		t.Fatal(err)
	default:
	}
	if info, err := os.Stat(path); err != nil || info.Size() != size {
		t.Errorf("after the download: %v, %v; want %d bytes", info, err, size)
	}
}

// waitForSlotWaiter returns once a goroutine is inside p.acquire, which holds p.mu while it waits for slots. In these
// tests only the downloader's queue goroutine takes slots, so it is then waiting for them: past the point where a
// download would have created its file, were it allowed to before its slots.
func waitForSlotWaiter(t *testing.T, p *partSemaphore) {
	t.Helper()
	waitOrFail(t, func() {
		for p.mu.TryLock() {
			p.mu.Unlock()
			time.Sleep(time.Millisecond)
		}
	})
}

// sizedObjectsStub serves a listing of the keys in sizes, in key order, and each object's bytes (zeros), whole or
// ranged.
func sizedObjectsStub(sizes map[string]int64) httpClientFunc {
	return func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("list-type") == "2" {
			var b strings.Builder
			b.WriteString(`<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>`)
			for _, key := range slices.Sorted(maps.Keys(sizes)) {
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>"e"</ETag><Size>%d</Size></Contents>`, key, sizes[key])
			}
			fmt.Fprintf(&b, "<KeyCount>%d</KeyCount></ListBucketResult>", len(sizes))
			return okResponse(b.String()), nil
		}
		size, ok := sizes[path.Base(r.URL.Path)]
		if !ok {
			if r.Method == http.MethodHead {
				resp := okResponse("")
				resp.StatusCode = http.StatusNotFound
				return resp, nil
			}
			return nil, fmt.Errorf("no object at %s", r.URL.Path)
		}
		rng := r.Header.Get("Range")
		first, last := int64(0), size-1
		if rng != "" {
			_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &first, &last)
			last = min(last, size-1)
		}
		resp := objectResponse(int(last-first+1), io.LimitReader(zeros{}, last-first+1))
		if rng != "" {
			resp.StatusCode = http.StatusPartialContent
			resp.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, size))
		}
		return resp, nil
	}
}

// checkSizes fails the test for each key in sizes whose file in dest is missing or of another size.
func checkSizes(t *testing.T, dest string, sizes map[string]int64) {
	t.Helper()
	for key, size := range sizes {
		if info, err := os.Stat(filepath.Join(dest, key)); err != nil || info.Size() != size {
			t.Errorf("%s: %v, %v; want %d bytes", key, info, err, size)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/90: a large download waiting for part slots holds no --concurrent thread,
// so small objects after it in the listing all download meanwhile, even with -c 1.
func TestDownloadSmallNotBehindLarge(t *testing.T) {
	const slots = transferConcurrency
	sizes := map[string]int64{"big": transferPartSize + 1}
	for i := range 5 {
		sizes[fmt.Sprintf("small-%d", i)] = int64(100 + i)
	}
	dest := t.TempDir()
	cp, err := NewBucketCopier(false, "s3://bucket/", dest, 1, nil, offlineSessionWith(t, sizedObjectsStub(sizes)),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	cp.downloadParts = newPartSemaphore(slots)
	cp.downloadParts.acquire(slots) // every slot taken: the large download must wait

	d := cp.newDownloader()
	d.start(types.Object{Key: aws.String("big"), Size: aws.Int64(sizes["big"])})
	waitForSlotWaiter(t, cp.downloadParts)
	for i := range 5 {
		key := fmt.Sprintf("small-%d", i)
		waitOrFail(t, func() { d.start(types.Object{Key: aws.String(key), Size: aws.Int64(sizes[key])}) })
	}
	waitOrFail(t, func() { cp.threads.acquire(1) }) // the last small download has ended
	cp.threads.release(1)
	if _, err := os.Stat(filepath.Join(dest, "big")); !os.IsNotExist(err) {
		t.Errorf("big exists before its slots are free: %v", err)
	}
	cp.downloadParts.release(slots)
	waitOrFail(t, d.wait)
	select {
	case err := <-cp.errors:
		t.Fatal(err)
	default:
	}
	checkSizes(t, dest, sizes)
}

// cp and sync with -c 1 and the fewest part slots, over a listing that mixes small and large objects, download
// every object: the --concurrent thread and the part slots can't deadlock.
func TestDownloadMixedOneThread(t *testing.T) {
	sizes := map[string]int64{}
	for i := range 4 {
		sizes[fmt.Sprintf("big-%d", i)] = transferPartSize*int64(i+1) + 1 // two to five parts
		sizes[fmt.Sprintf("small-%d", i)] = int64(10 * (i + 1))
	}
	t.Run("cp", func(t *testing.T) {
		dest := t.TempDir()
		cp, err := NewBucketCopier(false, "s3://bucket/", dest, 1, nil,
			offlineSessionWith(t, sizedObjectsStub(sizes)), uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		waitOrFail(t, func() { err = cp.copy() })
		if err != nil {
			t.Fatal(err)
		}
		checkSizes(t, dest, sizes)
	})
	t.Run("sync", func(t *testing.T) {
		dest := t.TempDir()
		sy, err := NewSync(false, "s3://bucket/", dest, 1, nil, offlineSessionWith(t, sizedObjectsStub(sizes)),
			uploadTemplate(), "", false)
		if err != nil {
			t.Fatal(err)
		}
		waitOrFail(t, func() { err = sy.sync() })
		if err != nil {
			t.Fatal(err)
		}
		checkSizes(t, dest, sizes)
	})
}

// waitOrFail runs f and fails the test if it hasn't returned within a minute, rather than hang until go test's timeout.
func waitOrFail(t *testing.T, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(time.Minute):
		t.Fatal("still running after a minute: deadlocked?")
	}
}

// Many waiters, each needing more slots than are left once the others take theirs, all get them in turn: acquiring
// one slot at a time, each could hold some, leave none, and wait forever.
func TestPartSemaphoreNoPartialDeadlock(t *testing.T) {
	const capacity, need, waiters, rounds = 8, 5, 20, 50
	p := newPartSemaphore(capacity)
	var held atomic.Int32
	var over atomic.Bool
	var wg sync.WaitGroup
	for range waiters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range rounds {
				p.acquire(need)
				if held.Add(need) > capacity {
					over.Store(true)
				}
				held.Add(-need)
				p.release(need)
			}
		}()
	}
	waitOrFail(t, wg.Wait)
	if over.Load() {
		t.Errorf("more than %d slots held at once", capacity)
	}
}

// sdkPage is one ListObjectsV2 page of n objects from first, each field allocated on its own with new, as the SDK's
// decoder (types.Object's Deserialize) allocates it.
func sdkPage(first, n int, modified time.Time) []types.Object {
	page := make([]types.Object, n)
	for i := range page {
		page[i] = types.Object{
			Key:               aws.String(fmt.Sprintf("d%02d/obj-%07d", (first+i)%50, first+i)),
			ETag:              aws.String(fmt.Sprintf(`"%032x"`, first+i)),
			LastModified:      aws.Time(modified),
			Size:              aws.Int64(int64(first + i)),
			StorageClass:      types.ObjectStorageClassStandard,
			ChecksumAlgorithm: []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc64nvme},
			ChecksumType:      types.ChecksumTypeFullObject,
		}
	}
	return page
}

// retainedHeap is the live heap, after a GC, that build adds and still holds when it returns, through what it returns.
func retainedHeap(build func() any) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	kept := build()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(kept)
	if after.HeapAlloc < before.HeapAlloc {
		return 0
	}
	return after.HeapAlloc - before.HeapAlloc
}

// https://github.com/sethkor/s3kor/issues/211: sync's destination map held, per object, pointers to the time and size
// the SDK allocated, two more small allocations each. It now holds them as values. The SDK allocates every field on its
// own, so the pointers never kept a whole page alive: the saving is those allocations, measured against a control
// that keeps the old pointer entries (in CI, with -race: 73 to 84 B against 139 B an object).
func TestSyncDestMapMemoryBounded(t *testing.T) {
	const objects, pageSize = 1_000_000, 1000
	// Bytes: the key, its map slot and the value. Measured 73 B on Linux and macOS and 84 B on Windows (Go 1.26,
	// -race); the test reads the whole process's heap, so goroutines earlier tests left running, or a newer Go's map
	// growth, add some. 120 leaves that room and is still well under the old layout's 139 B; the ratio check against
	// the control below is the sharper test.
	const maxPerEntry = 120
	modified := time.Now()

	feed := func(pages chan<- []types.Object) {
		for first := 0; first < objects; first += pageSize {
			pages <- sdkPage(first, pageSize, modified)
		}
		close(pages)
	}

	got := retainedHeap(func() any {
		sy := &BucketSyncer{destObjects: make(chan []types.Object, 1), destMap: make(map[string]objDateSize)}
		var wg sync.WaitGroup
		wg.Add(1)
		go sy.obj2Map(&wg)
		feed(sy.destObjects)
		wg.Wait()
		return sy.destMap
	})

	// The control: the old entry, two pointers to the SDK's own allocations.
	type oldEntry struct {
		lastModified *time.Time
		size         *int64
	}
	control := retainedHeap(func() any {
		m := make(map[string]oldEntry)
		pages := make(chan []types.Object, 1)
		go feed(pages)
		for page := range pages {
			for i := range page {
				m[aws.ToString(page[i].Key)] = oldEntry{page[i].LastModified, page[i].Size}
			}
		}
		return m
	})

	t.Logf("%d destination objects: %d MiB held (%d B each), old layout %d MiB (%d B each)",
		objects, got>>20, got/objects, control>>20, control/objects)
	if got/objects > maxPerEntry {
		t.Errorf("destination map holds %d B per object (%d MiB), want at most %d", got/objects, got>>20, maxPerEntry)
	}
	if got*4 > control*3 {
		t.Errorf("destination map holds %d MiB, want under three quarters of the old layout's %d MiB", got>>20, control>>20)
	}
}

// genBucket is a ListObjectsV2 client of n generated keys, perFolder to a first-level folder, in key order, each
// listed object's fields allocated as the SDK allocates them (sdkPage). It takes a prefix of "" (the join's listings of
// a whole bucket) or of one folder (its folder listings). With a delimiter it gives the folders; without, a page of
// pageSize keys after its StartAfter or from its continuation token (a key's index), up to the folder's end.
type genBucket struct {
	n, perFolder, pageSize int // perFolder 0: in no folder
	modified               time.Time
	requests               atomic.Int64
}

func (g *genBucket) key(i int) string {
	if g.perFolder == 0 {
		return fmt.Sprintf("obj-%07d", i)
	}
	return fmt.Sprintf("d%03d/obj-%07d", i/g.perFolder, i)
}

func (g *genBucket) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	g.requests.Add(1)
	lo, hi := 0, g.n // the keys of the prefix
	if p := aws.ToString(in.Prefix); p != "" {
		var f int
		if _, err := fmt.Sscanf(p, "d%03d/", &f); err != nil || p != fmt.Sprintf("d%03d/", f) ||
			aws.ToString(in.Delimiter) != "" {
			return nil, fmt.Errorf("genBucket lists the whole bucket or one folder, not prefix %q", p)
		}
		lo, hi = min(f*g.perFolder, g.n), min((f+1)*g.perFolder, g.n)
	}
	if aws.ToString(in.Delimiter) != "" {
		out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}
		for f := 0; f*g.perFolder < g.n; f++ {
			out.CommonPrefixes = append(out.CommonPrefixes, types.CommonPrefix{Prefix: aws.String(fmt.Sprintf("d%03d/", f))})
		}
		return out, nil
	}
	first := max(lo, sort.Search(g.n, func(i int) bool { return g.key(i) > aws.ToString(in.StartAfter) }))
	if t := aws.ToString(in.ContinuationToken); t != "" {
		first, _ = strconv.Atoi(t)
	}
	end := max(first, min(first+g.pageSize, hi))
	page := make([]types.Object, end-first)
	for i := range page {
		k := first + i
		page[i] = types.Object{
			Key:               aws.String(g.key(k)),
			ETag:              aws.String(fmt.Sprintf(`"%032x"`, k)),
			LastModified:      aws.Time(g.modified),
			Size:              aws.Int64(int64(k)),
			StorageClass:      types.ObjectStorageClassStandard,
			ChecksumAlgorithm: []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc64nvme},
			ChecksumType:      types.ChecksumTypeFullObject,
		}
	}
	out := &s3.ListObjectsV2Output{Contents: page, IsTruncated: aws.Bool(end < hi)}
	if end < hi {
		out.NextContinuationToken = aws.String(strconv.Itoa(end))
	}
	return out, nil
}

// A flat key space joined by key range (joinRanges) holds a few pages for each worker, as the join by folder does: no
// range's entries wait for the ranges before it.
func TestJoinRangesMemoryBounded(t *testing.T) {
	const objects, pageSize, workers = 1_000_000, 1000, 4
	const maxPeak = 32 << 20 // as TestSyncJoinMemoryBounded, for as many pages in flight
	var pairs, missing atomic.Int64
	var requests int64
	got, err := peakHeap(func() error {
		src := &genBucket{n: objects, pageSize: pageSize, modified: time.Now().Add(-time.Hour)}
		dst := &genBucket{n: objects, pageSize: pageSize, modified: time.Now()}
		r := newRangeJoin(context.Background(), src, dst, workers, nil, silentReporter{})
		r.j.run(func(s, d *joinEntry) {
			pairs.Add(1)
			if d == nil {
				missing.Add(1)
			}
		})
		requests = src.requests.Load() + dst.requests.Load()
		return errors.Join(r.srcLister.listError(), r.dstLister.listError())
	})
	if err != nil {
		t.Fatal(err)
	}
	if pairs.Load() != objects || missing.Load() != 0 {
		t.Fatalf("%d pairs, %d without a destination; want %d, 0", pairs.Load(), missing.Load(), objects)
	}
	t.Logf("peak heap %d MiB, %d requests for %d pages", got>>20, requests, 2*objects/pageSize)
	if got > maxPeak {
		t.Errorf("peak heap %d MiB, want at most %d MiB", got>>20, maxPeak>>20)
	}
	if most := int64(2 * 2 * spanRequests(objects, pageSize, workers, 0)); requests > most {
		t.Errorf("%d listing requests, want at most %d", requests, most)
	}
}

// https://github.com/sethkor/s3kor/issues/211, step 2: sync joins the source and the destination as both are listed,
// a folder at a time, rather than holding the destination's whole listing (destMap) first. At 1M destination objects
// (50 folders of 20,000) the join's peak heap stays at a few workers' pages, whatever the destination's size; the
// control holds the same destination as the map path does (obj2Map, the layout step 1 left).
func TestSyncJoinMemoryBounded(t *testing.T) {
	const objects, perFolder, pageSize, workers = 1_000_000, 20_000, 1000, 4
	// Pages in flight: per worker, each side's page being read, one handed over and one being listed, at about 300 B
	// an object as the SDK allocates it: some 8 MiB. 32 MiB leaves room for -race and the process's other goroutines.
	const maxPeak = 32 << 20
	old, newer := time.Now().Add(-time.Hour), time.Now()

	var pairs, missing atomic.Int64
	var requests int64
	got, err := peakHeap(func() error {
		src := &genBucket{n: objects, perFolder: perFolder, pageSize: pageSize, modified: old}
		dst := &genBucket{n: objects, perFolder: perFolder, pageSize: pageSize, modified: newer}
		sy := &BucketSyncer{BucketCopier: &BucketCopier{rep: silentReporter{}}, destMap: make(map[string]objDateSize),
			seen: make(map[string]struct{})} // --delete's tracking: every destination key matched, so none held
		j := &syncJoin{sy: sy, workers: workers,
			destKey: func(name string) string { return name },
			srcKey:  func(e *joinEntry) string { return aws.ToString(e.obj.Key) }}
		j.src = s3Side{api: src, bucket: "src", source: &BucketLister{}}.side(&BucketLister{})
		j.dst = s3Side{api: dst, bucket: "dst"}.side(&BucketLister{})
		j.ctx, j.cancel = context.WithCancel(context.Background())
		j.run(func(s, d *joinEntry) {
			pairs.Add(1)
			if d == nil {
				missing.Add(1)
			}
		})
		requests = src.requests.Load() + dst.requests.Load()
		if len(sy.destMap) != 0 {
			return fmt.Errorf("%d destination entries held, want none: every one has its source", len(sy.destMap))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if pairs.Load() != objects || missing.Load() != 0 {
		t.Fatalf("%d pairs, %d without a destination; want %d, 0", pairs.Load(), missing.Load(), objects)
	}
	// Each side: its first page (which decides to join by folder) and its level listing, then a request per page of
	// each folder (20 of 1,000), listed by its own prefix, so its last page ends it. The last folders, with fewer left than
	// workers, are split into key ranges, which take more.
	const split = workers - 1
	most := 2 + (objects/perFolder-split)*(perFolder/pageSize) + split*2*spanRequests(perFolder, pageSize, workers, 0)
	if want := int64(2 * most); requests > want {
		t.Errorf("%d listing requests, want at most %d", requests, want)
	}

	control, err := peakHeap(func() error {
		sy := &BucketSyncer{destObjects: make(chan []types.Object, 1), destMap: make(map[string]objDateSize)}
		var wg sync.WaitGroup
		wg.Add(1)
		go sy.obj2Map(&wg)
		dst := &genBucket{n: objects, perFolder: perFolder, pageSize: pageSize, modified: newer}
		for first := 0; first < objects; first += pageSize {
			in := &s3.ListObjectsV2Input{}
			if first > 0 {
				in.ContinuationToken = aws.String(strconv.Itoa(first))
			}
			out, err := dst.ListObjectsV2(context.Background(), in)
			if err != nil {
				return err
			}
			sy.destObjects <- out.Contents
		}
		close(sy.destObjects)
		wg.Wait()
		runtime.KeepAlive(sy.destMap)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Logf("%d destination objects: the join's peak heap %d MiB (%d B an object), the map path's %d MiB (%d B an object)",
		objects, got>>20, got/objects, control>>20, control/objects)
	if got > maxPeak {
		t.Errorf("the join's peak heap is %d MiB, want at most %d MiB", got>>20, maxPeak>>20)
	}
	if got*3 > control {
		t.Errorf("the join's peak heap is %d MiB, want under a third of the map path's %d MiB", got>>20, control>>20)
	}
}
