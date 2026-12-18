package main

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// multipartStub is an S3 that takes uploads, single and multipart, and answers a listing with no objects, so no
// request leaves the process. It records each key's size once its upload completes, the most multipart uploads in
// flight at once (created, not yet completed), and the most PutObjects at once. Each part and each PutObject takes
// partDelay, so uploads that are allowed to overlap do.
type multipartStub struct {
	partDelay time.Duration
	inFlight  atomic.Int32
	most      atomic.Int32
	putsNow   atomic.Int32
	mostPuts  atomic.Int32
	mu        sync.Mutex
	parts     map[string]int64 // bytes received per key, so far
	done      map[string]int64 // size per key, once uploaded
}

func newMultipartStub(partDelay time.Duration) *multipartStub {
	return &multipartStub{partDelay: partDelay, parts: map[string]int64{}, done: map[string]int64{}}
}

// bodySize reads r's body to the end and returns its data's size, decoding aws-chunked (the SDK's trailing checksum).
// It streams: the stub holds no copy of a body, so the memory tests' heap is the uploader's alone.
func bodySize(r *http.Request) (int64, error) {
	if r.Body == nil {
		return 0, nil
	}
	if !strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
		return io.Copy(io.Discard, r.Body)
	}
	br := bufio.NewReader(r.Body)
	var n int64
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return 0, fmt.Errorf("aws-chunked size line: %w", err)
		}
		sizeText, _, _ := strings.Cut(strings.TrimRight(line, "\r\n"), ";")
		size, err := strconv.ParseInt(sizeText, 16, 64)
		if err != nil {
			return 0, fmt.Errorf("aws-chunked size %q: %w", sizeText, err)
		}
		if size == 0 {
			_, err = io.Copy(io.Discard, br) // the trailer (the checksum)
			return n, err
		}
		if _, err := io.CopyN(io.Discard, br, size+2); err != nil { // and its \r\n
			return 0, fmt.Errorf("aws-chunked chunk: %w", err)
		}
		n += size
	}
}

func (s *multipartStub) Do(r *http.Request) (*http.Response, error) {
	q := r.URL.Query()
	key := strings.TrimPrefix(r.URL.Path, "/")
	etag := func(resp *http.Response) *http.Response {
		resp.Header.Set("ETag", `"e"`)
		return resp
	}
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"): // CreateMultipartUpload
		raiseTo(&s.most, s.inFlight.Add(1))
		return okResponse(fmt.Sprintf(`<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>%s</Key>`+
			`<UploadId>up-%s</UploadId></InitiateMultipartUploadResult>`, key, key)), nil
	case r.Method == http.MethodPut && q.Has("partNumber"): // UploadPart
		n, err := bodySize(r)
		if err != nil {
			return nil, err
		}
		time.Sleep(s.partDelay)
		s.mu.Lock()
		s.parts[key] += n
		s.mu.Unlock()
		return etag(okResponse("")), nil
	case r.Method == http.MethodPost && q.Has("uploadId"): // CompleteMultipartUpload
		s.inFlight.Add(-1)
		s.mu.Lock()
		s.done[key] = s.parts[key]
		s.mu.Unlock()
		return okResponse(`<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>` + key +
			`</Key><ETag>"e"</ETag></CompleteMultipartUploadResult>`), nil
	case r.Method == http.MethodPut: // PutObject
		raiseTo(&s.mostPuts, s.putsNow.Add(1))
		defer s.putsNow.Add(-1)
		n, err := bodySize(r)
		if err != nil {
			return nil, err
		}
		time.Sleep(s.partDelay)
		s.mu.Lock()
		s.done[key] = n
		s.mu.Unlock()
		return etag(okResponse("")), nil
	}
	return okResponse(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></ListBucketResult>`), nil
}

// raiseTo raises most to n if n is higher.
func raiseTo(most *atomic.Int32, n int32) {
	for {
		if m := most.Load(); n <= m || most.CompareAndSwap(m, n) {
			return
		}
	}
}

// uploaded returns a copy of the sizes of the keys uploaded so far.
func (s *multipartStub) uploaded() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int64, len(s.done))
	for k, v := range s.done {
		out[k] = v
	}
	return out
}

// sparseFiles makes a file of each size in sizes under dir: sparse, so large ones cost no disk.
func sparseFiles(t *testing.T, dir string, sizes map[string]int64) {
	t.Helper()
	for name, size := range sizes {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(size); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// checkUploaded checks that every file in sizes was uploaded under prefix, whole, and nothing else.
func checkUploaded(t *testing.T, got map[string]int64, prefix string, sizes map[string]int64) {
	t.Helper()
	for name, size := range sizes {
		if g, ok := got[path.Join(prefix, name)]; !ok || g != size {
			t.Errorf("%s: uploaded %d bytes (%v), want %d", name, g, ok, size)
		}
	}
	if len(got) != len(sizes) {
		t.Errorf("%d uploads, want %d", len(got), len(sizes))
	}
}

// Each upload of a file over one part holds uploadPartBuffers part buffers (about 35 MiB) while in flight, whatever
// its size, so before cp.largeUploads, -c 256 over a folder of such files could hold about 9 GB. With 2 of them
// allowed, these 16 files at -c 16 hold at most 2 uploads' buffers, where 16 at once would hold 560 MiB: the cap
// binds. The default, largeUploadsFor(16) = 16, wouldn't bind here, which is why the test sets 2.
//
// What's measured is the live heap's growth over what it held before the copy (earlier tests' leftovers, the race
// detector's runtime), and the stub streams the bodies it receives, so the growth is the uploads' own. The limit is
// slots × (uploadPartBuffers+2) part buffers, 90 MiB: an upload's 7 buffers, plus 2 for the first part, which the
// transfer manager reads with io.ReadAll, whose last growth holds the old and the new slice at once. 3 uploads at once
// would hold at least 105 MiB in their buffers alone, so a cap that let one more through still fails
// (https://github.com/sethkor/s3kor/issues/111: an absolute 160 MiB, with the stub's copies of each part in it, failed
// now and then on every runner).
func TestCopyFileToS3LargeFilesMemoryBounded(t *testing.T) {
	const files, concurrent, slots = 16, 16, 2
	const size = transferPartSize + 1 // two parts
	const maxGrowth = slots * (uploadPartBuffers + 2) * transferPartSize

	src := t.TempDir()
	sizes := map[string]int64{}
	for i := range files {
		sizes[fmt.Sprintf("big-%02d", i)] = size
	}
	sparseFiles(t, src, sizes)
	stub := newMultipartStub(30 * time.Millisecond)
	cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", concurrent, nil, offlineSessionWith(t, stub),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	cp.largeUploads = make(semaphore, slots)

	// The closure writes only its own locals and a buffered channel: after a timeout it may still be running.
	type result struct {
		heap uint64
		err  error
	}
	results := make(chan result, 1)
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	before := ms.HeapAlloc
	waitOrFail(t, func() {
		heap, err := peakHeap(cp.copy)
		results <- result{heap, err}
	})
	r := <-results
	if r.err != nil {
		t.Fatal(r.err)
	}
	growth := r.heap - min(r.heap, before)
	t.Logf("live heap peaked at %d MiB, %d MiB over the %d MiB before the copy", r.heap>>20, growth>>20, before>>20)
	checkUploaded(t, stub.uploaded(), "prefix", sizes)
	if got := stub.most.Load(); got > slots {
		t.Errorf("%d multipart uploads at once, want at most %d", got, slots)
	}
	if growth > maxGrowth {
		t.Errorf("live heap grew by %d MiB, want at most %d MiB: %d uploads' part buffers", growth>>20,
			maxGrowth>>20, slots)
	}
}

// A large file waiting for one of cp.largeUploads holds no thread: small files after it in the walk upload
// meanwhile, even at -c 1, and the large one uploads once its turn comes.
func TestUploadSmallNotBehindLarge(t *testing.T) {
	src := t.TempDir()
	sizes := map[string]int64{"big": transferPartSize + 1}
	for i := range 5 {
		sizes[fmt.Sprintf("small-%d", i)] = int64(100 + i)
	}
	sparseFiles(t, src, sizes)
	stub := newMultipartStub(0)
	cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", 1, nil, offlineSessionWith(t, stub),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	cp.largeUploads.acquire(cap(cp.largeUploads)) // every large upload's place taken: big must wait

	job := func(name string) fileJob {
		info, err := os.Stat(filepath.Join(src, name))
		if err != nil {
			t.Fatal(err)
		}
		return fileJob{path: name, info: info}
	}
	u := cp.newUploader()
	u.start(job("big"))
	for i := range 5 {
		f := job(fmt.Sprintf("small-%d", i))
		waitOrFail(t, func() { u.start(f) }) // -c 1: each start waits for the small upload before it
	}
	waitOrFail(t, func() { cp.threads.acquire(1) }) // the last small upload has ended
	cp.threads.release(1)
	if _, ok := stub.uploaded()["prefix/big"]; ok {
		t.Error("big uploaded before its turn")
	}
	cp.largeUploads.release(cap(cp.largeUploads))
	waitOrFail(t, u.wait)
	select {
	case err := <-cp.errors:
		t.Fatal(err)
	default:
	}
	checkUploaded(t, stub.uploaded(), "prefix", sizes)
}

// cp and sync from a folder with -c 1, over files small and large, upload every one: the --concurrent thread and
// cp.largeUploads can't deadlock.
func TestUploadMixedOneThread(t *testing.T) {
	sizes := map[string]int64{}
	for i := range 3 {
		sizes[fmt.Sprintf("big-%d", i)] = transferPartSize*int64(i+1) + 1 // two to four parts
		sizes[fmt.Sprintf("small-%d", i)] = int64(10 * (i + 1))
	}
	src := t.TempDir()
	sparseFiles(t, src, sizes)
	t.Run("cp", func(t *testing.T) {
		stub := newMultipartStub(0)
		cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", 1, nil, offlineSessionWith(t, stub),
			uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		waitOrFail(t, func() { err = cp.copy() })
		if err != nil {
			t.Fatal(err)
		}
		checkUploaded(t, stub.uploaded(), "prefix", sizes)
	})
	t.Run("sync", func(t *testing.T) {
		stub := newMultipartStub(0)
		sy, err := NewSync(false, src, "s3://bucket/prefix", 1, nil, offlineSessionWith(t, stub), uploadTemplate(),
			"", false)
		if err != nil {
			t.Fatal(err)
		}
		waitOrFail(t, func() { err = sy.sync() })
		if err != nil {
			t.Fatal(err)
		}
		checkUploaded(t, stub.uploaded(), "prefix", sizes)
	})
}

func TestLargeUploadsFor(t *testing.T) {
	if maxLargeUploads*uploadPartBuffers > maxDownloadParts {
		t.Errorf("maxLargeUploads %d holds %d part buffers, more than maxDownloadParts %d",
			maxLargeUploads, maxLargeUploads*uploadPartBuffers, maxDownloadParts)
	}
	for _, tt := range []struct{ threads, want int }{
		{0, 1},
		{1, 1},
		{8, 8},
		{maxLargeUploads, maxLargeUploads},
		{DefaultTransferConcurrent, maxLargeUploads},
		{1000, maxLargeUploads},
	} {
		if got := largeUploadsFor(tt.threads); got != tt.want {
			t.Errorf("largeUploadsFor(%d) = %d, want %d", tt.threads, got, tt.want)
		}
	}
}

func TestIsLargeUpload(t *testing.T) {
	for _, tt := range []struct {
		size int64
		want bool
	}{{0, false}, {10, false}, {transferPartSize, false}, {transferPartSize + 1, true}} {
		if got := isLargeUpload(tt.size); got != tt.want {
			t.Errorf("isLargeUpload(%d) = %v, want %v", tt.size, got, tt.want)
		}
	}
}

// Files of up to one part are read into memory whole, so they share cp.smallUploads by size: with room for two 5 MiB
// files, no more than two upload at once, whatever -c allows.
func TestUploadSmallFilesBounded(t *testing.T) {
	const files, concurrent = 12, 12
	const size = transferPartSize // the largest single PutObject
	src := t.TempDir()
	sizes := map[string]int64{}
	for i := range files {
		sizes[fmt.Sprintf("f-%02d", i)] = size
	}
	sparseFiles(t, src, sizes)
	stub := newMultipartStub(30 * time.Millisecond)
	cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", concurrent, nil, offlineSessionWith(t, stub),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	cp.smallUploads = newPartSemaphore(2 * smallUploadSlots(size))
	waitOrFail(t, func() { err = cp.copy() })
	if err != nil {
		t.Fatal(err)
	}
	checkUploaded(t, stub.uploaded(), "prefix", sizes)
	if got := stub.mostPuts.Load(); got > 2 {
		t.Errorf("%d PutObjects at once, want at most 2", got)
	}
	if got := stub.mostPuts.Load(); got < 2 {
		t.Errorf("%d PutObjects at once, want 2: the budget allows two", got)
	}
}

// A file the walk saw small that has since grown past one part waits for a large upload's place, as the walk's large
// files do, rather than uploading in parts on a small file's slots; then it uploads whole, at its new size.
func TestUploadGrownFileTakesLargePlace(t *testing.T) {
	src := t.TempDir()
	sparseFiles(t, src, map[string]int64{"grows": 10})
	info, err := os.Stat(filepath.Join(src, "grows"))
	if err != nil {
		t.Fatal(err)
	}
	const size = transferPartSize + 1
	if err := os.Truncate(filepath.Join(src, "grows"), size); err != nil {
		t.Fatal(err)
	}
	stub := newMultipartStub(0)
	cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", 2, nil, offlineSessionWith(t, stub),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	cp.largeUploads.acquire(cap(cp.largeUploads)) // every large upload's place taken: the grown file must wait

	u := cp.newUploader()
	waitOrFail(t, func() { u.start(fileJob{path: "grows", info: info}) })
	// The small upload stats the file, gives back its thread and restarts it: the thread comes free.
	waitOrFail(t, func() { cp.threads.acquire(cap(cp.threads)) })
	cp.threads.release(cap(cp.threads))
	if _, ok := stub.uploaded()["prefix/grows"]; ok {
		t.Error("the grown file uploaded without a large upload's place")
	}
	cp.largeUploads.release(cap(cp.largeUploads))
	waitOrFail(t, u.wait)
	select {
	case err := <-cp.errors:
		t.Fatal(err)
	default:
	}
	checkUploaded(t, stub.uploaded(), "prefix", map[string]int64{"grows": size})
	if got := stub.most.Load(); got != 1 {
		t.Errorf("%d multipart uploads, want 1", got)
	}
}

func TestSmallUploadSlots(t *testing.T) {
	for _, tt := range []struct {
		size int64
		want int
	}{{0, 1}, {1, 1}, {smallUploadSlot, 1}, {smallUploadSlot + 1, 2}, {transferPartSize, 80}} {
		if got := smallUploadSlots(tt.size); got != tt.want {
			t.Errorf("smallUploadSlots(%d) = %d, want %d", tt.size, got, tt.want)
		}
	}
	if smallUploadSlots(transferPartSize) > smallUploadSlotsTotal {
		t.Error("a 5 MiB file needs more slots than the budget has: it would never start")
	}
}

func TestCovers(t *testing.T) {
	for _, tt := range []struct {
		reserved, now int64
		want          bool
	}{
		{10, 10, true},
		{10, smallUploadSlot, true},       // still one slot
		{10, smallUploadSlot + 1, false},  // needs two
		{10, transferPartSize + 1, false}, // now large
		{transferPartSize + 1, 10, true},  // a large place covers anything
		{transferPartSize + 1, 1 << 40, true},
	} {
		if got := covers(tt.reserved, tt.now); got != tt.want {
			t.Errorf("covers(%d, %d) = %v, want %v", tt.reserved, tt.now, got, tt.want)
		}
	}
}
