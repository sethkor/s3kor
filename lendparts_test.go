package main

import (
	"fmt"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// lend never waits, takes no more than asked, and leaves half the slots for others to start with.
func TestSemaphoreLend(t *testing.T) {
	for _, tt := range []struct{ size, used, ask, want int }{
		{20, 0, 3, 3},
		{20, 5, 15, 5},
		{20, 10, 15, 0},
		{20, 20, 1, 0},
		{20, 0, 0, 0},
		{20, 0, -1, 0},
		{1, 0, 5, 0},
		{0, 0, 5, 0},
	} {
		s := make(semaphore, tt.size)
		s.acquire(tt.used)
		if got := s.lend(tt.ask); got != tt.want || len(s) != tt.used+tt.want {
			t.Errorf("lend(%d) with %d of %d in use = %d, %d then in use; want %d", tt.ask, tt.used, tt.size, got, len(s),
				tt.want)
		}
	}
}

// What an upload is lent stays inside the memory budget of cp.largeUploads: a place is 7 parts of --part-size, and a
// file too large for 10,000 parts of that counts at the larger parts the transfer manager uses.
func TestLendUpload(t *testing.T) {
	const mib, gib = int64(1) << 20, int64(1) << 30
	for _, tt := range []struct {
		name          string
		sizes         transferSizes
		threads       int
		size          int64
		parts, places int
	}{
		{"one huge file", transferSizes{}, 256, 4 * gib, maxObjectParts, 3},
		{"no more than its parts", transferSizes{}, 256, 50 * mib, 10, 1},
		{"too few parts to gain by it", transferSizes{}, 256, 45 * mib, transferConcurrency, 0},
		{"of 5 parts", transferSizes{}, 256, 25 * mib, transferConcurrency, 0},
		{"in one request", transferSizes{}, 256, 5 * mib, transferConcurrency, 0},
		{"-c 1", transferSizes{}, 1, 4 * gib, transferConcurrency, 0},
		{"64 MiB parts, room for 2 uploads", transferSizes{part: 64 * mib}, 256, 40 * gib, transferConcurrency, 0},
		{"1 TiB, in parts of about 105 MiB", transferSizes{}, 256, 1024 * gib, 9, 12},
		{"5 TiB: no room for one more part", transferSizes{}, 256, 5120 * gib, transferConcurrency, 0},
	} {
		cp := &BucketCopier{sizes: tt.sizes, largeUploads: make(semaphore, tt.sizes.largeUploadsFor(tt.threads))}
		cp.largeUploads.acquire(1) // its own place
		parts, places := cp.lendUpload(tt.size)
		if parts != tt.parts || places != tt.places {
			t.Errorf("%s: %d parts and %d places, want %d and %d", tt.name, parts, places, tt.parts, tt.places)
		}
		if held, room := int64(parts-transferConcurrency)*tt.sizes.uploadPart(tt.size),
			int64(places)*uploadPartBuffers*tt.sizes.partSize(); held > room {
			t.Errorf("%s: %d MiB of extra parts in %d MiB of places", tt.name, held/mib, room/mib)
		}
		if got := len(cp.largeUploads); got != 1+places {
			t.Errorf("%s: %d places in use, want its own and the %d lent", tt.name, got, places)
		}
	}
	limited := &BucketCopier{largeUploads: make(semaphore, 28), bandwidth: &bandwidth{}}
	if parts, places := limited.lendUpload(4 * gib); parts != transferConcurrency || places != 0 {
		t.Errorf("under --max-bandwidth: %d parts and %d places, want %d and 0", parts, places, transferConcurrency)
	}
}

// partsAtOnce holds each request that counts says is a part until want of them are in flight, or 10 s, and gives the
// most there were.
func partsAtOnce(want int32, next httpClientFunc, counts func(*http.Request) bool) (httpClientFunc, *atomic.Int32, *gate) {
	var now, most atomic.Int32
	full := newGate()
	return func(r *http.Request) (*http.Response, error) {
		if counts(r) {
			n := now.Add(1)
			defer now.Add(-1)
			raiseTo(&most, n)
			if n == want {
				full.open()
			}
			full.wait()
		}
		return next(r)
	}, &most, full
}

// One huge file or object, alone, has maxObjectParts parts in flight: it is lent the slots nobody else is using. Then
// every slot is given back.
func TestOneHugeObjectUsesIdleParts(t *testing.T) {
	const size = 3 * maxObjectParts * transferPartSize
	for _, recursive := range []bool{false, true} {
		t.Run(fmt.Sprintf("upload, -r %t", recursive), func(t *testing.T) {
			src := t.TempDir()
			sizes := map[string]int64{"big": size}
			sparseFiles(t, src, sizes)
			stub := newMultipartStub(0)
			client, most, full := partsAtOnce(maxObjectParts, stub.Do, func(r *http.Request) bool {
				return r.Method == http.MethodPut && r.URL.Query().Has("partNumber")
			})
			source := src
			if !recursive {
				source = filepath.Join(src, "big")
			}
			cp, err := NewBucketCopier(false, source, "s3://bucket/prefix/", DefaultTransferConcurrent, nil,
				offlineSessionWith(t, client), uploadTemplate(), "", recursive, false)
			if err != nil {
				t.Fatal(err)
			}
			waitOrFail(t, func() { err = cp.copy() })
			if err != nil {
				t.Fatal(err)
			}
			checkUploaded(t, stub.uploaded(), "prefix", sizes)
			if got := most.Load(); got != maxObjectParts || full.timedOut.Load() {
				t.Errorf("%d parts at once, want %d", got, maxObjectParts)
			}
			if n := len(cp.largeUploads); n != 0 {
				t.Errorf("%d places still held after the upload", n)
			}
		})
	}
	t.Run("download", func(t *testing.T) {
		dest := t.TempDir()
		sizes := map[string]int64{"big": size}
		var first atomic.Bool // the first range is fetched alone, for the object's size
		client, most, full := partsAtOnce(maxObjectParts, sizedObjectsStub(sizes), func(r *http.Request) bool {
			return r.Method == http.MethodGet && r.Header.Get("Range") != "" && !first.CompareAndSwap(false, true)
		})
		cp, err := NewBucketCopier(false, "s3://bucket/", dest, DefaultTransferConcurrent, nil, offlineSessionWith(t, client),
			uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		waitOrFail(t, func() { err = cp.copy() })
		if err != nil {
			t.Fatal(err)
		}
		checkSizes(t, dest, sizes)
		if got := most.Load(); got != maxObjectParts || full.timedOut.Load() {
			t.Errorf("%d parts at once, want %d", got, maxObjectParts)
		}
		if n := len(cp.downloadParts.slots); n != 0 {
			t.Errorf("%d slots still held after the download", n)
		}
	})
}

// Huge objects leave room: with one holding all it can be lent, another starts at once with its own 5 slots.
func TestLentPartsLeaveRoom(t *testing.T) {
	cp := &BucketCopier{downloadParts: newPartSemaphore(transferSizes{}.downloadPartsFor(DefaultTransferConcurrent))}
	huge := types.Object{Size: aws.Int64(1 << 40)}
	started := 0
	for {
		slots := cp.sizes.downloadPartSlots(*huge.Size)
		if cap(cp.downloadParts.slots)-len(cp.downloadParts.slots) < slots {
			break
		}
		cp.downloadParts.acquire(slots)
		cp.lendDownload(*huge.Size)
		started++
	}
	// 100 slots lent at most: 5 of 20 parts, then 20 of 5. Without lending, 40 of 5.
	if started != 25 {
		t.Errorf("%d huge downloads at once, want 25", started)
	}
	if n := len(cp.downloadParts.slots); n > maxDownloadParts {
		t.Errorf("%d parts in flight, more than %d", n, maxDownloadParts)
	}
}
