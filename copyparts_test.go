package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestCopyPartSize(t *testing.T) {
	const mib, tib = int64(1) << 20, int64(1) << 40
	for _, tt := range []struct{ size, want int64 }{
		{MaxCopyPartSize + 1, 128 * mib},
		{MaxCopyParts * DefaultCopyPartSize, 128 * mib},
		{MaxCopyParts*DefaultCopyPartSize + 1, 128*mib + 1},
		{5 * tib, 549755814},
	} {
		got := copyPartSize(tt.size)
		if got != tt.want {
			t.Errorf("copyPartSize(%d) = %d, want %d", tt.size, got, tt.want)
		}
		if n := copyParts(tt.size, got); n > MaxCopyParts {
			t.Errorf("%d bytes copy in %d parts, over S3's %d", tt.size, n, MaxCopyParts)
		}
	}
}

func TestExtraCopySlots(t *testing.T) {
	for _, tt := range []struct {
		limit uint64
		want  int
	}{{0, maxExtraCopyParts}, {1 << 20, maxExtraCopyParts}, {1024, 102}, {5, 0}} {
		if got := cap(extraCopySlots(tt.limit)); got != tt.want {
			t.Errorf("extraCopySlots(%d) has %d slots, want %d", tt.limit, got, tt.want)
		}
	}
}

// heldCopyClient holds each part until want are in flight, or the gate's time runs out, and counts the most there were.
type heldCopyClient struct {
	*stubCopyClient
	want      int32
	now, most atomic.Int32
	full      *gate
	err       error
}

func (h *heldCopyClient) UploadPartCopy(ctx context.Context, in *s3.UploadPartCopyInput, opts ...func(*s3.Options)) (*s3.UploadPartCopyOutput, error) {
	n := h.now.Add(1)
	defer h.now.Add(-1)
	raiseTo(&h.most, n)
	if n == h.want {
		h.full.open()
	}
	h.full.wait()
	if h.err != nil {
		return nil, h.err
	}
	return h.stubCopyClient.UploadPartCopy(ctx, in, opts...)
}

// A server-side copy has as many parts in flight as ExtraSlots has room for, up to 64, and its own 5 when there is
// none: it neither waits for a slot nor keeps one.
func TestMultipartCopyPartsAtOnce(t *testing.T) {
	const parts = 100
	for _, tt := range []struct {
		name  string
		slots semaphore
		used  int
		err   error
		want  int32
	}{
		{"idle slots", make(semaphore, maxExtraCopyParts), 0, nil, DefaultCopyConcurrency + extraCopyParts},
		{"few slots", make(semaphore, 10), 0, nil, DefaultCopyConcurrency + 10},
		{"every slot taken", make(semaphore, 10), 10, nil, DefaultCopyConcurrency},
		{"no slots", nil, 0, nil, DefaultCopyConcurrency},
		{"a part fails", make(semaphore, 10), 0, errors.New("no"), DefaultCopyConcurrency + 10},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.slots.acquire(tt.used)
			client := &heldCopyClient{stubCopyClient: &stubCopyClient{size: parts * MinCopyPartSize}, want: tt.want,
				full: newGate(), err: tt.err}
			in := copyObjectTemplate(kmsTemplate(), "dest")
			in.Key = aws.String("big")
			c := NewCopyerWithClient(client, func(c *Copyer) { c.PartSize = MinCopyPartSize; c.ExtraSlots = tt.slots })
			var err error
			waitOrFail(t, func() {
				_, err = c.Copy(&MultiCopyInput{Input: &in, Bucket: aws.String("src"), Key: aws.String("big")})
			})
			if (err != nil) != (tt.err != nil) {
				t.Fatalf("Copy: %v, want %v", err, tt.err)
			}
			if got := client.most.Load(); got != tt.want || client.full.timedOut.Load() {
				t.Errorf("%d parts at once, want %d", got, tt.want)
			}
			if tt.err == nil && len(client.ranges) != parts {
				t.Errorf("%d parts copied, want %d", len(client.ranges), parts)
			}
			if got := len(tt.slots); got != tt.used {
				t.Errorf("%d slots in use after the copy, want %d", got, tt.used)
			}
		})
	}
}
