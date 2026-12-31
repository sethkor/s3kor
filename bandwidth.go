package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
)

// --max-bandwidth: one limit on the bytes a run sends, and one on those it receives
// (https://github.com/sethkor/s3kor/issues/370). It paces the bodies of requests and responses as they pass through the
// HTTP client, below the SDK, so the signature, the checksums (before the body or after it) and the Content-Length are
// as they are without a limit. Each retry is a request of its own there, and counts like any other. Headers and TLS
// aren't counted.

const (
	// minBandwidth is the least --max-bandwidth: S3 closes a connection that has sent nothing for about 20 seconds, so
	// each needs a few KiB well within that.
	minBandwidth = 8 << 10
	// copyBandwidth is the least bandwidth, in bytes per second, for each object copied at once (bandwidth.copies): an
	// object's transfer is up to transferConcurrency requests, so each gets about 16 KiB a second. With the default 256
	// objects at once on a slow limit, the requests would wait their turn for longer than S3 does. One object is
	// always copied, so below copyBandwidth its requests get less: at minBandwidth, 4 KiB (what net/http sends at
	// once) every 2.5 seconds.
	copyBandwidth = transferConcurrency * 16 << 10
	// rangeBandwidth is the least bandwidth for each range of one object fetched ahead (bandwidth.ranges).
	rangeBandwidth = 1 << 20
	// bandwidthBurst is how much unused time a limiter lets a run catch up on: enough to make up for timers that wake
	// late.
	bandwidthBurst = 100 * time.Millisecond
)

// rateValue is --max-bandwidth's value, in bytes per second: a size (parseSize), then /s or nothing.
type rateValue int64

// notBytes matches a rate that is, or may be, in bits per second: 100Mbit/s, 100Mbps, 100Mb/s.
var notBytes = regexp.MustCompile(`(?i:bits?|bps)$|[KMGT]i?b$`)

func (v *rateValue) Set(s string) error {
	rate := strings.TrimSpace(s)
	if n := len(rate) - len("/s"); n > 0 && strings.EqualFold(rate[n:], "/s") {
		rate = strings.TrimSpace(rate[:n])
	}
	if notBytes.MatchString(rate) {
		return fmt.Errorf("%q: --max-bandwidth is in bytes per second, e.g. 20MB/s: divide a rate in bits by 8", s)
	}
	n, err := parseSize(rate)
	if err != nil {
		return fmt.Errorf("%q is not a rate: give bytes per second, e.g. 20MB/s", s)
	}
	if n < minBandwidth {
		return fmt.Errorf("%q: --max-bandwidth must be at least 8KB/s, or S3 would close connections that wait too long", s)
	}
	*v = rateValue(n)
	return nil
}

func (v *rateValue) String() string { return strconv.FormatInt(int64(*v), 10) }

// maxBandwidthFlag adds --max-bandwidth to cmd: bytes per second, 0 when not given.
func maxBandwidthFlag(cmd *kingpin.CmdClause) *int64 {
	v := new(rateValue)
	cmd.Flag("max-bandwidth", "Use at most RATE of the link, in bytes per second, e.g. 20MB/s (powers of 1,024, as "+
		"sizes are): one limit for the whole run, applied to what it uploads and to what it downloads separately "+
		"(docs/transfer-flags.md, Limiting bandwidth)").PlaceHolder("RATE").SetValue(v)
	return (*int64)(v)
}

// bandwidth is a run's limits, shared by all its clients: one for each direction, so that a --dest-profile copy, which
// downloads and uploads the same bytes, does both at the rate.
type bandwidth struct {
	rate     int64 // bytes per second
	up, down *rateLimiter
}

// limitBandwidth limits the clients made from the session from now on to rate bytes per second; 0 is no limit, and
// costs nothing.
func (s *awsSession) limitBandwidth(rate int64) {
	if rate > 0 {
		s.bandwidth = &bandwidth{rate: rate, up: newRateLimiter(rate), down: newRateLimiter(rate)}
	}
}

// unlimited is the session without --max-bandwidth, for an S3 to S3 copy that runs inside AWS: only its listings and
// its requests' few bytes use the link.
func (s *awsSession) unlimited() *awsSession {
	c := *s
	c.bandwidth = nil
	return &c
}

// copies is how many objects to copy at once under the limit, given --concurrent: fewer on a slow limit, so that each
// keeps moving (copyBandwidth).
func (b *bandwidth) copies(threads int) int {
	return int(max(1, min(int64(threads), b.rate/copyBandwidth)))
}

// ranges is how many ranges to fetch at once of an object that is written out in order, given window without a limit. A
// range is held until it is whole, and they share the limit, so on a slow one a wide window only delays the first byte. b
// may be nil: no limit.
func (b *bandwidth) ranges(window int) int {
	if b == nil {
		return window
	}
	return int(max(2, min(int64(window), b.rate/rangeBandwidth)))
}

// client is c with its requests' and responses' bodies held to the limits. It isn't the SDK's BuildableClient, whose
// settings must be made before (s3Client), and which sidePool needs: under a limit, listings share one pool.
func (b *bandwidth) client(c aws.HTTPClient) aws.HTTPClient { return limitedClient{c, b} }

type limitedClient struct {
	aws.HTTPClient
	limits *bandwidth
}

func (c limitedClient) Do(r *http.Request) (*http.Response, error) {
	if r.Body != nil && r.Body != http.NoBody {
		limited := new(http.Request)
		*limited = *r         // r is the SDK's; ContentLength stays as it set it
		limited.GetBody = nil // the SDK sets none, and it would give the body without the limit
		limited.Body = &limitedBody{ReadCloser: r.Body, ctx: r.Context(), limiter: c.limits.up}
		r = limited
	}
	resp, err := c.HTTPClient.Do(r)
	if resp != nil && resp.Body != nil && resp.Body != http.NoBody {
		resp.Body = &limitedBody{ReadCloser: resp.Body, ctx: r.Context(), limiter: c.limits.down}
	}
	return resp, err
}

// limitedBody is a body read at limiter's rate.
type limitedBody struct {
	io.ReadCloser
	ctx     context.Context
	limiter *rateLimiter
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if len(p) > b.limiter.chunk {
		p = p[:b.limiter.chunk]
	}
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		if waitErr := b.limiter.wait(b.ctx, n); waitErr != nil && (err == nil || errors.Is(err, io.EOF)) {
			err = waitErr
		}
	}
	return n, err
}

// rateLimiter spaces out reads so that they come to rate bytes per second between them. Each read books the time its
// bytes take after the last one's, and waits until that has passed; so reads take turns in the order they come, and with
// each cut to a chunk, no body waits long for its turn.
type rateLimiter struct {
	rate  int64
	chunk int // the most bytes of one read

	mu   sync.Mutex
	paid time.Time // when the bytes read so far will all have been paid for
}

func newRateLimiter(rate int64) *rateLimiter {
	return &rateLimiter{rate: rate, chunk: int(min(max(rate/50, 512), 256<<10))} // 20 ms of the rate
}

// wait blocks until n more bytes fit the rate, or ctx is done.
func (l *rateLimiter) wait(ctx context.Context, n int) error {
	now := time.Now()
	l.mu.Lock()
	if earliest := now.Add(-bandwidthBurst); l.paid.Before(earliest) {
		l.paid = earliest
	}
	l.paid = l.paid.Add(time.Duration(float64(n) / float64(l.rate) * float64(time.Second)))
	delay := l.paid.Sub(now)
	l.mu.Unlock()
	if delay < time.Millisecond { // too short to sleep for: a later read waits for it
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
