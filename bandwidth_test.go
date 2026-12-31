package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestRateValue(t *testing.T) {
	for in, want := range map[string]int64{
		"20MB/s": 20 << 20, "20mb/s": 20 << 20, "20MB": 20 << 20, "500KiB/S": 500 << 10, "1GB /s": 1 << 30, "8k/s": 8 << 10,
		"1048576": 1 << 20, "9000B/s": 9000,
	} {
		var v rateValue
		if err := v.Set(in); err != nil || int64(v) != want {
			t.Errorf("%q = %d, %v; want %d", in, v, err, want)
		}
	}
	for in, want := range map[string]string{
		"100Mb/s": "divide a rate in bits by 8", "100Mib/s": "bits by 8", "100Mbit/s": "bits by 8", "100mbits": "bits by 8",
		"100Mbps": "bits by 8", "100mbps": "bits by 8", "100bps": "bits by 8",
		"": "not a rate", "/s": "not a rate", "fast": "not a rate", "-1MB/s": "not a rate", "1.5MB/s": "not a rate", "20MB/min": "not a rate",
		"0": "at least 8KB/s", "20": "at least 8KB/s", "8191": "at least 8KB/s",
	} {
		var v rateValue
		if err := v.Set(in); err == nil || !strings.Contains(err.Error(), want) || v != 0 {
			t.Errorf("%q = %d, %v; want refused: %s", in, v, err, want)
		}
	}
}

// Ten bodies read at once share one rate, none waiting long for its turn, whatever the size of their reads.
func TestRateLimiterShares(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rate, bodies, size = 100 << 10, 10, 200 << 10
		l := newRateLimiter(rate)
		start := time.Now()
		var wg sync.WaitGroup
		for i := range bodies {
			wg.Add(1)
			go func() {
				defer wg.Done()
				body := &limitedBody{ReadCloser: io.NopCloser(bytes.NewReader(make([]byte, size))), ctx: t.Context(), limiter: l}
				buf, last, total := make([]byte, 1<<(10+i)), time.Now(), 0
				for {
					n, err := body.Read(buf)
					if wait := time.Since(last); wait > 500*time.Millisecond {
						t.Errorf("a read waited %v for its turn", wait)
					}
					last = time.Now()
					total += n
					if err == io.EOF {
						break
					} else if err != nil {
						t.Error(err)
						return
					}
				}
				if total != size {
					t.Errorf("read %d bytes, want %d", total, size)
				}
			}()
		}
		wg.Wait()
		want := time.Duration(bodies*size/rate) * time.Second
		if took := time.Since(start); took < want-bandwidthBurst-time.Millisecond || took > want+time.Millisecond {
			t.Errorf("took %v, want %v less at most %v", took, want, bandwidthBurst)
		}
		// Time in which nothing is read isn't saved up, but for bandwidthBurst.
		time.Sleep(time.Hour)
		start = time.Now()
		if err := l.wait(t.Context(), rate); err != nil || time.Since(start) != time.Second-bandwidthBurst {
			t.Errorf("after an idle hour: %v, %v; want %v", time.Since(start), err, time.Second-bandwidthBurst)
		}
	})
}

// A cancelled request's body stops waiting; a body's own error is kept.
func TestLimitedBodyErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newRateLimiter(minBandwidth)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		body := &limitedBody{ReadCloser: io.NopCloser(strings.NewReader("x")), ctx: ctx, limiter: l}
		if err := l.wait(ctx, 1<<20); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("wait: %v, want the context's error", err)
		}
		if n, err := body.Read(make([]byte, 9)); n != 1 || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Errorf("Read: %d, %v after %v; want 1 byte and the context's error after 1s", n, err, time.Since(start))
		}
		body = &limitedBody{ReadCloser: io.NopCloser(iotest.DataErrReader(io.MultiReader(strings.NewReader("x"),
			iotest.ErrReader(errors.New("gone"))))), ctx: ctx, limiter: l}
		if n, err := body.Read(make([]byte, 9)); n != 1 || err == nil || err.Error() != "gone" {
			t.Errorf("Read: %d, %v; want 1 byte and the body's error", n, err)
		}
	})
}

// Every client of a run shares its limits, one for each direction, and a retry counts. The request that reaches HTTP is
// otherwise the one without a limit: the same headers (the checksum, the signature's scope and the length among them),
// length and body.
func TestLimitedClient(t *testing.T) {
	const size, rate = 100 << 10, 10 << 10 // 10 seconds each way
	send := func(t *testing.T, limit int64, failures int) (sent []*http.Request, bodies []string, took time.Duration) {
		t.Helper()
		sess := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
			b, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			sent, bodies = append(sent, r), append(bodies, string(b))
			if len(sent) <= failures {
				resp := okResponse(s3Error("InternalError"))
				resp.StatusCode = http.StatusInternalServerError
				return resp, nil
			}
			return okResponse(""), nil
		}))
		sess.limitBandwidth(limit)
		start := time.Now()
		if _, err := sess.s3Client().PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: aws.String("k"),
			Body: bytes.NewReader(bytes.Repeat([]byte("x"), size))}); err != nil {
			t.Error(err)
		}
		return sent, bodies, time.Since(start)
	}
	synctest.Test(t, func(t *testing.T) {
		plain, plainBodies, free := send(t, 0, 0)
		limited, limitedBodies, took := send(t, rate, 0)
		if free > time.Second || took < 9*time.Second || took > 12*time.Second {
			t.Errorf("without a limit %v, with one %v; want none and about 10s", free, took)
		}
		if plain[0].ContentLength != limited[0].ContentLength || plainBodies[0] != limitedBodies[0] {
			t.Errorf("content length %d and %d bytes sent; without a limit %d and %d", limited[0].ContentLength,
				len(limitedBodies[0]), plain[0].ContentLength, len(plainBodies[0]))
		}
		for name, want := range plain[0].Header {
			if got := limited[0].Header[name]; name != "Authorization" && name != "Amz-Sdk-Invocation-Id" && name != "X-Amz-Date" &&
				!slices.Equal(got, want) {
				t.Errorf("%s: %q, without a limit %q", name, got, want)
			}
		}
		if len(plain[0].Header) != len(limited[0].Header) {
			t.Errorf("%d headers, without a limit %d", len(limited[0].Header), len(plain[0].Header))
		}
		if sent, _, took := send(t, rate, 2); len(sent) != 3 || took < 29*time.Second {
			t.Errorf("%d attempts in %v, want 3 in about 30s", len(sent), took)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		sess := offlineSessionWith(t, httpClientFunc(func(*http.Request) (*http.Response, error) {
			return okResponse(strings.Repeat("y", size)), nil
		}))
		sess.limitBandwidth(rate)
		start := time.Now()
		var wg sync.WaitGroup
		for range 2 {
			svc := sess.s3Client() // two clients, one limit
			wg.Add(1)
			go func() {
				defer wg.Done()
				out, err := svc.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
				if err != nil {
					t.Error(err)
					return
				}
				if b, err := io.ReadAll(out.Body); err != nil || len(b) != size {
					t.Errorf("read %d bytes, %v", len(b), err)
				}
			}()
		}
		wg.Wait()
		if took := time.Since(start); took < 19*time.Second || took > 21*time.Second {
			t.Errorf("two downloads of 10s took %v, want about 20s", took)
		}
		// What was downloaded doesn't slow an upload.
		start = time.Now()
		if err := sess.bandwidth.up.wait(t.Context(), rate); err != nil || time.Since(start) > time.Second {
			t.Errorf("an upload after the downloads waited %v, %v", time.Since(start), err)
		}
	})
}

// A part reaches HTTP under a limit as it does without one: with its CRC64NVME in a header, as uploads in parts have on
// AWS (multipartchecksum.go), or with the SDK's CRC32, which it writes after the body as it is read.
func TestLimitedPartChecksum(t *testing.T) {
	const size, rate = 100 << 10, 10 << 10 // 10 seconds
	type request struct {
		sum, trailer, body string
		length             int64
	}
	send := func(t *testing.T, limit int64, full bool) (got request, took time.Duration) {
		t.Helper()
		sess := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
			b, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			got = request{r.Header.Get("X-Amz-Checksum-Crc64nvme"), r.Header.Get("X-Amz-Trailer"), string(b), r.ContentLength}
			return okResponse(""), nil
		}))
		sess.cfg.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenSupported // as a loaded config has
		sess.limitBandwidth(limit)
		start := time.Now()
		var client transfermanager.S3APIClient = sess.s3Client()
		if full {
			client = fullChecksumClient{S3APIClient: client, svc: sess.s3Client()}
		}
		if _, err := client.UploadPart(t.Context(), &s3.UploadPartInput{Bucket: aws.String("b"), Key: aws.String("k"),
			UploadId: aws.String("u"), PartNumber: aws.Int32(1), Body: bytes.NewReader(bytes.Repeat([]byte("x"), size))}); err != nil {
			t.Error(err)
		}
		return got, time.Since(start)
	}
	synctest.Test(t, func(t *testing.T) {
		for _, full := range []bool{true, false} {
			want, _ := send(t, 0, full)
			got, took := send(t, rate, full)
			if took < 9*time.Second {
				t.Errorf("CRC64NVME %v: sent in %v, want about 10s", full, took)
			}
			if got != want || int64(len(got.body)) != got.length {
				t.Errorf("CRC64NVME %v: checksum %q, trailer %q, %d bytes of %d; without a limit %q, %q, %d of %d", full, got.sum,
					got.trailer, len(got.body), got.length, want.sum, want.trailer, len(want.body), want.length)
			}
			if full && (got.sum == "" || got.trailer != "" || len(got.body) != size) {
				t.Errorf("checksum %q, trailer %q, %d bytes; want the CRC64NVME in a header and the body alone", got.sum,
					got.trailer, len(got.body))
			}
			if !full && (got.trailer != "x-amz-checksum-crc32" || !strings.Contains(got.body, got.trailer+":")) {
				t.Errorf("trailer %q; want the CRC32 after the body", got.trailer)
			}
		}
	})
}

// A slow limit fetches fewer ranges ahead of an object written out in order, and no limit changes nothing.
func TestBandwidthRanges(t *testing.T) {
	for _, tc := range []struct {
		rate         int64
		window, want int
	}{
		{0, 20, 20}, {0, 2, 2}, {minBandwidth, 20, 2}, {1 << 20, 20, 2}, {8 << 20, 20, 8}, {8 << 20, 4, 4}, {1 << 30, 20, 20},
	} {
		sess := offlineSession(t)
		sess.limitBandwidth(tc.rate)
		if got := sess.bandwidth.ranges(tc.window); got != tc.want {
			t.Errorf("%d bytes a second, %d ranges: %d at once, want %d", tc.rate, tc.window, got, tc.want)
		}
	}
}

func limitOf(svc *s3.Client) *bandwidth {
	c, ok := svc.Options().HTTPClient.(limitedClient)
	if !ok {
		return nil
	}
	return c.limits
}

// Which clients of a copy are limited, and how many objects it copies at once.
func TestMaxBandwidthClients(t *testing.T) {
	destProfileEnv(t)
	dir := t.TempDir()
	for _, tc := range []struct {
		name, source, dest, destProfile string
		rate                            int64
		threads                         int // wanted, of 256
		limited, noted                  bool
	}{
		{"no flag", dir, "s3://b/p", "", 0, 256, false, false},
		{"upload", dir, "s3://b/p", "", 1 << 20, 12, true, false},
		{"upload, the least", dir, "s3://b/p", "", minBandwidth, 1, true, false},
		{"upload, fast", dir, "s3://b/p", "", 20 << 20, 256, true, false},
		{"download", "s3://b/p", dir, "", 1 << 20, 12, true, false},
		{"--dest-profile", "s3://b/p", "s3://c/q", "other", 1 << 20, 12, true, false},
		{"inside AWS", "s3://b/p", "s3://c/q", "", 1 << 20, 256, false, true},
	} {
		sess, rec := offlineSession(t), &recordingReporter{}
		sess.limitBandwidth(tc.rate)
		cp, err := NewBucketCopier(false, tc.source, tc.dest, 256, rec, sess, uploadTemplate(), tc.destProfile, true, false)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if n := cap(cp.threads); n != min(tc.threads, capConcurrent(256, openFileLimit())) {
			t.Errorf("%s: %d objects at once, want %d", tc.name, n, tc.threads)
		}
		if (cp.bandwidth != nil) != tc.limited {
			t.Errorf("%s: the copier's limit is %v, want one: %v", tc.name, cp.bandwidth, tc.limited)
		}
		for _, svc := range []*s3.Client{cp.svc, cp.destSvc} {
			if svc == nil {
				continue
			}
			if got := limitOf(svc); (got != nil) != tc.limited || got != nil && got != sess.bandwidth {
				t.Errorf("%s: a client's limit is %v, want the run's: %v", tc.name, got, tc.limited)
			}
		}
		noted := slices.ContainsFunc(rec.notes, func(n string) bool { return strings.Contains(n, "--max-bandwidth has no effect") })
		if noted != tc.noted {
			t.Errorf("%s: notes %q, want the no-effect one: %v", tc.name, rec.notes, tc.noted)
		}
	}
	// Without the flag, the HTTP client is the SDK's own; with it, it wraps that, settings and all.
	sess := offlineSession(t)
	if _, ok := sess.s3Client().Options().HTTPClient.(*awshttp.BuildableClient); !ok {
		t.Error("without a limit, the client isn't the SDK's")
	}
	sess.limitBandwidth(1 << 20)
	if c, ok := sess.s3Client().Options().HTTPClient.(limitedClient); !ok {
		t.Error("with a limit, the client isn't limited")
	} else if _, ok := c.HTTPClient.(*awshttp.BuildableClient); !ok {
		t.Errorf("the limited client wraps %T, want the SDK's", c.HTTPClient)
	}
}

// Each command gives its flag to its clients.
func TestMaxBandwidthCommands(t *testing.T) {
	file := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	limits := map[string]*int64{"cp": cpMaxBandwidth, "mv": mvMaxBandwidth, "sync": syncMaxBandwidth, "cat": catMaxBandwidth}
	for name, args := range map[string][]string{
		"cp":   {"cp", file, "s3://b/k"},
		"mv":   {"mv", file, "s3://b/k"},
		"sync": {"sync", filepath.Dir(file), "s3://b/k"},
		"cat":  {"cat", "--force", "s3://b/k"},
	} {
		fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 403, nil, s3Error("AccessDenied") }}
		sess := offlineSessionWith(t, fake)
		command, err := app.Parse(append(args, "--max-bandwidth", "1MB/s"))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		waitOrFail(t, func() { _ = commands[command].run(sess, silentReporter{}) }) // the 403 fails it
		if sess.bandwidth == nil || sess.bandwidth.rate != 1<<20 {
			t.Errorf("%s: limits %+v, want 1 MiB a second", name, sess.bandwidth)
		}
		*limits[name], *catForce = 0, false // kingpin doesn't reset a flag without a default
	}
}
