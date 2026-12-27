package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// sethkor/s3kor#161: an error that isn't throttling gets retryMaxAttemptsOther attempts, each backoff no more than the
// SDK's 50 ms doubled per retry; throttling keeps retryMaxAttempts.
func TestRetryerBoundsOtherErrors(t *testing.T) {
	r, ok := newRetryer().(aws.RetryerV2)
	if !ok {
		t.Fatal("newRetryer is not an aws.RetryerV2")
	}
	if got := r.MaxAttempts(); got != retryMaxAttempts {
		t.Errorf("MaxAttempts %d, want %d", got, retryMaxAttempts)
	}
	internal := &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: 500}},
		Err: &smithy.GenericAPIError{Code: "InternalError", Message: "We encountered an internal error."}}
	slowDown := &smithy.GenericAPIError{Code: "SlowDown", Message: "Please reduce your request rate."}
	if !r.IsErrorRetryable(internal) {
		t.Error("InternalError: want retryable")
	}

	var most time.Duration
	for attempt := 1; attempt < retryMaxAttemptsOther; attempt++ {
		delay, err := r.RetryDelay(attempt, internal)
		if err != nil {
			t.Fatalf("InternalError, attempt %d: RetryDelay error %v, want a delay", attempt, err)
		}
		if limit := 50 * time.Millisecond << (attempt - 1); delay > limit {
			t.Errorf("InternalError, attempt %d: delay %v, want at most %v", attempt, delay, limit)
		}
		most += 50 * time.Millisecond << (attempt - 1)
	}
	if most > 30*time.Second {
		t.Errorf("an InternalError may back off %v in all, want at most 30s", most)
	}
	_, err := r.RetryDelay(retryMaxAttemptsOther, internal)
	var maxErr *retry.MaxAttemptsError
	if !errors.As(err, &maxErr) || !errors.Is(err, internal) {
		t.Errorf("InternalError, attempt %d: RetryDelay error %v, want a MaxAttemptsError wrapping it", retryMaxAttemptsOther, err)
	}

	unavailable := &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: 503}},
		Err: &smithy.GenericAPIError{Code: "ServiceUnavailable"}}
	minio := &smithy.GenericAPIError{Code: "SlowDownWrite"}
	for _, throttled := range []error{slowDown, unavailable, minio} {
		for _, attempt := range []int{retryMaxAttemptsOther, retryMaxAttempts - 1} {
			if _, err := r.RetryDelay(attempt, throttled); err != nil {
				t.Errorf("%v, attempt %d: RetryDelay error %v, want a delay", throttled, attempt, err)
			}
		}
	}
}

// GlacierExpeditedRetrievalNotAvailable comes with a 503, but no retry soon fixes it: it's not retried at all, rather
// than for up to an hour as throttling (https://github.com/sethkor/s3kor/issues/229).
func TestRetryerNoExpeditedCapacity(t *testing.T) {
	r, ok := newRetryer().(aws.RetryerV2)
	if !ok {
		t.Fatal("newRetryer is not an aws.RetryerV2")
	}
	noCapacity := &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: 503}},
		Err: &smithy.GenericAPIError{Code: "GlacierExpeditedRetrievalNotAvailable",
			Message: "Glacier expedited retrievals are currently not available, please try again later"}}
	if r.IsErrorRetryable(noCapacity) {
		t.Error("GlacierExpeditedRetrievalNotAvailable: want not retryable")
	}
	if got := retryThrottles.IsErrorThrottle(noCapacity); got == aws.TrueTernary {
		t.Error("GlacierExpeditedRetrievalNotAvailable: want not throttling")
	}
	// Any other 503 still is both.
	other := &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: 503}},
		Err: &smithy.GenericAPIError{Code: "ServiceUnavailable"}}
	if !r.IsErrorRetryable(other) || retryThrottles.IsErrorThrottle(other) != aws.TrueTernary {
		t.Error("ServiceUnavailable: want retryable, as throttling")
	}
}

// A 503 is S3 saying slow down when S3 sent it: with an error code, or, as to a HEAD, with no body but S3's request ID.
// One from anything else, such as a proxy with no server behind it, is any other server error (issue 391).
func TestRetryer503WithoutCode(t *testing.T) {
	r := newBoundedRetryer()
	requestID := http.Header{"X-Amz-Request-Id": {"4442587FB7D0A2F9"}}
	for _, tt := range []struct {
		name     string
		header   http.Header
		body     string
		throttle bool
	}{
		{"SlowDown", nil, s3Error("SlowDown"), true},
		{"ServiceUnavailable", nil, s3Error("ServiceUnavailable"), true},
		{"another code", nil, s3Error("ServerBusy"), true},
		{"no body, with S3's request ID", requestID, "", true},
		{"no body", nil, "", false},
		{"a proxy's page", nil, "<html><head><title>503</title></head><body>No server is available</body></html>", false},
		{"a proxy's text", nil, "upstream connect error or disconnect/reset before headers", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sess := offlineSessionWith(t, &fakeS3{answer: func(*http.Request) (int, http.Header, string) {
				return http.StatusServiceUnavailable, tt.header.Clone(), tt.body
			}})
			sess.cfg.RetryMaxAttempts = 0
			sess.cfg.Retryer = func() aws.Retryer { return aws.NopRetryer{} }
			_, err := sess.s3Client().ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: aws.String("b")})
			if err == nil {
				t.Fatal("want an error")
			}
			if !r.IsErrorRetryable(err) {
				t.Errorf("%v: want retryable", err)
			}
			if _, delayErr := r.RetryDelay(retryMaxAttemptsOther, err); (delayErr == nil) != tt.throttle {
				t.Errorf("%v: retried past attempt %d: %v, want %v", err, retryMaxAttemptsOther, delayErr == nil, tt.throttle)
			}
		})
	}
}

// failingWrites is an HTTP client for offlineSessionWith standing in for a server that has run out of room: every
// PutObject and UploadPart gets 500 InternalError, as SeaweedFS answered (sethkor/s3kor#161). Listings and the bucket
// check succeed, CreateMultipartUpload starts an upload and AbortMultipartUpload succeeds. It counts each request by
// what it writes.
type failingWrites struct {
	mu    sync.Mutex
	count map[string]int // "put <key>", "part <key> <n>", "abort <key>"
}

func (f *failingWrites) Do(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
	}
	key := strings.TrimPrefix(r.URL.Path, "/") // virtual-hosted-style: the bucket is in the host name
	q := r.URL.Query()
	var what string
	var resp *http.Response
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		resp = okResponse(`<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>` + key +
			`</Key><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>`)
	case r.Method == http.MethodPut && q.Has("partNumber"):
		what, resp = fmt.Sprintf("part %s %s", key, q.Get("partNumber")), internalError()
	case r.Method == http.MethodPut:
		what, resp = "put "+key, internalError()
	case r.Method == http.MethodPost: // CompleteMultipartUpload: no part succeeded, so it must not come
		what, resp = "complete "+key, internalError()
	case r.Method == http.MethodDelete:
		what, resp = "abort "+key, &http.Response{StatusCode: http.StatusNoContent, Header: http.Header{}, Body: http.NoBody}
	default: // the listing, and the bucket check
		resp = okResponse(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></ListBucketResult>`)
	}
	if what != "" {
		f.mu.Lock()
		f.count[what]++
		f.mu.Unlock()
	}
	return resp, nil
}

func (f *failingWrites) counts() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int, len(f.count))
	for k, v := range f.count {
		out[k] = v
	}
	return out
}

func internalError() *http.Response {
	return &http.Response{
		StatusCode: http.StatusInternalServerError,
		Header:     http.Header{"Content-Type": {"application/xml"}},
		Body: io.NopCloser(strings.NewReader(`<?xml version="1.0" encoding="UTF-8"?>` +
			`<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message></Error>`)),
	}
}

// sethkor/s3kor#161: sync and cp -r to a server that fails every write end with each file's error once its retries
// are spent (seconds, not the 46 minutes on average that 31 attempts backing off to 300 s took), and every upload has ended: each holds a
// --concurrent thread and a memory reservation until it does, so all of them free means none is left running.
func TestUploadToFailingServerEnds(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out the retry budget, up to about 26 s")
	}
	big := strings.Repeat("x", 6<<20) // over the multipart threshold: two parts
	files := map[string]string{"a.txt": "a", "sub/b.txt": "b", "sub/c.txt": "c", "big.bin": big}
	small := []string{"prefix/a.txt", "prefix/sub/b.txt", "prefix/sub/c.txt"}

	run := func(t *testing.T, name string, start func(sess *awsSession, src string) (*BucketCopier, func() error, error)) {
		t.Parallel()
		src := filepath.Join(t.TempDir(), "src")
		writeFiles(t, src, files)
		server := &failingWrites{count: map[string]int{}}
		sess := offlineSessionWith(t, server)
		sess.cfg.RetryMaxAttempts = 0 // as getAwsSession: the retryer's own attempts
		sess.cfg.Retryer = newRetryer
		cp, f, err := start(sess, src)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}

		done := make(chan error, 1)
		began := time.Now()
		go func() { done <- f() }()
		select {
		case err = <-done:
		case <-time.After(2 * time.Minute):
			t.Fatalf("%s to a server failing every write still running after 2 minutes; requests so far: %v", name, server.counts())
		}
		t.Logf("%s ended after %v", name, time.Since(began).Round(time.Millisecond))

		var list copyErrorList
		if !errors.As(err, &list) {
			t.Fatalf("%s: error %v, want a copyErrorList", name, err)
		}
		if len(list.errorList) != len(files) {
			t.Errorf("%s: %d errors, want one per file (%d):\n%v", name, len(list.errorList), len(files), err)
		}
		if !strings.Contains(err.Error(), "InternalError") {
			t.Errorf("%s: error %q, want the server's InternalError", name, err)
		}

		got := server.counts()
		for _, key := range small {
			if n := got["put "+key]; n != retryMaxAttemptsOther {
				t.Errorf("%s: %d PutObject attempts for %s, want %d", name, n, key, retryMaxAttemptsOther)
			}
		}
		most := 0
		for what, n := range got {
			if strings.HasPrefix(what, "part ") {
				most = max(most, n)
			}
		}
		if most != retryMaxAttemptsOther {
			t.Errorf("%s: at most %d attempts of an UploadPart, want %d (%v)", name, most, retryMaxAttemptsOther, got)
		}
		if got["abort prefix/big.bin"] == 0 {
			t.Errorf("%s: the failed multipart upload was not aborted (%v)", name, got)
		}
		if got["complete prefix/big.bin"] != 0 {
			t.Errorf("%s: CompleteMultipartUpload sent after its parts failed (%v)", name, got)
		}

		if n := len(cp.smallUploads.slots); n != 0 {
			t.Errorf("%s: %d small-upload slots still held", name, n)
		}
		if n := len(cp.largeUploads); n != 0 {
			t.Errorf("%s: %d large-upload slots still held", name, n)
		}
	}

	t.Run("sync", func(t *testing.T) {
		run(t, "sync", func(sess *awsSession, src string) (*BucketCopier, func() error, error) {
			sy, err := NewSync(false, src, "s3://bucket/prefix", 4, testReporter(true), sess, uploadTemplate(), "", false)
			if err != nil {
				return nil, nil, err
			}
			return sy.BucketCopier, sy.sync, nil
		})
	})
	t.Run("sync with progress", func(t *testing.T) {
		run(t, "sync with progress", func(sess *awsSession, src string) (*BucketCopier, func() error, error) {
			sy, err := NewSync(false, src, "s3://bucket/prefix", 4, testReporter(false), sess, uploadTemplate(), "", false)
			if err != nil {
				return nil, nil, err
			}
			return sy.BucketCopier, sy.sync, nil
		})
	})
	t.Run("cp -r", func(t *testing.T) {
		run(t, "cp -r", func(sess *awsSession, src string) (*BucketCopier, func() error, error) {
			cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", 4, testReporter(true), sess, uploadTemplate(), "", true, false)
			if err != nil {
				return nil, nil, err
			}
			return cp, cp.copy, nil
		})
	})
}
