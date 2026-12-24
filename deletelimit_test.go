package main

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"go.uber.org/zap/zapcore"
)

// slowDownResponse is S3's 503 SlowDown.
func slowDownResponse() *http.Response {
	return &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Header:     http.Header{"Content-Type": {"application/xml"}},
		Body: io.NopCloser(strings.NewReader(`<?xml version="1.0" encoding="UTF-8"?>` +
			`<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>`)),
	}
}

// retryingSession is offlineSessionWith with the retryer and the middleware that getAwsConfig gives a session.
func retryingSession(t *testing.T, client aws.HTTPClient) *awsSession {
	t.Helper()
	var opts config.LoadOptions
	if err := withRetries()(&opts); err != nil {
		t.Fatal(err)
	}
	sess := offlineSessionWith(t, client)
	sess.cfg.RetryMaxAttempts = 0 // the retryer's own
	sess.cfg.Retryer = opts.Retryer
	sess.cfg.APIOptions = opts.APIOptions
	return sess
}

// batchStore takes a second over each DeleteObjects call, but throttles, at once, any that comes while capacity are in
// flight (0: never).
type batchStore struct {
	capacity int

	mu        sync.Mutex
	inFlight  int
	peak      int // the most in flight, throttled ones included
	first     int // the most in flight before any had ended
	ended     int
	throttled int
}

func (s *batchStore) Do(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
	}
	s.mu.Lock()
	s.peak = max(s.peak, s.inFlight+1)
	if s.capacity > 0 && s.inFlight >= s.capacity {
		s.throttled++
		s.mu.Unlock()
		return slowDownResponse(), nil
	}
	s.inFlight++
	if s.ended == 0 {
		s.first = max(s.first, s.inFlight)
	}
	s.mu.Unlock()
	time.Sleep(time.Second)
	s.mu.Lock()
	s.inFlight--
	s.ended++
	s.mu.Unlock()
	return okResponse("<DeleteResult></DeleteResult>"), nil
}

// deleteBatches deletes batches of one key each from store, at -c threads, and gives how long that took. Every key must
// be deleted. Run it in a synctest bubble.
func deleteBatches(t *testing.T, store *batchStore, threads, batches int) time.Duration {
	t.Helper()
	rec := &recordingReporter{}
	bd := &BucketDeleter{
		source:  url.URL{Scheme: "s3", Host: "bucket"},
		rep:     rec,
		objects: make(chan []types.Object, batches),
		svc:     retryingSession(t, store).s3Client(),
		errors:  make(chan deleteError, threads),
		threads: threads,
	}
	for i := range batches {
		bd.objects <- []types.Object{{Key: aws.String(strconv.Itoa(i))}}
	}
	close(bd.objects)
	began := time.Now()
	bd.ewg.Add(1)
	go bd.collectErrors()
	bd.deleteAllObjects(false)
	bd.ewg.Wait()
	if len(bd.errorList.errorList) > 0 {
		t.Errorf("deleteAllObjects: %v", bd.errorList)
	}
	if n := len(rec.events); n != batches {
		t.Errorf("deleted %d objects, want %d", n, batches)
	}
	return time.Since(began)
}

// Without throttling, the batches at once grow from deleteBatchesAtStart to -c, and no further.
func TestDeleteBatchesGrow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &batchStore{}
		took := deleteBatches(t, store, 8, 100)
		t.Logf("took %v", took)
		if store.first != deleteBatchesAtStart {
			t.Errorf("%d batches at once to begin with, want %d", store.first, deleteBatchesAtStart)
		}
		if store.peak != 8 {
			t.Errorf("at most %d batches at once, want it to reach -c, 8", store.peak)
		}
	})
}

// A -c below deleteBatchesAtStart holds from the start.
func TestDeleteBatchesLowConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &batchStore{}
		deleteBatches(t, store, 2, 20)
		if store.peak != 2 {
			t.Errorf("at most %d batches at once, want -c, 2", store.peak)
		}
	})
}

// https://github.com/sethkor/s3kor/issues/342: with a store that throttles past 4 batches at once, -c 30 stays near 4,
// and no batch waits long after the rest. 100 batches would take 25 s with exactly 4 always in flight.
func TestDeleteBatchesThrottled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &batchStore{capacity: 4}
		took := deleteBatches(t, store, 30, 100)
		t.Logf("took %v, %d requests throttled", took, store.throttled)
		if store.throttled == 0 {
			t.Error("nothing was throttled, so this tests nothing")
		}
		if store.throttled > 40 { // 30 at once would have over 20 throttled in the first second alone, and go on so
			t.Errorf("%d requests throttled, want about one for each time the limit passes 4", store.throttled)
		}
		if took > 90*time.Second {
			t.Errorf("took %v, want at most 90s", took)
		}
	})
}

func TestDeleteLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newDeleteLimit(5)
		want := func(what string, limit int) {
			t.Helper()
			if l.limit != limit {
				t.Fatalf("%s: limit %d, want %d", what, l.limit, limit)
			}
		}
		want("at the start", 3)

		l.inFlight, l.peak = 2, 2
		for range 9 {
			l.succeeded(time.Now())
		}
		want("with a place free, so more wouldn't be used", 3)

		l.inFlight, l.peak = 5, 5
		l.succeeded(time.Now())
		l.succeeded(time.Now())
		want("before the round is done", 3)
		l.succeeded(time.Now())
		want("after a round", 4)
		for range 20 {
			l.succeeded(time.Now())
		}
		want("at -c", 5)

		before := time.Now()
		time.Sleep(time.Second)
		l.throttled(before)
		want("throttled", 2)
		l.throttled(before)
		want("another of the same round throttled", 2)
		for range 5 {
			l.succeeded(before)
		}
		want("batches sent before the cut taken", 2)

		time.Sleep(time.Second)
		l.throttled(time.Now())
		want("throttled again", 1)
		time.Sleep(time.Second)
		l.throttled(time.Now())
		want("never below 1", 1)
		l.succeeded(time.Now())
		want("growing again", 2)
	})
}

// A throttled delete waits at most deleteMaxBackoff and gets deleteMaxAttempts; any other error is the client's own
// retryer's to decide, and says nothing about the rate.
func TestDeleteRetryer(t *testing.T) {
	r := newDeleteRetryer(newDeleteLimit(30))
	if got := r.MaxAttempts(); got != deleteMaxAttempts {
		t.Errorf("MaxAttempts %d, want %d", got, deleteMaxAttempts)
	}
	internal := &smithy.GenericAPIError{Code: "InternalError"}
	if _, err := r.RetryDelay(1, internal); err != nil {
		t.Errorf("InternalError: error %v, want a delay", err)
	}
	if r.limit.limit != deleteBatchesAtStart {
		t.Errorf("an InternalError changed the limit to %d", r.limit.limit)
	}
	for _, code := range []string{"SlowDown", "SlowDownWrite"} { // AWS's and MinIO's
		for attempt := 1; attempt < deleteMaxAttempts; attempt++ {
			delay, err := r.RetryDelay(attempt, &smithy.GenericAPIError{Code: code})
			if err != nil || delay > deleteMaxBackoff {
				t.Fatalf("%s, attempt %d: delay %v, error %v, want at most %v", code, attempt, delay, err, deleteMaxBackoff)
			}
		}
	}
	if r.limit.limit != 1 {
		t.Errorf("limit %d after throttling throughout, want 1", r.limit.limit)
	}
	// All that throttling used up none of the other errors' attempts: one was before it.
	for n := 2; n < retryMaxAttemptsOther; n++ {
		if _, err := r.RetryDelay(20+n, internal); err != nil {
			t.Fatalf("InternalError number %d: error %v, want a delay", n, err)
		}
	}
	var maxErr *retry.MaxAttemptsError
	if _, err := r.RetryDelay(40, internal); !errors.As(err, &maxErr) {
		t.Errorf("InternalError number %d: error %v, want a MaxAttemptsError", retryMaxAttemptsOther, err)
	}
	if !throttleCode("SlowDown") || throttleCode("AccessDenied") {
		t.Error("throttleCode: want SlowDown, not AccessDenied")
	}
}

// --debug logs each retry, of a delete and of any other request, with its operation, error code, attempt and wait.
// Without it nothing is logged.
func TestRetriesLogged(t *testing.T) {
	run := func(level zapcore.Level) []map[string]any {
		var lines []map[string]any
		synctest.Test(t, func(t *testing.T) {
			var mu sync.Mutex
			failures := map[string]int{http.MethodPost: 2, http.MethodHead: 1} // DeleteObjects, HeadObject
			svc := retryingSession(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
				mu.Lock()
				defer mu.Unlock()
				if failures[r.Method] > 0 {
					failures[r.Method]--
					return slowDownResponse(), nil
				}
				return okResponse("<DeleteResult></DeleteResult>"), nil
			})).s3Client()
			logs := withLog(t, level, func() {
				bd := &BucketDeleter{source: url.URL{Scheme: "s3", Host: "bucket"}, rep: &recordingReporter{},
					objects: make(chan []types.Object, 1), svc: svc, errors: make(chan deleteError, 1), threads: 1}
				bd.objects <- []types.Object{{Key: aws.String("k")}}
				close(bd.objects)
				bd.ewg.Add(1)
				go bd.collectErrors()
				bd.deleteAllObjects(false)
				bd.ewg.Wait()
				if len(bd.errorList.errorList) > 0 {
					t.Errorf("delete: %v", bd.errorList)
				}
				bd.objectGone("k") // a HeadObject
			})
			for _, e := range logs.FilterMessage("retry").All() {
				lines = append(lines, e.ContextMap())
			}
		})
		return lines
	}

	lines := run(zapcore.DebugLevel)
	want := []struct {
		operation string
		attempt   int64
	}{{"DeleteObjects", 1}, {"DeleteObjects", 2}, {"HeadObject", 1}}
	if len(lines) != len(want) {
		t.Fatalf("retry lines %v, want %d", lines, len(want))
	}
	for i, w := range want {
		got := lines[i]
		if got["operation"] != w.operation || got["attempt"] != w.attempt {
			t.Errorf("line %d: %v, want %s's attempt %d", i, got, w.operation, w.attempt)
		}
		// A HEAD's answer has no body, so its code is the status' text.
		if code, _ := got["code"].(string); code == "" || w.operation == "DeleteObjects" && code != "SlowDown" {
			t.Errorf("line %d: code %q", i, code)
		}
		if ms, ok := got["wait_ms"].(int64); !ok || ms < 0 || ms > 2000 {
			t.Errorf("line %d: wait_ms %v, want up to 2000", i, got["wait_ms"])
		}
	}
	if lines := run(zapcore.InfoLevel); len(lines) != 0 {
		t.Errorf("without --debug: %v, want nothing logged", lines)
	}
}
