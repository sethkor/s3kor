package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// listPage answers every request with one page of two keys and a folder, truncated.
func listPage(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/xml")
	_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>b</Name><Prefix>p/</Prefix>
<KeyCount>3</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>true</IsTruncated><NextContinuationToken>t2</NextContinuationToken>
<Contents><Key>p/a</Key><Size>1</Size></Contents><Contents><Key>p/b</Key><Size>1</Size></Contents>
<CommonPrefixes><Prefix>p/c/</Prefix></CommonPrefixes></ListBucketResult>`))
}

// withLog runs f with the global logger at level, and returns what it logged.
func withLog(t *testing.T, level zapcore.Level, f func()) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(level)
	undo := zap.ReplaceGlobals(zap.New(core))
	defer undo()
	f()
	return logs
}

// With --debug, each listing request is logged as "list request", with what the listing benchmark's trace reads, and
// any other request as "s3 request", with its operation and its connection.
func TestTraceRequests(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(listPage))
	defer server.Close()
	api := sessionFor(t, server.URL, false, false, false).s3Client()

	list := func(in *s3.ListObjectsV2Input) {
		if _, err := api.ListObjectsV2(context.Background(), in); err != nil {
			t.Fatal(err)
		}
	}
	logs := withLog(t, zapcore.DebugLevel, func() {
		list(&s3.ListObjectsV2Input{Bucket: aws.String("b"), Prefix: aws.String("p/"), Delimiter: aws.String("/")})
		list(&s3.ListObjectsV2Input{Bucket: aws.String("b"), Prefix: aws.String("p/"), ContinuationToken: aws.String("t"),
			StartAfter: aws.String("p/a")})
	})
	got := logs.FilterMessage("list request").All()
	if len(got) != 2 {
		t.Fatalf("%d list request lines, want 2", len(got))
	}
	first, second := got[0].ContextMap(), got[1].ContextMap()
	for k, want := range map[string]any{"prefix": "p/", "delimiter": "/", "start_after": "", "continued": false,
		"keys": int64(2), "folders": int64(1), "reused": false} {
		if first[k] != want {
			t.Errorf("first request: %s = %v (%T), want %v", k, first[k], first[k], want)
		}
	}
	for k, want := range map[string]any{"delimiter": "", "start_after": "p/a", "continued": true} {
		if second[k] != want {
			t.Errorf("second request: %s = %v (%T), want %v", k, second[k], second[k], want)
		}
	}
	for _, k := range []string{"at_ms", "ms", "tls_ms"} {
		if _, ok := first[k].(int64); !ok {
			t.Errorf("first request: %s = %v (%T), want an int64", k, first[k], first[k])
		}
	}

	// Without --debug, nothing.
	logs = withLog(t, zapcore.InfoLevel, func() {
		list(&s3.ListObjectsV2Input{Bucket: aws.String("b"), Prefix: aws.String("p/")})
	})
	if n := logs.Len(); n != 0 {
		t.Errorf("at info level: %d lines logged, want none", n)
	}

	// Another operation is an "s3 request", not a listing.
	logs = withLog(t, zapcore.DebugLevel, func() {
		_ = headBucket(sessionFor(t, server.URL, false, false, false))
	})
	if n := logs.FilterMessage("list request").Len(); n != 0 {
		t.Errorf("HeadBucket: %d list request lines, want none", n)
	}
	other := logs.FilterMessage("s3 request").All()
	if len(other) == 0 {
		t.Fatal("HeadBucket: no s3 request line")
	}
	req := other[0].ContextMap()
	if req["operation"] != "HeadBucket" || req["reused"] != false {
		t.Errorf("HeadBucket: operation = %v, reused = %v, want HeadBucket on a new connection", req["operation"], req["reused"])
	}
	for _, k := range []string{"at_ms", "ms", "tls_ms"} {
		if _, ok := req[k].(int64); !ok {
			t.Errorf("HeadBucket: %s = %v (%T), want an int64", k, req[k], req[k])
		}
	}
	if _, ok := req["prefix"]; ok {
		t.Errorf("HeadBucket: a listing's fields in its line: %v", req)
	}

	// Presigning sends nothing, so it has no connection to count and no line.
	logs = withLog(t, zapcore.DebugLevel, func() {
		c := sessionFor(t, server.URL, false, false, false).s3Client()
		if _, err := s3.NewPresignClient(c).PresignGetObject(context.Background(), &s3.GetObjectInput{
			Bucket: aws.String("b"), Key: aws.String("k")}); err != nil {
			t.Fatal(err)
		}
	})
	if n := logs.FilterMessage("s3 request").Len(); n != 0 {
		t.Errorf("presigning: %d s3 request lines, want none", n)
	}
}
