package main

import (
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestOverwritePolicyKeep(t *testing.T) {
	old, now := time.Unix(1000, 0), time.Unix(2000, 0)
	for _, tt := range []struct {
		p                overwritePolicy
		srcSize, dstSize int64
		srcTime, dstTime time.Time
		want             bool
	}{
		{overwritePolicy{}, 1, 1, now, now, false},
		{overwritePolicy{noClobber: true}, 1, 2, now, old, true},
		{overwritePolicy{ifSizeDiffer: true}, 1, 1, now, old, true},
		{overwritePolicy{ifSizeDiffer: true}, 1, 2, old, now, false},
		{overwritePolicy{ifSourceNewer: true}, 1, 1, now, old, false},
		{overwritePolicy{ifSourceNewer: true}, 1, 2, now, now, true},
		{overwritePolicy{ifSourceNewer: true}, 1, 2, old, now, true},
		// Both: every flag must allow the overwrite.
		{overwritePolicy{ifSizeDiffer: true, ifSourceNewer: true}, 1, 2, now, old, false},
		{overwritePolicy{ifSizeDiffer: true, ifSourceNewer: true}, 1, 1, now, old, true},
		{overwritePolicy{ifSizeDiffer: true, ifSourceNewer: true}, 1, 2, old, now, true},
	} {
		if got := tt.p.keep(tt.srcSize, tt.srcTime, tt.dstSize, tt.dstTime); got != tt.want {
			t.Errorf("%+v keep(%d, %v, %d, %v) = %v, want %v", tt.p, tt.srcSize, tt.srcTime, tt.dstSize, tt.dstTime, got, tt.want)
		}
	}
}

// condStub is an S3 endpoint for writeOnce: HEAD answers exists (200, 3 bytes) or 404, and PUT answers put, after
// recording its If-None-Match header.
type condStub struct {
	exists bool
	put    int

	mu          sync.Mutex
	ifNoneMatch []string
}

func (s *condStub) Do(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
	}
	status := http.StatusOK
	body := ""
	switch r.Method {
	case http.MethodHead:
		if !s.exists {
			status = http.StatusNotFound
		}
	case http.MethodPut:
		s.mu.Lock()
		s.ifNoneMatch = append(s.ifNoneMatch, r.Header.Get("If-None-Match"))
		s.mu.Unlock()
		status = s.put
		switch status {
		case http.StatusPreconditionFailed:
			body = "<Error><Code>PreconditionFailed</Code></Error>"
		case http.StatusNotImplemented:
			body = "<Error><Code>NotImplemented</Code></Error>"
		}
	}
	resp := okResponse(body)
	resp.StatusCode = status
	if r.Method == http.MethodHead {
		resp.Header.Set("Content-Length", "3")
		resp.Header.Set("Last-Modified", "Sun, 31 Jan 2027 00:00:00 GMT")
	}
	return resp, nil
}

func condCopier(t *testing.T, stub *condStub, p overwritePolicy) *BucketCopier {
	t.Helper()
	dest, err := parseLocation("s3://bucket/")
	if err != nil {
		t.Fatal(err)
	}
	return &BucketCopier{dest: *dest, destSvc: offlineSessionWith(t, stub).s3Client(), overwrite: p}
}

func TestKeepObject(t *testing.T) {
	stub := &condStub{exists: true}
	src := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) // older than the destination
	for _, tt := range []struct {
		p    overwritePolicy
		size int64
		want bool
	}{
		{overwritePolicy{noClobber: true}, 3, true},
		{overwritePolicy{ifSizeDiffer: true}, 3, true},
		{overwritePolicy{ifSizeDiffer: true}, 4, false},
		{overwritePolicy{ifSourceNewer: true}, 4, true},
	} {
		if got, err := condCopier(t, stub, tt.p).keepObject("k", tt.size, src); err != nil || got != tt.want {
			t.Errorf("%+v size %d: %v, %v; want %v", tt.p, tt.size, got, err, tt.want)
		}
	}
	stub.exists = false
	if got, err := condCopier(t, stub, overwritePolicy{noClobber: true}).keepObject("k", 3, src); err != nil || got {
		t.Errorf("missing destination: %v, %v; want false", got, err)
	}
}

func TestWriteOnce(t *testing.T) {
	put := func(cp *BucketCopier) func(*string) error {
		return func(ifNoneMatch *string) error {
			_, err := cp.destSvc.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("bucket"), Key: aws.String("k"),
				Body: strings.NewReader("abc"), IfNoneMatch: ifNoneMatch})
			return err
		}
	}
	t.Run("without --no-clobber, no condition", func(t *testing.T) {
		stub := &condStub{put: http.StatusOK}
		cp := condCopier(t, stub, overwritePolicy{ifSizeDiffer: true})
		if kept, err := cp.writeOnce("k", put(cp)); kept || err != nil || stub.ifNoneMatch[0] != "" {
			t.Errorf("kept %v, err %v, If-None-Match %q", kept, err, stub.ifNoneMatch)
		}
	})
	t.Run("412 for an object made meanwhile: kept", func(t *testing.T) {
		stub := &condStub{put: http.StatusPreconditionFailed, exists: true}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		if kept, err := cp.writeOnce("k", put(cp)); !kept || err != nil || stub.ifNoneMatch[0] != "*" {
			t.Errorf("kept %v, err %v, If-None-Match %q", kept, err, stub.ifNoneMatch)
		}
	})
	t.Run("412 with no object there: a failure", func(t *testing.T) {
		stub := &condStub{put: http.StatusPreconditionFailed}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		if kept, err := cp.writeOnce("k", put(cp)); kept || err == nil {
			t.Errorf("kept %v, err %v; want the 412", kept, err)
		}
	})
	t.Run("501: written again without the condition", func(t *testing.T) {
		stub := &condStub{put: http.StatusNotImplemented}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		_, _ = cp.writeOnce("k", put(cp))
		if len(stub.ifNoneMatch) != 2 || stub.ifNoneMatch[0] != "*" || stub.ifNoneMatch[1] != "" {
			t.Errorf("If-None-Match per PUT %q, want * then none", stub.ifNoneMatch)
		}
	})
}

// --no-clobber creates a download's file exclusively; without it the file is truncated.
func TestCreateFileNoClobber(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp := &BucketCopier{overwrite: overwritePolicy{noClobber: true}}
	if f, err := cp.createFile(path); !errors.Is(err, os.ErrExist) {
		if f != nil {
			_ = f.Close()
		}
		t.Fatalf("err %v, want os.ErrExist", err)
	}
	if b, _ := os.ReadFile(path); string(b) != "keep" {
		t.Errorf("file now %q", b)
	}
	kept, err := cp.keepFile(path, 99, time.Now())
	if err != nil || !kept {
		t.Errorf("keepFile: %v, %v; want kept", kept, err)
	}
	f, err := (&BucketCopier{}).createFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if b, _ := os.ReadFile(path); len(b) != 0 {
		t.Errorf("without --no-clobber the file wasn't truncated: %q", b)
	}
}

func TestKeptInSummary(t *testing.T) {
	var tl tally
	tl.add(objectEvent{op: opKept, bytes: 5})
	tl.add(objectEvent{op: opKept})
	tl.add(objectEvent{op: opUpload, bytes: 1})
	if got := tl.summary(time.Second, false); !strings.Contains(got, "1 object") || !strings.Contains(got, ", 2 not overwritten") {
		t.Errorf("summary %q", got)
	}
}
