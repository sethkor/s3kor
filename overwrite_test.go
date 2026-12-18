package main

import (
	"context"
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

// overwriteFlagNames is overwriteFlagsFor's flags, for TestFlagsUnchanged.
var overwriteFlagNames = []string{"no-clobber  ", "if-size-differ  ", "if-source-newer  "}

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
		if r.Header.Get("If-None-Match") == "" {
			status = http.StatusOK // the condition is what the stub refuses
		}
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
		if kept, err := cp.writeOnce("k", put(cp)); kept || err != nil {
			t.Errorf("kept %v, err %v; want written", kept, err)
		}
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

// writeStub is an S3 endpoint for --no-clobber's real write paths: nothing exists (HEAD 404), and it records the
// If-None-Match header and body size of each PutObject and CompleteMultipartUpload. The first PutObject answers
// firstPut (200 if 0).
type writeStub struct {
	firstPut int

	mu       sync.Mutex
	puts     []string // If-None-Match of each PutObject
	putSizes []int64
	complete []string // If-None-Match of each CompleteMultipartUpload
}

func (s *writeStub) Do(r *http.Request) (*http.Response, error) {
	q := r.URL.Query()
	key := strings.TrimPrefix(r.URL.Path, "/")
	switch {
	case r.Method == http.MethodHead && key != "": // the objects; the bucket (HeadBucket) is there
		resp := okResponse("")
		resp.StatusCode = http.StatusNotFound
		return resp, nil
	case r.Method == http.MethodPost && q.Has("uploads"):
		return okResponse("<InitiateMultipartUploadResult><UploadId>up</UploadId></InitiateMultipartUploadResult>"), nil
	case r.Method == http.MethodPut && q.Has("partNumber"):
		if _, err := bodySize(r); err != nil {
			return nil, err
		}
		resp := okResponse("")
		resp.Header.Set("ETag", `"e"`)
		return resp, nil
	case r.Method == http.MethodPost && q.Has("uploadId"):
		s.mu.Lock()
		s.complete = append(s.complete, r.Header.Get("If-None-Match"))
		s.mu.Unlock()
		return okResponse("<CompleteMultipartUploadResult><Key>" + key + "</Key><ETag>\"e\"</ETag></CompleteMultipartUploadResult>"), nil
	case r.Method == http.MethodPut:
		n, err := bodySize(r)
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		first := len(s.puts) == 0
		s.puts = append(s.puts, r.Header.Get("If-None-Match"))
		s.putSizes = append(s.putSizes, n)
		s.mu.Unlock()
		resp := okResponse("")
		resp.Header.Set("ETag", `"e"`)
		if first && s.firstPut != 0 {
			resp = okResponse("<Error><Code>NotImplemented</Code></Error>")
			resp.StatusCode = s.firstPut
		}
		return resp, nil
	}
	return okResponse(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></ListBucketResult>`), nil
}

func noClobberFlags() overwriteFlags {
	yes, no := true, false
	return overwriteFlags{noClobber: &yes, ifSizeDiffer: &no, ifSourceNewer: &no}
}

// cp --no-clobber uploads with If-None-Match: * on the PutObject of a small file and the CompleteMultipartUpload of
// a large one.
func TestNoClobberUploadSendsCondition(t *testing.T) {
	src := t.TempDir()
	sparseFiles(t, src, map[string]int64{"small": 10, "big": transferPartSize + 1})
	stub := &writeStub{}
	cp, err := NewBucketCopier(false, src, "s3://bucket/p", 4, nil, offlineSessionWith(t, stub), uploadTemplate(), "",
		true, false, withOverwrite(noClobberFlags()))
	if err == nil {
		waitOrFail(t, func() { err = cp.copy() })
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(stub.puts) != 1 || stub.puts[0] != "*" || len(stub.complete) != 1 || stub.complete[0] != "*" {
		t.Errorf("PutObject If-None-Match %q, CompleteMultipartUpload %q; want * on each", stub.puts, stub.complete)
	}
}

// An endpoint that answers 501 to If-None-Match gets the upload again without it, from the start of the file.
func TestNoClobberUploadRetries501(t *testing.T) {
	src := t.TempDir()
	sparseFiles(t, src, map[string]int64{"small": 1000})
	stub := &writeStub{firstPut: http.StatusNotImplemented}
	cp, err := NewBucketCopier(false, src, "s3://bucket/p", 1, nil, offlineSessionWith(t, stub), uploadTemplate(), "",
		true, false, withOverwrite(noClobberFlags()))
	if err == nil {
		waitOrFail(t, func() { err = cp.copy() })
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(stub.puts) != 2 || stub.puts[0] != "*" || stub.puts[1] != "" || stub.putSizes[1] != 1000 {
		t.Errorf("PutObjects If-None-Match %q, sizes %v; want * then none, the whole 1000 bytes again", stub.puts, stub.putSizes)
	}
}

// completeRecorder is stubCopyClient that keeps the CompleteMultipartUpload input.
type completeRecorder struct {
	*stubCopyClient
	in *s3.CompleteMultipartUploadInput
}

func (c *completeRecorder) CompleteMultipartUpload(ctx context.Context, in *s3.CompleteMultipartUploadInput, opts ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	c.in = in
	return c.stubCopyClient.CompleteMultipartUpload(ctx, in, opts...)
}

// A multipart server-side copy carries --no-clobber's If-None-Match to its CompleteMultipartUpload.
func TestMultipartCopyIfNoneMatch(t *testing.T) {
	const part = MinCopyPartSize + 1
	stub := &completeRecorder{stubCopyClient: &stubCopyClient{size: 2 * part}}
	in := copyObjectTemplate(kmsTemplate(), "dest")
	in.Key = aws.String("copy/big.bin")
	in.IfNoneMatch = aws.String("*")
	c := NewCopyerWithClient(stub, func(c *Copyer) { c.PartSize = part })
	if _, err := c.Copy(&MultiCopyInput{Input: &in, Bucket: aws.String("src"), Key: aws.String("orig/big.bin")}); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if got := aws.ToString(stub.in.IfNoneMatch); got != "*" {
		t.Errorf("CompleteMultipartUpload If-None-Match %q, want *", got)
	}
}
