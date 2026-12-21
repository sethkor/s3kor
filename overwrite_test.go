package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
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

// condStub is an S3 endpoint for writeOnce: HEAD answers exists (200, 3 bytes) or 404, or 403 if forbidden, and PUT
// answers put, after recording its If-None-Match header.
type condStub struct {
	exists    bool
	forbidden bool // HEAD answers 403, as S3 does without s3:ListBucket
	headFails int  // when set, HEAD answers this status (a failure other than 403 or 404)
	put       int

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
		switch {
		case s.headFails != 0:
			status = s.headFails
		case s.forbidden:
			status = http.StatusForbidden
		case !s.exists:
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
		case http.StatusConflict:
			body = "<Error><Code>ConditionalRequestConflict</Code></Error>"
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

	// https://github.com/sethkor/s3kor/issues/140: a HEAD refused with 403 (no s3:ListBucket) is unknown under
	// --no-clobber, left to If-None-Match; the other two flags need the HEAD's answer, so it fails them.
	stub.forbidden = true
	for _, p := range []overwritePolicy{{noClobber: true}, {noClobber: true, ifSizeDiffer: true}} {
		if got, err := condCopier(t, stub, p).keepObject("k", 3, src); err != nil || got {
			t.Errorf("%+v, HEAD 403: %v, %v; want not kept, no error", p, got, err)
		}
	}
	for _, p := range []overwritePolicy{{ifSizeDiffer: true}, {ifSourceNewer: true}} {
		if got, err := condCopier(t, stub, p).keepObject("k", 3, src); err == nil || got {
			t.Errorf("%+v, HEAD 403: %v, %v; want the 403", p, got, err)
		}
	}
	// A custom endpoint may ignore If-None-Match, so there a 403 still fails the object.
	custom := condCopier(t, stub, overwritePolicy{noClobber: true})
	custom.destSvc = s3.NewFromConfig(offlineSessionWith(t, stub).cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String("http://s3.example.test")
		o.UsePathStyle = true
	})
	if got, err := custom.keepObject("k", 3, src); !isForbidden(err) || got {
		t.Errorf("--no-clobber, custom endpoint, HEAD 403: %v, %v; want the 403", got, err)
	}
	// A dry run sends no write for If-None-Match to decide, so a 403 fails the object, saying what a real run does.
	dry := condCopier(t, stub, overwritePolicy{noClobber: true})
	dry.dryRun = true
	if got, err := dry.keepObject("k", 3, src); !isForbidden(err) || got || !strings.Contains(err.Error(), "only if it doesn't") {
		t.Errorf("--no-clobber --dry-run, HEAD 403: %v, %v; want the 403, saying a real run decides", got, err)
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
		if kept, err := cp.writeOnce("k", true, put(cp)); kept || err != nil || stub.ifNoneMatch[0] != "" {
			t.Errorf("kept %v, err %v, If-None-Match %q", kept, err, stub.ifNoneMatch)
		}
	})
	t.Run("412 for an object made meanwhile: kept", func(t *testing.T) {
		stub := &condStub{put: http.StatusPreconditionFailed, exists: true}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		if kept, err := cp.writeOnce("k", true, put(cp)); !kept || err != nil || stub.ifNoneMatch[0] != "*" {
			t.Errorf("kept %v, err %v, If-None-Match %q", kept, err, stub.ifNoneMatch)
		}
	})
	t.Run("412 with no object there: a failure", func(t *testing.T) {
		stub := &condStub{put: http.StatusPreconditionFailed}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		if kept, err := cp.writeOnce("k", true, put(cp)); kept || err == nil {
			t.Errorf("kept %v, err %v; want the 412", kept, err)
		}
	})
	t.Run("501: written again without the condition", func(t *testing.T) {
		stub := &condStub{put: http.StatusNotImplemented}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		if kept, err := cp.writeOnce("k", true, put(cp)); kept || err != nil {
			t.Errorf("kept %v, err %v; want written", kept, err)
		}
		if len(stub.ifNoneMatch) != 2 || stub.ifNoneMatch[0] != "*" || stub.ifNoneMatch[1] != "" {
			t.Errorf("If-None-Match per PUT %q, want * then none", stub.ifNoneMatch)
		}
	})
	t.Run("501 with the destination there now: kept, not written again", func(t *testing.T) {
		stub := &condStub{put: http.StatusNotImplemented, exists: true}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		if kept, err := cp.writeOnce("k", true, put(cp)); !kept || err != nil || len(stub.ifNoneMatch) != 1 {
			t.Errorf("kept %v, err %v, If-None-Match per PUT %q; want kept after the one PUT", kept, err, stub.ifNoneMatch)
		}
	})
	t.Run("501 with HEAD refused (403): a failure, not written without the condition", func(t *testing.T) {
		stub := &condStub{put: http.StatusNotImplemented, forbidden: true}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		kept, err := cp.writeOnce("k", true, put(cp))
		if kept || err == nil || !strings.Contains(err.Error(), "whether it exists is unknown") {
			t.Errorf("kept %v, err %v; want a failure saying the destination is unknown", kept, err)
		}
		if len(stub.ifNoneMatch) != 1 || stub.ifNoneMatch[0] != "*" {
			t.Errorf("If-None-Match per PUT %q, want only the one with *", stub.ifNoneMatch)
		}
	})
	// https://github.com/sethkor/s3kor/issues/140: any other HEAD failure is wrapped with the 501's context too. A 400,
	// which the SDK doesn't retry.
	t.Run("501 with HEAD failing otherwise (400): a failure, saying so", func(t *testing.T) {
		stub := &condStub{put: http.StatusNotImplemented, headFails: http.StatusBadRequest}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		kept, err := cp.writeOnce("k", true, put(cp))
		var status interface{ HTTPStatusCode() int }
		if kept || err == nil || !strings.Contains(err.Error(), "doesn't implement If-None-Match (501)") ||
			!strings.Contains(err.Error(), "HeadObject of the destination failed") || !errors.As(err, &status) ||
			status.HTTPStatusCode() != http.StatusBadRequest {
			t.Errorf("kept %v, err %v; want a failure naming the 501 and wrapping the HEAD's 400", kept, err)
		}
		if len(stub.ifNoneMatch) != 1 || stub.ifNoneMatch[0] != "*" {
			t.Errorf("If-None-Match per PUT %q, want only the one with *", stub.ifNoneMatch)
		}
	})
	t.Run("412 with HEAD refused (403), with a source condition: a failure, not kept", func(t *testing.T) {
		stub := &condStub{put: http.StatusPreconditionFailed, forbidden: true}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		if kept, err := cp.writeOnce("k", true, put(cp)); kept || !isPreconditionFailed(err) || len(stub.ifNoneMatch) != 1 {
			t.Errorf("kept %v, err %v, If-None-Match per PUT %q; want the 412 after the one PUT", kept, err, stub.ifNoneMatch)
		}
	})
	t.Run("412 with HEAD refused (403), no source condition: kept", func(t *testing.T) {
		stub := &condStub{put: http.StatusPreconditionFailed, forbidden: true}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		if kept, err := cp.writeOnce("k", false, put(cp)); !kept || err != nil || len(stub.ifNoneMatch) != 1 {
			t.Errorf("kept %v, err %v, If-None-Match per PUT %q; want kept after the one PUT", kept, err, stub.ifNoneMatch)
		}
	})
	t.Run("412 with no object there, no source condition: still a failure", func(t *testing.T) {
		stub := &condStub{put: http.StatusPreconditionFailed}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		if kept, err := cp.writeOnce("k", false, put(cp)); kept || !isPreconditionFailed(err) {
			t.Errorf("kept %v, err %v; want the 412", kept, err)
		}
	})
	t.Run("409 ConditionalRequestConflict: a failure that says so", func(t *testing.T) {
		stub := &condStub{put: http.StatusConflict}
		cp := condCopier(t, stub, overwritePolicy{noClobber: true})
		kept, err := cp.writeOnce("k", true, put(cp))
		if kept || err == nil || !strings.Contains(err.Error(), "in flight at the same time") ||
			!strings.Contains(err.Error(), "ConditionalRequestConflict") {
			t.Errorf("kept %v, err %v; want a failure naming the conflict", kept, err)
		}
	})
}

// A write sent again (a 501 retry) counts its bytes only past what the first attempt reported, so the size bar isn't
// counted twice.
func TestPartProgressRetry(t *testing.T) {
	rec := &recordingReporter{}
	p := &partProgress{rep: rec}
	for _, total := range []int64{5, 10, 4, 10, 12} { // the first attempt reaches 10, the retry starts again from 0
		p.advance(total)
	}
	if rec.progressed != 12 || p.reported.Load() != 12 {
		t.Errorf("progress %d, reported %d; want 12 each", rec.progressed, p.reported.Load())
	}
}

// --tar writes one new archive, so the overwrite flags are refused with it.
func TestTarRefusesOverwriteFlags(t *testing.T) {
	tarPath, source, dest, recursive, raw := *cpTar, *cpSource, *cpDestination, *cpRecursive, cpRawArgs
	nc, sd, sn := *cpOverwrite.noClobber, *cpOverwrite.ifSizeDiffer, *cpOverwrite.ifSourceNewer
	defer func() {
		*cpTar, *cpSource, *cpDestination, *cpRecursive, cpRawArgs = tarPath, source, dest, recursive, raw
		*cpOverwrite.noClobber, *cpOverwrite.ifSizeDiffer, *cpOverwrite.ifSourceNewer = nc, sd, sn
	}()
	for _, flag := range []string{"--no-clobber", "--if-size-differ", "--if-source-newer"} {
		args := []string{"cp", "-r", "s3://b", "--tar", "a.tar", flag}
		*cpTar = ""
		*cpOverwrite.noClobber, *cpOverwrite.ifSizeDiffer, *cpOverwrite.ifSourceNewer = false, false, false
		cpRawArgs = func() []string { return args }
		if _, err := app.Parse(args); err == nil || !strings.Contains(err.Error(), "have no use with it") {
			t.Errorf("%s: error %v, want refused", flag, err)
		}
	}
}

// completeStub is an S3 endpoint for a --dest-profile multipart copy's CompleteMultipartUpload: each Complete answers
// the next status of complete (200 once they run out), HEAD answers exists or 404 (403 if forbidden), and it records
// each Complete's If-None-Match and each AbortMultipartUpload.
type completeStub struct {
	complete  []int
	exists    bool
	forbidden bool

	mu          sync.Mutex
	ifNoneMatch []string
	aborts      int
}

func (s *completeStub) Do(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	q := r.URL.Query()
	resp := okResponse("")
	switch {
	case r.Method == http.MethodHead:
		switch {
		case s.forbidden:
			resp.StatusCode = http.StatusForbidden
		case !s.exists:
			resp.StatusCode = http.StatusNotFound
		}
	case r.Method == http.MethodPost && q.Has("uploadId"):
		status := http.StatusOK
		if n := len(s.ifNoneMatch); n < len(s.complete) {
			status = s.complete[n]
		}
		s.ifNoneMatch = append(s.ifNoneMatch, r.Header.Get("If-None-Match"))
		switch status {
		case http.StatusOK:
			resp = okResponse("<CompleteMultipartUploadResult><Key>k</Key><ETag>\"e\"</ETag></CompleteMultipartUploadResult>")
		case http.StatusPreconditionFailed:
			resp = okResponse("<Error><Code>PreconditionFailed</Code></Error>")
		case http.StatusNotImplemented:
			resp = okResponse("<Error><Code>NotImplemented</Code></Error>")
		default:
			resp = okResponse("<Error><Code>InvalidPart</Code></Error>")
		}
		resp.StatusCode = status
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		s.aborts++
		resp.StatusCode = http.StatusNoContent
	}
	return resp, nil
}

// A --dest-profile multipart copy under --no-clobber sends If-None-Match: * on its CompleteMultipartUpload; to an
// endpoint that answers 501 it sends it again without the condition only when the extra HEAD answers 404. It counts a
// 412 with the destination there, or with its HEAD refused (403), as kept, and aborts the upload of a Complete that
// failed or was refused.
func TestDestProfileCompleteNoClobber(t *testing.T) {
	for _, tt := range []struct {
		name        string
		stub        *completeStub
		ifNoneMatch []string
		aborts      int
		op          op // "" for a failure
	}{
		{"written", &completeStub{}, []string{"*"}, 0, opCopy},
		{"412 with the destination there: kept", &completeStub{complete: []int{412}, exists: true}, []string{"*"}, 1, opKept},
		{"412 with nothing there: a failure", &completeStub{complete: []int{412}}, []string{"*"}, 1, ""},
		{"a failed Complete: aborted", &completeStub{complete: []int{400}}, []string{"*"}, 1, ""},
		{"501: sent again without the condition", &completeStub{complete: []int{501}}, []string{"*", ""}, 0, opCopy},
		{"501 with the destination there now: kept", &completeStub{complete: []int{501}, exists: true}, []string{"*"}, 1, opKept},
		{"501 with HEAD refused (403): a failure", &completeStub{complete: []int{501}, forbidden: true}, []string{"*"}, 1, ""},
		{"412 with HEAD refused (403): kept", &completeStub{complete: []int{412}, forbidden: true}, []string{"*"}, 1, opKept},
	} {
		t.Run(tt.name, func(t *testing.T) {
			src, err := parseLocation("s3://src/")
			if err != nil {
				t.Fatal(err)
			}
			dest, err := parseLocation("s3://bucket/")
			if err != nil {
				t.Fatal(err)
			}
			rec := &recordingReporter{}
			cp := &BucketCopier{source: *src, dest: *dest, destSvc: offlineSessionWith(t, tt.stub).s3Client(),
				overwrite: overwritePolicy{noClobber: true}, rep: rec, errors: make(chan copyError, 4)}
			chunks := make(chan chunk)
			close(chunks) // no parts: the Complete is what's tested
			newRemoteCopier(cp).uploadChunks(types.Object{Key: aws.String("k"), Size: aws.Int64(3)},
				aws.String("bucket"), aws.String("k"), aws.String("up"), chunks, 0)
			if fmt.Sprint(tt.stub.ifNoneMatch) != fmt.Sprint(tt.ifNoneMatch) || tt.stub.aborts != tt.aborts {
				t.Errorf("Complete If-None-Match %q, %d aborts; want %q, %d", tt.stub.ifNoneMatch, tt.stub.aborts,
					tt.ifNoneMatch, tt.aborts)
			}
			switch {
			case tt.op == "" && (len(cp.errors) != 1 || len(rec.events) != 0):
				t.Errorf("%d failures, events %+v; want one failure", len(cp.errors), rec.events)
			case tt.op != "" && (len(cp.errors) != 0 || len(rec.events) != 1 || rec.events[0].op != tt.op):
				t.Errorf("%d failures, events %+v; want one %s", len(cp.errors), rec.events, tt.op)
			}
		})
	}
}

// --no-clobber creates a download's file exclusively; without it one that exists is opened without truncating it
// (the download empties it at its first write) and isn't counted as made for the download.
func TestCreateFileNoClobber(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp := &BucketCopier{overwrite: overwritePolicy{noClobber: true}}
	if f, _, err := cp.createFile(path); !errors.Is(err, os.ErrExist) {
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
	f, made, err := (&BucketCopier{}).createFile(path)
	if err != nil || made != "" {
		t.Fatalf("made %q, %v; want the existing file opened", made, err)
	}
	_ = f.Close()
	if b, _ := os.ReadFile(path); string(b) != "keep" {
		t.Errorf("without --no-clobber the file is now %q, want it as it was until the download succeeds", b)
	}
}

// A dangling link isn't an existing file: createFile makes its target, and says that is the file it made, so a failed
// download removes the target it made and leaves the link (https://github.com/sethkor/s3kor/issues/225).
func TestCreateFileDanglingLink(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	link, mid := filepath.Join(dir, "link"), filepath.Join(dir, "sub", "mid")
	if err := os.Symlink(mid, link); err != nil {
		t.Skip("can't make a symbolic link here:", err) // not every Windows account can
	}
	if err := os.Symlink(filepath.Join("..", "target"), mid); err != nil { // relative, through a second link
		t.Fatal(err)
	}
	target := filepath.Join(dir, "target")
	f, made, err := (&BucketCopier{}).createFile(link)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	// Joined as the system resolves it, not cleaned (filepath.Join would drop "sub/..").
	if want := filepath.Join(dir, "sub") + string(filepath.Separator) + filepath.Join("..", "target"); made != want ||
		filepath.Clean(made) != target {
		t.Errorf("made %q, want the link's target %q", made, target)
	}
	if _, err := os.Stat(target); err != nil {
		t.Errorf("target not made: %v", err)
	}
	if fi, err := os.Lstat(link); err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Errorf("link now %v, %v; want it left a link", fi, err)
	}
	// With the target there, the link names an existing file: opened, not made.
	f, made, err = (&BucketCopier{}).createFile(link)
	if err != nil || made != "" {
		t.Errorf("second open: made %q, %v; want the existing target opened", made, err)
	}
	if f != nil {
		_ = f.Close()
	}
}

// A relative link that isn't the chain's last, through a linked folder: link -> s/../l2, where s -> other/deep, so
// s/.. is other, and other/l2 -> target makes other/target, not target beside link
// (https://github.com/sethkor/s3kor/issues/225).
func TestCreateFileLinkChainThroughLinkedFolder(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows takes .. off a path before it follows a link in it")
	}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "other", "deep"), 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	for name, dest := range map[string]string{
		link:                              "s/../l2",
		filepath.Join(dir, "s"):           "other/deep",
		filepath.Join(dir, "other", "l2"): "target",
	} {
		if err := os.Symlink(dest, name); err != nil {
			t.Fatal(err)
		}
	}
	f, made, err := (&BucketCopier{}).createFile(link)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if _, err := os.Stat(filepath.Join(dir, "other", "target")); err != nil {
		t.Errorf("made %q, want other/target: %v", made, err)
	}
	if _, err := os.Stat(link); err != nil {
		t.Errorf("the link still dangles: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(dir, "target")); err == nil {
		t.Error("made target beside the link, which the link doesn't name")
	}
}

func TestLinkedPath(t *testing.T) {
	tests := []struct{ path, dest, want string }{
		{"link", "t", "t"},
		{"d/link", "t", "d/t"},
		{"d/s/../link", "../t", "d/s/../../t"},
		{"/link", "t", "/t"},
		{"d/link", "/t", "/t"},
	}
	if runtime.GOOS == "windows" {
		tests = []struct{ path, dest, want string }{
			{`link`, `t`, `t`},
			{`C:\d\link`, `t`, `C:\d\t`},
			{`C:\d/link`, `t`, `C:\d/t`},
			{`C:link`, `t`, `C:t`},
			{`C:\d\link`, `D:\t`, `D:\t`},
			{`C:\d\link`, `\t`, `C:\t`},
			{`d\link`, `\t`, `\t`},
			{`C:\d\link`, `D:t`, `D:t`},
			{`\\host\share\d\link`, `\t`, `\\host\share\t`},
		}
	}
	for _, tt := range tests {
		if got := linkedPath(tt.path, tt.dest); got != tt.want {
			t.Errorf("linkedPath(%q, %q) = %q, want %q", tt.path, tt.dest, got, tt.want)
		}
	}
}

func TestCreateFileNew(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	f, made, err := (&BucketCopier{}).createFile(path)
	if err != nil || made != path {
		t.Fatalf("made %q, %v; want %q", made, err, path)
	}
	_ = f.Close()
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

// writeStub is an S3 endpoint for --no-clobber's real write paths: nothing exists (HEAD answers head, 404 if 0), and it
// records the If-None-Match header and body size of each PutObject and CompleteMultipartUpload. The first PutObject
// answers firstPut (200 if 0).
type writeStub struct {
	firstPut int
	head     int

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
		if s.head != 0 {
			resp.StatusCode = s.head
		}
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

// cp --no-clobber with credentials whose HeadObject answers 403 (no s3:ListBucket) still uploads, with If-None-Match: *
// deciding (https://github.com/sethkor/s3kor/issues/140).
func TestNoClobberUploadHead403(t *testing.T) {
	src := t.TempDir()
	sparseFiles(t, src, map[string]int64{"small": 10})
	stub := &writeStub{head: http.StatusForbidden}
	cp, err := NewBucketCopier(false, src, "s3://bucket/p", 1, nil, offlineSessionWith(t, stub), uploadTemplate(), "",
		true, false, withOverwrite(noClobberFlags()))
	if err == nil {
		waitOrFail(t, func() { err = cp.copy() })
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(stub.puts) != 1 || stub.puts[0] != "*" {
		t.Errorf("PutObject If-None-Match %q, want one with *", stub.puts)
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
	out, err := c.Copy(&MultiCopyInput{Input: &in, Bucket: aws.String("src"), Key: aws.String("orig/big.bin")})
	if err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if got := aws.ToString(stub.in.IfNoneMatch); got != "*" {
		t.Errorf("CompleteMultipartUpload If-None-Match %q, want *", got)
	}
	// The source version copied, which mv's delete of the source is conditional on: the HeadObject's, which pins
	// every part (https://github.com/sethkor/s3kor/issues/142).
	if got := aws.ToString(out.SourceETag); got != `"v1"` {
		t.Errorf("SourceETag %q, want the HeadObject's \"v1\"", got)
	}
}
