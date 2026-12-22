package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
)

// The positional arguments are read as kingpin reads them: flags and their values aren't, a bare - and anything
// after -- are.
func TestPositionalArgs(t *testing.T) {
	for _, tt := range []struct {
		args, want []string
	}{
		{[]string{"cp", "-", "s3://b/k"}, []string{"cp", "-", "s3://b/k"}},
		{[]string{"cp", "s3://b/k", "-"}, []string{"cp", "s3://b/k", "-"}},
		{[]string{"--profile", "p", "cp", "-c", "8", "-", "s3://b/k"}, []string{"cp", "-", "s3://b/k"}},
		{[]string{"--profile=p", "cp", "-rq", "-c8", "s3://b/k", "-"}, []string{"cp", "s3://b/k", "-"}},
		{[]string{"cp", "-qc", "8", "s3://b/k", "-"}, []string{"cp", "s3://b/k", "-"}},
		{[]string{"cp", "-r", "s3://b/", "--tar", "-"}, []string{"cp", "s3://b/"}},
		{[]string{"cp", "--content-type", "-", "s3://b/k", "x"}, []string{"cp", "s3://b/k", "x"}},
		{[]string{"cp", "--no-clobber", "-", "s3://b/k"}, []string{"cp", "-", "s3://b/k"}},
		{[]string{"cp", "", "s3://b/k"}, []string{"cp", "", "s3://b/k"}},
		{[]string{"cp", "--", "-q", "-"}, []string{"cp", "-q", "-"}},
		{[]string{"cat", "--version-id", "v1", "s3://b/k"}, []string{"cat", "s3://b/k"}},
	} {
		if got := positionalArgs(app.Model(), tt.args); !slices.Equal(got, tt.want) {
			t.Errorf("%q: %q, want %q", tt.args, got, tt.want)
		}
	}
}

// cpParse parses a cp command line as main does, the raw arguments included, and returns its source and destination.
func cpParse(t *testing.T, args ...string) (source, dest string, err error) {
	t.Helper()
	versionID := *cpVersionID
	t.Cleanup(func() { *cpVersionID = versionID })
	saved := []any{*cpSource, *cpDestination, *cpTar, *cpRecursive, *cpExpectedSize, *cpThreshold, *cpDestProfile,
		*cpOverwrite.noClobber, *cpOverwrite.ifSizeDiffer, *cpOverwrite.ifSourceNewer, *cpStorageClass}
	raw := cpRawArgs
	part, props := *cpPartSize, cpProps
	propValues := *cpProps.contentType
	metadata, tags := *cpProps.metadata, *cpProps.tags
	t.Cleanup(func() {
		*cpPartSize, cpProps = part, props
		*cpProps.contentType, *cpProps.metadata, *cpProps.tags = propValues, metadata, tags
		*cpSource, *cpDestination, *cpTar = saved[0].(string), saved[1].(string), saved[2].(string)
		*cpRecursive, *cpExpectedSize, *cpThreshold = saved[3].(bool), saved[4].(int64), saved[5].(int64)
		*cpDestProfile = saved[6].(string)
		*cpOverwrite.noClobber, *cpOverwrite.ifSizeDiffer = saved[7].(bool), saved[8].(bool)
		*cpOverwrite.ifSourceNewer, *cpStorageClass = saved[9].(bool), saved[10].(string)
		cpRawArgs = raw
	})
	*cpSource, *cpDestination, *cpTar, *cpRecursive, *cpExpectedSize, *cpThreshold, *cpDestProfile = "", "", "", false, 0, 0, ""
	*cpOverwrite.noClobber, *cpOverwrite.ifSizeDiffer, *cpOverwrite.ifSourceNewer = false, false, false
	// Flags without a default keep their value from the last parse (kingpin resets only those with one), and
	// --metadata and --tags add to theirs.
	*cpPartSize, *cpProps.contentType, *cpProps.metadata, *cpProps.tags = 0, "", keyValues{}, keyValues{}
	*cpVersionID = ""
	cpRawArgs = func() []string { return args }
	_, err = app.Parse(args)
	return *cpSource, *cpDestination, err
}

// A bare - is stdin as the source and stdout as the destination; an empty argument (an unset variable) stays empty,
// so it is refused rather than read as -.
func TestCpStdioArgs(t *testing.T) {
	for _, tt := range []struct {
		args              []string
		wantSrc, wantDest string
		wantErr           string
	}{
		{args: []string{"cp", "-", "s3://b/k"}, wantSrc: "-", wantDest: "s3://b/k"},
		{args: []string{"cp", "s3://b/k", "-"}, wantSrc: "s3://b/k", wantDest: "-"},
		{args: []string{"cp", "-c", "4", "s3://b/k", "-"}, wantSrc: "s3://b/k", wantDest: "-"},
		{args: []string{"cp", "", "s3://b/k"}, wantSrc: "", wantDest: "s3://b/k"},
		{args: []string{"cp", "s3://b/k", ""}, wantErr: "required argument 'destination'"},
		{args: []string{"cp", "s3://b/k"}, wantErr: "required argument 'destination'"},
		{args: []string{"cp", "-", "-"}, wantErr: "no S3 side"},
		// After --, kingpin passes - itself: for cp it is stdin too.
		{args: []string{"cp", "--", "-", "s3://b/k"}, wantSrc: "-", wantDest: "s3://b/k"},
	} {
		src, dest, err := cpParse(t, tt.args...)
		if tt.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("%q: error %v, want %q", tt.args, err, tt.wantErr)
			}
			continue
		}
		if err != nil || src != tt.wantSrc || dest != tt.wantDest {
			t.Errorf("%q: %q %q, %v; want %q %q", tt.args, src, dest, err, tt.wantSrc, tt.wantDest)
		}
	}
}

// Each refusal of a stream with a flag that needs what it hasn't, and the flags that work with one.
func TestCpStdioRefusals(t *testing.T) {
	for _, tt := range []struct {
		args    []string
		wantErr string // "" accepted
	}{
		{[]string{"cp", "-r", "-", "s3://b/k"}, "-r"},
		{[]string{"cp", "-r", "s3://b/k", "-"}, "-r"},
		{[]string{"cp", "-r", "s3://b/", "--tar", "x.tar", "-"}, "--tar"},
		{[]string{"cp", "-", "s3://b/"}, "one S3 object"},
		{[]string{"cp", "-", "s3://b"}, "one S3 object"},
		{[]string{"cp", "-", "local.txt"}, "one S3 object"},
		{[]string{"cp", "s3://b/prefix/", "-"}, "one S3 object"},
		{[]string{"cp", "--if-size-differ", "-", "s3://b/k"}, "--no-clobber works"},
		{[]string{"cp", "--if-source-newer", "-", "s3://b/k"}, "--no-clobber works"},
		{[]string{"cp", "--no-clobber", "-", "s3://b/k"}, ""},
		{[]string{"cp", "--no-clobber", "s3://b/k", "-"}, "never overwritten"},
		{[]string{"cp", "--if-size-differ", "s3://b/k", "-"}, "never overwritten"},
		{[]string{"cp", "--storage-class", StorageClassOptimizeIA, "-", "s3://b/k"}, "--expected-size (over 128 KiB)"},
		{[]string{"cp", "--storage-class", StorageClassOptimizeGlacier, "-", "s3://b/k"}, "--expected-size (over 12 KiB)"},
		{[]string{"cp", "--storage-class", StorageClassOptimizeDeepArchive, "-", "s3://b/k"}, "--expected-size (over 4 KiB)"},
		// --expected-size is an upper bound: at the size the class starts from, or under it, the stream may be smaller.
		{[]string{"cp", "--storage-class", StorageClassOptimizeIA, "--expected-size", "1000", "-", "s3://b/k"}, "stdin may be smaller"},
		{[]string{"cp", "--storage-class", StorageClassOptimizeIA, "--expected-size", "131072", "-", "s3://b/k"}, "stdin may be smaller"},
		{[]string{"cp", "--storage-class", StorageClassOptimizeIA, "--expected-size", "131073", "-", "s3://b/k"}, ""},
		{[]string{"cp", "--storage-class", StorageClassOptimizeGlacier, "--expected-size", "12288", "-", "s3://b/k"}, "stdin may be smaller"},
		{[]string{"cp", "--storage-class", StorageClassOptimizeGlacier, "--expected-size", "12289", "-", "s3://b/k"}, ""},
		{[]string{"cp", "--storage-class", StorageClassOptimizeDeepArchive, "--expected-size", "4096", "-", "s3://b/k"}, "stdin may be smaller"},
		{[]string{"cp", "--storage-class", StorageClassOptimizeDeepArchive, "--expected-size", "4097", "-", "s3://b/k"}, ""},
		{[]string{"cp", "--storage-class", StorageClassOptimizeIA, "--expected-size", "6TiB", "-", "s3://b/k"}, "5 TiB"},
		{[]string{"cp", "--storage-class", "STANDARD_IA", "-", "s3://b/k"}, ""},
		{[]string{"cp", "--dest-profile", "other", "s3://b/k", "-"}, "--dest-profile"},
		{[]string{"cp", "--multipart-threshold", "64MiB", "s3://b/k", "-"}, "--multipart-threshold"},
		{[]string{"cp", "--multipart-threshold", "64MiB", "--part-size", "16MiB", "-", "s3://b/k"}, ""},
		{[]string{"cp", "--part-size", "16MiB", "s3://b/k", "-"}, ""},
		{[]string{"cp", "--force", "s3://b/k", "-"}, "unknown long flag"}, // cat's alone: cp -f means overwrite
		{[]string{"cp", "--expected-size", "200GiB", "-", "s3://b/k"}, ""},
		{[]string{"cp", "--expected-size", "6TiB", "-", "s3://b/k"}, "5 TiB"},
		{[]string{"cp", "--expected-size", "1GiB", "s3://b/k", "-"}, "needs - as the source"},
		{[]string{"cp", "--expected-size", "1GiB", "local", "s3://b/k"}, "needs - as the source"},
		{[]string{"cp", "--version-id", "v1", "-", "s3://b/k"}, "--version-id"},
		{[]string{"cp", "--version-id", "v1", "s3://b/k", "-"}, ""},
		{[]string{"cp", "--content-type", "text/plain", "--metadata", "a=b", "--tags", "t=v", "-", "s3://b/k"}, ""},
	} {
		_, _, err := cpParse(t, tt.args...)
		switch {
		case tt.wantErr == "" && err != nil:
			t.Errorf("%q: %v, want it accepted", tt.args, err)
		case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
			t.Errorf("%q: error %v, want %q", tt.args, err, tt.wantErr)
		}
	}
}

// cat takes one object, and its --part-size is checked.
func TestCatArgs(t *testing.T) {
	path, part, version, concurrent := *catPath, *catPartSize, *catVersionID, *catConcurrent
	defer func() { *catPath, *catPartSize, *catVersionID, *catConcurrent = path, part, version, concurrent }()
	for _, tt := range []struct {
		args    []string
		wantErr string
	}{
		{[]string{"cat", "s3://b/k"}, ""},
		{[]string{"cat", "--version-id", "v1", "-c", "4", "--part-size", "8MiB", "s3://b/k"}, ""},
		{[]string{"cat", "s3://b/prefix/"}, "one S3 object"},
		{[]string{"cat", "local.txt"}, "one S3 object"},
		{[]string{"cat", "--part-size", "1MiB", "s3://b/k"}, "--part-size"},
	} {
		*catPartSize = 0
		_, err := app.Parse(tt.args)
		switch {
		case tt.wantErr == "" && err != nil:
			t.Errorf("%q: %v, want it accepted", tt.args, err)
		case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
			t.Errorf("%q: error %v, want %q", tt.args, err, tt.wantErr)
		}
	}
}

// Writing an object to a terminal is refused (exit 2) unless --force.
func TestRefuseTerminal(t *testing.T) {
	saved := stdoutTerminal
	defer func() { stdoutTerminal = saved }()
	stdoutTerminal = func() bool { return true }
	if err := refuseTerminal(false, "use s3kor cat --force"); err == nil || exitCode(err) != exitUsage ||
		!strings.Contains(err.Error(), "cat --force") {
		t.Errorf("a terminal: %v (exit %d), want refused with exit %d, pointing to cat --force", err, exitCode(err),
			exitUsage)
	}
	if err := refuseTerminal(true, "give --force"); err != nil {
		t.Errorf("a terminal with --force: %v, want nil", err)
	}
	stdoutTerminal = func() bool { return false }
	if err := refuseTerminal(false, "give --force"); err != nil {
		t.Errorf("not a terminal: %v, want nil", err)
	}
}

// cat and cp to - report on stderr, and refuse --output=json and --dry-run (exit 2); cp from - reports on stdout.
func TestStreamCommandsReportAndRefuse(t *testing.T) {
	src, dest, output, dryRun, tarPath := *cpSource, *cpDestination, *pOutput, *pDryRun, *cpTar
	defer func() { *cpSource, *cpDestination, *pOutput, *pDryRun, *cpTar = src, dest, output, dryRun, tarPath }()
	*cpTar = ""
	*cpSource, *cpDestination = "s3://b/k", "-"
	if reportStdout(cp.FullCommand()) != os.Stderr || reportStdout(catCmd.FullCommand()) != os.Stderr {
		t.Error("cp to - and cat: want their reports on stderr")
	}
	*pOutput = outputJSON
	for _, command := range []string{cp.FullCommand(), catCmd.FullCommand()} {
		if err := switchCommand(command); err == nil || exitCode(err) != exitUsage || !strings.Contains(err.Error(), "--output=json") {
			t.Errorf("%s --output=json: %v, want refused with exit %d", command, err, exitUsage)
		}
	}
	*pOutput, *pDryRun = "", true
	for _, s := range [][2]string{{"s3://b/k", "-"}, {"-", "s3://b/k"}} {
		*cpSource, *cpDestination = s[0], s[1]
		if err := switchCommand(cp.FullCommand()); err == nil || exitCode(err) != exitUsage || !strings.Contains(err.Error(), "--dry-run") {
			t.Errorf("cp %s %s --dry-run: %v, want refused with exit %d", s[0], s[1], err, exitUsage)
		}
	}
	if err := switchCommand(catCmd.FullCommand()); err == nil || exitCode(err) != exitUsage {
		t.Errorf("cat --dry-run: %v, want refused with exit %d", err, exitUsage)
	}
	*cpSource, *cpDestination = "-", "s3://b/k"
	if reportStdout(cp.FullCommand()) == os.Stderr {
		t.Error("cp from -: want its report on stdout, which carries no data")
	}
}

// streamParts keeps a stream's parts within about 100 MiB, and at least 2 in flight.
func TestStreamParts(t *testing.T) {
	for _, tt := range []struct {
		part    int64
		threads int
		want    int
	}{
		{0, 256, 20}, {0, 4, 4}, {0, 1, 2}, {64 << 20, 256, 2}, {10 << 20, 256, 10},
	} {
		if got := (transferSizes{part: tt.part}).streamParts(tt.threads); got != tt.want {
			t.Errorf("part %d, -c %d: %d, want %d", tt.part, tt.threads, got, tt.want)
		}
	}
	if got, want := (transferSizes{}).largestStream(), int64(10000*5<<20); got != want {
		t.Errorf("largest stream at 5 MiB: %d, want %d", got, want)
	}
}

// streamCopier makes the copier of cp source dest with streams, on stub.
func streamCopier(t *testing.T, stub aws.HTTPClient, source, dest string, threads int, rep reporter,
	opts ...copierOption) *BucketCopier {
	t.Helper()
	opts = append(opts, withStreams())
	c, err := NewBucketCopier(false, source, dest, threads, rep, offlineSessionWith(t, stub), uploadTemplate(), "",
		false, false, opts...)
	if err != nil {
		t.Fatalf("NewBucketCopier %s %s: %v", source, dest, err)
	}
	return c
}

// cp s3://... - writes the object to stdout in order, in ranged GETs of --part-size, and reports it on the reporter.
func TestCopyS3ToStdout(t *testing.T) {
	small, big, empty := pattern(1000), pattern(12<<20+123), []byte{}
	stub := tarStub(map[string]tarObject{"small.txt": {body: small}, "big.bin": {body: big}, "empty": {body: empty}}, 0)
	var mu sync.Mutex
	ranges := map[string]int{}
	counting := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Range") != "" {
			mu.Lock()
			ranges[strings.TrimPrefix(r.URL.Path, "/")]++
			mu.Unlock()
		}
		return stub(r)
	})
	for _, tt := range []struct {
		key        string
		body       []byte
		wantRanges int
	}{{"small.txt", small, 1}, {"big.bin", big, 3}, {"empty", empty, 0}} {
		rep := &recordingReporter{}
		c := streamCopier(t, counting, "s3://bucket/"+tt.key, "-", 4, rep)
		var out bytes.Buffer
		c.stdout = &out
		var err error
		waitOrFail(t, func() { err = c.copy() })
		if err != nil {
			t.Fatalf("%s: %v", tt.key, err)
		}
		if !bytes.Equal(out.Bytes(), tt.body) {
			t.Errorf("%s: wrote %d bytes, want the object's %d in order", tt.key, out.Len(), len(tt.body))
		}
		mu.Lock()
		if ranges[tt.key] != tt.wantRanges {
			t.Errorf("%s: %d ranged GETs, want %d", tt.key, ranges[tt.key], tt.wantRanges)
		}
		mu.Unlock()
		rep.check(t)
		if len(rep.events) != 1 || rep.events[0].op != opDownload || rep.events[0].dst != "-" ||
			rep.events[0].bytes != int64(len(tt.body)) || rep.objects != 1 || rep.bytes != int64(len(tt.body)) {
			t.Errorf("%s: events %+v, found %d objects %d bytes; want one download to - of its size", tt.key,
				rep.events, rep.objects, rep.bytes)
		}
	}
}

// A part that fails part way, after its retries, fails the copy (exit 1): stdout has had what came before it.
func TestCopyS3ToStdoutFailsPartWay(t *testing.T) {
	big := pattern(12 << 20)
	stub := tarStub(map[string]tarObject{"big.bin": {body: big}}, 5<<20)
	c := streamCopier(t, stub, "s3://bucket/big.bin", "-", 4, nil)
	var out bytes.Buffer
	c.stdout = &out
	var err error
	waitOrFail(t, func() { err = c.copy() })
	if err == nil || exitCode(err) != exitFailed {
		t.Fatalf("copy: %v, want a failure (exit %d)", err, exitFailed)
	}
	if out.Len() != 5<<20 || !bytes.Equal(out.Bytes(), big[:5<<20]) {
		t.Errorf("wrote %d bytes, want the first part alone", out.Len())
	}
}

// A missing object fails before anything is written.
func TestCopyS3ToStdoutMissing(t *testing.T) {
	c := streamCopier(t, tarStub(map[string]tarObject{}, 0), "s3://bucket/missing", "-", 4, nil)
	var out bytes.Buffer
	c.stdout = &out
	var err error
	waitOrFail(t, func() { err = c.copy() })
	if err == nil || out.Len() != 0 {
		t.Errorf("copy of a missing object: %v, wrote %d bytes; want an error and nothing written", err, out.Len())
	}
}

// --version-id pins the HeadObject and every ranged GET of cat and cp ... - to the version.
func TestCopyS3ToStdoutVersion(t *testing.T) {
	big := pattern(7 << 20)
	stub := tarStub(map[string]tarObject{"big.bin": {body: big}}, 0)
	var mu sync.Mutex
	var unpinned []string
	pinning := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("versionId") != "v1" {
			mu.Lock()
			unpinned = append(unpinned, r.Method+" "+r.URL.String())
			mu.Unlock()
		}
		return stub(r)
	})
	sess := offlineSessionWith(t, pinning)
	if err := pinVersion(sess, "s3://bucket/big.bin", "v1", false, nil); err != nil {
		t.Fatal(err)
	}
	c, err := NewBucketCopier(false, "s3://bucket/big.bin", "-", 4, nil, sess, uploadTemplate(), "", false, false,
		withStreams())
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	c.stdout = &out
	waitOrFail(t, func() { err = c.copy() })
	if err != nil || !bytes.Equal(out.Bytes(), big) {
		t.Fatalf("copy: %v, %d bytes; want the object", err, out.Len())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(unpinned) > 0 {
		t.Errorf("not pinned to the version: %q", unpinned)
	}
}

// streamStub is an S3 that takes PutObject and multipart uploads, keeps the objects, and records what it was sent.
// An object that exists refuses a write with If-None-Match: * (412).
type streamStub struct {
	mu        sync.Mutex
	objects   map[string][]byte
	headers   map[string]http.Header // each object's write request headers: PutObject's or CreateMultipartUpload's
	parts     map[string]map[int][]byte
	partSizes []int
	aborted   int
	completed int
	puts      int
	creating  map[string]http.Header
}

func newStreamStub() *streamStub {
	return &streamStub{objects: map[string][]byte{}, headers: map[string]http.Header{},
		parts: map[string]map[int][]byte{}, creating: map[string]http.Header{}}
}

func (s *streamStub) Do(r *http.Request) (*http.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := strings.TrimPrefix(r.URL.Path, "/")
	q := r.URL.Query()
	body := func() ([]byte, error) {
		if r.Body == nil {
			return nil, nil
		}
		b, err := io.ReadAll(r.Body)
		if err == nil && strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
			b, err = decodeAWSChunked(b)
		}
		return b, err
	}
	status := func(code int, xml string) *http.Response {
		return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(xml))}
	}
	exists := func() bool { _, ok := s.objects[key]; return ok }
	conditionFails := func() bool { return r.Header.Get("If-None-Match") == "*" && exists() }
	switch {
	case key == "": // the bucket's checks
		return okResponse(`<ListBucketResult></ListBucketResult>`), nil
	case r.Method == http.MethodHead:
		if !exists() {
			return status(http.StatusNotFound, ""), nil
		}
		resp := objectResponse(len(s.objects[key]), strings.NewReader(""))
		resp.Header.Set("Last-Modified", "Tue, 01 Dec 2026 10:00:00 GMT")
		return resp, nil
	case r.Method == http.MethodPost && q.Has("uploads"):
		id := fmt.Sprintf("upload-%d", len(s.creating)+1)
		s.creating[id] = r.Header.Clone()
		s.parts[id] = map[int][]byte{}
		return okResponse(`<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>` + key +
			`</Key><UploadId>` + id + `</UploadId></InitiateMultipartUploadResult>`), nil
	case r.Method == http.MethodPut && q.Has("partNumber"):
		b, err := body()
		if err != nil {
			return nil, err
		}
		n, _ := strconv.Atoi(q.Get("partNumber"))
		s.parts[q.Get("uploadId")][n] = b
		s.partSizes = append(s.partSizes, len(b))
		resp := okResponse("")
		resp.Header.Set("ETag", fmt.Sprintf(`"part-%d"`, n))
		return resp, nil
	case r.Method == http.MethodPost && q.Has("uploadId"):
		if _, err := body(); err != nil {
			return nil, err
		}
		if conditionFails() {
			return status(http.StatusPreconditionFailed, "<Error><Code>PreconditionFailed</Code></Error>"), nil
		}
		id := q.Get("uploadId")
		var all []byte
		for i := 1; i <= len(s.parts[id]); i++ {
			all = append(all, s.parts[id][i]...)
		}
		s.objects[key], s.headers[key] = all, s.creating[id]
		s.completed++
		return okResponse(`<CompleteMultipartUploadResult><Key>` + key + `</Key><ETag>"done"</ETag></CompleteMultipartUploadResult>`), nil
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		s.aborted++
		return status(http.StatusNoContent, ""), nil
	case r.Method == http.MethodPut:
		b, err := body()
		if err != nil {
			return nil, err
		}
		if conditionFails() {
			return status(http.StatusPreconditionFailed, "<Error><Code>PreconditionFailed</Code></Error>"), nil
		}
		s.objects[key], s.headers[key] = b, r.Header.Clone()
		s.puts++
		return okResponse(""), nil
	}
	return status(http.StatusNotImplemented, "<Error><Code>NotImplemented</Code></Error>"), nil
}

// uploadStdin runs cp - s3://bucket/key with stdin, and returns its error.
func uploadStdin(t *testing.T, stub *streamStub, stdin io.Reader, rep reporter, opts ...copierOption) error {
	t.Helper()
	// 5 MiB parts, as tests of a few parts need, unless opts give other sizes.
	opts = append([]copierOption{withTransferSizes(transferSizes{part: 5 << 20})}, opts...)
	c := streamCopier(t, stub, "-", "s3://bucket/key", 8, rep, opts...)
	c.stdin = stdin
	var err error
	waitOrFail(t, func() { err = c.copy() })
	return err
}

// cp - uploads stdin: in one PutObject when it ends within the threshold, else in parts of --part-size, with the
// upload flags' headers, metadata and tags, and application/octet-stream without --content-type: with
// --no-guess-mime-type no Content-Type at all, in one PutObject or in parts, as a file's upload sends.
func TestCopyStdinToS3(t *testing.T) {
	for _, tt := range []struct {
		name      string
		body      []byte
		props     objectPropsFlags
		noGuess   bool // --no-guess-mime-type, and wantType "" means none is sent
		wantType  string
		wantParts int
	}{
		{name: "small", body: pattern(1000), wantType: stdinContentType},
		{name: "empty", body: []byte{}, wantType: stdinContentType},
		{name: "in parts", body: pattern(12<<20 + 7), wantType: stdinContentType, wantParts: 3},
		{name: "content type and metadata", body: pattern(6 << 20), wantParts: 2, wantType: "text/csv",
			props: testProps("text/csv", map[string]string{"owner": "s3kor"}, map[string]string{"t": "v"})},
		{name: "no guess", body: pattern(1000), noGuess: true},
		{name: "no guess in parts", body: pattern(12<<20 + 7), noGuess: true, wantParts: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stub := newStreamStub()
			rep := &recordingReporter{}
			var opts []copierOption
			if tt.props.contentType != nil {
				opts = append(opts, withObjectProps(tt.props))
			}
			if tt.noGuess {
				opts = append(opts, withObjectProps(props{noGuess: true}.flags()))
			}
			if err := uploadStdin(t, stub, bytes.NewReader(tt.body), rep, opts...); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(stub.objects["key"], tt.body) {
				t.Errorf("uploaded %d bytes, want stdin's %d", len(stub.objects["key"]), len(tt.body))
			}
			h := stub.headers["key"]
			if got, sent := h["Content-Type"]; h.Get("Content-Type") != tt.wantType || (tt.wantType == "" && sent) {
				t.Errorf("Content-Type %q (sent: %v), want %q", got, sent, tt.wantType)
			}
			// Removed before signing, as for a file's upload: SigV4 doesn't sign a header that isn't sent.
			if auth := h.Get("Authorization"); tt.wantType == "" && (!strings.Contains(auth, "SignedHeaders=") ||
				strings.Contains(strings.ToLower(auth), "content-type")) {
				t.Errorf("Authorization %q, want SignedHeaders without content-type", auth)
			}
			if tt.props.contentType != nil && (h.Get("X-Amz-Meta-Owner") != "s3kor" || h.Get("X-Amz-Tagging") != "t=v") {
				t.Errorf("headers %v, want the metadata and tags", h)
			}
			// The parts arrive in any order: the first, by number, is a whole part.
			if len(stub.partSizes) != tt.wantParts || (tt.wantParts > 0 && len(stub.parts["upload-1"][1]) != 5<<20) {
				t.Errorf("parts %v, want %d, the first of 5 MiB", stub.partSizes, tt.wantParts)
			}
			rep.check(t)
			if len(rep.events) != 1 || rep.events[0].op != opUpload || rep.events[0].src != "-" ||
				rep.events[0].bytes != int64(len(tt.body)) || rep.bytes != int64(len(tt.body)) {
				t.Errorf("events %+v, found %d bytes; want one upload from - of %d", rep.events, rep.bytes, len(tt.body))
			}
		})
	}
}

// testProps is objectPropsFlags with a Content-Type, metadata and tags, and nothing else.
func testProps(contentType string, metadata, tags map[string]string) objectPropsFlags {
	empty, no, directive := "", false, ""
	md, tg := keyValues(metadata), keyValues(tags)
	return objectPropsFlags{contentType: &contentType, noGuessMimeType: &no, cacheControl: &empty,
		contentEncoding: &empty, contentDisposition: &empty, expires: &empty, metadata: &md,
		metadataDirective: &directive, tags: &tg}
}

// errReader gives data, then fails.
type errReader struct {
	data *bytes.Reader
	err  error
}

func (r *errReader) Read(p []byte) (int, error) {
	if r.data.Len() == 0 {
		return 0, r.err
	}
	return r.data.Read(p)
}

// A stream that fails to read, or is over S3's 10,000 parts, aborts its multipart upload: nothing is left to pay for.
func TestCopyStdinToS3Aborts(t *testing.T) {
	t.Run("a failed read", func(t *testing.T) {
		stub := newStreamStub()
		err := uploadStdin(t, stub, &errReader{bytes.NewReader(pattern(11 << 20)), errors.New("broken pipe")}, nil)
		if err == nil || !strings.Contains(err.Error(), "broken pipe") || exitCode(err) != exitFailed {
			t.Errorf("error %v, want the read's (exit %d)", err, exitFailed)
		}
		if stub.aborted != 1 || stub.completed != 0 || len(stub.objects) != 0 {
			t.Errorf("aborted %d, completed %d, objects %d; want the upload aborted", stub.aborted, stub.completed,
				len(stub.objects))
		}
	})
	t.Run("too many parts", func(t *testing.T) {
		saved := uploadPartLimit
		defer func() { uploadPartLimit = saved }()
		uploadPartLimit = 2
		stub := newStreamStub()
		err := uploadStdin(t, stub, bytes.NewReader(pattern(12<<20)), nil)
		if err == nil || !strings.Contains(err.Error(), "larger --part-size") || !strings.Contains(err.Error(), "10MiB") {
			t.Errorf("error %v, want stdin over 2 parts of 5 MiB (10MiB) explained", err)
		}
		if stub.aborted != 1 || stub.completed != 0 {
			t.Errorf("aborted %d, completed %d; want the upload aborted", stub.aborted, stub.completed)
		}
	})
}

// blockingReader gives data, then blocks until released, as stdin does while its writer is still running.
type blockingReader struct {
	data    *bytes.Reader
	release chan struct{}
}

func (r *blockingReader) Read(p []byte) (int, error) {
	if r.data.Len() == 0 {
		<-r.release
		return 0, io.EOF
	}
	return r.data.Read(p)
}

// An interrupt (SIGINT, SIGTERM) aborts the upload, even while a read of stdin is waiting for input.
func TestCopyStdinToS3Interrupted(t *testing.T) {
	saved := streamContext
	defer func() { streamContext = saved }()
	ctx, cancel := context.WithCancel(context.Background())
	streamContext = func() (context.Context, context.CancelFunc) { return ctx, cancel }
	stub := newStreamStub()
	stdin := &blockingReader{data: bytes.NewReader(pattern(11 << 20)), release: make(chan struct{})}
	defer close(stdin.release)
	c := streamCopier(t, stub, "-", "s3://bucket/key", 8, nil, withTransferSizes(transferSizes{part: 5 << 20}))
	c.stdin = stdin
	done := make(chan error, 1)
	go func() { done <- c.copy() }()
	// Interrupt once the upload has begun: two parts read, the third waiting for input.
	waitOrFail(t, func() {
		for {
			stub.mu.Lock()
			n := len(stub.partSizes)
			stub.mu.Unlock()
			if n >= 2 {
				return
			}
			time.Sleep(time.Millisecond)
		}
	})
	cancel()
	var err error
	waitOrFail(t, func() { err = <-done })
	if err == nil || !strings.Contains(err.Error(), "interrupted") {
		t.Errorf("error %v, want interrupted", err)
	}
	stub.mu.Lock()
	defer stub.mu.Unlock()
	if stub.aborted != 1 || stub.completed != 0 || len(stub.objects) != 0 {
		t.Errorf("aborted %d, completed %d, objects %d; want the upload aborted", stub.aborted, stub.completed,
			len(stub.objects))
	}
}

// unreadable fails the test if it is read: a kept destination must not read stdin.
type unreadable struct{ t *testing.T }

func (u unreadable) Read([]byte) (int, error) {
	u.t.Error("stdin was read")
	return 0, io.EOF
}

// --no-clobber keeps a destination that exists without reading stdin, and one created since it looked through the
// conditional write (412), whether the stream went in one PutObject or in parts.
func TestCopyStdinToS3NoClobber(t *testing.T) {
	noClobber := withOverwrite(overwriteFlags{noClobber: aws.Bool(true), ifSizeDiffer: aws.Bool(false),
		ifSourceNewer: aws.Bool(false)})
	t.Run("exists", func(t *testing.T) {
		stub := newStreamStub()
		stub.objects["key"] = []byte("old")
		rep := &recordingReporter{}
		if err := uploadStdin(t, stub, unreadable{t}, rep, noClobber); err != nil {
			t.Fatal(err)
		}
		if string(stub.objects["key"]) != "old" || len(rep.events) != 1 || rep.events[0].op != opKept {
			t.Errorf("object %q, events %+v; want it kept", stub.objects["key"], rep.events)
		}
	})
	for _, size := range []int{1000, 11 << 20} {
		t.Run(fmt.Sprintf("created since, %d bytes", size), func(t *testing.T) {
			stub := newStreamStub()
			rep := &recordingReporter{}
			// Created after keepObject's HeadObject: the first read of stdin makes it.
			stdin := &creatingReader{r: bytes.NewReader(pattern(size)), create: func() {
				stub.mu.Lock()
				stub.objects["key"] = []byte("raced")
				stub.mu.Unlock()
			}}
			if err := uploadStdin(t, stub, stdin, rep, noClobber); err != nil {
				t.Fatal(err)
			}
			if string(stub.objects["key"]) != "raced" || len(rep.events) != 1 || rep.events[0].op != opKept {
				t.Errorf("object %q, events %+v; want it kept", stub.objects["key"], rep.events)
			}
			if size > 5<<20 && stub.aborted != 1 {
				t.Errorf("aborted %d, want the parts aborted", stub.aborted)
			}
		})
	}
}

// creatingReader calls create before its first read.
type creatingReader struct {
	r      io.Reader
	create func()
	once   sync.Once
}

func (c *creatingReader) Read(p []byte) (int, error) {
	c.once.Do(c.create)
	return c.r.Read(p)
}

// stdin's part size: 64 MiB by default, --part-size if given, grown to fit --expected-size in 10,000 parts.
func TestStdinPartSize(t *testing.T) {
	for _, tt := range []struct{ part, expected, want int64 }{
		{0, 0, 64 << 20},
		{5 << 20, 0, 5 << 20},
		{0, 200 << 30, (200<<30 + 9999) / 10000},       // 20.5 MiB parts fit 200 GiB
		{5 << 20, 200 << 30, (200<<30 + 9999) / 10000}, // 20.5 MiB parts
		{0, 5 << 40, (5<<40 + 9999) / 10000},           // 5 TiB: 525 MiB parts
		{0, 1000, 5 << 20},                             // never under S3's 5 MiB
		{64 << 20, 1000, 64 << 20},                     // nor under --part-size
	} {
		if got := stdinPartSize(tt.part, tt.expected); got != tt.want {
			t.Errorf("--part-size %d, --expected-size %d: %d, want %d", tt.part, tt.expected, got, tt.want)
		}
		if got := stdinPartSize(tt.part, tt.expected); tt.expected > 0 && got*uploadPartLimit < tt.expected {
			t.Errorf("--expected-size %d doesn't fit in %d parts of %d", tt.expected, uploadPartLimit, got)
		}
	}
}

// Without --part-size, stdin goes in 64 MiB parts; --expected-size grows them before the upload starts.
func TestCopyStdinToS3PartSizes(t *testing.T) {
	saved := uploadPartLimit
	defer func() { uploadPartLimit = saved }()
	uploadPartLimit = 2
	body := pattern(12<<20 + 7)
	for _, tt := range []struct {
		name      string
		opts      []copierOption
		wantParts []int
	}{
		{"default", []copierOption{withTransferSizes(transferSizes{})}, []int{len(body)}},
		{"expected size", []copierOption{withExpectedSize(int64(len(body)))}, []int{(len(body) + 1) / 2, len(body) / 2}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stub := newStreamStub()
			if err := uploadStdin(t, stub, bytes.NewReader(body), nil, tt.opts...); err != nil {
				t.Fatal(err)
			}
			var got []int
			for i := 1; i <= len(stub.parts["upload-1"]); i++ {
				got = append(got, len(stub.parts["upload-1"][i]))
			}
			if !slices.Equal(got, tt.wantParts) || !bytes.Equal(stub.objects["key"], body) {
				t.Errorf("parts %v, want %v, the object whole", got, tt.wantParts)
			}
		})
	}
}

// An S3KOR_OPT_* class for stdin follows --expected-size, not what the stream turns out to hold, in one PutObject or
// in parts. Any other class is sent as given.
func TestCopyStdinToS3StorageClass(t *testing.T) {
	small, large := pattern(1000), pattern(6<<20)
	for _, tt := range []struct {
		class    string
		expected int64
		body     []byte
		want     string
	}{
		{StorageClassOptimizeIA, 128<<10 + 1, small, "STANDARD_IA"},
		{StorageClassOptimizeIA, 80 << 30, large, "STANDARD_IA"},
		{StorageClassOptimizeGlacier, 12<<10 + 1, small, "GLACIER"},
		{StorageClassOptimizeDeepArchive, 4<<10 + 1, small, "DEEP_ARCHIVE"},
		{"ONEZONE_IA", 1000, small, "ONEZONE_IA"},
	} {
		t.Run(fmt.Sprintf("%s %d", tt.class, tt.expected), func(t *testing.T) {
			stub := newStreamStub()
			template := uploadTemplate()
			template.StorageClass = tmtypes.StorageClass(tt.class)
			c, err := NewBucketCopier(false, "-", "s3://bucket/key", 8, nil, offlineSessionWith(t, stub), template, "",
				false, false, withStreams(), withExpectedSize(tt.expected))
			if err != nil {
				t.Fatal(err)
			}
			c.stdin = bytes.NewReader(tt.body)
			waitOrFail(t, func() { err = c.copy() })
			if err != nil {
				t.Fatal(err)
			}
			if got := stub.headers["key"].Get("X-Amz-Storage-Class"); got != tt.want {
				t.Errorf("storage class %q, want %q", got, tt.want)
			}
			if inParts := len(tt.body) > len(small); (stub.completed == 1) != inParts || (stub.puts == 1) == inParts {
				t.Errorf("%d multipart uploads and %d PutObjects, want in parts: %v", stub.completed, stub.puts, inParts)
			}
			if !bytes.Equal(stub.objects["key"], tt.body) {
				t.Errorf("uploaded %d bytes, want stdin's %d", len(stub.objects["key"]), len(tt.body))
			}
		})
	}
}

// A signal s3kor's parent ignored (nohup's SIGHUP) stays ignored: an upload from stdin doesn't listen for it.
func TestStreamSignalsSkipIgnored(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no SIGHUP to ignore on Windows")
	}
	if signal.Ignored(syscall.SIGHUP) {
		t.Skip("SIGHUP is already ignored (run under nohup)")
	}
	signal.Ignore(syscall.SIGHUP)
	defer func() {
		// signal.Reset doesn't undo Ignore; Notify does, and Reset then gives back the default.
		signal.Notify(make(chan os.Signal, 1), syscall.SIGHUP)
		signal.Reset(syscall.SIGHUP)
	}()
	if slices.Contains(streamSignals(), os.Signal(syscall.SIGHUP)) {
		t.Error("SIGHUP is ignored: want it left out of streamSignals")
	}
	if !slices.Contains(streamSignals(), os.Interrupt) && !signal.Ignored(os.Interrupt) {
		t.Error("SIGINT isn't ignored: want it in streamSignals")
	}
}

// Without withStreams (mv, sync), - is a local file named -, never stdin.
func TestDashIsAFileWithoutStreams(t *testing.T) {
	_, err := NewBucketCopier(false, "-", "s3://bucket/key", 2, nil, offlineSessionWith(t, newStreamStub()),
		uploadTemplate(), "", false, false)
	if err == nil || !strings.Contains(err.Error(), "path - does not exist") {
		t.Fatalf("NewBucketCopier from - without withStreams: %v, want the missing file - refused", err)
	}
	c := streamCopier(t, newStreamStub(), "-", "s3://bucket/key", 2, nil)
	if c.stdin == nil {
		t.Error("with withStreams: want - read as stdin")
	}
}

// https://github.com/sethkor/s3kor/issues/159: cat takes its key as typed, ? included, with and without --version-id:
// it reads that one object (at that version), never the keys ? would match as a wildcard.
func TestCatTakesKeyAsTyped(t *testing.T) {
	path, version, force, concurrent := *catPath, *catVersionID, *catForce, *catConcurrent
	stdout := os.Stdout
	defer func() {
		*catPath, *catVersionID, *catForce, *catConcurrent = path, version, force, concurrent
		os.Stdout = stdout
	}()
	body := []byte("the key with a ?\n")
	stub := tarStub(map[string]tarObject{"what?.txt": {body: body}, "whatX.txt": {body: []byte("a wildcard's match\n")}}, 0)
	for _, v := range []string{"", "v1"} {
		var mu sync.Mutex
		var wrong []string
		recording := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			key := strings.TrimPrefix(r.URL.Path, "/")
			if key != "" && (key != "what?.txt" || r.URL.Query().Get("versionId") != v) {
				mu.Lock()
				wrong = append(wrong, r.Method+" "+r.URL.String())
				mu.Unlock()
			}
			return stub(r)
		})
		out, err := os.CreateTemp(t.TempDir(), "stdout")
		if err != nil {
			t.Fatal(err)
		}
		os.Stdout = out
		*catPath, *catVersionID, *catForce, *catConcurrent = "s3://bucket/what?.txt", v, true, 4
		waitOrFail(t, func() { err = runCat(offlineSessionWith(t, recording), nil) })
		os.Stdout = stdout
		if err != nil {
			t.Fatalf("cat --version-id %q: %v", v, err)
		}
		got, err := os.ReadFile(out.Name())
		if err != nil {
			t.Fatal(err)
		}
		_ = out.Close()
		mu.Lock()
		if !bytes.Equal(got, body) || len(wrong) > 0 {
			t.Errorf("cat --version-id %q: wrote %q, requests for another key or version %q; want what?.txt alone",
				v, got, wrong)
		}
		mu.Unlock()
	}
}
