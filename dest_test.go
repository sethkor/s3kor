package main

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// sethkor/s3kor#56: both S3 to S3 paths, server-side and --dest-profile, build the destination key the same way.
func TestS3DestKey(t *testing.T) {
	tests := []struct {
		source, dest, key, want string
	}{
		{"/orig/", "/copy", "orig/a.txt", "copy/a.txt"},
		{"/orig/", "/copy/", "orig/sub/b.txt", "copy/sub/b.txt"},
		{"/orig", "/whole", "orig/a.txt", "whole/orig/a.txt"},
		{"/orig", "", "orig/a.txt", "orig/a.txt"},
		{"/orig", "/", "orig/a.txt", "orig/a.txt"},
		{"/orig/a.txt", "/", "orig/a.txt", "orig/a.txt"},
		{"/", "/copy", "orig/a.txt", "copy/orig/a.txt"},
		{"", "/copy", "orig/a.txt", "copy/orig/a.txt"}, // s3://bucket: once ignored the destination's path
		{"", "", "orig/a.txt", "orig/a.txt"},
	}
	for _, tt := range tests {
		cp := &BucketCopier{
			source: url.URL{Scheme: "s3", Host: "src", Path: tt.source},
			dest:   url.URL{Scheme: "s3", Host: "dst", Path: tt.dest},
		}
		if got := cp.s3DestKey(tt.key); got != tt.want {
			t.Errorf("source %q, dest %q, key %q: got %q, want %q", tt.source, tt.dest, tt.key, got, tt.want)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/143: without -r, one source names its copy unless the destination is a
// folder: an S3 key ending in /, a bucket, or a local path ending in a separator or that is an existing folder.
func TestSingleCopy(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "file.txt")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	symlinked := os.Symlink(dir, link) == nil // not every Windows account can make one
	s3 := func(path string) url.URL { return url.URL{Scheme: "s3", Host: "b", Path: path} }
	local := func(path string) url.URL { return url.URL{Path: path} }
	tests := []struct {
		name           string
		source, dest   url.URL
		many           bool
		single, toName bool
	}{
		{"key to key", s3("/x.txt"), s3("/y.txt"), false, true, true},
		{"key to its own key", s3("/x.txt"), s3("/x.txt"), false, true, true},
		{"key to a prefix", s3("/dir/x.txt"), s3("/p/"), false, true, false},
		{"key to the bucket", s3("/x.txt"), s3(""), false, true, false},
		{"key to the bucket's /", s3("/x.txt"), s3("/"), false, true, false},
		{"-r", s3("/x.txt"), s3("/y.txt"), true, false, false},
		{"bucket source", s3(""), s3("/y.txt"), false, false, false},
		{"prefix source", s3("/dir/"), s3("/y.txt"), false, false, false},
		{"upload to a key", local(file), s3("/y.txt"), false, true, true},
		{"upload to a prefix", local(file), s3("/p/"), false, true, false},
		{"download to a new file", s3("/x.txt"), local(filepath.Join(dir, "new.txt")), false, true, true},
		{"download to a new file in a new folder", s3("/x.txt"), local(filepath.Join(dir, "new", "x.txt")), false, true, true},
		{"download over a file", s3("/x.txt"), local(file), false, true, true},
		{"download into a folder", s3("/x.txt"), local(dir), false, true, false},
		{"download into .", s3("/x.txt"), local("."), false, true, false},
		{"download to a path ending in /", s3("/x.txt"), local(filepath.Join(dir, "new") + "/"), false, true, false},
		{"download to a path ending in the separator", s3("/x.txt"),
			local(filepath.Join(dir, "new") + string(filepath.Separator)), false, true, false},
	}
	if symlinked {
		tests = append(tests, struct {
			name           string
			source, dest   url.URL
			many           bool
			single, toName bool
		}{"download into a link to a folder", s3("/x.txt"), local(link), false, true, false})
	}
	for _, tt := range tests {
		single, toName := singleCopy(tt.source, tt.dest, tt.many)
		if single != tt.single || toName != tt.toName {
			t.Errorf("%s: single %v, toName %v; want %v, %v", tt.name, single, toName, tt.single, tt.toName)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/143: an S3 destination key for one source without -r, as aws s3 cp makes it.
// A key the source only prefixes (cp lists them when the destination is a folder) keeps the part after the source's
// folder.
func TestS3DestKeySingle(t *testing.T) {
	tests := []struct {
		source, dest, key, want string
	}{
		{"/x.txt", "/y.txt", "x.txt", "y.txt"},
		{"/dir/x.txt", "/y.txt", "dir/x.txt", "y.txt"},
		{"/dir/x.txt", "/other/y.txt", "dir/x.txt", "other/y.txt"},
		{"/x.txt", "/x.txt", "x.txt", "x.txt"}, // its own key: a restore with --version-id
		{"/x.txt", "/p/", "x.txt", "p/x.txt"},
		{"/orig/big.bin", "/p/", "orig/big.bin", "p/big.bin"},
		{"/orig/big.bin", "", "orig/big.bin", "big.bin"},
		{"/orig/big.bin", "/", "orig/big.bin", "big.bin"},
		{"/dir/x", "/p/", "dir/x.bak", "p/x.bak"},
		{"/dir/x", "/p/", "dir/x/y", "p/x/y"},
		{"//d/x.txt", "/p/", "/d/x.txt", "p/x.txt"}, // a key starting with / (s3://b//d/x.txt)
		{"//x.txt", "/y.txt", "/x.txt", "y.txt"},
	}
	for _, tt := range tests {
		cp := &BucketCopier{
			source: url.URL{Scheme: "s3", Host: "src", Path: tt.source},
			dest:   url.URL{Scheme: "s3", Host: "dst", Path: tt.dest},
		}
		cp.single, cp.toName = singleCopy(cp.source, cp.dest, false)
		if got := cp.s3DestKey(tt.key); got != tt.want {
			t.Errorf("source %q, dest %q, key %q: got %q, want %q", tt.source, tt.dest, tt.key, got, tt.want)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/143: a download of one key without -r writes the file the destination
// names, or goes into the destination folder under its name relative to the source's folder, never outside it.
func TestLocalDestSingle(t *testing.T) {
	dir := t.TempDir()
	newFile := filepath.Join(dir, "sub", "y.txt")
	tests := []struct {
		source, dest, key, want string // want "" means refused
	}{
		{"/dir/x.txt", newFile, "dir/x.txt", newFile},
		{"/dir/x.txt", dir, "dir/x.txt", filepath.Join(dir, "x.txt")},
		{"/x.txt", dir, "x.txt", filepath.Join(dir, "x.txt")},
		{"/dir/x", dir, "dir/x.bak", filepath.Join(dir, "x.bak")},
		{"/dir/x", dir, "dir/x/y", filepath.Join(dir, "x", "y")},
		{"/dir/x", dir, "dir/x/../../y", ""},
		{"//d/x.txt", dir, "/d/x.txt", filepath.Join(dir, "x.txt")}, // a key starting with /
	}
	for _, tt := range tests {
		cp := &BucketCopier{source: url.URL{Scheme: "s3", Host: "b", Path: tt.source}, dest: url.URL{Path: tt.dest}}
		cp.single, cp.toName = singleCopy(cp.source, cp.dest, false)
		got, err := cp.localDest(tt.key)
		if tt.want == "" {
			if err == nil {
				t.Errorf("source %q, key %q: %q, want refused", tt.source, tt.key, got)
			}
			continue
		}
		if err != nil || got != tt.want {
			t.Errorf("source %q, dest %q, key %q: %q, %v; want %q", tt.source, tt.dest, tt.key, got, err, tt.want)
		}
	}
}

// A download that isn't of one key goes under the destination folder by the rule an S3 to S3 copy does (s3DestKey): from a
// source that ends in /, its key below that; from any other, its whole key. So an upload and a download round-trip
// (https://github.com/sethkor/s3kor/issues/391). A key that isn't below the source's folder once cleaned is refused.
func TestLocalDestRelative(t *testing.T) {
	for _, tt := range []struct {
		source, key, want string // want "" means refused
	}{
		{"/p/", "p/a", "a"},
		{"/p/", "p/sub/a", "sub/a"},
		{"/p/", "p//a", "a"},
		{"/p/", "p/", "."}, // the folder's own marker
		{"/p/", "p/../a", ""},
		{"/p/q/", "p/q/a", "a"},
		{"//p/", "/p/a", "a"}, // a key starting with /
		{"/p", "p/a", "p/a"},
		{"/p", "px", "px"},
		{"", "p/a", "p/a"},
		{"/", "p/a", "p/a"},
	} {
		for _, recursive := range []bool{true, false} {
			if !recursive && tt.source == "/p" { // one key
				continue
			}
			local := &BucketCopier{source: url.URL{Scheme: "s3", Host: "b", Path: tt.source}, dest: url.URL{Path: filepath.Join("out", "dir")},
				recursive: recursive}
			got, err := local.localDest(tt.key)
			if tt.want == "" {
				if err == nil {
					t.Errorf("source %q, key %q: %q, want refused", tt.source, tt.key, got)
				}
				continue
			}
			if want := filepath.Join("out", "dir", filepath.FromSlash(tt.want)); err != nil || got != want {
				t.Errorf("source %q, key %q: %q, %v; want %q", tt.source, tt.key, got, err, want)
			}
			remote := &BucketCopier{source: local.source, dest: url.URL{Scheme: "s3", Host: "d"}}
			if want := remote.s3DestKey(tt.key); tt.want != "." && want != tt.want {
				t.Errorf("source %q, key %q: S3 to S3 copies it to %q, a download to %q", tt.source, tt.key, want, tt.want)
			}
		}
	}
}

// cp -r of a folder downloads what is under it, --no-clobber looks there, and of two keys that go to one file there the
// clean one gets it. sync keeps the whole keys, as compare and --delete take them.
func TestDownloadBelowSourceFolder(t *testing.T) {
	for run, want := range map[string][]string{"cp -r": {"a", "sub/b"}, "sync": {"p/a", "p/sub/b"}} {
		stub := newClaimStub("p/a", "p/sub//b", "p/sub/b", "px")
		dest := t.TempDir()
		rec, err := claimRun(t, run, "s3://bucket/p/", dest, stub)
		oneRefused(t, run, rec, err, "p/sub/b", "p/sub//b")
		var got []string
		_ = filepath.WalkDir(dest, func(path string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				rel, _ := filepath.Rel(dest, path)
				got = append(got, filepath.ToSlash(rel))
			}
			return err
		})
		if !slices.Equal(got, want) {
			t.Errorf("%s: %q, want %q", run, got, want)
		}
		if b, err := os.ReadFile(filepath.Join(dest, filepath.FromSlash(want[1]))); err != nil || string(b) != stub.keyByte("p/sub/b") {
			t.Errorf("%s: %s has %q (%v), want p/sub/b's", run, want[1], b, err)
		}
	}
	dest := t.TempDir()
	writeTree(t, dest, []string{"a"})
	rec, err := claimRun(t, "cp -r", "s3://bucket/p/", dest, newClaimStub("p/a", "p/c"), func(cp *BucketCopier) error {
		cp.overwrite.noClobber = true
		return nil
	})
	if err != nil || len(rec.events) != 2 || !slices.ContainsFunc(rec.events, func(ev objectEvent) bool {
		return ev.op == opKept && ev.src == "s3://bucket/p/a"
	}) {
		t.Errorf("--no-clobber: %v, events %+v; want p/a kept", err, rec.events)
	}
}

// A --dest-profile session takes neither --custom-endpoint-url nor --region: the profile's own config decides where
// its requests go (the owner's decision on sethkor/s3kor#56).
func TestDestinationSessionIgnoresCustomEndpoint(t *testing.T) {
	destProfileEnv(t)
	endpoint, region := "http://127.0.0.1:8333", "eu-west-1"
	savedEndpoint, savedRegion := pCustomEndpointURL, pRegion
	pCustomEndpointURL, pRegion = &endpoint, &region
	t.Cleanup(func() { pCustomEndpointURL, pRegion = savedEndpoint, savedRegion })

	sess, err := destinationSession(offlineSession(t), "other", false, true)
	if err != nil {
		t.Fatalf("destinationSession: %v", err)
	}
	opts := sess.s3Client().Options()
	if opts.BaseEndpoint != nil {
		t.Errorf("endpoint %q, want none", *opts.BaseEndpoint)
	}
	if opts.UsePathStyle {
		t.Error("path-style addressing is on")
	}
	if opts.Region != "us-west-2" {
		t.Errorf("region %q, want the profile's us-west-2", opts.Region)
	}
}

// A --dest-profile whose config has an endpoint_url uses it, path-style, with the profile's region, or
// customEndpointRegion without one.
func TestDestinationSessionProfileEndpoint(t *testing.T) {
	const endpoint = "http://127.0.0.1:8333"
	for _, tt := range []struct{ profileConfig, wantRegion string }{
		{"region = us-west-2\nendpoint_url = " + endpoint + "\n", "us-west-2"},
		{"endpoint_url = " + endpoint + "\n", customEndpointRegion},
	} {
		destProfileEnvWith(t, tt.profileConfig)
		sess, err := destinationSession(offlineSession(t), "other", false, true)
		if err != nil {
			t.Fatalf("%q: destinationSession: %v", tt.profileConfig, err)
		}
		opts := sess.s3Client().Options()
		if got := aws.ToString(opts.BaseEndpoint); got != endpoint {
			t.Errorf("%q: endpoint %q, want %q", tt.profileConfig, got, endpoint)
		}
		if !opts.UsePathStyle {
			t.Errorf("%q: path-style addressing is off", tt.profileConfig)
		}
		if opts.Region != tt.wantRegion {
			t.Errorf("%q: region %q, want %q", tt.profileConfig, opts.Region, tt.wantRegion)
		}
	}
}

func TestPartSize(t *testing.T) {
	tests := []struct{ size, want int64 }{
		{transferPartSize + 1, transferPartSize},
		{transferPartSize * maxParts, transferPartSize},
		{transferPartSize*maxParts + 1, transferPartSize + 1},
		{5 << 40, (5<<40 + maxParts - 1) / maxParts}, // 5 TiB
	}
	for _, tt := range tests {
		got := (transferSizes{}).remotePartSize(tt.size)
		if got != tt.want {
			t.Errorf("remotePartSize(%d) = %d, want %d", tt.size, got, tt.want)
		}
		if parts := (tt.size + got - 1) / got; parts > maxParts {
			t.Errorf("remotePartSize(%d) = %d: %d parts, over %d", tt.size, got, parts, maxParts)
		}
	}
}

// An object of up to one part is copied to the destination profile's bucket with one plain GetObject, no Range, pinned
// to the listed ETag, with checksum validation on, and its headers carried over; a body that fails part way is read
// again from the start, so the upload holds exactly one copy (https://github.com/sethkor/s3kor/issues/87).
func TestCopySingleOperationWithDestinationProfileGetsWhole(t *testing.T) {
	const data = "0123456789"
	var mu sync.Mutex
	var gets []http.Header
	var put string
	var putHeaders http.Header
	var errs []string
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			gets = append(gets, r.Header.Clone())
			var body io.Reader = strings.NewReader(data)
			if len(gets) == 1 {
				body = failingBody{strings.NewReader(data[:4])}
			}
			resp := objectResponse(len(data), body)
			resp.Header.Set("Content-Type", "text/plain")
			resp.Header.Set("X-Amz-Meta-Colour", "blue")
			return resp, nil
		case http.MethodPut:
			b, err := io.ReadAll(r.Body)
			if err == nil && strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
				b, err = decodeAWSChunked(b)
			}
			if err != nil {
				errs = append(errs, err.Error())
			}
			put, putHeaders = string(b), r.Header.Clone()
			return okResponse(""), nil
		}
		errs = append(errs, "unexpected "+r.Method+" "+r.URL.String())
		return nil, errors.New("unexpected request")
	})
	svc := offlineSessionWith(t, client).s3Client()
	template := uploadTemplate()
	template.Bucket = aws.String("dst") // as NewBucketCopier sets it
	cp := &BucketCopier{
		source:        url.URL{Scheme: "s3", Host: "src", Path: "/"},
		dest:          url.URL{Scheme: "s3", Host: "dst", Path: "/"},
		rep:           silentReporter{},
		svc:           svc,
		destSvc:       svc,
		uploadManager: newTransferManager(svc, transferSizes{}),
		template:      template,
		errors:        make(chan copyError, 1),
	}
	newRemoteCopier(cp).copySingleOperationWithDestinationProfile(
		types.Object{Key: aws.String("obj"), Size: aws.Int64(int64(len(data))), ETag: aws.String(`"listed"`)})

	select {
	case err := <-cp.errors:
		t.Fatal(err)
	default:
	}
	mu.Lock()
	defer mu.Unlock()
	for _, e := range errs {
		t.Error(e)
	}
	if len(gets) != 2 {
		t.Fatalf("%d GetObjects, want 2 (one broken body, then a good one)", len(gets))
	}
	for i, h := range gets {
		if h.Get("Range") != "" || h.Get("If-Match") != `"listed"` || h.Get("X-Amz-Checksum-Mode") != "ENABLED" {
			t.Errorf("GetObject %d: Range %q, If-Match %q, checksum mode %q; want none, the listed ETag, ENABLED",
				i, h.Get("Range"), h.Get("If-Match"), h.Get("X-Amz-Checksum-Mode"))
		}
	}
	if put != data {
		t.Errorf("uploaded %q, want %q", put, data)
	}
	if putHeaders.Get("Content-Type") != "text/plain" || putHeaders.Get("X-Amz-Meta-Colour") != "blue" {
		t.Errorf("upload headers Content-Type %q, x-amz-meta-colour %q; want the source's",
			putHeaders.Get("Content-Type"), putHeaders.Get("X-Amz-Meta-Colour"))
	}
}

// A --dest-profile copy (remoteCopy: download, then upload) under --skip-archived skips an archived source, of one
// part (copySingleOperationWithDestinationProfile) or in parts (copyParts), and the skip names it,
// s3://bucket/cold: the upload's input names only the destination (https://github.com/sethkor/s3kor/issues/225).
func TestDestProfileSkipsArchived(t *testing.T) {
	for _, size := range []int64{50, transferPartSize + 1} {
		var mu sync.Mutex
		var deleted []string
		var aborted bool
		stub := archivedStub(map[string]int64{"cold": size}, &deleted, &mu)
		client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodPost && q.Has("uploads"):
				return okResponse(`<InitiateMultipartUploadResult><Bucket>dest</Bucket><Key>cold</Key>` +
					`<UploadId>u</UploadId></InitiateMultipartUploadResult>`), nil
			case r.Method == http.MethodDelete && q.Get("uploadId") == "u":
				mu.Lock()
				aborted = true
				mu.Unlock()
				resp := okResponse("")
				resp.StatusCode = http.StatusNoContent
				return resp, nil
			}
			return stub(r)
		})
		rec := &recordingReporter{}
		cp, err := NewBucketCopier(false, "s3://bucket/", "s3://dest/", 2, rec, offlineSessionWith(t, client),
			uploadTemplate(), "", true, false, withSkipArchived(true))
		if err != nil {
			t.Fatal(err)
		}
		cp.serverSide = false // as --dest-profile sets it: the destination's credentials can't read the source
		if err = cp.copy(); err != nil {
			t.Errorf("%d bytes: %v, want no error", size, err)
		}
		rec.check(t)
		if len(rec.failures) != 0 {
			t.Errorf("%d bytes: failures %v, want none", size, rec.failures)
		}
		var skipped bool
		for _, ev := range rec.events {
			if ev.op == opSkip && ev.reason == reasonArchived && ev.src == "s3://bucket/cold" &&
				ev.storageClass == "DEEP_ARCHIVE" && ev.bytes == size {
				skipped = true
			}
		}
		if !skipped || len(rec.events) != 1 {
			t.Errorf("%d bytes: events %+v, want only an archived skip of s3://bucket/cold, with its size", size, rec.events)
		}
		mu.Lock()
		if size > transferPartSize && !aborted {
			t.Errorf("%d bytes: the multipart upload wasn't aborted", size)
		}
		mu.Unlock()
	}
}
