package main

import (
	"errors"
	"io"
	"net/http"
	"net/url"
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
		{5 << 40, (5<<40 + maxParts - 1) / maxParts}, // 5 TiB, S3's largest object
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
