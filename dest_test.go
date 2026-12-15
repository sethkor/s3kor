package main

import (
	"net/url"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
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
		{chunkSize + 1, chunkSize},
		{chunkSize * maxParts, chunkSize},
		{chunkSize*maxParts + 1, chunkSize + 1},
		{5 << 40, (5<<40 + maxParts - 1) / maxParts}, // 5 TiB, S3's largest object
	}
	for _, tt := range tests {
		got := partSize(tt.size)
		if got != tt.want {
			t.Errorf("partSize(%d) = %d, want %d", tt.size, got, tt.want)
		}
		if parts := (tt.size + got - 1) / got; parts > maxParts {
			t.Errorf("partSize(%d) = %d: %d parts, over %d", tt.size, got, parts, maxParts)
		}
	}
}
