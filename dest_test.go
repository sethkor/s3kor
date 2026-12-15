package main

import (
	"net/url"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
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
		{"", "/ignored", "orig/a.txt", "orig/a.txt"}, // s3://bucket with no path: keys as they are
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

// sethkor/s3kor#56: a --dest-profile session keeps --custom-endpoint-url and path-style addressing.
func TestDestinationSessionKeepsCustomEndpoint(t *testing.T) {
	destProfileEnv(t)
	endpoint, region := "http://127.0.0.1:8333", ""
	savedEndpoint, savedRegion := pCustomEndpointURL, pRegion
	pCustomEndpointURL, pRegion = &endpoint, &region
	t.Cleanup(func() { pCustomEndpointURL, pRegion = savedEndpoint, savedRegion })

	sess, err := destinationSession(offlineSession(t), "other", false, true)
	if err != nil {
		t.Fatalf("destinationSession: %v", err)
	}
	if got := aws.StringValue(sess.Config.Endpoint); got != endpoint {
		t.Errorf("endpoint %q, want %q", got, endpoint)
	}
	if !aws.BoolValue(sess.Config.S3ForcePathStyle) {
		t.Error("path-style addressing is off")
	}
	if got := aws.StringValue(sess.Config.Region); got != "us-west-2" {
		t.Errorf("region %q, want the profile's us-west-2", got)
	}

	region = "eu-west-1"
	if sess, err = destinationSession(offlineSession(t), "other", false, true); err != nil {
		t.Fatalf("destinationSession: %v", err)
	}
	if got := aws.StringValue(sess.Config.Region); got != region {
		t.Errorf("region %q, want --region's %q", got, region)
	}
}
