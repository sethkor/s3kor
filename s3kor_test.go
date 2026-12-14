package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/s3/s3manager"
)

func TestOptimizedStorageClass(t *testing.T) {
	tests := []struct {
		class string
		size  int64
		want  string
	}{
		{StorageClassOptimizeIA, StorageClassOptimizeIASize, s3.StorageClassStandard},
		{StorageClassOptimizeIA, StorageClassOptimizeIASize + 1, s3.StorageClassStandardIa},
		{StorageClassOptimizeGlacier, StorageClassOptimizeGlacierSize, s3.StorageClassStandard},
		{StorageClassOptimizeGlacier, StorageClassOptimizeGlacierSize + 1, s3.StorageClassGlacier},
		{StorageClassOptimizeDeepArchive, StorageClassOptimizeDeepArchiveSize, s3.StorageClassStandard},
		{StorageClassOptimizeDeepArchive, StorageClassOptimizeDeepArchiveSize + 1, s3.StorageClassDeepArchive},
		{s3.StorageClassStandard, 1 << 30, s3.StorageClassStandard},
	}
	for _, tt := range tests {
		if got := optimizedStorageClass(tt.class, tt.size); got != tt.want {
			t.Errorf("optimizedStorageClass(%q, %d) = %q, want %q", tt.class, tt.size, got, tt.want)
		}
	}
}

// offlineSession has a region and static credentials, so building a copier or syncer makes no AWS calls.
func offlineSession(t *testing.T) *session.Session {
	t.Helper()
	sess, err := session.NewSession(&aws.Config{
		Region:      aws.String("us-east-1"),
		Credentials: credentials.NewStaticCredentials("AKID", "SECRET", ""),
	})
	if err != nil {
		t.Fatal(err)
	}
	return sess
}

func uploadTemplate() s3manager.UploadInput {
	return s3manager.UploadInput{
		ACL:                  aws.String(s3.ObjectCannedACLPrivate),
		StorageClass:         aws.String(s3.StorageClassStandard),
		ServerSideEncryption: aws.String("AES256"),
	}
}

func TestNewSyncRejectsLocalToLocal(t *testing.T) {
	dir := t.TempDir()
	if _, err := NewSync(false, dir, dir, 2, true, offlineSession(t), uploadTemplate(), "", false); err == nil {
		t.Fatal("NewSync with two local paths: want an error, got nil")
	}
}

// Issue #21: syncing a bucket to a local directory that doesn't exist panicked with a nil pointer dereference.
func TestNewSyncCreatesMissingLocalDestination(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "not", "there", "yet")
	sy, err := NewSync(false, "s3://bucket/prefix", dest, 2, true, offlineSession(t), uploadTemplate(), "", false)
	if err != nil {
		t.Fatalf("NewSync: %v", err)
	}
	if sy == nil {
		t.Fatal("NewSync returned a nil syncer")
	}
	if info, err := os.Stat(dest); err != nil || !info.IsDir() {
		t.Fatalf("destination directory was not created: %v", err)
	}
}

func TestNewBucketCopierRejectsMissingLocalSource(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := NewBucketCopier(false, missing, "s3://bucket/key", 2, true, offlineSession(t), uploadTemplate(), "", false, false); err == nil {
		t.Fatal("NewBucketCopier with a missing local source: want an error, got nil")
	}
}

func TestParseLocation(t *testing.T) {
	tests := []struct {
		in, scheme, host, path string
	}{
		{"s3://bucket/some/key", "s3", "bucket", "/some/key"},
		{"S3://bucket", "s3", "bucket", ""},
		{`C:\Users\me\data`, "", "", `C:\Users\me\data`},
		{"/tmp/data dir/file#1?.txt", "", "", "/tmp/data dir/file#1?.txt"},
		{"relative/dir/", "", "", "relative/dir/"},
	}
	for _, tt := range tests {
		u, err := parseLocation(tt.in)
		if err != nil {
			t.Fatalf("parseLocation(%q): %v", tt.in, err)
		}
		if u.Scheme != tt.scheme || u.Host != tt.host || u.Path != tt.path {
			t.Errorf("parseLocation(%q) = scheme %q host %q path %q, want %q %q %q",
				tt.in, u.Scheme, u.Host, u.Path, tt.scheme, tt.host, tt.path)
		}
	}
}
