//go:build awsintegration

package main

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/sethkor/s3kor/internal/stagingset"
)

// awsKMS is the bucket whose default encryption is SSE-KMS under aws/s3; every other bucket's is SSE-S3.
var awsKMS string

// kmsFiles writes a random file of 1 KiB, which s3kor uploads in one part, and one of awsMultiple bytes, in three.
func kmsFiles(t *testing.T) (small, large string) {
	t.Helper()
	body := make([]byte, awsMultiple)
	_, _ = rand.Read(body)
	dir := t.TempDir()
	small, large = filepath.Join(dir, "small.bin"), filepath.Join(dir, "large.bin")
	for name, b := range map[string][]byte{small: body[:1024], large: body} {
		if err := os.WriteFile(name, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return small, large
}

// TestAWSKMS: SSE-KMS under the account's AWS-managed key, aws/s3, which costs nothing a month: an upload in one part
// and in three, an S3 to S3 copy, and one over 5 GiB, in parts. Each is checked with a HEAD and read back. First
// --sse aws:kms alone, then --sse-kms-key-id alias/aws/s3, which must give the same key: in that order, since AWS may
// make the key on its first use, before which the alias might not resolve.
//
// The tests' role has no KMS permission, on purpose: the key's own policy lets the account's principals use it through
// S3. An AccessDenied here means it doesn't for this role.
func TestAWSKMS(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	small, large := kmsFiles(t)
	src := manifest(t)[stagingset.GoldenPrefix+"headers/logo.png"]

	var keyID string // the key --sse aws:kms alone gave; not printed below: its ARN holds the account ID
	checkKMS := func(t *testing.T, key string, inParts bool) awsHead {
		t.Helper()
		h := awsHeadObject(t, awsMain, key)
		if h.ServerSideEncryption != "aws:kms" || h.SSEKMSKeyId == "" {
			t.Fatalf("head: ServerSideEncryption %q (a key ID: %v), want aws:kms and its key", h.ServerSideEncryption,
				h.SSEKMSKeyId != "")
		}
		if keyID == "" {
			keyID = h.SSEKMSKeyId
		}
		if h.SSEKMSKeyId != keyID {
			t.Error("head: another KMS key than the first --sse aws:kms upload's, want aws/s3 for each")
		}
		if (partSuffix(h.ETag) != "") != inParts {
			t.Errorf("head: ETag %s, want in parts: %v", h.ETag, inParts)
		}
		return h
	}

	for _, f := range []struct {
		name string
		args []string
	}{
		{"sse", []string{"--sse", "aws:kms"}},
		{"key-id", []string{"--sse-kms-key-id", "alias/aws/s3"}},
	} {
		for _, c := range []struct {
			name, from, sum string
			inParts         bool
		}{
			{"upload", small, fileSum(t, small), false},
			{"multipart-upload", large, fileSum(t, large), true},
			{"copy", s3uri(awsMain, golden(src.Key)), src.SHA256, false},
		} {
			t.Run(f.name+" "+c.name, func(t *testing.T) {
				key := p + f.name + "/" + c.name
				s3korAWS(t, append(append([]string{"cp"}, f.args...), c.from, s3uri(awsMain, key))...)
				checkKMS(t, key, c.inParts)
				if sum := objectSum(t, awsMain, key); sum != c.sum {
					t.Errorf("SHA-256 %s, want %s", sum, c.sum)
				}
				down := filepath.Join(t.TempDir(), "down")
				s3korAWS(t, "cp", s3uri(awsMain, key), down)
				if sum := fileSum(t, down); sum != c.sum {
					t.Errorf("downloaded with s3kor: SHA-256 %s, want %s", sum, c.sum)
				}
			})
		}
	}

	// s3kor copies in parts only over 5 GiB, so this takes the 5.5 GiB object, as TestAWSBigCopy does: in-Region, and
	// removed at once. Read back only across one boundary between parts, at 5 GiB, since the whole would cost its transfer out.
	t.Run("sse multipart copy", func(t *testing.T) {
		key := p + "big/big.bin"
		s3korAWS(t, "cp", "--sse", "aws:kms", s3uri(awsStaging, stagingset.BigKey), s3uri(awsMain, key))
		h, want := checkKMS(t, key, true), manifest(t)[stagingset.BigKey].Size
		if parts := fmt.Sprintf("-%d", copyParts(want, DefaultCopyPartSize)); h.ContentLength != want || partSuffix(h.ETag) != parts {
			t.Errorf("copy: %d bytes, ETag %s; want %d bytes and %s", h.ContentLength, h.ETag, want, parts)
		}
		across := []string{"--range", "bytes=5368708608-5368709631"} // 512 bytes either side of 5 GiB
		if got, want := objectSum(t, awsMain, key, across...), objectSum(t, awsStaging, stagingset.BigKey, across...); got != want {
			t.Errorf("SHA-256 across two parts %s, want the source's %s", got, want)
		}
		s3korAWS(t, "rm", "-r", "--all-versions", s3uri(awsMain, p+"big/"))
	})
}

// TestAWSKMSBucketDefault: in a bucket that defaults to SSE-KMS, cp with neither --sse nor --sse-kms-key-id gives
// aws:kms under aws/s3, the bucket's own default, since s3kor then asks for no encryption
// (https://github.com/sethkor/s3kor/pull/373); and --sse AES256 still gives SSE-S3. Each for an upload in one part and
// in three, and an S3 to S3 copy of an SSE-S3 object. A copy in parts isn't tried here: it takes an object over 5 GiB.
//
// It fails, not skips, without the bucket, so a deleted bucket can't pass.
func TestAWSKMSBucketDefault(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	small, large := kmsFiles(t)
	src := manifest(t)[stagingset.GoldenPrefix+"headers/logo.png"]
	if h := awsHeadObject(t, awsMain, golden(src.Key)); h.ServerSideEncryption != "AES256" {
		t.Fatalf("the copy's source: ServerSideEncryption %q, want AES256, so that a copy keeping it would show",
			h.ServerSideEncryption)
	}
	// The aws/s3 key's ID, from --sse aws:kms with no key named. No message prints it, or another key's: its ARN holds
	// the account ID, and CI's logs are public.
	s3korAWS(t, "cp", "--sse", "aws:kms", small, s3uri(awsKMS, p+"aws-s3"))
	keyID := awsHeadObject(t, awsKMS, p+"aws-s3").SSEKMSKeyId
	if keyID == "" {
		t.Fatal("--sse aws:kms: head-object gives no key ID")
	}

	for _, f := range []struct {
		name          string
		args          []string
		want, wantKey string
	}{
		{"default", nil, "aws:kms", keyID},
		{"sse-AES256", []string{"--sse", "AES256"}, "AES256", ""},
	} {
		for _, c := range []struct {
			name, from, sum string
			inParts         bool
		}{
			{"upload", small, fileSum(t, small), false},
			{"multipart-upload", large, fileSum(t, large), true},
			{"copy", s3uri(awsMain, golden(src.Key)), src.SHA256, false},
		} {
			t.Run(f.name+" "+c.name, func(t *testing.T) {
				key := p + f.name + "/" + c.name
				s3korAWS(t, append(append([]string{"cp"}, f.args...), c.from, s3uri(awsKMS, key))...)
				h := awsHeadObject(t, awsKMS, key)
				if h.ServerSideEncryption != f.want || h.SSEKMSKeyId != f.wantKey {
					t.Errorf("aws s3api head-object: ServerSideEncryption %q (the key as expected: %v), want %s",
						h.ServerSideEncryption, h.SSEKMSKeyId == f.wantKey, f.want)
				}
				if (partSuffix(h.ETag) != "") != c.inParts {
					t.Errorf("ETag %s, want in parts: %v", h.ETag, c.inParts)
				}
				var got struct{ ServerSideEncryption string }
				if err := json.Unmarshal([]byte(s3korAWS(t, "head", s3uri(awsKMS, key)).stdout), &got); err != nil {
					t.Fatalf("s3kor head: %v", err)
				}
				if got.ServerSideEncryption != f.want {
					t.Errorf("s3kor head: ServerSideEncryption %q, want %s", got.ServerSideEncryption, f.want)
				}
				if sum := objectSum(t, awsKMS, key); sum != c.sum {
					t.Errorf("SHA-256 %s, want %s", sum, c.sum)
				}
			})
		}
	}
}
