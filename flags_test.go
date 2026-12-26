package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// sethkor/s3kor#59: --sse-kms-key-id once went into ServerSideEncryption instead of aws:kms plus the key.
func TestFlagsUploadTemplate(t *testing.T) {
	t.Run("kms key", func(t *testing.T) {
		in := flagsUploadTemplate("private", "STANDARD_IA", "AES256", "alias/mine")
		if in.ServerSideEncryption != tmtypes.ServerSideEncryptionAwsKms {
			t.Errorf("ServerSideEncryption %q, want aws:kms", in.ServerSideEncryption)
		}
		if got := aws.ToString(in.SSEKMSKeyID); got != "alias/mine" {
			t.Errorf("SSEKMSKeyID %q, want alias/mine", got)
		}
		if in.ACL != tmtypes.ObjectCannedACLPrivate || in.StorageClass != tmtypes.StorageClassStandardIa {
			t.Errorf("ACL %q, StorageClass %q", in.ACL, in.StorageClass)
		}
	})
	t.Run("no flags", func(t *testing.T) {
		in := flagsUploadTemplate("", "STANDARD", "", "")
		if in.ACL != "" || in.ServerSideEncryption != "" || in.SSEKMSKeyID != nil {
			t.Errorf("ACL %q, ServerSideEncryption %q, SSEKMSKeyID %v; want none", in.ACL, in.ServerSideEncryption, in.SSEKMSKeyID)
		}
	})
	t.Run("no kms key", func(t *testing.T) {
		in := flagsUploadTemplate("private", "STANDARD", "AES256", "")
		if in.ServerSideEncryption != tmtypes.ServerSideEncryptionAes256 || in.SSEKMSKeyID != nil {
			t.Errorf("ServerSideEncryption %q, SSEKMSKeyID %v; want AES256 and none", in.ServerSideEncryption, in.SSEKMSKeyID)
		}
	})
}

func kmsTemplate() transfermanager.UploadObjectInput {
	return flagsUploadTemplate("bucket-owner-full-control", "GLACIER", "AES256", "key-id")
}

// sethkor/s3kor#59: a same-credential S3 to S3 copy once dropped --storage-class and the KMS key.
func TestCopyObjectTemplate(t *testing.T) {
	in := copyObjectTemplate(kmsTemplate(), "dest")
	if aws.ToString(in.Bucket) != "dest" {
		t.Errorf("Bucket %q, want dest", aws.ToString(in.Bucket))
	}
	if in.StorageClass != types.StorageClassGlacier {
		t.Errorf("StorageClass %q, want GLACIER", in.StorageClass)
	}
	if in.ACL != types.ObjectCannedACLBucketOwnerFullControl {
		t.Errorf("ACL %q", in.ACL)
	}
	if in.ServerSideEncryption != types.ServerSideEncryptionAwsKms || aws.ToString(in.SSEKMSKeyId) != "key-id" {
		t.Errorf("ServerSideEncryption %q, SSEKMSKeyId %q", in.ServerSideEncryption, aws.ToString(in.SSEKMSKeyId))
	}
}

// sethkor/s3kor#59: the --dest-profile multipart upload once took the source object's storage class and no flags.
func TestMultipartUploadTemplate(t *testing.T) {
	in := multipartUploadTemplate(kmsTemplate())
	if in.StorageClass != types.StorageClassGlacier {
		t.Errorf("StorageClass %q, want GLACIER", in.StorageClass)
	}
	if in.ACL != types.ObjectCannedACLBucketOwnerFullControl {
		t.Errorf("ACL %q", in.ACL)
	}
	if in.ServerSideEncryption != types.ServerSideEncryptionAwsKms || aws.ToString(in.SSEKMSKeyId) != "key-id" {
		t.Errorf("ServerSideEncryption %q, SSEKMSKeyId %q", in.ServerSideEncryption, aws.ToString(in.SSEKMSKeyId))
	}
}

func TestCopyParts(t *testing.T) {
	for _, tt := range []struct{ size, part, want int64 }{
		{10, 5, 2}, // an exact multiple once got an empty third part
		{11, 5, 3},
		{4, 5, 1},
		{5, 5, 1},
	} {
		if got := copyParts(tt.size, tt.part); got != tt.want {
			t.Errorf("copyParts(%d, %d) = %d, want %d", tt.size, tt.part, got, tt.want)
		}
	}
}

// stubCopyClient answers a multipart copy and records what it was asked.
type stubCopyClient struct {
	size int64
	meta objectHeaders // the source object's, as HeadObject returns them

	mu      sync.Mutex
	head    *s3.HeadObjectInput
	create  *s3.CreateMultipartUploadInput
	ranges  []string
	ifMatch []string
	tagged  *s3.GetObjectTaggingInput
}

func (s *stubCopyClient) HeadObject(_ context.Context, in *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	s.head = in
	return &s3.HeadObjectOutput{
		ContentLength: aws.Int64(s.size),
		Metadata:      s.meta.Metadata,
		ContentType:   s.meta.ContentType,
		CacheControl:  s.meta.CacheControl,
		ETag:          aws.String(`"v1"`),
		TagCount:      aws.Int32(1),
	}, nil
}

func (s *stubCopyClient) CreateMultipartUpload(_ context.Context, in *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	s.create = in
	return &s3.CreateMultipartUploadOutput{UploadId: aws.String("up")}, nil
}

func (s *stubCopyClient) UploadPartCopy(_ context.Context, in *s3.UploadPartCopyInput, _ ...func(*s3.Options)) (*s3.UploadPartCopyOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ranges = append(s.ranges, aws.ToString(in.CopySourceRange))
	s.ifMatch = append(s.ifMatch, aws.ToString(in.CopySourceIfMatch))
	return &s3.UploadPartCopyOutput{CopyPartResult: &types.CopyPartResult{ETag: aws.String(fmt.Sprint(*in.PartNumber))}}, nil
}

func (s *stubCopyClient) CompleteMultipartUpload(context.Context, *s3.CompleteMultipartUploadInput, ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	return &s3.CompleteMultipartUploadOutput{}, nil
}

func (s *stubCopyClient) AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	return &s3.AbortMultipartUploadOutput{}, nil
}

func (s *stubCopyClient) GetObjectTagging(_ context.Context, in *s3.GetObjectTaggingInput, _ ...func(*s3.Options)) (*s3.GetObjectTaggingOutput, error) {
	s.tagged = in
	return &s3.GetObjectTaggingOutput{TagSet: []types.Tag{{Key: aws.String("team"), Value: aws.String("a")}}}, nil
}

// sethkor/s3kor#196: across Regions, a multipart copy reads the source object (HEAD, tags) through the source
// bucket's client and sends the copy itself (create, parts, complete) through the destination's.
func TestMultipartCopySourceAndDestinationClients(t *testing.T) {
	const part = MinCopyPartSize + 1
	src, dst := &stubCopyClient{size: 2 * part}, &stubCopyClient{size: 2 * part}
	in := copyObjectTemplate(kmsTemplate(), "dest")
	in.Key = aws.String("copy/big.bin")
	c := NewCopyerWithClient(dst, func(c *Copyer) { c.PartSize = part; c.SourceS3 = src })
	if _, err := c.Copy(&MultiCopyInput{Input: &in, Bucket: aws.String("src"), Key: aws.String("orig/big.bin")}); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if src.head == nil || src.tagged == nil {
		t.Errorf("source client: HEAD %v, tagging %v; want both", src.head != nil, src.tagged != nil)
	}
	if dst.head != nil || dst.tagged != nil {
		t.Error("the destination client was asked about the source object")
	}
	if dst.create == nil || len(dst.ranges) != 2 {
		t.Errorf("destination client: create %v, %d parts; want the upload and 2 parts", dst.create != nil, len(dst.ranges))
	}
	if src.create != nil || len(src.ranges) != 0 {
		t.Error("the source client was sent the copy")
	}
}

// sethkor/s3kor#59: the multipart server-side copy once headed the destination key in the source bucket, asked for
// one part too many when the size was a whole number of parts, and made its first part one byte too long.
func TestMultipartCopyHeadsSourceAndCountsParts(t *testing.T) {
	const part = MinCopyPartSize + 1
	t.Run("one byte over a part", func(t *testing.T) {
		stub := &stubCopyClient{size: part + 1}
		in := copyObjectTemplate(kmsTemplate(), "dest")
		in.Key = aws.String("copy/big.bin")
		c := NewCopyerWithClient(stub, func(c *Copyer) { c.PartSize = part })
		if _, err := c.Copy(&MultiCopyInput{Input: &in, Bucket: aws.String("src"), Key: aws.String("orig/big.bin")}); err != nil {
			t.Fatalf("Copy: %v", err)
		}
		slices.Sort(stub.ranges)
		want := []string{fmt.Sprintf("bytes=0-%d", part-1), fmt.Sprintf("bytes=%d-%d", part, part)}
		if !slices.Equal(stub.ranges, want) {
			t.Errorf("ranges %q, want %q", stub.ranges, want)
		}
	})
	stub := &stubCopyClient{size: 2 * part, meta: objectHeaders{
		Metadata:     map[string]string{"owner": "me"},
		ContentType:  aws.String("image/png"),
		CacheControl: aws.String("max-age=60"),
	}}
	in := copyObjectTemplate(kmsTemplate(), "dest")
	in.Key = aws.String("copy/big.bin")
	in.CopySource = aws.String("src%2Forig%2Fbig.bin")
	in.CopySourceIfMatch = aws.String(`"v1"`) // the listed ETag
	c := NewCopyerWithClient(stub, func(c *Copyer) { c.PartSize = part })
	if _, err := c.Copy(&MultiCopyInput{Input: &in, Bucket: aws.String("src"), Key: aws.String("orig/big.bin")}); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if got := aws.ToString(stub.head.IfMatch); got != `"v1"` {
		t.Errorf("HeadObject IfMatch %q, want the listed ETag", got)
	}
	if got := aws.ToString(stub.head.Bucket) + "/" + aws.ToString(stub.head.Key); got != "src/orig/big.bin" {
		t.Errorf("headed %s, want the source src/orig/big.bin", got)
	}
	slices.Sort(stub.ranges)
	want := []string{fmt.Sprintf("bytes=0-%d", part-1), fmt.Sprintf("bytes=%d-%d", part, 2*part-1)}
	if !slices.Equal(stub.ranges, want) {
		t.Errorf("ranges %q, want %q", stub.ranges, want)
	}
	// sethkor/s3kor#64: the source's tags reach the new object, and every part comes from the headed version.
	if got := aws.ToString(stub.tagged.Bucket) + "/" + aws.ToString(stub.tagged.Key); got != "src/orig/big.bin" {
		t.Errorf("read the tags of %s, want the source src/orig/big.bin", got)
	}
	if got := aws.ToString(stub.create.Tagging); got != "team=a" {
		t.Errorf("CreateMultipartUpload Tagging %q, want team=a", got)
	}
	for _, m := range stub.ifMatch {
		if m != `"v1"` {
			t.Errorf("a part's CopySourceIfMatch is %q, want the headed ETag", m)
		}
	}
	// sethkor/s3kor#64: the new object once got the user metadata only, not Content-Type and the other headers.
	if stub.create.Metadata["owner"] != "me" || aws.ToString(stub.create.ContentType) != "image/png" ||
		aws.ToString(stub.create.CacheControl) != "max-age=60" {
		t.Errorf("CreateMultipartUpload Metadata %v, ContentType %q, CacheControl %q", stub.create.Metadata,
			aws.ToString(stub.create.ContentType), aws.ToString(stub.create.CacheControl))
	}
	if stub.create.StorageClass != types.StorageClassGlacier || aws.ToString(stub.create.SSEKMSKeyId) != "key-id" {
		t.Errorf("CreateMultipartUpload StorageClass %q, SSEKMSKeyId %q", stub.create.StorageClass, aws.ToString(stub.create.SSEKMSKeyId))
	}
}

// sethkor/s3kor#64: the MaxCopyParts check counted with a variable that never changed, so it never fired; it now runs
// before the upload is created.
func TestMultipartCopyRefusesTooManyParts(t *testing.T) {
	const part = MinCopyPartSize + 1
	stub := &stubCopyClient{size: (MaxCopyParts + 1) * part}
	in := copyObjectTemplate(kmsTemplate(), "dest")
	in.Key = aws.String("copy/huge.bin")
	c := NewCopyerWithClient(stub, func(c *Copyer) { c.PartSize = part })
	_, err := c.Copy(&MultiCopyInput{Input: &in, Bucket: aws.String("src"), Key: aws.String("orig/huge.bin")})
	if err == nil || !strings.Contains(err.Error(), "TotalPartsExceeded") {
		t.Fatalf("Copy: %v, want TotalPartsExceeded", err)
	}
	if stub.create != nil || len(stub.ranges) > 0 {
		t.Errorf("the upload was created (%v) or parts copied (%d) before the refusal", stub.create != nil, len(stub.ranges))
	}
}

// wantFlags is TestFlagsUnchanged's inventory: each command's flags (name, short, default), "" for the global ones.
// Each command's test file adds its own (rm_test.go, ls_test.go, cp_test.go, sync_test.go, mv_test.go), with the shared groups'.
var wantFlags = map[string][]string{
	"": {"help h ", "custom-endpoint-url  ", "profile  ", "region  ", "detect-region  false", "verbose v false",
		"debug  false", "log-file  ", "request-payer  ", "no-sign-request  ", "no-verify-ssl  ", "output  ", "dry-run  false"},
}

// uploadFlags are the flags cp and sync share for what they write, but for the groups below.
var uploadFlags = []string{"quiet q false", "concurrent c 256", "sse  ", "sse-kms-key-id  ", "acl  ",
	"storage-class  STANDARD", "dest-profile  ", "accelerate  false"}

// https://github.com/sethkor/s3kor/issues/42: s3kor keeps the aws CLI's flags, so a kingpin upgrade must leave every
// flag's name, short flag and default as they were. Hidden flags (kingpin's own help-long, help-man and completion
// ones) and --version (added in main) aren't listed.
func TestFlagsUnchanged(t *testing.T) {
	want := wantFlags
	flags := func(fs []*kingpin.FlagModel) map[string]bool {
		got := map[string]bool{}
		for _, f := range fs {
			if f.Hidden || f.Name == "version" {
				continue
			}
			short := ""
			if f.Short != 0 {
				short = string(f.Short)
			}
			got[f.Name+" "+short+" "+strings.Join(f.Default, ",")] = true
		}
		return got
	}
	model := app.Model()
	got := map[string]map[string]bool{"": flags(model.Flags)}
	for _, c := range model.Commands {
		got[c.Name] = flags(c.Flags)
	}
	for cmd, fs := range want {
		if len(got[cmd]) != len(fs) {
			t.Errorf("%q has %d flags, want %d: %v", cmd, len(got[cmd]), len(fs), got[cmd])
		}
		for _, f := range fs {
			if !got[cmd][f] {
				t.Errorf("%q has no flag %q (name, short, default): %v", cmd, f, got[cmd])
			}
		}
	}
}
