package main

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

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

	mu     sync.Mutex
	head   *s3.HeadObjectInput
	create *s3.CreateMultipartUploadInput
	ranges []string
}

func (s *stubCopyClient) HeadObject(_ context.Context, in *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	s.head = in
	return &s3.HeadObjectOutput{
		ContentLength: aws.Int64(s.size),
		Metadata:      s.meta.Metadata,
		ContentType:   s.meta.ContentType,
		CacheControl:  s.meta.CacheControl,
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
	return &s3.UploadPartCopyOutput{CopyPartResult: &types.CopyPartResult{ETag: aws.String(fmt.Sprint(*in.PartNumber))}}, nil
}

func (s *stubCopyClient) CompleteMultipartUpload(context.Context, *s3.CompleteMultipartUploadInput, ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	return &s3.CompleteMultipartUploadOutput{}, nil
}

func (s *stubCopyClient) AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	return &s3.AbortMultipartUploadOutput{}, nil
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
	c := NewCopyerWithClient(stub, func(c *Copyer) { c.PartSize = part })
	if _, err := c.Copy(&MultiCopyInput{Input: &in, Bucket: aws.String("src"), Key: aws.String("orig/big.bin")}); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if got := aws.ToString(stub.head.Bucket) + "/" + aws.ToString(stub.head.Key); got != "src/orig/big.bin" {
		t.Errorf("headed %s, want the source src/orig/big.bin", got)
	}
	slices.Sort(stub.ranges)
	want := []string{fmt.Sprintf("bytes=0-%d", part-1), fmt.Sprintf("bytes=%d-%d", part, 2*part-1)}
	if !slices.Equal(stub.ranges, want) {
		t.Errorf("ranges %q, want %q", stub.ranges, want)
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

// sethkor/s3kor#64: every header that a copy creating a new object carries reaches it, on both kinds of request.
func TestObjectHeadersRoundTrip(t *testing.T) {
	want := objectHeaders{
		Metadata:           map[string]string{"owner": "me"},
		CacheControl:       aws.String("max-age=60"),
		ContentDisposition: aws.String("attachment"),
		ContentEncoding:    aws.String("gzip"),
		ContentLanguage:    aws.String("en-AU"),
		ContentType:        aws.String("image/png"),
	}
	check := func(t *testing.T, got objectHeaders) {
		t.Helper()
		if got.Metadata["owner"] != "me" || len(got.Metadata) != 1 {
			t.Errorf("Metadata %v", got.Metadata)
		}
		for name, pair := range map[string][2]*string{
			"CacheControl":       {got.CacheControl, want.CacheControl},
			"ContentDisposition": {got.ContentDisposition, want.ContentDisposition},
			"ContentEncoding":    {got.ContentEncoding, want.ContentEncoding},
			"ContentLanguage":    {got.ContentLanguage, want.ContentLanguage},
			"ContentType":        {got.ContentType, want.ContentType},
		} {
			if aws.ToString(pair[0]) != aws.ToString(pair[1]) {
				t.Errorf("%s %q, want %q", name, aws.ToString(pair[0]), aws.ToString(pair[1]))
			}
		}
	}

	t.Run("head to multipart", func(t *testing.T) {
		var create s3.CreateMultipartUploadInput
		headersFromHead(&s3.HeadObjectOutput{
			Metadata: want.Metadata, CacheControl: want.CacheControl, ContentDisposition: want.ContentDisposition,
			ContentEncoding: want.ContentEncoding, ContentLanguage: want.ContentLanguage, ContentType: want.ContentType,
		}).toMultipart(&create)
		check(t, objectHeaders{create.Metadata, create.CacheControl, create.ContentDisposition, create.ContentEncoding,
			create.ContentLanguage, create.ContentType})
	})
	t.Run("download to upload", func(t *testing.T) {
		var up transfermanager.UploadObjectInput
		headersFromDownload(&transfermanager.DownloadObjectOutput{
			Metadata: want.Metadata, CacheControl: want.CacheControl, ContentDisposition: want.ContentDisposition,
			ContentEncoding: want.ContentEncoding, ContentLanguage: want.ContentLanguage, ContentType: want.ContentType,
		}).toUpload(&up)
		check(t, objectHeaders{up.Metadata, up.CacheControl, up.ContentDisposition, up.ContentEncoding,
			up.ContentLanguage, up.ContentType})
	})
}
