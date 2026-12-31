package main

import (
	"context"
	"encoding/base64"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/minio/crc64nvme"
)

// fullObjectChecksums reports whether an object that svc writes to bucket in parts gets a full-object CRC64NVME
// checksum (https://github.com/sethkor/s3kor/issues/368): one of the whole object's bytes, whatever its part size, so
// that compare and sync --checksum can compare it with any other copy. A composite checksum, the SDK's CRC32, depends
// on the part size. Only on AWS: an S3-compatible store may not know CRC64NVME, so a custom endpoint gets what the SDK
// sends. Nor for a directory bucket, which has no CRC64NVME, or where checksums are sent only when required
// (AWS_REQUEST_CHECKSUM_CALCULATION).
func fullObjectChecksums(svc *s3.Client, bucket string) bool {
	o := svc.Options()
	return o.BaseEndpoint == nil && o.RequestChecksumCalculation != aws.RequestChecksumCalculationWhenRequired &&
		!isDirectoryBucket(bucket)
}

// fullChecksumClient is the transfer manager's client svc, but its uploads in parts get a full-object CRC64NVME checksum
// where fullObjectChecksums says so. The transfer manager has one algorithm for uploads whole and in parts, and a
// PutObject's CRC32 is of the whole object already, so only the requests of an upload in parts are changed. Its
// CompletedPart has no CRC64NVME, so CompleteMultipartUpload lists the parts without theirs, which S3 needs only for a
// composite checksum: each part was checked against its own as it was uploaded.
type fullChecksumClient struct {
	transfermanager.S3APIClient
	svc *s3.Client
}

func (c fullChecksumClient) CreateMultipartUpload(ctx context.Context, in *s3.CreateMultipartUploadInput,
	optFns ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	if fullObjectChecksums(c.svc, aws.ToString(in.Bucket)) {
		full := *in
		full.ChecksumAlgorithm, full.ChecksumType = types.ChecksumAlgorithmCrc64nvme, types.ChecksumTypeFullObject
		in = &full
	}
	return c.S3APIClient.CreateMultipartUpload(ctx, in, optFns...)
}

func (c fullChecksumClient) UploadPart(ctx context.Context, in *s3.UploadPartInput,
	optFns ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	if fullObjectChecksums(c.svc, aws.ToString(in.Bucket)) {
		full := *in
		if err := partCRC64NVME(&full); err != nil {
			return nil, err
		}
		in = &full
	}
	return c.S3APIClient.UploadPart(ctx, in, optFns...)
}

func (c fullChecksumClient) CompleteMultipartUpload(ctx context.Context, in *s3.CompleteMultipartUploadInput,
	optFns ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	if fullObjectChecksums(c.svc, aws.ToString(in.Bucket)) {
		full := *in
		full.ChecksumType = types.ChecksumTypeFullObject
		in = &full
	}
	return c.S3APIClient.CompleteMultipartUpload(ctx, in, optFns...)
}

// partCRC64NVME sets the CRC64NVME checksum of the part that in uploads, worked out here by a library with assembly for
// most CPUs, and tables for the rest. The SDK would use hash/crc64, which has no assembly and takes much of the CPU of a
// large upload (https://github.com/sethkor/s3kor/issues/427). S3 checks the part it receives against the checksum either
// way. A body that isn't an io.ReadSeeker, so can't be read here and then sent, is left to the SDK.
func partCRC64NVME(in *s3.UploadPartInput) error {
	in.ChecksumAlgorithm = types.ChecksumAlgorithmCrc64nvme
	body, ok := in.Body.(io.ReadSeeker)
	if !ok {
		return nil
	}
	start, err := body.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	sum := crc64nvme.New()
	if _, err := io.Copy(sum, body); err != nil {
		return err
	}
	if _, err := body.Seek(start, io.SeekStart); err != nil {
		return err
	}
	in.ChecksumCRC64NVME = aws.String(base64.StdEncoding.EncodeToString(sum.Sum(nil)))
	return nil
}
