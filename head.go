package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// head: an object's metadata as JSON. The command is made in the command table (commands.go).
var (
	headVersionID *string
	headPath      *string
)

func init() {
	headVersionID = versionIDFlag(headCmd.Flag("version-id", "The version of the object to show, rather than its current one").
		PlaceHolder("ID"))
	headPath = headCmd.Arg("S3Uri", "s3://bucket/key").Required().String()
	addCommand(headCmd, command{run: func(sess *awsSession, _ reporter) error {
		return headObject(sess, *pDetectRegion, *headPath, *headVersionID, os.Stdout, os.Stderr)
	}, noJSON: true})
}

// headTag is one of an object's tags.
type headTag struct {
	Key   string
	Value string
}

// headOutput is what head prints. Its fields are named as aws s3api head-object names them, in the same order, and
// it adds the object's tags (TagSet, as get-object-tagging names them). An empty field is left out, but for
// ContentLength, ETag, StorageClass and TagSet.
type headOutput struct {
	AcceptRanges              string `json:",omitempty"`
	Expiration                string `json:",omitempty"`
	Restore                   string `json:",omitempty"`
	ArchiveStatus             string `json:",omitempty"`
	LastModified              string `json:",omitempty"`
	ContentLength             int64
	ChecksumCRC32             string `json:",omitempty"`
	ChecksumCRC32C            string `json:",omitempty"`
	ChecksumCRC64NVME         string `json:",omitempty"`
	ChecksumSHA1              string `json:",omitempty"`
	ChecksumSHA256            string `json:",omitempty"`
	ChecksumType              string `json:",omitempty"`
	ETag                      string
	MissingMeta               int32             `json:",omitempty"`
	VersionId                 string            `json:",omitempty"`
	CacheControl              string            `json:",omitempty"`
	ContentDisposition        string            `json:",omitempty"`
	ContentEncoding           string            `json:",omitempty"`
	ContentLanguage           string            `json:",omitempty"`
	ContentType               string            `json:",omitempty"`
	Expires                   string            `json:",omitempty"`
	WebsiteRedirectLocation   string            `json:",omitempty"`
	ServerSideEncryption      string            `json:",omitempty"`
	Metadata                  map[string]string `json:",omitempty"`
	SSEKMSKeyId               string            `json:",omitempty"`
	BucketKeyEnabled          bool              `json:",omitempty"`
	StorageClass              string
	ReplicationStatus         string `json:",omitempty"`
	PartsCount                int32  `json:",omitempty"`
	ObjectLockMode            string `json:",omitempty"`
	ObjectLockRetainUntilDate string `json:",omitempty"`
	ObjectLockLegalHoldStatus string `json:",omitempty"`
	TagSet                    []headTag
}

// awsTime formats a time as the aws CLI prints one: 2024-05-01T12:00:00+00:00.
func awsTime(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.UTC().Format("2006-01-02T15:04:05-07:00")
}

// newHeadOutput is head's output for a HeadObject response and the object's tags. S3 leaves the storage class out for
// STANDARD, so an absent one is shown as STANDARD.
func newHeadOutput(h *s3.HeadObjectOutput, tags []types.Tag) headOutput {
	out := headOutput{
		AcceptRanges:              aws.ToString(h.AcceptRanges),
		Expiration:                aws.ToString(h.Expiration),
		Restore:                   aws.ToString(h.Restore),
		ArchiveStatus:             string(h.ArchiveStatus),
		LastModified:              awsTime(h.LastModified),
		ContentLength:             aws.ToInt64(h.ContentLength),
		ChecksumCRC32:             aws.ToString(h.ChecksumCRC32),
		ChecksumCRC32C:            aws.ToString(h.ChecksumCRC32C),
		ChecksumCRC64NVME:         aws.ToString(h.ChecksumCRC64NVME),
		ChecksumSHA1:              aws.ToString(h.ChecksumSHA1),
		ChecksumSHA256:            aws.ToString(h.ChecksumSHA256),
		ChecksumType:              string(h.ChecksumType),
		ETag:                      aws.ToString(h.ETag),
		MissingMeta:               aws.ToInt32(h.MissingMeta),
		VersionId:                 aws.ToString(h.VersionId),
		CacheControl:              aws.ToString(h.CacheControl),
		ContentDisposition:        aws.ToString(h.ContentDisposition),
		ContentEncoding:           aws.ToString(h.ContentEncoding),
		ContentLanguage:           aws.ToString(h.ContentLanguage),
		ContentType:               aws.ToString(h.ContentType),
		Expires:                   aws.ToString(h.ExpiresString),
		WebsiteRedirectLocation:   aws.ToString(h.WebsiteRedirectLocation),
		ServerSideEncryption:      string(h.ServerSideEncryption),
		Metadata:                  h.Metadata,
		SSEKMSKeyId:               aws.ToString(h.SSEKMSKeyId),
		BucketKeyEnabled:          aws.ToBool(h.BucketKeyEnabled),
		StorageClass:              string(h.StorageClass),
		ReplicationStatus:         string(h.ReplicationStatus),
		PartsCount:                aws.ToInt32(h.PartsCount),
		ObjectLockMode:            string(h.ObjectLockMode),
		ObjectLockRetainUntilDate: awsTime(h.ObjectLockRetainUntilDate),
		ObjectLockLegalHoldStatus: string(h.ObjectLockLegalHoldStatus),
		TagSet:                    []headTag{},
	}
	if out.StorageClass == "" {
		out.StorageClass = string(types.StorageClassStandard)
	}
	for _, tag := range tags {
		out.TagSet = append(out.TagSet, headTag{Key: aws.ToString(tag.Key), Value: aws.ToString(tag.Value)})
	}
	return out
}

// headObject is head: HeadObject, with the object's checksums asked for, and GetObjectTagging, printed as JSON with
// four-space indents, as the aws CLI prints it. If the tags can't be read (no s3:GetObjectTagging permission, or a
// server without tagging), it prints the rest with an empty TagSet, says why on errOut and still succeeds, so head
// works as a metadata check under a policy that allows only s3:GetObject.
func headObject(sess *awsSession, detectRegion bool, uri, versionID string, out, errOut io.Writer) error {
	bucket, key, err := objectURI(uri)
	if err != nil {
		return asSetupError(err)
	}
	svc, err := checkBucket(sess, detectRegion, bucket)
	if err != nil {
		return asSetupError(err)
	}
	var version *string
	if versionID != "" {
		version = aws.String(versionID)
	}
	ctx := context.Background()
	h, err := svc.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket:       aws.String(bucket),
		Key:          aws.String(key),
		VersionId:    version,
		ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		return fmt.Errorf("%s: %w", s3URI(bucket, key), err)
	}
	tagging, tagErr := svc.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(key),
		VersionId: version,
	})
	var tags []types.Tag
	if tagErr == nil {
		tags = tagging.TagSet
	}
	body, err := json.MarshalIndent(newHeadOutput(h, tags), "", "    ")
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintln(out, string(body)); err != nil {
		return err
	}
	if tagErr != nil {
		_, _ = fmt.Fprintf(errOut, "s3kor: %s: tags not read, so TagSet shows none: %v\n", s3URI(bucket, key), tagErr)
	}
	return nil
}
