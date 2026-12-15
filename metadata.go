package main

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// objectHeaders is the metadata an S3 to S3 copy carries from the source object to the new one: its user metadata
// and the headers a browser or client reads. A server-side CopyObject copies these itself (MetadataDirective COPY);
// a copy that creates a new object (--dest-profile, or a multipart copy) sets them from this. Expires is read from
// the response's raw ExpiresString (the SDK's parsed Expires is deprecated); tags come separately (sourceTagging).
// Content-Encoding is copied as stored: the S3 client sends Accept-Encoding: identity, so a gzip body is downloaded
// still encoded and uploaded the same.
type objectHeaders struct {
	Metadata           map[string]string
	CacheControl       *string
	ContentDisposition *string
	ContentEncoding    *string
	ContentLanguage    *string
	ContentType        *string
	Expires            *time.Time
}

// parseExpires is an Expires header's time, or nil if it is missing or not an HTTP date (S3 stores any string).
func parseExpires(v *string) *time.Time {
	if v == nil {
		return nil
	}
	t, err := http.ParseTime(*v)
	if err != nil {
		return nil
	}
	return &t
}

func headersFromHead(h *s3.HeadObjectOutput) objectHeaders {
	return objectHeaders{
		Metadata:           h.Metadata,
		CacheControl:       h.CacheControl,
		ContentDisposition: h.ContentDisposition,
		ContentEncoding:    h.ContentEncoding,
		ContentLanguage:    h.ContentLanguage,
		ContentType:        h.ContentType,
		Expires:            parseExpires(h.ExpiresString),
	}
}

func headersFromDownload(o *transfermanager.DownloadObjectOutput) objectHeaders {
	return objectHeaders{
		Metadata:           o.Metadata,
		CacheControl:       o.CacheControl,
		ContentDisposition: o.ContentDisposition,
		ContentEncoding:    o.ContentEncoding,
		ContentLanguage:    o.ContentLanguage,
		ContentType:        o.ContentType,
		Expires:            parseExpires(o.ExpiresString),
	}
}

func (h objectHeaders) toUpload(in *transfermanager.UploadObjectInput) {
	in.Metadata = h.Metadata
	in.CacheControl = h.CacheControl
	in.ContentDisposition = h.ContentDisposition
	in.ContentEncoding = h.ContentEncoding
	in.ContentLanguage = h.ContentLanguage
	in.ContentType = h.ContentType
	in.Expires = h.Expires
}

func (h objectHeaders) toMultipart(in *s3.CreateMultipartUploadInput) {
	in.Metadata = h.Metadata
	in.CacheControl = h.CacheControl
	in.ContentDisposition = h.ContentDisposition
	in.ContentEncoding = h.ContentEncoding
	in.ContentLanguage = h.ContentLanguage
	in.ContentType = h.ContentType
	in.Expires = h.Expires
}

// taggingAPI is the call sourceTagging makes.
type taggingAPI interface {
	GetObjectTagging(context.Context, *s3.GetObjectTaggingInput, ...func(*s3.Options)) (*s3.GetObjectTaggingOutput, error)
}

// sourceTagging is the source object's tags as an upload's Tagging value (URL-encoded), or nil when it has none.
// tagCount is the source's x-amz-tagging-count, from its HeadObject or GetObject: tags are read only when it says
// there are some, so an untagged object costs no extra request. AWS sends that count only to a caller allowed
// s3:GetObjectTagging, so without that permission the tags are skipped, silently, and the copy goes ahead; a read
// that fails after a count fails the copy. versionID is the version the body came from, so the tags are that
// version's; "null" (an unversioned bucket's) is left out. Setting the tags needs s3:PutObjectTagging on the
// destination.
func sourceTagging(ctx context.Context, client taggingAPI, bucket, key string, versionID *string, tagCount *int32) (*string, error) {
	if aws.ToInt32(tagCount) == 0 {
		return nil, nil
	}
	out, err := client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(key),
		VersionId: realVersion(versionID),
	})
	if err != nil {
		return nil, err
	}
	v := url.Values{}
	for _, t := range out.TagSet {
		v.Set(aws.ToString(t.Key), aws.ToString(t.Value))
	}
	return aws.String(v.Encode()), nil
}

// realVersion is a version ID worth asking for: nil for none or "null", which is what an unversioned (or suspended)
// bucket's objects report and which some S3-compatible servers don't accept back.
func realVersion(v *string) *string {
	if aws.ToString(v) == "" || aws.ToString(v) == "null" {
		return nil
	}
	return v
}
