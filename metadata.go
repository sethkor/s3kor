package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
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

func headersFromGet(o *s3.GetObjectOutput) objectHeaders {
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
// A space is sent as %20, not url.Values.Encode's +: S3 reads the header as a query string, which would decode a +
// back to a space, but %20 needs no such reading (sethkor/s3kor#70).
// tagCount is the source's x-amz-tagging-count, from its HeadObject or GetObject: tags are read only when it says
// there are some, so an untagged object costs no extra request. AWS sends that count only to a caller allowed
// s3:GetObjectTagging, so without that permission the tags are skipped, silently, and the copy goes ahead; a read
// that fails after a count fails the copy. No version ID is sent: with one, AWS would check
// s3:GetObjectVersionTagging instead, and copies from a versioned bucket would fail for a caller without it. So the
// tags are the current version's, which differ from the copied body's only if the object is overwritten between
// the two reads (the body itself is pinned by IfMatch). Setting them needs s3:PutObjectTagging on the destination.
// cp --version-id is the exception: pinVersion adds that version's ID to this read too, so it reads the copied
// version's tags and, for a version with tags, needs s3:GetObjectVersionTagging.
func sourceTagging(ctx context.Context, client taggingAPI, bucket, key string, tagCount *int32, opts ...func(*s3.Options)) (*string, error) {
	if aws.ToInt32(tagCount) == 0 {
		return nil, nil
	}
	out, err := client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}, opts...)
	if err != nil {
		return nil, err
	}
	tags := make(map[string]string, len(out.TagSet))
	for _, t := range out.TagSet {
		tags[aws.ToString(t.Key)] = aws.ToString(t.Value)
	}
	return encodeTags(tags), nil
}

// requiredSourceTagging is sourceTagging for mv's multipart copies (Copyer.TagsRequired): a source whose HeadObject
// gave no tag count is asked for its tags anyway, and if they can't be read the copy fails, so mv keeps the source.
// AWS gives the count only to a caller allowed s3:GetObjectTagging, so without that permission a multipart copy
// would silently drop the tags, and mv would then delete the source and lose them
// (https://github.com/sethkor/s3kor/issues/142). An endpoint that doesn't implement tagging (501) has no tags to lose,
// so the copy goes ahead. It costs one GetObjectTagging per multipart copy of an untagged object. (A copy in one
// CopyObject copies the tags itself, server-side.)
func requiredSourceTagging(ctx context.Context, client taggingAPI, bucket, key string, tagCount *int32, opts ...func(*s3.Options)) (*string, error) {
	if tagCount != nil || isDirectoryBucket(bucket) { // a directory bucket's objects have no tags, nor a call to read them
		return sourceTagging(ctx, client, bucket, key, tagCount, opts...)
	}
	tagging, err := sourceTagging(ctx, client, bucket, key, aws.Int32(1), opts...) // read them to find out
	switch {
	case err != nil && conditionalUnsupported(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("s3://%s/%s: its tags couldn't be read (a multipart move needs s3:GetObjectTagging on "+
			"the source, or --tags), so it isn't moved, to keep them: %w", bucket, key, err)
	}
	return tagging, nil
}

// tagEscape query-escapes a tag key or value with a space as %20. url.QueryEscape writes a literal + as %2B, so every
// + left in its output is a space. (url.PathEscape would leave &, = and + bare, which a query string reads as syntax.)
func tagEscape(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}
