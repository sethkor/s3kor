package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/middleware"
)

// --version-id on cp and rm: act on one version of one object (https://github.com/sethkor/s3kor/issues/122). The
// flags are added in init, after the commands' own, so --help lists them last.
var (
	cpVersionID *string
	rmVersionID *string
)

func init() {
	cpVersionID = cp.Flag("version-id", "Copy this version of the source object rather than its current one: "+
		"an S3 source naming one object, without -r or --tar").PlaceHolder("ID").String()
	rmVersionID = rm.Flag("version-id", "Delete this version of the object for good (or this delete marker, which "+
		"restores the version before it), rather than adding a delete marker; without -r or --all-versions").
		PlaceHolder("ID").String()
}

// versionedObject checks a --version-id's S3 URI and returns its bucket and key. One version of one object only:
// many is set when the command was also asked for many objects (-r, --all-versions, --tar), which is refused.
func versionedObject(uri string, many bool) (bucket, key string, err error) {
	if many {
		return "", "", errors.New("--version-id names a version of one object: it can't be used with -r, " +
			"--all-versions or --tar")
	}
	u, err := parseLocation(uri)
	if err != nil {
		return "", "", err
	}
	if u.Scheme != "s3" || u.Host == "" || len(u.Path) < 2 || strings.HasSuffix(u.Path, "/") {
		return "", "", fmt.Errorf("--version-id needs an S3 object, s3://bucket/key (not ending in /): %s isn't one", uri)
	}
	return u.Host, u.Path[1:], nil
}

// pinVersion makes every S3 client of sess read the object at uri as its version id: a GetObject, HeadObject or
// GetObjectTagging of that bucket and key gets VersionId, and a CopyObject or UploadPartCopy whose CopySource is that
// object (as copyObjects writes it) gets ?versionId=. So each of cp's paths (download, server-side copy, multipart
// copy, --dest-profile copy, and the metadata and tags they copy) reads that version without being told. It changes
// nothing for an empty id. A request for another object, a write (PutObject, CopyObject's destination), or a request
// whose context is destinationRead (keepObject's check of the destination) is left as it is, so copying a version
// over its own key (to restore it) works, and --no-clobber and --if-* check the current object.
func pinVersion(sess *awsSession, uri, id string, many bool) error {
	if id == "" {
		return nil
	}
	bucket, key, err := versionedObject(uri, many)
	if err != nil {
		return err
	}
	sess.cfg.APIOptions = append(sess.cfg.APIOptions, func(stack *middleware.Stack) error {
		return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("s3korVersionID",
			func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (
				middleware.InitializeOutput, middleware.Metadata, error) {
				if ctx.Value(destinationReadKey{}) == nil {
					in.Parameters = pinnedInput(in.Parameters, bucket, key, id)
				}
				return next.HandleInitialize(ctx, in)
			}), middleware.Before)
	})
	return nil
}

// copySource is an object's CopySource as the copier writes it (copyObjects) and pinnedInput matches it, in one place:
// if the two drifted apart, a --version-id copy would silently take the current version.
func copySource(bucket, key string) string {
	return url.QueryEscape(bucket + "/" + key)
}

// pinnedInput is params with the version set, if it reads bucket/key (pinVersion), else params itself. It sets the
// version on a copy, so the caller's input is left as it was.
func pinnedInput(params any, bucket, key, id string) any {
	names := func(b, k *string) bool { return aws.ToString(b) == bucket && aws.ToString(k) == key }
	source := copySource(bucket, key)
	versioned := aws.String(source + "?versionId=" + url.QueryEscape(id))
	switch in := params.(type) {
	case *s3.GetObjectInput:
		if names(in.Bucket, in.Key) {
			c := *in
			c.VersionId = aws.String(id)
			return &c
		}
	case *s3.HeadObjectInput:
		if names(in.Bucket, in.Key) {
			c := *in
			c.VersionId = aws.String(id)
			return &c
		}
	case *s3.GetObjectTaggingInput:
		if names(in.Bucket, in.Key) {
			c := *in
			c.VersionId = aws.String(id)
			return &c
		}
	case *s3.CopyObjectInput:
		if aws.ToString(in.CopySource) == source {
			c := *in
			c.CopySource = versioned
			return &c
		}
	case *s3.UploadPartCopyInput:
		if aws.ToString(in.CopySource) == source {
			c := *in
			c.CopySource = versioned
			return &c
		}
	}
	return params
}

// destinationReadKey marks a request's context as a read of the destination (destinationRead).
type destinationReadKey struct{}

// destinationRead marks ctx's requests as reads of the destination, which pinVersion leaves unpinned: restoring a
// version over its own key, --no-clobber and --if-* must check the current object, not the version being restored.
func destinationRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, destinationReadKey{}, true)
}
