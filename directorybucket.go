package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
)

// uploadFlagsGiven is whether --storage-class, the one upload flag with a default, was given on the command line, for a
// directory bucket, which can't take the default (directoryBucketTemplate).
type uploadFlagsGiven struct {
	storageClass bool
}

// withUploadFlagsGiven tells a copier whether --storage-class was given.
func withUploadFlagsGiven(given *uploadFlagsGiven) copierOption {
	return func(cp *BucketCopier) error {
		cp.given = *given
		return nil
	}
}

// directoryBucketTemplate fits the upload template t to bucket, a directory bucket (isDirectoryBucket), which takes no
// ACL, no tags and only its own storage class: --storage-class's default isn't sent, so the bucket's own class applies,
// and a flag given that S3 would refuse for every object is an error, before anything is written
// (https://github.com/sethkor/s3kor/issues/337). ONEZONE_IA is left to S3: it is the class of a directory bucket in a
// Local Zone. So is --sse, which must match the bucket's default encryption.
func directoryBucketTemplate(t *transfermanager.UploadObjectInput, bucket string, given uploadFlagsGiven) error {
	switch {
	case given.storageClass && t.StorageClass != tmtypes.StorageClassOnezoneIa:
		return fmt.Errorf("--storage-class %s: %s is a directory bucket, which has only its own storage class: "+
			"leave --storage-class out", t.StorageClass, bucket)
	case t.ACL != "":
		return fmt.Errorf("--acl %s: %s is a directory bucket, which takes no ACLs: leave --acl out", t.ACL, bucket)
	case t.Tagging != nil:
		return errors.New("--tags: " + bucket + " is a directory bucket, which takes no object tags: leave --tags out")
	}
	if !given.storageClass {
		t.StorageClass = ""
	}
	return nil
}

// listWholeFolders makes a client's listings of a directory bucket ask only for prefixes S3 takes there, those ending
// in /: for any other (a key, or the start of some), the folder it is in is listed, and each page keeps only what the
// prefix starts. A page can so be empty with more to follow. It is on every client, so no listing has to know.
func listWholeFolders(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("s3korListWholeFolders",
			func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (
				middleware.InitializeOutput, middleware.Metadata, error) {
				var prefix string // the one asked for, if its folder is listed instead
				switch params := in.Parameters.(type) {
				case *s3.ListObjectsV2Input:
					if prefix = partialPrefix(params.Bucket, params.Prefix); prefix != "" {
						c := *params
						c.Prefix = folderOf(prefix)
						in.Parameters = &c
					}
				case *s3.ListMultipartUploadsInput:
					if prefix = partialPrefix(params.Bucket, params.Prefix); prefix != "" {
						c := *params
						c.Prefix = folderOf(prefix)
						in.Parameters = &c
					}
				}
				out, metadata, err := next.HandleInitialize(ctx, in)
				if prefix == "" || err != nil {
					return out, metadata, err
				}
				other := func(key *string) bool { return !strings.HasPrefix(aws.ToString(key), prefix) }
				switch page := out.Result.(type) {
				case *s3.ListObjectsV2Output:
					page.Contents = slices.DeleteFunc(page.Contents, func(o types.Object) bool { return other(o.Key) })
					page.CommonPrefixes = slices.DeleteFunc(page.CommonPrefixes, func(p types.CommonPrefix) bool { return other(p.Prefix) })
				case *s3.ListMultipartUploadsOutput:
					page.Uploads = slices.DeleteFunc(page.Uploads, func(u types.MultipartUpload) bool { return other(u.Key) })
				}
				return out, metadata, err
			}), middleware.Before)
	})
}

// partialPrefix is prefix if bucket is a directory bucket and prefix doesn't end in /, else "".
func partialPrefix(bucket, prefix *string) string {
	if p := aws.ToString(prefix); isDirectoryBucket(aws.ToString(bucket)) && !strings.HasSuffix(p, "/") {
		return p
	}
	return ""
}

// folderOf is prefix up to its last /, or nil (the whole bucket) without one.
func folderOf(prefix string) *string {
	return nonEmpty(prefix[:strings.LastIndex(prefix, "/")+1])
}
