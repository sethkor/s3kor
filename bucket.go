package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// mb and rb: make and remove a bucket, as aws s3 mb and rb do. The commands are made in the command table
// (commands.go).
var (
	mbPath *string

	rbQuiet           *bool
	rbForce           *bool
	rbConcurrent      *int
	rbParallelListing *bool
	rbPath            *string
)

func init() {
	mbPath = mbCmd.Arg("S3Uri", "s3://bucket").Required().String()
	addCommand(mbCmd, command{run: func(sess *awsSession, _ reporter) error {
		return makeBucket(sess, *mbPath, os.Stdout)
	}, noJSON: true})

	rbQuiet = rbCmd.Flag("quiet", "With --force, report no deletes, only errors: --output=silent. remove_bucket is still printed.").Short('q').Default("false").Bool()
	rbForce = rbCmd.Flag("force", "Empty the bucket first: delete every object, object version and delete marker, "+
		"and abort its multipart uploads, as rm -r --all-versions --multi-part does").Default("false").Bool()
	rbConcurrent = concurrentFlag(rbCmd, DefaultConcurrent, "With --force: for deletes, the most requests at once, starting at 3 and adapting to S3's "+
		"throttling. A value below 16 also lists fewer folders or key ranges at once (README: Concurrency).")
	rbParallelListing = parallelListingFlag(rbCmd)
	rbPath = rbCmd.Arg("S3Uri", "s3://bucket").Required().String()
	// rb --force reports its deletes through rep, as rm does.
	addCommand(rbCmd, command{run: func(sess *awsSession, rep reporter) error {
		return removeBucket(sess, *pDetectRegion, *rbPath, *rbForce, *rbConcurrent, *rbParallelListing, rep, os.Stdout)
	}, quiet: rbQuiet, noJSON: true})
}

// splitS3URI splits s3://bucket/key into its bucket and key. The key is everything after the first / following the
// bucket, taken as is: S3 allows ?, # and % in a key, which url.Parse would read as a query, a fragment or an escape.
func splitS3URI(uri string) (bucket, key string, err error) {
	if !strings.HasPrefix(strings.ToLower(uri), "s3://") {
		return "", "", fmt.Errorf("%q is not an S3 URI: want s3://bucket or s3://bucket/key", uri)
	}
	bucket, key, _ = strings.Cut(uri[len("s3://"):], "/")
	if bucket == "" {
		return "", "", fmt.Errorf("%q has no bucket name", uri)
	}
	if !validBucketName(bucket) {
		return "", "", fmt.Errorf("%q: %q isn't a bucket name: letters, digits, dots, hyphens and underscores only", uri, bucket)
	}
	return bucket, key, nil
}

// validBucketName reports whether name has only the characters a bucket name can: letters, digits, dots, hyphens and
// underscores (the last two and capitals only in old us-east-1 names, but S3 itself refuses the rest). It refuses
// anything url.Parse would read as more than a host, such as ?, #, @ or :, so a name can't reach rb --force's deleter
// (which parses an s3:// URI) as a different bucket from the one rb removes.
func validBucketName(name string) bool {
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '-', r == '_':
		default:
			return false
		}
	}
	return true
}

// bucketOnly is the bucket of an S3 URI that must name a bucket alone (s3://bucket or s3://bucket/).
func bucketOnly(uri string) (string, error) {
	bucket, key, err := splitS3URI(uri)
	if err != nil {
		return "", err
	}
	if key != "" {
		return "", fmt.Errorf("%q names an object: give the bucket alone, s3://%s", uri, bucket)
	}
	return bucket, nil
}

// objectURI is the bucket and key of an S3 URI that must name an object.
func objectURI(uri string) (bucket, key string, err error) {
	bucket, key, err = splitS3URI(uri)
	if err == nil && key == "" {
		err = fmt.Errorf("%q names no object: want s3://bucket/key", uri)
	}
	return bucket, key, err
}

// createBucketInput is mb's CreateBucket request. A region other than us-east-1 goes in the location constraint,
// which S3 requires there and refuses for us-east-1. The region a custom endpoint is signed for when none is given
// (customEndpointRegion) isn't one, so it isn't sent either.
func createBucketInput(bucket, region string) *s3.CreateBucketInput {
	in := &s3.CreateBucketInput{Bucket: aws.String(bucket)}
	if region != "" && region != "us-east-1" && region != customEndpointRegion {
		in.CreateBucketConfiguration = &types.CreateBucketConfiguration{
			LocationConstraint: types.BucketLocationConstraint(region),
		}
	}
	return in
}

// makeBucket is mb: it creates the bucket in the session's region (--detect-region has nothing to detect: the bucket
// doesn't exist yet) and prints "make_bucket: <bucket>", as aws s3 mb does.
func makeBucket(sess *awsSession, uri string, out io.Writer) error {
	bucket, err := bucketOnly(uri)
	if err != nil {
		return asSetupError(err)
	}
	svc := sess.s3Client()
	if svc.Options().Region == "" {
		return asSetupError(fmt.Errorf("mb s3://%s: no region to make it in: give --region, or set one in the profile", bucket))
	}
	if _, err = svc.CreateBucket(context.Background(), createBucketInput(bucket, svc.Options().Region)); err != nil {
		return fmt.Errorf("make_bucket failed: s3://%s: %w", bucket, err)
	}
	_, _ = fmt.Fprintln(out, "make_bucket:", bucket)
	return nil
}

// removeBucket is rb: with force it first empties the bucket (emptyBucket), then deletes it and prints
// "remove_bucket: <bucket>", as aws s3 rb does. If emptying it fails, the bucket is left, with what wasn't deleted.
func removeBucket(sess *awsSession, detectRegion bool, uri string, force bool, threads int, parallel bool,
	rep reporter, out io.Writer) error {
	bucket, err := bucketOnly(uri)
	if err != nil {
		return asSetupError(err)
	}
	svc, err := checkBucket(sess, detectRegion, bucket)
	if err != nil {
		return asSetupError(err)
	}
	if force {
		if err = emptyBucket(svc, bucket, threads, parallel, rep); err != nil {
			return errors.Join(err, fmt.Errorf("remove_bucket failed: s3://%s: not removed, as it couldn't be emptied", bucket))
		}
	}
	if _, err = svc.DeleteBucket(context.Background(), &s3.DeleteBucketInput{Bucket: aws.String(bucket)}); err != nil {
		return fmt.Errorf("remove_bucket failed: s3://%s: %w", bucket, err)
	}
	_, _ = fmt.Fprintln(out, "remove_bucket:", bucket)
	return nil
}

// emptyBucket is rb --force's emptying: rm -r --multi-part, with --all-versions unless the bucket has never had
// versioning (GetBucketVersioning gives no status), where every object is its one current version. If the versioning
// status can't be read, it deletes every version, which empties a bucket either way. svc is removeBucket's client,
// already in the bucket's region, so --detect-region looks it up once.
func emptyBucket(svc *s3.Client, bucket string, threads int, parallel bool, rep reporter) error {
	allVersions := true
	v, err := svc.GetBucketVersioning(context.Background(), &s3.GetBucketVersioningInput{Bucket: aws.String(bucket)})
	if err == nil && v.Status == "" {
		allVersions = false
	}
	source := url.URL{Scheme: "s3", Host: bucket, Path: "/"}
	deleter := newBucketDeleterWithSvc(source, nil, rep, threads, allVersions, true, true, svc)
	deleter.lister.serial = !parallel
	return deleter.delete()
}
