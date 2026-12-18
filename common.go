package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// normalizeBucketLocation turns a bucket's location constraint into its region: none is us-east-1, and EU is
// eu-west-1 (what aws-sdk-go v1's s3.NormalizeBucketLocation did).
func normalizeBucketLocation(loc string) string {
	switch loc {
	case "":
		return "us-east-1"
	case "EU":
		return "eu-west-1"
	}
	return loc
}

// noSuchBucket returns the message of err if it is S3's NoSuchBucket error.
func noSuchBucket(err error) (string, bool) {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchBucket" {
		return apiErr.ErrorMessage(), true
	}
	return "", false
}

// checkBucket checks a buckets region.  We use the HeadObject function as this is can be used anonymously and is not
// subject to the buckets policy like GetBucketRegion.  The region is returned in the header of the HTTP response.
func checkBucket(sess *awsSession, detectRegion bool, bucket string) (svc *s3.Client, err error) {
	svc = sess.s3Client()
	if !detectRegion && sess.cfg.Region != "" {
		return svc, nil
	}

	ctx := context.Background()
	result, err := svc.GetBucketLocation(ctx, &s3.GetBucketLocationInput{
		Bucket: aws.String(bucket),
	})

	if err == nil {
		return sess.s3Client(withRegion(normalizeBucketLocation(string(result.LocationConstraint)))), nil
	}

	if msg, ok := noSuchBucket(err); ok {
		return svc, fmt.Errorf("%s: %s", msg, bucket)
	}

	//Try getting the region via head-bucket, unsigned. Like aws-sdk-go v1's anonymous session, this client has the
	// session's region but none of its S3 client options (custom endpoint, path-style, accelerate).
	anon := s3.NewFromConfig(sess.cfg, func(o *s3.Options) {
		o.Credentials = aws.AnonymousCredentials{}
		o.BaseEndpoint = nil // not even a profile's endpoint_url, which v1 never read
	})

	head, err := anon.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		if msg, ok := noSuchBucket(err); ok {
			return anon, fmt.Errorf("%s: %s", msg, bucket)
		}
		return anon, fmt.Errorf("finding the region of bucket %s: %w", bucket, err)
	}

	// HeadBucket's BucketRegion is the X-Amz-Bucket-Region response header.
	return sess.s3Client(withRegion(normalizeBucketLocation(aws.ToString(head.BucketRegion)))), nil
}

// parseLocation parses a command's source or destination argument. An s3:// URI is parsed as a URL, and refused when
// that reads it as another bucket or key than typed (literalS3URI: a ?, # or % in the key); anything else is a local
// path, taken as is. (url.Parse would read a Windows path such as C:\data as the scheme "c" with an
// empty path, and would mangle a local name containing ?, # or %.) An empty one is refused: kingpin/v2 passes a lone -
// through as an empty argument, as it does an empty one; cp tells a lone - (stdin or stdout) from the command line
// itself (stdioArgs) and doesn't parse it here (streamLocation).
func parseLocation(location string) (*url.URL, error) {
	if location == "" {
		return nil, errors.New("a source or destination can't be empty (- is stdin or stdout, for cp only)")
	}
	if strings.HasPrefix(strings.ToLower(location), "s3://") {
		u, err := url.Parse(location)
		if err != nil { // a % that isn't an escape: a key s3kor can't read as typed either
			return nil, fmt.Errorf("%s: a ?, # or %% in the key would be read as another key, so it's refused (%w)", location, err)
		}
		if err = literalS3URI(location, u); err != nil { // cp, sync, mv and --tar list, copy and delete by u
			return nil, err
		}
		return u, nil
	}
	return &url.URL{Path: location}, nil
}
