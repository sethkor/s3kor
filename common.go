package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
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

// refusedBucketRegion is the region S3 names in the X-Amz-Bucket-Region header of the response behind err, "" if none:
// it sends one with a refusal (403) and with a redirect to the bucket's own region (301), not for a missing bucket.
func refusedBucketRegion(err error) string {
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) && re.Response != nil && re.Response.Response != nil &&
		(re.HTTPStatusCode() == http.StatusForbidden || re.HTTPStatusCode() == http.StatusMovedPermanently) {
		return re.Response.Header.Get("X-Amz-Bucket-Region")
	}
	return ""
}

// unknownAccessKey reports whether err is S3 not knowing the access key, or its session token: a wrong one, or another
// partition's.
func unknownAccessKey(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && (apiErr.ErrorCode() == "InvalidAccessKeyId" || apiErr.ErrorCode() == "InvalidToken")
}

// zoneIDRegion matches the ID of an S3 Express One Zone zone (use1-az4, or usw2-lax1-az1 of a Local Zone): its region's
// area, whether it is a GovCloud (US) one, its direction and its number.
var zoneIDRegion = regexp.MustCompile(`^([a-z]{2})(g?)(ne|nw|se|sw|n|e|s|w|c)([0-9])-`)

// zoneDirections are the directions in a region's name, by their letters in a zone's ID.
var zoneDirections = map[string]string{"n": "north", "ne": "northeast", "e": "east", "se": "southeast", "s": "south",
	"sw": "southwest", "w": "west", "nw": "northwest", "c": "central"}

// directoryBucketRegion is the region of a directory bucket, from the zone's ID in its name (base--use1-az4--x-s3), or ""
// if bucket isn't one or its zone's ID isn't of the known form. The name is all there is to go by: S3 has no
// GetBucketLocation for a directory bucket, whose host name holds the region itself.
func directoryBucketRegion(bucket string) string {
	parts := strings.Split(bucket, "--")
	if !isDirectoryBucket(bucket) || len(parts) < 3 {
		return ""
	}
	m := zoneIDRegion.FindStringSubmatch(parts[len(parts)-2])
	if m == nil {
		return ""
	}
	area := m[1]
	if m[2] != "" {
		area += "-gov"
	}
	return area + "-" + zoneDirections[m[3]] + "-" + m[4]
}

// checkBucket gives a client for the bucket's region: the session's own, unless detectRegion or it has none. The
// region is then a directory bucket's from its name, else what GetBucketLocation says, or, where that fails, the header
// of the response to an unsigned HeadBucket, which S3 sends even with its refusal. With no region set, both are asked in
// bucketListRegion, since the SDK sends nothing without one; an access key unknown there, as one of GovCloud or China
// is, ends it. With a custom endpoint, both are asked there, never AWS.
func checkBucket(sess *awsSession, detectRegion bool, bucket string) (svc *s3.Client, err error) {
	svc = sess.s3Client()
	if !detectRegion && sess.cfg.Region != "" {
		return svc, nil
	}

	if isDirectoryBucket(bucket) { // neither request below works for one, and the SDK panics on the unsigned one
		if region := directoryBucketRegion(bucket); region != "" && !sess.hasCustomEndpoint() {
			return sess.s3Client(withRegion(region)), nil
		}
		if sess.cfg.Region != "" {
			return svc, nil
		}
		return svc, fmt.Errorf("finding the region of directory bucket %s: the zone in its name isn't one s3kor knows; "+
			"set the region, with --region", bucket)
	}

	region := sess.cfg.Region
	if region == "" {
		region = bucketListRegion
		svc = sess.s3Client(withRegion(region))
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

	// Its credentials won't work in any region S3 would name then: the name may be another account's bucket's.
	if sess.cfg.Region == "" && !sess.hasCustomEndpoint() && unknownAccessKey(err) {
		return svc, fmt.Errorf("finding the region of bucket %s: %s doesn't know these credentials; AWS GovCloud (US) and "+
			"China accounts need one of their own regions set, with --region: %w", bucket, region, err)
	}

	// Try getting the region via head-bucket, unsigned. Like aws-sdk-go v1's anonymous session, this client has the
	// region above but none of the session's S3 client options, except a custom endpoint and its path-style addressing: on
	// AWS, the bucket of that name is somebody else's.
	endpoint := svc.Options()
	anon := s3.NewFromConfig(sess.cfg, func(o *s3.Options) {
		o.Region = region
		o.Credentials = aws.AnonymousCredentials{}
		o.BaseEndpoint, o.UsePathStyle = endpoint.BaseEndpoint, endpoint.UsePathStyle
	})

	head, err := anon.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		if msg, ok := noSuchBucket(err); ok {
			return anon, fmt.Errorf("%s: %s", msg, bucket)
		}
		if found := refusedBucketRegion(err); found != "" {
			return sess.s3Client(withRegion(found)), nil
		}
		return anon, fmt.Errorf("finding the region of bucket %s: %w", bucket, err)
	}

	// HeadBucket's BucketRegion is the X-Amz-Bucket-Region response header, which another store may not send.
	if head.BucketRegion == nil {
		return svc, nil
	}
	return sess.s3Client(withRegion(normalizeBucketLocation(aws.ToString(head.BucketRegion)))), nil
}

// parseLocation parses a command's source or destination argument. An s3:// URI's bucket is what follows s3:// up to
// the next /, and its key everything after that, taken as typed (splitS3URI): a ?, # or % is part of the key, never a
// query, a fragment or an escape, and nothing is decoded. The returned URL holds them as the copier, lister and
// deleter read them: Host is the bucket and Path the key after a /, or "" for s3://bucket. Whether * and ? are
// wildcards is the command's to say (resolveSelection, literalDest). Anything else is a local path, taken as is
// (url.Parse would read a Windows path such as C:\data as the scheme "c"). An empty one is refused: kingpin/v2 passes
// a lone - through as an empty argument, as it does an empty one; cp tells a lone - (stdin or stdout) from the command
// line itself (stdioArgs) and doesn't parse it here (streamLocation). A - is never an S3 URI, so never a pattern.
func parseLocation(location string) (*url.URL, error) {
	if location == "" {
		return nil, errors.New("a source or destination can't be empty (- is stdin or stdout, for cp only)")
	}
	if strings.HasPrefix(strings.ToLower(location), "s3://") {
		bucket, key, err := splitS3URI(location)
		if err != nil {
			return nil, err
		}
		u := &url.URL{Scheme: "s3", Host: bucket}
		if strings.Contains(location[len("s3://"):], "/") {
			u.Path = "/" + key
		}
		return u, nil
	}
	return &url.URL{Path: location}, nil
}
