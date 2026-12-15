package main

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
)

// checkBucket checks a buckets region.  We use the HeadObject function as this is can be used anonymously and is not
// subject to the buckets policy like GetBucketRegion.  The region is returned in the header of the HTTP response.
func checkBucket(sess *session.Session, detectRegion bool, bucket string) (svc *s3.S3, err error) {
	svc = s3.New(sess)
	if !detectRegion && sess.Config.Region != nil {
		return svc, nil
	}

	result, err := svc.GetBucketLocation(&s3.GetBucketLocationInput{
		Bucket: aws.String(bucket),
	})

	if err == nil {
		svc = s3.New(sess, &aws.Config{MaxRetries: aws.Int(30),
			Region: aws.String(s3.NormalizeBucketLocation(*result.LocationConstraint))})

		return svc, err
	}

	if aerr, ok := err.(awserr.Error); ok {

		if aerr.Code() == s3.ErrCodeNoSuchBucket {
			return svc, fmt.Errorf("%s: %s", aerr.Message(), bucket)
		}

		//Try getting the region via head-object.
		anonSess, sessErr := session.NewSession(&aws.Config{
			Credentials: credentials.AnonymousCredentials,
			Region:      sess.Config.Region,
		})
		if sessErr != nil {
			return svc, sessErr
		}
		svc = s3.New(anonSess)

		req, _ := svc.HeadBucketRequest(&s3.HeadBucketInput{
			Bucket: aws.String(bucket),
		})

		if err = req.Send(); err != nil {
			if aerr, ok := err.(awserr.Error); ok && aerr.Code() == s3.ErrCodeNoSuchBucket {
				return svc, fmt.Errorf("%s: %s", aerr.Message(), bucket)
			}
			return svc, fmt.Errorf("finding the region of bucket %s: %w", bucket, err)
		}

		svc = s3.New(sess, &aws.Config{MaxRetries: aws.Int(30),
			Region: aws.String(s3.NormalizeBucketLocation(req.HTTPResponse.Header.Get("X-Amz-Bucket-Region")))})
	}

	return svc, err
}

// parseLocation parses a command's source or destination argument. An s3:// URI is parsed as a URL; anything else
// is a local path, taken as is. (url.Parse would read a Windows path such as C:\data as the scheme "c" with an
// empty path, and would mangle a local name containing ?, # or %.)
func parseLocation(location string) (*url.URL, error) {
	if strings.HasPrefix(strings.ToLower(location), "s3://") {
		return url.Parse(location)
	}
	return &url.URL{Path: location}, nil
}
