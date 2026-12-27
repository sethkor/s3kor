package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// presign: a presigned URL for an object. The command is made in the command table (commands.go).
var (
	presignExpiresIn *int64
	presignPut       *bool
	presignPath      *string
)

// maxPresignExpiry is the longest a presigned URL can last: 7 days, S3's limit for Signature Version 4.
const maxPresignExpiry = 604800

func init() {
	presignExpiresIn = presignCmd.Flag("expires-in", "Seconds until the URL expires: 3600 (an hour) by default, "+
		"604800 (7 days) at most. A URL signed with temporary credentials stops working when they expire, whichever is "+
		"sooner.").Default("3600").Int64()
	presignPut = presignCmd.Flag("put", "A URL for uploading the object with an HTTP PUT, rather than downloading it").
		Default("false").Bool()
	presignPath = presignCmd.Arg("S3Uri", "s3://bucket/key").Required().String()
	addCommand(presignCmd, command{run: func(sess *awsSession, rep reporter) error {
		return presignObject(sess, *pDetectRegion, *pNoSignRequest, *presignPath, *presignPut, *presignExpiresIn, os.Stdout, rep.note)
	}, noJSON: true})
}

// checkExpiresIn refuses an --expires-in outside 1 second to 7 days.
func checkExpiresIn(expiresIn int64) error {
	if expiresIn < 1 || expiresIn > maxPresignExpiry {
		return asSetupError(fmt.Errorf("--expires-in %d: want 1 to %d seconds (7 days)", expiresIn, maxPresignExpiry))
	}
	return nil
}

// presignURL signs a GET (or with put, a PUT) of the object for expiresIn seconds. The SDK's presigned PutObject
// signs no checksum (TestPresignURL checks), so whoever uses a PUT URL can send any body.
func presignURL(ctx context.Context, svc *s3.Client, bucket, key string, put bool, expiresIn int64) (string, error) {
	if err := checkExpiresIn(expiresIn); err != nil {
		return "", err
	}
	ps := s3.NewPresignClient(svc, s3.WithPresignExpires(time.Duration(expiresIn)*time.Second))
	if put {
		req, err := ps.PresignPutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil {
			return "", err
		}
		return req.URL, nil
	}
	req, err := ps.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return "", err
	}
	return req.URL, nil
}

// presignObject is presign: it prints the URL, as aws s3 presign does. Signing makes no request, but finding the
// bucket's region may (--detect-region, or no region configured). --no-sign-request (noSignRequest) is refused first,
// here rather than by the caller, so no path prints an unsigned URL. note takes a warning, if there is one.
func presignObject(sess *awsSession, detectRegion, noSignRequest bool, uri string, put bool, expiresIn int64, out io.Writer,
	note func(string)) error {
	if err := presignSigns(noSignRequest); err != nil {
		return err
	}
	bucket, key, err := objectURI(uri)
	if err != nil {
		return asSetupError(err)
	}
	if err = checkExpiresIn(expiresIn); err != nil {
		return err
	}
	svc, err := checkBucket(sess, detectRegion, bucket)
	if err != nil {
		return asSetupError(err)
	}
	u, err := presignURL(context.Background(), svc, bucket, key, put, expiresIn)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintln(out, u)
	if msg := expiresEarly(svc.Options().Credentials, time.Now().Add(time.Duration(expiresIn)*time.Second)); msg != "" {
		note(msg)
	}
	return nil
}

// expiresEarly is a note for a URL that ends sooner than asked, at until, as creds, which signed it, expire first; "" for
// none, or where the credentials don't say when they expire (a session token from the environment, say).
func expiresEarly(creds aws.CredentialsProvider, until time.Time) string {
	c, err := creds.Retrieve(context.Background()) // those just signed with: the SDK keeps them
	if err != nil || !c.CanExpire || !c.Expires.Before(until) {
		return ""
	}
	return "the URL stops working at " + expiryText(c.Expires) + ", before --expires-in, as the credentials that signed it " +
		"expire then"
}
