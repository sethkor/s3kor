package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ls with no argument: the account's buckets (https://github.com/sethkor/s3kor/issues/299).

// optionalValue is an argument that can be left out. given tells that from an empty one, so a script's
// s3kor ls "$UNSET" is still refused rather than listing the buckets.
type optionalValue struct {
	value string
	given bool
}

func (o *optionalValue) Set(s string) error {
	o.value, o.given = s, true
	return nil
}

func (o *optionalValue) String() string { return o.value }

func optionalArg(arg *kingpin.ArgClause) *optionalValue {
	o := &optionalValue{}
	arg.SetValue(o)
	return o
}

// bucketsPerPage is ListBuckets' MaxBuckets. Asking for pages is also what makes S3 give each bucket's Region, and an
// account with a quota over 10,000 buckets refuses a request without it.
const bucketsPerPage = 1000

// bucketListRegion is where ListBuckets is sent when no Region is set: any Region answers for all of them, but those of
// AWS's other partitions (GovCloud, China), whose credentials need --region. A bucket's own Region is looked up from it
// too (checkBucket).
const bucketListRegion = "us-east-1"

// runLsBuckets lists the buckets on stdout: their names, with long (--long) each after its creation date and Region, or a
// record each with --output=json (jsonRep not nil).
func runLsBuckets(sess *awsSession, long bool, jsonRep *jsonReporter) error {
	if err := checkLsBuckets(*lsAllVersions, lsSelect, *pNoSignRequest && !sess.hasCustomEndpoint()); err != nil {
		return asSetupError(err)
	}
	return listBuckets(sess, os.Stdout, long, jsonRep)
}

// checkLsBuckets refuses what can't apply to a list of buckets: the flags that select keys, and, to AWS, an unsigned
// request, which has no account to list.
func checkLsBuckets(versions bool, sf *selectFlags, unsigned bool) error {
	switch {
	case versions:
		return errors.New("--all-versions needs an S3 URL: ls without one lists your buckets")
	case len(sf.rules) > 0 || sf.raw || sf.attrs.set() || sf.keys.set():
		return errors.New("--include, --exclude, --raw, the size and date filters, --start-after and --stop-at select " +
			"keys, so they need an S3 URL: ls without one lists your buckets")
	case unsigned:
		return errors.New("ls without an S3 URL lists your credentials' buckets, so it can't take --no-sign-request")
	}
	return nil
}

// listBuckets writes each page's buckets as it comes, in S3's order.
func listBuckets(sess *awsSession, out io.Writer, long bool, jsonRep *jsonReporter) error {
	var opts []func(*s3.Options)
	if sess.cfg.Region == "" {
		opts = append(opts, withRegion(bucketListRegion))
	}
	if jsonRep != nil {
		jsonRep.start(layoutCount)
	}
	pages := s3.NewListBucketsPaginator(sess.s3Client(opts...), &s3.ListBucketsInput{MaxBuckets: aws.Int32(bucketsPerPage)},
		func(o *s3.ListBucketsPaginatorOptions) { o.StopOnDuplicateToken = true })
	var listed int64
	var err error
	for err == nil && pages.HasMorePages() {
		var page *s3.ListBucketsOutput
		if page, err = pages.NextPage(context.Background()); err != nil {
			break
		}
		for _, b := range page.Buckets {
			if jsonRep != nil {
				_ = jsonRep.write(bucketRecord(b))
			} else if _, err = fmt.Fprintln(out, bucketLine(b, long)); err != nil {
				break
			}
			listed++
		}
	}
	if jsonRep != nil {
		jsonRep.finishBuckets(listed, err)
	}
	return err
}

// bucketLine is b's line: its name, with long after its creation date and Region, with tabs between. Either is - where
// the server doesn't send it.
func bucketLine(b types.Bucket, long bool) string {
	name := aws.ToString(b.Name)
	if !long {
		return name
	}
	region := aws.ToString(b.BucketRegion)
	if region == "" {
		region = "-"
	}
	return longTime(b.CreationDate) + "\t" + region + "\t" + name
}

// bucketRecord is b's --output=json record. Region is left out where the server doesn't send it.
func bucketRecord(b types.Bucket) jsonRecord {
	rec := jsonRecord{Op: "bucket", Bucket: aws.ToString(b.Name), Region: aws.ToString(b.BucketRegion)}
	if b.CreationDate != nil {
		rec.Created = b.CreationDate.UTC().Format(time.RFC3339)
	}
	return rec
}

// finishBuckets writes the error, if any, then a summary that counts the buckets listed. Its objects and bytes are 0:
// a bucket isn't an object.
func (j *jsonReporter) finishBuckets(listed int64, err error) {
	if err != nil {
		j.failed(err)
	}
	var zero int64
	failed := j.t.failures.Load()
	j.finishWith(jsonRecord{Buckets: &listed, Objects: &zero, Bytes: &zero, Skipped: &zero, Kept: &zero, Deleted: &zero,
		Failed: &failed})
}
