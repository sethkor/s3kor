package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// The multipart uploads in progress in a bucket: their parts are billed, and no object listing shows them.
// ls --multi-part lists them and du --multi-part adds them up (https://github.com/sethkor/s3kor/issues/309), and
// rm --multi-part aborts them (delete.go).

// eachUploadPage calls do with the uploads in progress that sel selects under source (a URL parseLocation and
// resolveSelection have made), a page of the listing at a time, in S3's order: by key, then by start. The date filters
// compare an upload's start. It stops at the first error, its own or do's.
func eachUploadPage(ctx context.Context, svc *s3.Client, source url.URL, sel *selection,
	do func([]types.MultipartUpload) error) error {
	in := &s3.ListMultipartUploadsInput{Bucket: aws.String(source.Host)}
	if prefix := sel.listPrefix(source); prefix != "" {
		in.Prefix = aws.String(prefix)
	}
	pages := s3.NewListMultipartUploadsPaginator(svc, in)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return err
		}
		var kept []types.MultipartUpload
		for _, u := range page.Uploads {
			if sel.matchKey(aws.ToString(u.Key)) && (!sel.hasAttrs() || sel.attrs.keep(0, aws.ToTime(u.Initiated))) {
				kept = append(kept, u)
			}
		}
		if err := do(kept); err != nil {
			return err
		}
	}
	return nil
}

// uploadParts is how many parts an upload in progress has so far, and their bytes.
type uploadParts struct {
	parts, bytes int64
	gone         bool // it completed, or was aborted, since it was listed
	err          error
}

// countParts lists the parts of an upload in bucket.
func countParts(ctx context.Context, svc *s3.Client, bucket string, u types.MultipartUpload) uploadParts {
	var n uploadParts
	pages := s3.NewListPartsPaginator(svc, &s3.ListPartsInput{Bucket: aws.String(bucket), Key: u.Key, UploadId: u.UploadId})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			var apiErr smithy.APIError
			if errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchUpload" {
				return uploadParts{gone: true}
			}
			return uploadParts{err: err}
		}
		for _, p := range page.Parts {
			n.parts++
			n.bytes += aws.ToInt64(p.Size)
		}
	}
	return n
}

// countAllParts is countParts for each of uploads, threads at once, in their order.
func countAllParts(ctx context.Context, svc *s3.Client, bucket string, uploads []types.MultipartUpload,
	threads int) []uploadParts {
	counts := make([]uploadParts, len(uploads))
	limit := make(semaphore, threads)
	var wg sync.WaitGroup
	for i, u := range uploads {
		limit.acquire(1)
		wg.Go(func() {
			defer limit.release(1)
			counts[i] = countParts(ctx, svc, bucket, u)
		})
	}
	wg.Wait()
	return counts
}

// checkLsUploads refuses the flags that ls --multi-part has no use for.
func checkLsUploads(uri *optionalValue, versions bool, sf *selectFlags) error {
	switch {
	case !uri.given:
		return errors.New("--multi-part needs an S3 URL: ls without one lists your buckets")
	case versions:
		return errors.New("--multi-part lists uploads, which have no versions, so it can't take --all-versions")
	}
	return checkUploadFilters(sf)
}

// checkUploadFilters refuses the size filters for a listing of uploads, ls's or du's.
func checkUploadFilters(sf *selectFlags) error {
	if sf.attrs.hasSize() {
		return errors.New("--multi-part: an upload in progress has no size yet, only its parts', so --min-size and " +
			"--max-size can't select one; give --newer-than or --older-than, which compare when it started")
	}
	return nil
}

// countUploads adds up the uploads in progress that sel selects under source, and their parts, for du --multi-part,
// with the parts of up to threads uploads listed at once. It fails if any upload's parts can't be listed: the total
// would be short.
func countUploads(ctx context.Context, svc *s3.Client, source url.URL, sel *selection, threads int) (*duTotals, error) {
	t := &duTotals{}
	err := eachUploadPage(ctx, svc, source, sel, func(uploads []types.MultipartUpload) error {
		for i, n := range countAllParts(ctx, svc, source.Host, uploads, threads) {
			if n.err != nil {
				return fmt.Errorf("the parts of the upload of %s: %w", aws.ToString(uploads[i].Key), n.err)
			}
			if !n.gone {
				t.add(n.bytes, uploadClass(uploads[i]))
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("listing the multipart uploads in s3://%s: %w", source.Host, err)
	}
	return t, nil
}

// runLsUploads is ls --multi-part: the uploads in progress on stdout, or a record each with --output=json.
func runLsUploads(sess *awsSession, jsonRep *jsonReporter) error {
	if err := checkLsUploads(lsPath, *lsAllVersions, lsSelect); err != nil {
		return asSetupError(err)
	}
	bl, err := NewBucketLister(*pDetectRegion, lsPath.value, false, *lsConcurrent, sess, lsSelect)
	if err != nil {
		return asSetupError(err)
	}
	return listUploads(bl.svc, bl.source, bl.sel, *lsConcurrent, os.Stdout, jsonRep)
}

// listUploads writes a line for each upload in progress: when it started, its storage class, its parts and their size
// so far, its upload ID and its key, with tabs between, so a script can cut them; the key is last, as it may hold
// anything. An upload whose parts can't be listed has a - for them, and the listing goes on; the error, once for all of
// them, is returned at the end. One that ends while it is being listed is left out.
func listUploads(svc *s3.Client, source url.URL, sel *selection, threads int, out io.Writer, jsonRep *jsonReporter) error {
	if jsonRep != nil {
		jsonRep.start(layoutCount)
	}
	ctx := context.Background()
	var listed, bytes, uncounted int64
	var firstErr error
	err := eachUploadPage(ctx, svc, source, sel, func(uploads []types.MultipartUpload) error {
		counts := countAllParts(ctx, svc, source.Host, uploads, threads)
		for i, u := range uploads {
			n := counts[i]
			if n.gone {
				continue
			}
			if n.err != nil {
				uncounted++
				if firstErr == nil {
					firstErr = n.err
				}
			}
			listed++
			bytes += n.bytes
			if jsonRep != nil {
				_ = jsonRep.write(uploadRecord(source.Host, u, n))
			} else if _, err := fmt.Fprintln(out, uploadLine(u, n)); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil && firstErr != nil {
		err = fmt.Errorf("the parts of %s couldn't be listed: %w", plural(uncounted, "upload"), firstErr)
	}
	if jsonRep != nil {
		jsonRep.finishUploads(listed, bytes, err)
	}
	return err
}

// uploadClass is the storage class u's object will have. S3 names STANDARD, but another store may leave it out.
func uploadClass(u types.MultipartUpload) string {
	if u.StorageClass == "" {
		return string(types.StorageClassStandard)
	}
	return string(u.StorageClass)
}

// uploadStarted is when u started, in RFC 3339 and UTC, or "" where the server doesn't say.
func uploadStarted(u types.MultipartUpload) string {
	if u.Initiated == nil {
		return ""
	}
	return u.Initiated.UTC().Format(time.RFC3339)
}

func uploadLine(u types.MultipartUpload, n uploadParts) string {
	started := uploadStarted(u)
	if started == "" {
		started = "-"
	}
	parts, size := plural(n.parts, "part"), humanBytes(n.bytes)
	if n.err != nil {
		parts, size = "-", "-"
	}
	return fmt.Sprintf("%s\t%s\t%s\t%s\t%s\t%s", started, uploadClass(u), parts, size, aws.ToString(u.UploadId),
		aws.ToString(u.Key))
}

// uploadRecord is u's --output=json record. parts and size are left out where they couldn't be listed.
func uploadRecord(bucket string, u types.MultipartUpload, n uploadParts) jsonRecord {
	key := aws.ToString(u.Key)
	rec := jsonRecord{Op: "multipart_upload", Src: s3URI(bucket, key), Key: key, UploadID: aws.ToString(u.UploadId),
		Started: uploadStarted(u), StorageClass: uploadClass(u)}
	if n.err == nil {
		rec.Parts, rec.Size = &n.parts, &n.bytes
	}
	return rec
}

// finishUploads writes the error, if any, then a summary that counts the uploads listed, with the bytes of their parts.
// Its objects are 0: an upload in progress isn't an object.
func (j *jsonReporter) finishUploads(listed, bytes int64, err error) {
	if err != nil {
		j.failed(err)
	}
	var zero int64
	failed := j.t.failures.Load()
	j.finishWith(jsonRecord{Uploads: &listed, Objects: &zero, Bytes: &bytes, Skipped: &zero, Kept: &zero, Deleted: &zero,
		Failed: &failed})
}
