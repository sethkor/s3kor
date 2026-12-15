package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type deleteError struct {
	error             error
	deleteObjectInput *s3.DeleteObjectsInput
}

type deleteErrorList struct {
	errorList []deleteError
}

// BucketDeleter stores everything we need to delete srcObjects in a bucket
type BucketDeleter struct {
	source    url.URL
	quiet     bool
	recursive bool
	multiPart bool
	total     int64
	objects   chan []types.Object
	versions  chan []types.ObjectIdentifier
	wg        sync.WaitGroup
	ewg       sync.WaitGroup
	svc       *s3.Client
	lister    *BucketLister
	errors    chan deleteError
	errorList deleteErrorList
	threads   semaphore // bounds the DeleteObjects calls in flight to --concurrent
	out       io.Writer // the progress count; os.Stdout when nil
	printMu   sync.Mutex
}

// progress prints the deleted count so far. The batches run at once, so the count is read and printed under printMu:
// a print never shows a count older than one already shown, and the last shows the total.
func (bd *BucketDeleter) progress() {
	bd.printMu.Lock()
	defer bd.printMu.Unlock()
	_, _ = fmt.Fprintf(bd.output(), "\r%d Deleted", atomic.LoadInt64(&bd.total))
}

func (bd *BucketDeleter) output() io.Writer {
	if bd.out == nil {
		return os.Stdout
	}
	return bd.out
}

func (de deleteError) Error() string {
	return de.error.Error()
}

func (del deleteErrorList) Error() string {
	if len(del.errorList) > 0 {
		out := make([]string, len(del.errorList))
		for i, err := range del.errorList {
			out[i] = err.Error()
		}
		return strings.Join(out, "\n")
	}
	return ""
}

// collectErrors processes any any errors passed via the error channel
// and stores them in the errorList
func (bd *BucketDeleter) collectErrors() {
	defer bd.ewg.Done()
	for err := range bd.errors {
		bd.errorList.errorList = append(bd.errorList.errorList, err)
	}
}

func (bd *BucketDeleter) deleteObjects() func(item []types.ObjectIdentifier) {
	return func(item []types.ObjectIdentifier) {
		defer bd.wg.Done()
		defer bd.threads.release(1)

		deleteInput := s3.DeleteObjectsInput{
			Bucket: aws.String(bd.source.Host),
			Delete: &types.Delete{
				Objects: item,
				Quiet:   aws.Bool(true)},
		}

		_, err := bd.svc.DeleteObjects(context.Background(), &deleteInput)

		atomic.AddInt64(&bd.total, int64(len(item)))
		if !bd.quiet {
			bd.progress()
		}

		if err != nil {
			bd.errors <- deleteError{
				error:             err,
				deleteObjectInput: &deleteInput,
			}
		}

	}
}

func (bd *BucketDeleter) deleteAllObjects(versions bool) {
	deleteObjectsFunc := bd.deleteObjects()
	if !bd.quiet {
		_, _ = fmt.Fprint(bd.output(), "0 Deleted")
	}

	if versions {
		for item := range bd.versions {
			bd.wg.Add(1)
			bd.threads.acquire(1)
			go deleteObjectsFunc(item)
		}
	} else {
		for item := range bd.objects {

			//convert from srcObjects to object identifiers
			identifiers := make([]types.ObjectIdentifier, len(item))
			for pos, object := range item {
				identifiers[pos] = types.ObjectIdentifier{
					Key: object.Key,
				}
			}

			bd.wg.Add(1)
			bd.threads.acquire(1)
			go deleteObjectsFunc(identifiers)
		}
	}

	bd.wg.Wait()
	if !bd.quiet {
		_, _ = fmt.Fprintln(bd.output())
	}
	close(bd.errors)

}

func (bd *BucketDeleter) abortMultiPartUploads() {
	defer bd.wg.Done()
	ctx := context.Background()
	pages := s3.NewListMultipartUploadsPaginator(bd.svc, &s3.ListMultipartUploadsInput{
		Bucket: aws.String(bd.source.Host),
	})
	for pages.HasMorePages() {
		result, err := pages.NextPage(ctx)
		if err != nil {
			bd.errors <- deleteError{
				error: err,
			}
			break
		}

		for _, upload := range result.Uploads {
			_, err := bd.svc.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
				Bucket:   result.Bucket,
				Key:      upload.Key,
				UploadId: upload.UploadId,
			})

			if err != nil {
				bd.errors <- deleteError{
					error: err,
				}
			}
		}
	}
}

func (bd *BucketDeleter) delete() error {

	var err error

	versions := bd.versions != nil

	if versions || bd.recursive {

		if bd.multiPart {
			bd.wg.Add(1)
			go bd.abortMultiPartUploads()
		}

		// ewg is for the error collector, added before it starts so ewg.Wait can't return first. It returns once
		// deleteAllObjects has closed bd.errors, which it does only after every delete (and abortMultiPartUploads) is
		// done, so ewg.Wait alone waits for them all.
		bd.ewg.Add(1)
		go bd.collectErrors()
		go bd.deleteAllObjects(versions)

		if versions {
			// bd.recursive determines if an exact match is looked for when looking for versions.  if the value is true
			// then an exact match is not searched for.
			err = bd.lister.listObjectVersions(!bd.recursive)
		} else {

			err = bd.lister.listObjects(false)
		}

		// Wait for deletes still in flight and their errors, even when the listing failed. Not bd.wg.Wait here:
		// deleteAllObjects may not have added its first delete yet.
		bd.ewg.Wait()

		if len(bd.errorList.errorList) > 0 {
			if err != nil {
				return errors.Join(err, bd.errorList)
			}
			return bd.errorList
		}
		if err != nil {
			return err
		}
	} else {

		_, err = bd.svc.DeleteObject(context.Background(), &s3.DeleteObjectInput{
			Bucket: aws.String(bd.source.Host),
			Key:    aws.String(bd.source.Path[1:]),
		})

	}
	return err

}

// NewBucketDeleter creates a new BucketDeleter struct initialized with all variables needed to list a bucket
func NewBucketDeleter(detectRegion bool, source string, quite bool, threads int, versions bool, recursive bool, multiPart bool, sess *awsSession) (*BucketDeleter, error) {

	sourceURL, err := url.Parse(source)
	if err != nil {
		return nil, err
	}

	if sourceURL.Scheme != "s3" {
		return nil, errors.New("usage: aws s3 rm <S3Uri> ")

	}

	if !recursive {
		invalidPath := false
		if sourceURL.Path == "" {
			invalidPath = true
		} else {
			lastchar := []rune(sourceURL.Path)[len(sourceURL.Path)-1]
			if lastchar == os.PathSeparator {
				invalidPath = true
			}
		}
		if invalidPath {
			return nil, errors.New("must pass an object in the bucket to remove, not just the bucket name or use --recursive instead")
		}
	}

	bd := &BucketDeleter{
		source:    *sourceURL,
		quiet:     quite,
		wg:        sync.WaitGroup{},
		total:     0,
		recursive: recursive,
		multiPart: multiPart,
		errors:    make(chan deleteError, threads),
		threads:   make(semaphore, threads),
	}

	bd.lister, err = NewBucketLister(detectRegion, source, versions, threads, sess)

	if err != nil {
		return nil, err
	}

	if versions {
		bd.versions = make(chan []types.ObjectIdentifier, threads)
		bd.lister.versions = bd.versions
	} else {
		bd.objects = make(chan []types.Object, threads)
		bd.lister.objects = bd.objects
	}

	bd.svc, err = checkBucket(sess, detectRegion, sourceURL.Host)
	if err != nil {
		return nil, err
	}

	return bd, nil
}
