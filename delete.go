package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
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
	rep       reporter // what rm says it does (--output)
	recursive bool
	multiPart bool
	objects   chan []types.Object
	versions  chan []types.ObjectIdentifier
	wg        sync.WaitGroup
	ewg       sync.WaitGroup
	svc       *s3.Client
	lister    *BucketLister
	errors    chan deleteError
	errorList deleteErrorList
	threads   semaphore  // bounds the DeleteObjects calls in flight to --concurrent
	versionID string     // rm --version-id: the version to delete, of the one object (versionedObject checks)
	dryRun    bool       // --dry-run: report what would be deleted or aborted, and change nothing
	sel       *selection // the wildcards and filters (match.go), nil for every key under the source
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
		bd.rep.failed(err)
	}
}

// keyFailed is a key that DeleteObjects reported it couldn't delete.
type keyFailed struct {
	uri, versionID string // the object's S3 URI, and its version if one was given
	code, message  string
}

func (kf keyFailed) Error() string {
	what := kf.uri
	if kf.versionID != "" {
		what += " (version " + kf.versionID + ")"
	}
	return fmt.Sprintf("%s: %s: %s", what, kf.code, kf.message)
}

// deleted is the event for a deleted object: its S3 URI, and its version where one was given.
func (bd *BucketDeleter) deleted(key, versionID string) objectEvent {
	return objectEvent{op: opDelete, src: s3URI(bd.source.Host, key), versionID: versionID}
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

		bd.rep.found(int64(len(item)), 0)
		if bd.dryRun {
			for _, id := range item {
				ev := bd.deleted(aws.ToString(id.Key), aws.ToString(id.VersionId))
				ev.dryRun = true
				bd.rep.done(ev)
			}
			return
		}
		out, err := bd.svc.DeleteObjects(context.Background(), &deleteInput)
		if err != nil {
			bd.errors <- deleteError{
				error:             err,
				deleteObjectInput: &deleteInput,
			}
			return
		}

		// With Quiet set, S3 lists only the keys it couldn't delete; every other key in the batch is gone.
		// An error without a version ID (an S3-compatible server may leave it out) fails every version of its key.
		failed := make(map[string]bool, len(out.Errors))
		for _, e := range out.Errors {
			failed[objectID(e.Key, e.VersionId)] = true
			bd.errors <- deleteError{error: keyFailed{uri: s3URI(bd.source.Host, aws.ToString(e.Key)),
				versionID: aws.ToString(e.VersionId), code: aws.ToString(e.Code), message: aws.ToString(e.Message)}}
		}
		for _, id := range item {
			if failed[objectID(id.Key, id.VersionId)] || failed[objectID(id.Key, nil)] {
				continue
			}
			bd.rep.done(bd.deleted(aws.ToString(id.Key), aws.ToString(id.VersionId)))
		}
	}
}

// objectID names an object version for comparing a batch with DeleteObjects' errors: its key, and its version if
// given. A NUL can't be in a key, so two never run together.
func objectID(key, versionID *string) string {
	return aws.ToString(key) + "\x00" + aws.ToString(versionID)
}

func (bd *BucketDeleter) deleteAllObjects(versions bool) {
	deleteObjectsFunc := bd.deleteObjects()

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
	close(bd.errors)

}

func (bd *BucketDeleter) abortMultiPartUploads() {
	defer bd.wg.Done()
	ctx := context.Background()
	// Only the uploads of the keys rm selects: under its prefix, matching its wildcards and filters.
	in := &s3.ListMultipartUploadsInput{Bucket: aws.String(bd.source.Host)}
	if prefix := bd.sel.listPrefix(bd.source); prefix != "" {
		in.Prefix = aws.String(prefix)
	}
	pages := s3.NewListMultipartUploadsPaginator(bd.svc, in)
	for pages.HasMorePages() {
		result, err := pages.NextPage(ctx)
		if err != nil {
			bd.errors <- deleteError{
				error: err,
			}
			break
		}

		for _, upload := range result.Uploads {
			if !bd.sel.matchKey(aws.ToString(upload.Key)) {
				continue
			}
			// An upload has no size yet (NewBucketDeleter refuses the size filters with --multi-part); the date
			// filters compare its start.
			if bd.sel.hasAttrs() && !bd.sel.attrs.keep(0, aws.ToTime(upload.Initiated)) {
				continue
			}
			// Without -r or a pattern, rm names one key (--all-versions deletes that exact key's versions).
			if !bd.recursive && !bd.sel.hasPattern() && aws.ToString(upload.Key) != strings.TrimPrefix(bd.source.Path, "/") {
				continue
			}
			if bd.dryRun {
				bd.rep.note(fmt.Sprintf("--dry-run: would abort the multipart upload of %s (upload ID %s)",
					s3URI(bd.source.Host, aws.ToString(upload.Key)), aws.ToString(upload.UploadId)))
				continue
			}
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

// oneKeyAttrsKept reports whether the size and date filters keep the one object rm names (at bd.versionID, if given),
// read with a HeadObject. found is false for an object that isn't there (or whose current version is a delete
// marker): it has no size or date to match. A --version-id naming a delete marker is there: S3 answers its HeadObject
// with 405 Method Not Allowed, x-amz-delete-marker: true and the marker's Last-Modified, and it is matched as --all-versions matches a delete
// marker, by that date with a size of 0 (https://github.com/sethkor/s3kor/issues/159).
func (bd *BucketDeleter) oneKeyAttrsKept(key string) (keep, found bool, err error) {
	in := &s3.HeadObjectInput{Bucket: aws.String(bd.source.Host), Key: aws.String(key)}
	if bd.versionID != "" {
		in.VersionId = aws.String(bd.versionID)
	}
	h, err := bd.svc.HeadObject(context.Background(), in)
	if err != nil {
		var nf *types.NotFound
		if errors.As(err, &nf) {
			return false, false, nil
		}
		if bd.versionID != "" {
			if modified, ok := deleteMarkerModified(err); ok {
				return bd.sel.keepAttrs(key, 0, modified), true, nil
			}
		}
		return false, false, err
	}
	return bd.sel.keepAttrs(key, aws.ToInt64(h.ContentLength), aws.ToTime(h.LastModified)), true, nil
}

func (bd *BucketDeleter) delete() error {
	bd.rep.start(layoutCount)
	err := bd.deleteAll()
	bd.rep.finish()
	return err
}

// deleteAll deletes what delete was asked to, and reports each object deleted and each failure.
func (bd *BucketDeleter) deleteAll() error {
	versions := bd.versions != nil

	if versions && !bd.recursive && !bd.sel.hasPattern() {
		if key := bd.source.Path[1:]; !bd.sel.matchKey(key) {
			bd.rep.note(s3URI(bd.source.Host, key) + ": left out by " + bd.sel.keyFilterNames() + ", so nothing is deleted")
			return nil
		}
	}
	if !versions && !bd.recursive && !bd.sel.hasPattern() {
		key := bd.source.Path[1:]
		if !bd.sel.matchKey(key) {
			bd.rep.note(s3URI(bd.source.Host, key) + ": left out by " + bd.sel.keyFilterNames() + ", so nothing is deleted")
			return nil
		}
		if bd.sel.hasAttrs() {
			keep, found, err := bd.oneKeyAttrsKept(key)
			if err != nil {
				bd.rep.failed(objectError{err: err, src: s3URI(bd.source.Host, key), versionID: bd.versionID})
				return err
			}
			if !found {
				bd.rep.note(s3URI(bd.source.Host, key) + ": not there (or a delete marker), so it has no size or " +
					"date to match and nothing is deleted")
				return nil
			}
			if !keep {
				bd.rep.note(attrOutNote(s3URI(bd.source.Host, key), "deleted"))
				return nil
			}
		}
		bd.rep.found(1, 0)
		if bd.dryRun {
			ev := bd.deleted(key, bd.versionID)
			ev.dryRun = true
			bd.rep.done(ev)
			return nil
		}
		in := &s3.DeleteObjectInput{
			Bucket: aws.String(bd.source.Host),
			Key:    aws.String(key),
		}
		if bd.versionID != "" {
			in.VersionId = aws.String(bd.versionID)
		}
		_, err := bd.svc.DeleteObject(context.Background(), in)
		if err != nil {
			bd.rep.failed(objectError{err: err, src: s3URI(bd.source.Host, key), versionID: bd.versionID})
			return err
		}
		bd.rep.done(bd.deleted(key, bd.versionID))
		return nil
	}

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

	var err error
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
	if err != nil {
		// Listed with the other failures, so the summary's count and main's agree (failureCount).
		bd.errorList.errorList = append([]deleteError{{error: err}}, bd.errorList.errorList...)
		bd.rep.failed(err)
	}
	if len(bd.errorList.errorList) > 0 {
		return bd.errorList
	}
	return nil
}

// NewBucketDeleter creates a new BucketDeleter struct initialized with all variables needed to list a bucket. sf is
// rm's --include, --exclude and --raw (nil for none: then a wildcard is refused).
func NewBucketDeleter(detectRegion bool, source string, rep reporter, threads int, versions bool, recursive bool,
	multiPart bool, sess *awsSession, sf *selectFlags) (*BucketDeleter, error) {

	sourceURL, err := parseLocation(source)
	if err != nil {
		return nil, err
	}

	if sourceURL.Scheme != "s3" {
		return nil, errors.New("usage: aws s3 rm <S3Uri> ")

	}

	sel, err := resolveSelection(sourceURL, sf, recursive)
	if err != nil {
		return nil, err
	}
	if multiPart && sel.hasAttrs() && sel.attrs.hasSize() {
		return nil, errors.New("--multi-part: an upload in progress has no size yet, so --min-size and --max-size " +
			"can't select one; give --newer-than or --older-than, which compare when it started")
	}
	// Without -r, one object's key: not the bucket, nor a key ending in / (a folder), unless wildcards say which keys.
	// A key's last character is a /, whatever the OS's path separator.
	if !recursive && !sel.hasPattern() && (len(sourceURL.Path) < 2 || strings.HasSuffix(sourceURL.Path, "/")) {
		return nil, errors.New("must pass an object in the bucket to remove, not just the bucket name or use --recursive instead")
	}

	svc, err := checkBucket(sess, detectRegion, sourceURL.Host)
	if err != nil {
		return nil, err
	}
	return newBucketDeleterWithSvc(*sourceURL, sel, rep, threads, versions, recursive, multiPart, svc), nil
}

// newBucketDeleterWithSvc makes a BucketDeleter of source (a URL parseLocation and resolveSelection have made) with
// sel, its selection, that works through svc, a client already in the bucket's region.
func newBucketDeleterWithSvc(source url.URL, sel *selection, rep reporter, threads int, versions, recursive,
	multiPart bool, svc *s3.Client) *BucketDeleter {
	if rep == nil {
		rep = silentReporter{}
	}
	bd := &BucketDeleter{
		svc:       svc,
		source:    source,
		sel:       sel,
		rep:       rep,
		wg:        sync.WaitGroup{},
		recursive: recursive,
		multiPart: multiPart,
		errors:    make(chan deleteError, threads),
		threads:   make(semaphore, threads),
	}

	bd.lister = NewBucketListerWithSvc(source, sel, versions, threads, svc)

	if versions {
		bd.versions = make(chan []types.ObjectIdentifier, threads)
		bd.lister.versions = bd.versions
	} else {
		bd.objects = make(chan []types.Object, threads)
		bd.lister.objects = bd.objects
	}
	return bd
}

// deleteMarkerModified reads a delete marker's Last-Modified from err, a HeadObject's failure for a version: S3
// answers a delete marker's version with 405 Method Not Allowed, x-amz-delete-marker: true and the marker's date. ok
// is false for any other failure: a 405 without that header (a store refusing the request for its own reason, which
// must not read as a size of 0 and let a delete through), or without a date to match.
func deleteMarkerModified(err error) (modified time.Time, ok bool) {
	var re *awshttp.ResponseError
	if !errors.As(err, &re) || re.HTTPStatusCode() != http.StatusMethodNotAllowed || re.Response == nil ||
		re.Response.Header.Get("X-Amz-Delete-Marker") != "true" {
		return time.Time{}, false
	}
	modified, perr := http.ParseTime(re.Response.Header.Get("Last-Modified"))
	return modified, perr == nil
}
