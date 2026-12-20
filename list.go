package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
)

// objectCounter stores the total object count ans sum of object sizes returned in a listObjects page.  This is useful
// for things that track prgress such as a progress bar
type objectCounter struct {
	count int
	size  int64
}

// BucketLister stores everything we need to list a bucket, be it for ls output or processing for a copy or remove
// operation
type BucketLister struct {
	source   url.URL
	objects  chan []types.Object
	versions chan []types.ObjectIdentifier
	sizeChan chan objectCounter
	wg       sync.WaitGroup
	svc      *s3.Client
	threads  int
	// json, for ls --output=json, takes the listing instead of the plain lines: a record per object or version.
	json *jsonReporter

	errMu   sync.Mutex
	listErr error // a listing failure, for listings run in a goroutine; see listError

	ctx    context.Context    // the object listing's; stop cancels it
	cancel context.CancelFunc //

	// onlyKey, when set (mv without -r), keeps only the object with this key from listObjects' pages, rather than
	// every key the source prefixes.
	onlyKey string
	// onlyKeyFound is set once listObjects has found onlyKey (mv: a key that doesn't exist is a failure).
	onlyKeyFound atomic.Bool
	// filteredOut is set when the one key of a single-key listing (onlyKey, versionID) is there but --include/--exclude
	// or the size and date filters leave it out, so the copier can say why nothing was copied (filteredOutNote).
	filteredOut atomic.Bool
	// attrOut is set with filteredOut when the key filters kept the key and the size and date filters left it out.
	attrOut atomic.Bool
	// versionID, when set (cp --version-id), makes listObjects give the one version of the source's object instead of
	// listing its prefix: see listVersion.
	versionID string
	// sel, when set, is the source's wildcards and filters: the listing asks for its prefix and gives only the keys it
	// selects (match.go).
	sel *selection
	// onExcluded, when set (sync --delete to a local folder), is called with each listed key sel leaves out, from the
	// listing's goroutine.
	onExcluded func(key string)
}

// stop ends the object listing early, at once: the cancel aborts the page in flight too, and that is no error. Its
// channel is still closed.
func (bl *BucketLister) stop() {
	bl.cancel()
}

// setListError records a listing failure for listError.
func (bl *BucketLister) setListError(err error) {
	bl.errMu.Lock()
	defer bl.errMu.Unlock()
	bl.listErr = err
}

// listError returns the failure of a listing run in a goroutine. It is set before the listing closes its output
// channel, so a consumer that has read that channel to the end sees it.
func (bl *BucketLister) listError() error {
	if bl == nil {
		return nil
	}
	bl.errMu.Lock()
	defer bl.errMu.Unlock()
	return bl.listErr
}

// Process the output of a list object versionsoperation.  Stores the srcObjects found in a channel of Object Identifiers.
// delete markers which are really srcObjects themselves are also processed and stored on the channel.  For exact match
// operations we filter the result to llook for exact matches.
func (bl *BucketLister) processListObjectsVersionsOutput(exactMatchKey string) func(versions []types.ObjectVersion, deleters []types.DeleteMarkerEntry) {

	if exactMatchKey == "" {
		return func(versions []types.ObjectVersion, deleters []types.DeleteMarkerEntry) {
			defer bl.wg.Done()
			objectList := make([]types.ObjectIdentifier, len(versions)+len(deleters))
			objectPos := 0

			for _, item := range versions {
				objectList[objectPos] = types.ObjectIdentifier{Key: item.Key, VersionId: item.VersionId}
				objectPos++
			}

			for _, item := range deleters {
				objectList[objectPos] = types.ObjectIdentifier{Key: item.Key, VersionId: item.VersionId}
				objectPos++
			}

			bl.versions <- objectList
		}
	}
	return func(versions []types.ObjectVersion, deleters []types.DeleteMarkerEntry) {
		defer bl.wg.Done()
		objectList := make([]types.ObjectIdentifier, 0, len(versions)+len(deleters))

		for _, item := range versions {
			if aws.ToString(item.Key) == exactMatchKey {
				objectList = append(objectList, types.ObjectIdentifier{Key: item.Key, VersionId: item.VersionId})
			}
		}

		for _, item := range deleters {
			if aws.ToString(item.Key) == exactMatchKey {
				objectList = append(objectList, types.ObjectIdentifier{Key: item.Key, VersionId: item.VersionId})
			}
		}
		bl.versions <- objectList
	}
}

// Process the output of a list object operation.  Stores the srcObjects found in a channel of Object Identifiers.  Also
// optionally stores size and count of cobjects in a seperate channel
func (bl *BucketLister) processListObjectsOutput(withSize bool) func(contents []types.Object) {

	return func(contents []types.Object) {
		defer bl.wg.Done()

		bl.objects <- contents

		if withSize {

			var fileSizeTotal int64
			objectPos := 0

			for _, item := range contents {
				objectPos++
				if withSize {
					fileSizeTotal += aws.ToInt64(item.Size)
				}
			}

			bl.sizeChan <- objectCounter{
				count: objectPos,
				size:  fileSizeTotal,
			}
		}
	}
}

// Lists srcObjects and their versions in a bucket
func (bl *BucketLister) listObjectVersions(exactMatch bool) error {
	defer close(bl.versions)
	var logger = zap.S()
	logger.Infof("Listing all object versions and delete markers in bucket: %s", bl.source.RawPath)
	listVersionsInput := s3.ListObjectVersionsInput{
		Bucket: aws.String(bl.source.Host),
	}
	if prefix := bl.sel.listPrefix(bl.source); prefix != "" {
		listVersionsInput.Prefix = aws.String(prefix)
	}
	var exactMatchKey string
	if exactMatch && !bl.sel.hasPattern() { // with wildcards, the pattern says which keys
		exactMatchKey = strings.TrimPrefix(bl.source.Path, "/")
	}
	// The keys after it; matchKey keeps the range exact either way. Not for one exact key (rm --all-versions without
	// -r), which deleteAll has already checked against the range, nor when every listed key out of range must be seen
	// (onExcluded).
	bounded := exactMatchKey == "" && bl.onExcluded == nil
	rl := bl.sel.rangeListing(bl.source.Host)
	if after := rl.startAfter(); after != "" && bounded {
		listVersionsInput.KeyMarker = aws.String(after)
	}
	processListObjectsVersionsOutputFunc := bl.processListObjectsVersionsOutput(exactMatchKey)

	var err error
	pages := s3.NewListObjectVersionsPaginator(bl.svc, &listVersionsInput)
	for pages.HasMorePages() {
		var result *s3.ListObjectVersionsOutput
		result, err = pages.NextPage(context.Background())
		if err != nil {
			break
		}

		// The page ends at NextKeyMarker when there are more: past --stop-at, no later page of a listing in order has a
		// key to keep.
		rl.keys(len(result.Versions), func(i int) string { return aws.ToString(result.Versions[i].Key) })
		rl.keys(len(result.DeleteMarkers), func(i int) string { return aws.ToString(result.DeleteMarkers[i].Key) })
		past := bounded && rl.stop(aws.ToString(result.NextKeyMarker))
		if bl.sel != nil {
			result.Versions = slices.DeleteFunc(result.Versions, func(v types.ObjectVersion) bool {
				key := aws.ToString(v.Key)
				return !bl.sel.matchKey(key) || !bl.sel.keepAttrs(key, aws.ToInt64(v.Size), aws.ToTime(v.LastModified))
			})
			// A delete marker has no content: its size is 0.
			result.DeleteMarkers = slices.DeleteFunc(result.DeleteMarkers, func(m types.DeleteMarkerEntry) bool {
				key := aws.ToString(m.Key)
				return !bl.sel.matchKey(key) || !bl.sel.keepAttrs(key, 0, aws.ToTime(m.LastModified))
			})
		}
		if bl.json != nil {
			bl.listedVersions(result.Versions, result.DeleteMarkers)
		}
		if len(result.Versions)+len(result.DeleteMarkers) > 0 {
			bl.wg.Add(1)
			go processListObjectsVersionsOutputFunc(result.Versions, result.DeleteMarkers)
		}
		if past {
			break
		}
	}

	bl.wg.Wait()

	if err != nil {
		err = fmt.Errorf("listing versions in s3://%s: %w", bl.source.Host, err)
		bl.setListError(err)
	}

	return err
}

// Prints objets found in the list operation. With json, versions are reported as they are listed (listedVersions),
// so here they are only drained.
func (bl *BucketLister) printAllObjects(versions bool) {
	if versions {
		for item := range bl.versions {
			if bl.json != nil {
				continue
			}
			for _, object := range item {
				fmt.Println(aws.ToString(object.VersionId) + " " + aws.ToString(object.Key))
			}
		}
	} else {
		for item := range bl.objects {
			for _, object := range item {
				if bl.json != nil {
					bl.json.listed(bl.listRecord(object.Key, object.Size, object.LastModified, object.ETag,
						string(object.StorageClass), nil))
					continue
				}
				fmt.Println(aws.ToString(object.Key))
			}
		}
	}

}

// listedVersions reports a page of versions and delete markers to bl.json.
func (bl *BucketLister) listedVersions(versions []types.ObjectVersion, markers []types.DeleteMarkerEntry) {
	for _, v := range versions {
		rec := bl.listRecord(v.Key, v.Size, v.LastModified, v.ETag, string(v.StorageClass), v.IsLatest)
		rec.VersionID = aws.ToString(v.VersionId)
		bl.json.listed(rec)
	}
	for _, m := range markers {
		rec := bl.listRecord(m.Key, nil, m.LastModified, nil, "", m.IsLatest)
		rec.VersionID = aws.ToString(m.VersionId)
		rec.DeleteMarker = true
		bl.json.listed(rec)
	}
}

// listRecord is ls --output=json's record of an object. The ETag loses the quotes S3 gives it; size is left out
// when there is none (a delete marker).
func (bl *BucketLister) listRecord(key *string, size *int64, mtime *time.Time, etag *string, class string,
	latest *bool) jsonRecord {
	rec := jsonRecord{
		Src:          s3URI(bl.source.Host, aws.ToString(key)),
		Key:          aws.ToString(key),
		Size:         size,
		ETag:         strings.Trim(aws.ToString(etag), `"`),
		StorageClass: class,
		IsLatest:     latest,
	}
	if mtime != nil {
		rec.Mtime = mtime.UTC().Format(time.RFC3339)
	}
	return rec
}

// listObjects lists srcObjects in a bucket
//
// withSize sends each page's object count and size to sizeChan too, and closes it when done.
func (bl *BucketLister) listObjects(withSize bool) error {
	defer close(bl.objects)
	if withSize {
		defer close(bl.sizeChan) // after the pages' goroutines have sent their sizes (bl.wg.Wait below)
	}
	if bl.versionID != "" {
		return bl.listVersion(withSize)
	}

	listInput := s3.ListObjectsV2Input{
		Bucket: aws.String(bl.source.Host),
	}

	if prefix := bl.sel.listPrefix(bl.source); prefix != "" {
		listInput.Prefix = aws.String(prefix)
	}
	// Not for a single key (mv without -r): before the range, it would look missing rather than left out. Nor for sync
	// --delete to a local folder (onExcluded): a key outside the range can clean to a file path inside it (a//b to
	// a/b), and that file must be kept, so every key is listed and matchKey keeps the range.
	bounded := bl.onlyKey == "" && bl.onExcluded == nil
	rl := bl.sel.rangeListing(bl.source.Host)
	if after := rl.startAfter(); after != "" && bounded {
		listInput.StartAfter = aws.String(after)
	}

	processListObjectsOutputFunc := bl.processListObjectsOutput(withSize)

	var err error
	pages := s3.NewListObjectsV2Paginator(bl.svc, &listInput)
	for pages.HasMorePages() {
		var result *s3.ListObjectsV2Output
		result, err = pages.NextPage(bl.ctx)
		if err != nil {
			break
		}

		contents := result.Contents
		// Once the page's last key is past --stop-at, no later page of a listing in order has one to keep.
		rl.keys(len(contents), func(i int) string { return aws.ToString(contents[i].Key) })
		past := bounded && len(contents) > 0 && rl.stop(aws.ToString(contents[len(contents)-1].Key))
		if bl.onlyKey != "" {
			contents = slices.DeleteFunc(contents, func(o types.Object) bool { return aws.ToString(o.Key) != bl.onlyKey })
			if len(contents) > 0 {
				bl.onlyKeyFound.Store(true) // found, even if a filter then leaves it out
			}
		}
		if bl.sel != nil {
			listed := len(contents)
			keyKept := 0
			contents = slices.DeleteFunc(contents, func(o types.Object) bool {
				key := aws.ToString(o.Key)
				if !bl.sel.matchKey(key) {
					if bl.onExcluded != nil {
						bl.onExcluded(key)
					}
					return true
				}
				keyKept++
				return !bl.sel.keepAttrs(key, aws.ToInt64(o.Size), aws.ToTime(o.LastModified))
			})
			if bl.onlyKey != "" && listed > 0 && len(contents) == 0 {
				bl.filteredOut.Store(true)
				bl.attrOut.Store(keyKept > 0)
			}
		}
		if len(contents) > 0 {
			bl.wg.Add(1)
			go processListObjectsOutputFunc(contents)
		}
		if past {
			break
		}
	}

	bl.wg.Wait()

	if err != nil && bl.ctx.Err() != nil {
		err = nil // stopped on purpose (stop)
	}
	if err != nil {
		err = fmt.Errorf("listing s3://%s: %w", bl.source.Host, err)
		bl.setListError(err)
	}
	return err
}

// filteredOutNote is the note for a single-key listing whose key the filters left out (filteredOut), as a
// local single-file cp and rm give one; "" otherwise.
func (bl *BucketLister) filteredOutNote() string {
	if bl == nil || !bl.filteredOut.Load() {
		return ""
	}
	key := bl.onlyKey
	if key == "" {
		key = strings.TrimPrefix(bl.source.Path, "/")
	}
	if bl.attrOut.Load() {
		return attrOutNote(s3URI(bl.source.Host, key), "copied or moved")
	}
	return s3URI(bl.source.Host, key) + ": left out by " + bl.sel.keyFilterNames() + ", so nothing is copied or moved"
}

// listVersion is listObjects for cp --version-id: the source's exact key (not keys it prefixes), at bl.versionID, read
// with a HeadObject. A version that doesn't exist, or is a delete marker, is a listing failure.
func (bl *BucketLister) listVersion(withSize bool) error {
	key := strings.TrimPrefix(bl.source.Path, "/")
	if !bl.sel.matchKey(key) {
		bl.filteredOut.Store(true) // left out by --include/--exclude: nothing to copy
		return nil
	}
	h, err := bl.svc.HeadObject(bl.ctx, &s3.HeadObjectInput{
		Bucket:    aws.String(bl.source.Host),
		Key:       aws.String(key),
		VersionId: aws.String(bl.versionID),
	})
	if err != nil {
		err = fmt.Errorf("%s version %s: %w", s3URI(bl.source.Host, key), bl.versionID, err)
		bl.setListError(err)
		return err
	}
	if !bl.sel.keepAttrs(key, aws.ToInt64(h.ContentLength), aws.ToTime(h.LastModified)) {
		bl.filteredOut.Store(true)
		bl.attrOut.Store(true)
		return nil
	}
	bl.objects <- []types.Object{{
		Key:          aws.String(key),
		Size:         h.ContentLength,
		ETag:         h.ETag,
		LastModified: h.LastModified,
		StorageClass: types.ObjectStorageClass(h.StorageClass),
	}}
	if withSize {
		bl.sizeChan <- objectCounter{count: 1, size: aws.ToInt64(h.ContentLength)}
	}
	return nil
}

// List srcObjects for a bucket whose details are stored in the srcLister receiver.  Can list versions too
func (bl *BucketLister) List(versions bool) error {

	// The channel is made before the printer starts, and the printer has its own done channel: bl.wg is the
	// listing's, which waits on it before closing the channel the printer reads.
	if versions {
		bl.versions = make(chan []types.ObjectIdentifier, bl.threads)
	} else {
		bl.objects = make(chan []types.Object, bl.threads)
	}
	printed := make(chan struct{})
	go func() {
		defer close(printed)
		bl.printAllObjects(versions)
	}()

	var err error
	if versions {
		err = bl.listObjectVersions(false)
	} else {
		err = bl.listObjects(false)
	}
	<-printed

	return err

}

func initBucketLister(source url.URL, sel *selection, versions bool, threads int) *BucketLister {
	//construct a new structure.  Initialize resultsChan and sizechan even though they may be overridden
	bl := &BucketLister{
		source:   source,
		sel:      sel,
		wg:       sync.WaitGroup{},
		sizeChan: make(chan objectCounter, threads),
		threads:  threads,
	}
	bl.ctx, bl.cancel = context.WithCancel(context.Background())

	if versions {
		bl.versions = make(chan []types.ObjectIdentifier)
	} else {
		bl.objects = make(chan []types.Object)
	}
	return bl
}

// NewBucketLister makes ls's BucketLister for source, with its wildcards and filters (sf, nil for none: then a
// wildcard is refused). A wildcard matches whole keys: ls has no -r.
func NewBucketLister(detectRegion bool, source string, versions bool, threads int, sess *awsSession,
	sf *selectFlags) (*BucketLister, error) {
	sourceURL, err := parseLocation(source)
	if err != nil {
		return nil, err
	}
	if sourceURL.Scheme != "s3" {
		return nil, errors.New("usage: aws s3 ls <S3Uri> ")
	}
	sel, err := resolveSelection(sourceURL, sf, false)
	if err != nil {
		return nil, err
	}
	bl := initBucketLister(*sourceURL, sel, versions, threads)
	bl.svc, err = checkBucket(sess, detectRegion, bl.source.Host)
	return bl, err
}

// NewBucketListerWithSvc makes a BucketLister of source (a URL parseLocation and resolveSelection have made) with sel,
// its selection (nil for every key under its path), that lists through svc.
func NewBucketListerWithSvc(source url.URL, sel *selection, versions bool, threads int, svc *s3.Client) *BucketLister {
	bl := initBucketLister(source, sel, versions, threads)
	bl.svc = svc
	return bl
}
