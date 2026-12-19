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
	// leave it out, so the copier can say why nothing was copied (filteredOutNote).
	filteredOut atomic.Bool
	// versionID, when set (cp --version-id), makes listObjects give the one version of the source's object instead of
	// listing its prefix: see listVersion.
	versionID string
	// sel, when set, is the source's wildcards and filters: the listing asks for its prefix and gives only the keys it
	// selects (match.go).
	sel *selection
	// keyOrder keeps the listing's pages in key order (ls): one request at a time, never folders in parallel, each page
	// handed on before the next.
	keyOrder bool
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
	processListObjectsVersionsOutputFunc := bl.processListObjectsVersionsOutput(exactMatchKey)

	var err error
	pages := s3.NewListObjectVersionsPaginator(bl.svc, &listVersionsInput)
	for pages.HasMorePages() {
		var result *s3.ListObjectVersionsOutput
		result, err = pages.NextPage(context.Background())
		if err != nil {
			break
		}

		if bl.sel != nil {
			result.Versions = slices.DeleteFunc(result.Versions, func(v types.ObjectVersion) bool {
				return !bl.sel.matchKey(aws.ToString(v.Key))
			})
			result.DeleteMarkers = slices.DeleteFunc(result.DeleteMarkers, func(m types.DeleteMarkerEntry) bool {
				return !bl.sel.matchKey(aws.ToString(m.Key))
			})
		}
		if bl.json != nil {
			bl.listedVersions(result.Versions, result.DeleteMarkers)
		}
		if len(result.Versions)+len(result.DeleteMarkers) > 0 {
			bl.wg.Add(1)
			if bl.keyOrder {
				processListObjectsVersionsOutputFunc(result.Versions, result.DeleteMarkers) // in order, as listObjects
			} else {
				go processListObjectsVersionsOutputFunc(result.Versions, result.DeleteMarkers)
			}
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

	processListObjectsOutputFunc := bl.processListObjectsOutput(withSize)

	// A single key (mv without -r) is one listing's worth of work, and ls keeps its key order: both list serially.
	workers := min(listWorkers, bl.threads)
	if bl.onlyKey != "" || bl.keyOrder {
		workers = 1
	}
	// emit is called from several listing goroutines at once: it touches only atomics, and bl.wg, waited on below
	// once they have all returned.
	prefix := bl.sel.listPrefix(bl.source)
	err := listAllObjects(bl.ctx, bl.svc, bl.source.Host, prefix, workers, func(contents []types.Object) {
		if bl.onlyKey != "" {
			contents = slices.DeleteFunc(contents, func(o types.Object) bool { return aws.ToString(o.Key) != bl.onlyKey })
			if len(contents) > 0 {
				bl.onlyKeyFound.Store(true) // found, even if a filter then leaves it out
			}
		}
		if bl.sel != nil {
			listed := len(contents)
			contents = slices.DeleteFunc(contents, func(o types.Object) bool { return !bl.sel.matchKey(aws.ToString(o.Key)) })
			if bl.onlyKey != "" && listed > 0 && len(contents) == 0 {
				bl.filteredOut.Store(true)
			}
		}
		if len(contents) > 0 {
			bl.wg.Add(1)
			if bl.keyOrder {
				processListObjectsOutputFunc(contents) // in order: a goroutine per page could pass the one before
			} else {
				go processListObjectsOutputFunc(contents)
			}
		}
	})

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

// filteredOutNote is the note for a single-key listing whose key --include/--exclude left out (filteredOut), as a
// local single-file cp and rm give one; "" otherwise.
func (bl *BucketLister) filteredOutNote() string {
	if bl == nil || !bl.filteredOut.Load() {
		return ""
	}
	key := bl.onlyKey
	if key == "" {
		key = strings.TrimPrefix(bl.source.Path, "/")
	}
	return s3URI(bl.source.Host, key) + ": left out by --include/--exclude, so nothing is copied or moved"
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
	bl.keyOrder = true // ls prints in key order (README, ls)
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

// listWorkers is how many folders a listing lists at once, at most: the -c of the command caps it (issue 188, step 1).
const listWorkers = 16

// maxDescend is how many levels a listing goes down to find more than one folder to list in parallel: the prefix
// "data" (no "/"), or a bucket whose keys are all under one folder, has a single folder at its first level.
const maxDescend = 4

// maxFanOutFolders is the most first-level folders a listing's first page may hold for it to list its folders in
// parallel. A first page of 1,000 keys spread over more folders means many small ones, where a request per folder
// would cost more requests than the one listing saves.
const maxFanOutFolders = 4

// isDirectoryBucket says whether bucket is an S3 Express One Zone directory bucket, whose listings aren't in key order
// and don't take a "/"-delimited listing below the bucket the same way: those list serially.
func isDirectoryBucket(bucket string) bool {
	return strings.HasSuffix(bucket, "--x-s3")
}

// listAllObjects lists every object in bucket under prefix ("" for all), giving each page's objects to emit, and
// returns the first listing failure.
//
// A listing that fits in one page, workers below 2, a directory bucket, or a first page whose keys fall in no folder
// or more than maxFanOutFolders of them lists serially, one page after another from that first page, as before. Any
// other listing lists prefix once with Delimiter "/", which gives the keys at that level and its folders, and lists
// up to workers of those folders at once, each in full. The keys at the level and its folders don't overlap and
// together are every key under prefix, so no key is missed or given twice; the first page is thrown away. A level of
// a single folder is gone down into, up to maxDescend levels, so that there are folders to list in parallel; each
// level gone down into is sampled with a first page as the top is, and listed serially if that page spreads over
// many small folders.
//
// The sample sees only a level's first folders: a level whose first page falls in a few big folders but holds many
// small ones after them still lists each of those with its own request. Switching to a serial listing part way through
// a level needs a key boundary (StartAfter), which waits for step 2 of issue 188. Pages then
// arrive in no particular order, and emit is called from several goroutines at once.
//
// On the first failure the rest of the listing is cancelled. A cancel of ctx ends the listing with ctx's error.
func listAllObjects(ctx context.Context, api s3.ListObjectsV2APIClient, bucket, prefix string, workers int,
	emit func([]types.Object)) error {
	input := s3.ListObjectsV2Input{Bucket: aws.String(bucket)}
	if prefix != "" {
		input.Prefix = aws.String(prefix)
	}
	first, err := api.ListObjectsV2(ctx, &input)
	if err != nil {
		return err
	}
	if workers < 2 || isDirectoryBucket(bucket) || !fewBigFolders(first, prefix) {
		return listSerially(ctx, api, input, first, emit)
	}
	return listFolders(ctx, api, input, workers, emit)
}

// fewBigFolders says whether first, the first page of a listing of prefix without a delimiter, is worth listing by
// folder: it isn't the whole listing, and its keys fall in 1 to maxFanOutFolders folders one level below prefix, so
// those folders hold hundreds of keys each, not one or two.
func fewBigFolders(first *s3.ListObjectsV2Output, prefix string) bool {
	if !aws.ToBool(first.IsTruncated) {
		return false
	}
	n := firstLevelFolders(first.Contents, prefix, maxFanOutFolders+1)
	return n > 0 && n <= maxFanOutFolders
}

// listSerially gives first's objects to emit, then lists the pages after it one at a time.
func listSerially(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	first *s3.ListObjectsV2Output, emit func([]types.Object)) error {
	if len(first.Contents) > 0 {
		emit(first.Contents)
	}
	if !aws.ToBool(first.IsTruncated) || aws.ToString(first.NextContinuationToken) == "" {
		return nil
	}
	input.ContinuationToken = first.NextContinuationToken
	return listPages(ctx, api, input, emit)
}

// listPages lists input's pages one at a time, from its ContinuationToken if it has one, giving each page's objects to
// emit.
func listPages(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	emit func([]types.Object)) error {
	pages := s3.NewListObjectsV2Paginator(api, &input)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return err
		}
		if len(page.Contents) > 0 {
			emit(page.Contents)
		}
	}
	return nil
}

// firstLevelFolders counts the distinct first-level folders below prefix that objects' keys fall in (a key
// "prefix" + "a/b" is in folder "a/"), counting no further than limit.
func firstLevelFolders(objects []types.Object, prefix string, limit int) int {
	folders := map[string]struct{}{}
	for _, o := range objects {
		rest := strings.TrimPrefix(aws.ToString(o.Key), prefix)
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			folders[rest[:i+1]] = struct{}{}
			if len(folders) >= limit {
				break
			}
		}
	}
	return len(folders)
}

// listFolders lists input's prefix with Delimiter "/", giving the keys at that level to emit and listing each of its
// folders in full with up to workers at once. It returns the first failure, after cancelling the rest.
func listFolders(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input, workers int,
	emit func([]types.Object)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		errOnce  sync.Once
		firstErr error
	)
	fail := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	folders := make(chan string)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for folder := range folders {
				in := input
				in.Prefix = aws.String(folder)
				if err := listPages(ctx, api, in, emit); err != nil {
					fail(err)
				}
			}
		})
	}

	prefix := aws.ToString(input.Prefix)
	for depth := 0; ; depth++ {
		only, err := listLevel(ctx, api, input, prefix, depth < maxDescend, folders, emit)
		if err != nil {
			fail(err)
			break
		}
		if only == "" {
			break
		}
		// A level of one folder: sample it as listAllObjects samples the top, then list the level below it by folder,
		// or list the folder serially from that sample, if its first page spreads over many small folders.
		prefix = only
		in := input
		in.Prefix = aws.String(prefix)
		first, err := api.ListObjectsV2(ctx, &in)
		if err != nil {
			fail(err)
			break
		}
		if !fewBigFolders(first, prefix) {
			if err := listSerially(ctx, api, in, first, emit); err != nil {
				fail(err)
			}
			break
		}
	}
	close(folders)
	wg.Wait()

	if firstErr == nil {
		return ctx.Err() // the caller's cancel; nil when the listing finished
	}
	return firstErr
}

// listLevel lists prefix with Delimiter "/", giving the keys at that level to emit and sending each of its folders to
// folders. With descend, a level of a single folder sends none and returns that folder, for the caller to list a level
// further down; otherwise it returns "". A folder that isn't below prefix (none should be) is skipped: listing it
// would give keys twice, or keys outside the listing.
func listLevel(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input, prefix string,
	descend bool, folders chan<- string, emit func([]types.Object)) (string, error) {
	send := func(folder string) error {
		select {
		case folders <- folder:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	level := input
	level.Prefix = aws.String(prefix)
	level.Delimiter = aws.String("/")
	var held string // with descend, the level's first folder, sent once a second one shows there are several
	sent := 0
	pages := s3.NewListObjectsV2Paginator(api, &level)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return "", err
		}
		if len(page.Contents) > 0 {
			emit(page.Contents)
		}
		for _, cp := range page.CommonPrefixes {
			folder := aws.ToString(cp.Prefix)
			if len(folder) <= len(prefix) || !strings.HasPrefix(folder, prefix) {
				continue
			}
			if descend && held == "" && sent == 0 {
				held = folder
				continue
			}
			if held != "" {
				if err := send(held); err != nil {
					return "", err
				}
				held = ""
				sent++
			}
			if err := send(folder); err != nil {
				return "", err
			}
			sent++
		}
	}
	return held, nil
}
