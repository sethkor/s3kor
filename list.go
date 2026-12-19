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
	"go.uber.org/zap/zapcore"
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
	// keyOrder keeps the listing in key order (ls): one request at a time, never folders in parallel.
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
			// Handed on before the next page is listed: in key order, and the listing runs no further ahead of its
			// consumer than the channel's buffer (listObjects).
			processListObjectsVersionsOutputFunc(result.Versions, result.DeleteMarkers)
		}
	}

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
		defer close(bl.sizeChan) // after every page has sent its size: each is sent before the listing goes on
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
	// emit is called from several listing goroutines at once: it touches only atomics and the channels.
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
			// Handed on at once, from the goroutine that listed it: the listing waits while the consumer is behind
			// (the channel holds -c pages), rather than keeping every page listed so far in a goroutine of its own. Each
			// consumer reads to the channel's end, after a stop too.
			processListObjectsOutputFunc(contents)
		}
	})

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

	// The channel is made before the printer starts, and the printer has its own done channel: the listing closes the
	// channel the printer reads once it has handed on every page.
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
// many small folders. A level whose folders turn out mostly small part way through is listed serially from there
// (listFolders). Pages then
// arrive in no particular order, and emit is called from several goroutines at once.
//
// On the first failure the rest of the listing is cancelled. A cancel of ctx ends the listing with ctx's error.
func listAllObjects(ctx context.Context, api s3.ListObjectsV2APIClient, bucket, prefix string, workers int,
	emit func([]types.Object)) error {
	api = traceListing(api, zap.S())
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

// traceListing is api, logging each listing request to log at debug level when log writes debug: what it asked for,
// what came back, when it started (ms since the listing began) and how long it took. The listing benchmark reads these
// lines from du --debug (CONTRIBUTING.md, "Listing benchmark") to show where a layout's time goes. Without debug it is
// api itself, so a listing pays nothing for it.
func traceListing(api s3.ListObjectsV2APIClient, log *zap.SugaredLogger) s3.ListObjectsV2APIClient {
	if !log.Desugar().Core().Enabled(zapcore.DebugLevel) {
		return api
	}
	return tracedLister{api: api, log: log, start: time.Now()}
}

// tracedLister is traceListing's api that logs.
type tracedLister struct {
	api   s3.ListObjectsV2APIClient
	log   *zap.SugaredLogger
	start time.Time
}

func (t tracedLister) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	began := time.Now()
	out, err := t.api.ListObjectsV2(ctx, in, opts...)
	fields := []any{
		"at_ms", began.Sub(t.start).Milliseconds(), "ms", time.Since(began).Milliseconds(),
		"prefix", aws.ToString(in.Prefix), "delimiter", aws.ToString(in.Delimiter),
		"start_after", aws.ToString(in.StartAfter), "continued", in.ContinuationToken != nil,
	}
	if err != nil {
		fields = append(fields, "error", err.Error())
	} else {
		fields = append(fields, "keys", len(out.Contents), "folders", len(out.CommonPrefixes),
			"truncated", aws.ToBool(out.IsTruncated))
	}
	t.log.Debugw("list request", fields...)
	return out, err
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
	if !aws.ToBool(first.IsTruncated) {
		return nil
	}
	if aws.ToString(first.NextContinuationToken) == "" {
		return fmt.Errorf("%w (prefix %q)", errNoContinuation, aws.ToString(input.Prefix))
	}
	input.ContinuationToken = first.NextContinuationToken
	return listPages(ctx, api, input, emit)
}

// errNoContinuation is a listing page that says more follow but gives no new token to list them with. The SDK's
// paginator ends the listing there without an error; for a listing that copies, deletes or syncs, the keys after it
// would be missed without a word, so it is a failure.
var errNoContinuation = errors.New("a listing page said more follow but gave no new continuation token")

// pager lists input's pages one at a time, from its ContinuationToken if it has one, as the SDK's paginator does,
// but a truncated page without a new token is errNoContinuation, not the end.
type pager struct {
	api   s3.ListObjectsV2APIClient
	input s3.ListObjectsV2Input
	done  bool
}

func newPager(api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input) *pager {
	return &pager{api: api, input: input}
}

// more says whether there is a page left to list.
func (p *pager) more() bool { return !p.done }

// next lists the next page.
func (p *pager) next(ctx context.Context) (*s3.ListObjectsV2Output, error) {
	page, err := p.api.ListObjectsV2(ctx, &p.input)
	if err != nil {
		return nil, err
	}
	if !aws.ToBool(page.IsTruncated) {
		p.done = true
		return page, nil
	}
	token := aws.ToString(page.NextContinuationToken)
	if token == "" || token == aws.ToString(p.input.ContinuationToken) {
		p.done = true
		return nil, fmt.Errorf("%w (prefix %q)", errNoContinuation, aws.ToString(p.input.Prefix))
	}
	p.input.ContinuationToken = aws.String(token)
	return page, nil
}

// listPages lists input's pages one at a time, from its ContinuationToken if it has one, giving each page's objects to
// emit.
func listPages(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	emit func([]types.Object)) error {
	pages := newPager(api, input)
	for pages.more() {
		page, err := pages.next(ctx)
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

// smallFolderKeys is the size under which a folder listed in one page counts as small: listing it with its own request
// costs about as much as the serial listing would spend on several hundred such folders.
const smallFolderKeys = 100

// minFoldersToJudge is how many folders of a level must be listed before the level can be judged mostly small folders.
// It is low because each round of folders waited for costs a round trip, while a level judged small wrongly is listed
// no slower than a serial listing would list it: a mixed layout of one big folder and thousands of one-key folders
// listed at half master's speed when it waited for 32 (s3kor issue 199).
const minFoldersToJudge = 8

// folderPool lists folders with a pool of workers, and keeps what the listing of a level needs to know of them: how
// many have been listed and how many of those were small.
type folderPool struct {
	folders chan string
	wg      sync.WaitGroup

	// lastSent is the last folder sent, the greatest, and lastLevelKey the greatest of the level's own keys given:
	// only listLevel sets them, and only the listing's goroutine reads them.
	lastSent, lastLevelKey string

	mu    sync.Mutex
	done  int // folders listed
	small int // of those, the ones listed in one page of under smallFolderKeys keys
}

// mostlySmall says whether enough of the folders listed so far were small that listing the rest of the level a page at
// a time costs less than a request per folder: at least minFoldersToJudge listed, and 3 in 4 of them small.
func (p *folderPool) mostlySmall() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.done >= minFoldersToJudge && p.small*4 >= p.done*3
}

// startLevel forgets what an earlier level noted, before a level is listed: its counts and keys say nothing of this
// one, and a key of a parent level (readme.txt beside data/) would sort past every key of this one. Only a level of a
// single folder is gone down from, and it sends no folder, so none is being listed.
func (p *folderPool) startLevel() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.done, p.small = 0, 0
	p.lastSent, p.lastLevelKey = "", ""
}

// restAfter is where the serial listing of the rest of the level of prefix starts (StartAfter), the level's listing
// having stopped at the folder stop: the greater of the last folder sent and the last of the level's own keys given.
// Every key given or being given by the folders sent is below stop, and every key not given is at least stop; the
// serial listing drops what it gives below stop (only keys of the last folder sent: the level's keys after it are at
// most lastLevelKey), so it needn't wait for the folders still being listed. Both are under prefix and below stop, so the result must be:
// one that isn't would skip keys or give them twice, so it is an error, never a listing.
func (p *folderPool) restAfter(prefix, stop string) (string, error) {
	after := max(p.lastSent, p.lastLevelKey)
	if after == "" || !strings.HasPrefix(after, prefix) || after >= stop {
		return "", fmt.Errorf("listing %q by folder: can't go on after %q to %q, which isn't in it", prefix, after, stop)
	}
	return after, nil
}

// listRest lists the rest of the level of prefix serially, from the folder stop on, after the pool's folders sent and
// the level's keys given (restAfter), giving emit only keys from stop on.
func listRest(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input, prefix, stop string,
	pool *folderPool, emit func([]types.Object)) error {
	after, err := pool.restAfter(prefix, stop)
	if err != nil {
		return err
	}
	input.Prefix = aws.String(prefix)
	input.StartAfter = aws.String(after)
	return listPages(ctx, api, input, func(keys []types.Object) {
		i := 0 // pages come in key order, so the keys below stop are a page's first ones, and only on the first pages
		for i < len(keys) && aws.ToString(keys[i].Key) < stop {
			i++
		}
		if i < len(keys) {
			emit(keys[i:])
		}
	})
}

// listFolder lists folder in full, giving its pages to emit and noting its size.
func (p *folderPool) listFolder(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	folder string, emit func([]types.Object)) error {
	input.Prefix = aws.String(folder)
	pages := newPager(api, input)
	n, listed := 0, 0
	for pages.more() {
		page, err := pages.next(ctx)
		if err != nil {
			return err
		}
		listed++
		n += len(page.Contents)
		if len(page.Contents) > 0 {
			emit(page.Contents)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.done++
	if listed == 1 && n < smallFolderKeys {
		p.small++
	}
	return nil
}

// listFolders lists input's prefix with Delimiter "/", giving the keys at that level to emit and listing each of its
// folders in full with up to workers at once. A level that turns out to be mostly small folders (mostlySmall) stops
// there: the rest of it is listed a page at a time, without a delimiter, from the folder it stopped at (listRest),
// while the folders already sent are still being listed. It returns the first failure, after cancelling the rest.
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

	pool := &folderPool{folders: make(chan string)}
	for range workers {
		pool.wg.Go(func() {
			for folder := range pool.folders {
				if err := pool.listFolder(ctx, api, input, folder, emit); err != nil {
					fail(err)
				}
			}
		})
	}

	prefix := aws.ToString(input.Prefix)
	stop := "" // the folder of prefix's level from which the rest of the level is to be listed serially
	for depth := 0; ; depth++ {
		only, stopAt, err := listLevel(ctx, api, input, prefix, depth < maxDescend, pool, emit)
		if err != nil {
			fail(err)
			break
		}
		if stopAt != "" {
			stop = stopAt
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
	close(pool.folders)
	if stop != "" {
		// Alongside the folders still being listed: they give only keys below stop, and the rest only keys from stop
		// on, so no key is missed or given twice. A failure of either cancels the other.
		if err := listRest(ctx, api, input, prefix, stop, pool, emit); err != nil {
			fail(err)
		}
	}
	pool.wg.Wait()

	if firstErr == nil {
		return ctx.Err() // the caller's cancel; nil when the listing finished
	}
	return firstErr
}

// listLevel lists prefix with Delimiter "/", giving the keys at that level to emit, a page at a time, and sending
// each of its folders to the pool.
//
// With descend, a level of a single folder sends none and returns that folder, for the caller to list a level
// further down. Once the pool's folders are mostly small, it sends no more and returns the folder it stopped at, stop,
// having given only the level's keys before it, for the caller to list the rest serially; it lists no more of the
// level's pages. A folder that isn't below
// prefix (S3 gives none) is an error: listing it would give keys twice or outside the listing, and skipping it would
// miss its keys.
func listLevel(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input, prefix string,
	descend bool, pool *folderPool, emit func([]types.Object)) (only, stop string, err error) {
	pool.startLevel()
	send := func(folder string) error {
		select {
		case pool.folders <- folder:
			pool.lastSent = folder
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	give := func(keys []types.Object) {
		if len(keys) > 0 {
			pool.lastLevelKey = aws.ToString(keys[len(keys)-1].Key)
			emit(keys)
		}
	}
	level := input
	level.Prefix = aws.String(prefix)
	level.Delimiter = aws.String("/")
	var held string // with descend, the level's first folder, sent once a second one shows there are several
	sent := 0
	pages := newPager(api, level)
	for pages.more() {
		page, err := pages.next(ctx)
		if err != nil {
			return "", "", err
		}
		for _, cp := range page.CommonPrefixes {
			folder := aws.ToString(cp.Prefix)
			if len(folder) <= len(prefix) || !strings.HasPrefix(folder, prefix) {
				return "", "", fmt.Errorf("listing %q: the server gave the folder %q, which isn't below it", prefix,
					folder)
			}
			if sent > 0 && pool.mostlySmall() {
				// Stop at folder: give the page's keys before it, and leave the rest of the level, every key of it
				// greater than any given, to the serial listing.
				before := 0
				for before < len(page.Contents) && aws.ToString(page.Contents[before].Key) < folder {
					before++
				}
				give(page.Contents[:before])
				return "", folder, nil
			}
			if descend && held == "" && sent == 0 {
				held = folder
				continue
			}
			if held != "" {
				if err := send(held); err != nil {
					return "", "", err
				}
				held = ""
				sent++
			}
			if err := send(folder); err != nil {
				return "", "", err
			}
			sent++
		}
		give(page.Contents)
	}
	return held, "", nil
}
