package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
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
	svc      *s3.Client
	threads  int
	// json, for ls --output=json, takes the listing instead of the plain lines: a record per object or version.
	json *jsonReporter
	// view and out are ls's: how its lines look (lsview.go), and where they go (nil for stdout).
	view lsView
	out  io.Writer
	// writeErr is the first failure to write a line or, with json, a record.
	writeErr error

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
	// keyOrder keeps listObjects' pages in key order (cp --tar's splits): one request at a time, never folders or key ranges
	// in parallel. ls has a parallel listing of its own that does (listInOrder).
	keyOrder bool
	// serial (--no-parallel-listing) lists one page at a time, as with threads 1, which it leaves alone: transfers and
	// deletes keep -c.
	serial bool
	// onExcluded, when set (sync --delete to a local folder), is called with each listed key sel leaves out, from any
	// of the listing's goroutines, several at once: it must be safe for that (excludedSource locks).
	onExcluded func(key string)
}

// stop ends the listing early, at once: the cancel aborts the page in flight too, and that is no error. Its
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
		if len(objectList) > 0 { // none when the page has only other keys starting with exactMatchKey
			bl.versions <- objectList
		}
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
	// The keys after it; matchKey keeps the range exact either way. Not for one exact key (rm --all-versions without
	// -r), which deleteAll has already checked against the range, nor when every listed key out of range must be seen
	// (onExcluded).
	bounded := exactMatchKey == "" && bl.onExcluded == nil
	rl := bl.sel.rangeListing(bl.source.Host)
	if after := rl.startAfter(); after != "" && bounded {
		listVersionsInput.KeyMarker = aws.String(after)
	}
	processListObjectsVersionsOutputFunc := bl.processListObjectsVersionsOutput(exactMatchKey)

	level := bl.onExcluded == nil && bl.sel.levelOnly() // onExcluded needs every key
	err := eachVersionsPage(bl.ctx, bl.svc, listVersionsInput, level, func(result *s3.ListObjectVersionsOutput) bool {
		// The page ends at NextKeyMarker when there are more: past --stop-at, no later page of a listing in order has a
		// key to keep.
		rl.keys(len(result.Versions), func(i int) string { return aws.ToString(result.Versions[i].Key) })
		rl.keys(len(result.DeleteMarkers), func(i int) string { return aws.ToString(result.DeleteMarkers[i].Key) })
		past := bounded && rl.stop(aws.ToString(result.NextKeyMarker))
		if exactMatchKey != "" && !bl.serial && aws.ToString(result.NextKeyMarker) > exactMatchKey {
			// S3 lists in key order, so a key before any that it starts (as undelete's eachKey). A store that
			// --no-parallel-listing is given for may not.
			past = true
		}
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
			past = past || bl.writeErr != nil // written from this goroutine
		} else if bl.view.long {
			bl.printLongVersions(result.Versions, result.DeleteMarkers)
			past = past || bl.writeErr != nil // written from this goroutine
		}
		if len(result.Versions)+len(result.DeleteMarkers) > 0 {
			// Handed on before the next page is listed: in key order, and the listing runs no further ahead of its
			// consumer than the channel's buffer (listObjects).
			processListObjectsVersionsOutputFunc(result.Versions, result.DeleteMarkers)
		}
		return !past
	})

	if err != nil && bl.ctx.Err() != nil {
		err = nil // stopped on purpose (stop)
	}
	if err != nil {
		err = fmt.Errorf("listing versions in s3://%s: %w", bl.source.Host, err)
		bl.setListError(err)
	}

	return err
}

// stdout is where ls writes its lines.
func (bl *BucketLister) stdout() io.Writer {
	if bl.out == nil {
		return os.Stdout
	}
	return bl.out
}

// lsPage is a page of ls's output, written at once: its lines, or with --output=json its records, and what the summary
// counts of them.
type lsPage struct {
	text                    []byte
	objects, bytes, markers int64
}

// line adds a line.
func (p *lsPage) line(text string) {
	p.text = append(append(p.text, text...), '\n')
}

// object adds an object, as ls shows it.
func (bl *BucketLister) object(p *lsPage, o types.Object) {
	if bl.json == nil {
		p.line(bl.view.objectLine(o))
		return
	}
	p.listed(bl.listRecord(o.Key, o.Size, o.LastModified, o.ETag, string(o.StorageClass), nil))
}

// objectPage is a page of objects, as ls shows them.
func (bl *BucketLister) objectPage(objects []types.Object) lsPage {
	var p lsPage
	for _, o := range objects {
		bl.object(&p, o)
	}
	return p
}

// put writes a page of ls's. The first that can't be written stops the listing, and no more are tried. One goroutine
// calls it: for objects, List's caller (listInOrder: its own pages, or listOrdered's printer), or with
// --no-parallel-listing or one worker List's printer (printAllObjects); for versions, that printer too, or with json or
// --long List's caller (listedVersions, printLongVersions); with --folders, listLevel's caller. No other goroutine
// reads writeErr until the listing is done.
func (bl *BucketLister) put(p lsPage) error {
	if bl.writeErr != nil || len(p.text) == 0 {
		return bl.writeErr
	}
	if bl.json != nil {
		bl.writeErr = bl.json.listedPage(p)
	} else {
		_, bl.writeErr = bl.stdout().Write(p.text)
	}
	if bl.writeErr != nil {
		bl.stop()
	}
	return bl.writeErr
}

// Prints objets found in the list operation. With json or --long, versions are reported as they are listed
// (listedVersions, printLongVersions), so here they are only drained.
func (bl *BucketLister) printAllObjects(versions bool) {
	if versions {
		for item := range bl.versions {
			if bl.json != nil || bl.view.long {
				continue
			}
			var p lsPage
			for _, object := range item {
				p.line(aws.ToString(object.VersionId) + " " + aws.ToString(object.Key))
			}
			_ = bl.put(p) // kept in writeErr
		}
	} else {
		for item := range bl.objects {
			_ = bl.put(bl.objectPage(item)) // kept in writeErr
		}
	}

}

// listedVersions reports a page of versions and delete markers to bl.json.
func (bl *BucketLister) listedVersions(versions []types.ObjectVersion, markers []types.DeleteMarkerEntry) {
	var p lsPage
	for _, v := range versions {
		rec := bl.listRecord(v.Key, v.Size, v.LastModified, v.ETag, string(v.StorageClass), v.IsLatest)
		rec.VersionID = aws.ToString(v.VersionId)
		p.listed(rec)
	}
	for _, m := range markers {
		rec := bl.listRecord(m.Key, nil, m.LastModified, nil, "", m.IsLatest)
		rec.VersionID = aws.ToString(m.VersionId)
		rec.DeleteMarker = true
		p.listed(rec)
	}
	_ = bl.put(p) // kept in writeErr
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

	// keyOrder keeps the key order, and serial is the user's choice: each lists serially.
	workers := min(listWorkers, bl.threads)
	if bl.keyOrder || bl.serial {
		workers = 1
	}
	// --start-after and --stop-at bound the listing, but not for a single key (mv without -r): before the range, it
	// would look missing rather than left out. Nor for sync --delete to a local folder (onExcluded): a key outside the
	// range can clean to a file path inside it (a//b to a/b), and that file must be kept, so every key is listed and
	// matchKey keeps the range.
	var ranged *selection
	if bl.onlyKey == "" && bl.onExcluded == nil {
		ranged = bl.sel
	}
	level := bl.onExcluded == nil && bl.sel.levelOnly() // onExcluded needs every key
	// emit is called from several listing goroutines at once: it touches only atomics, the channels and onExcluded.
	prefix := bl.sel.listPrefix(bl.source)
	list := func(emit func([]types.Object)) error {
		if bl.onlyKey != "" {
			return bl.listOnlyKey(bl.svc, prefix, emit)
		}
		return listRange(bl.ctx, bl.svc, bl.source.Host, prefix, ranged.rangeListing(bl.source.Host), level, workers, emit)
	}
	err := list(
		func(contents []types.Object) {
			if bl.onlyKey != "" {
				contents = slices.DeleteFunc(contents, func(o types.Object) bool { return aws.ToString(o.Key) != bl.onlyKey })
				if len(contents) > 0 {
					bl.onlyKeyFound.Store(true) // found, even if a filter then leaves it out
				}
			}
			if bl.sel != nil {
				listed := len(contents)
				var keyKept int
				contents, keyKept = bl.selectPage(contents)
				if bl.onlyKey != "" && listed > 0 && len(contents) == 0 {
					bl.filteredOut.Store(true)
					bl.attrOut.Store(keyKept > 0)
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

// listOnlyKey lists prefix a page at a time until it has given onlyKey, or a page is past it: a key sorts before every key
// that it is a prefix of, and there may be any number of those. A directory bucket lists in no order, and nor may a store
// that --no-parallel-listing is given for, so there only the key itself, or the listing's end, is the end.
func (bl *BucketLister) listOnlyKey(api s3.ListObjectsV2APIClient, prefix string, emit func([]types.Object)) error {
	pages := newPager(api, s3.ListObjectsV2Input{Bucket: aws.String(bl.source.Host), Prefix: nonEmpty(prefix)})
	for pages.more() {
		page, err := pages.next(bl.ctx)
		if err != nil {
			return err
		}
		n := len(page.Contents)
		if n == 0 {
			continue
		}
		last := aws.ToString(page.Contents[n-1].Key) // before emit, which filters the page in place
		emit(page.Contents)
		if bl.onlyKeyFound.Load() || last > bl.onlyKey && !bl.serial && !isDirectoryBucket(bl.source.Host) {
			return nil
		}
	}
	return nil
}

// selectPage keeps, in place, the objects of a listed page that sel selects: its key filters, then the size and date
// filters (keepAttrs, which tells sel.onAttrOut of what they leave out). Each key the key filters leave out goes to
// onExcluded, where set. keyKept counts the objects the key filters kept. Safe from several goroutines at once, as
// listObjects' emit is.
func (bl *BucketLister) selectPage(contents []types.Object) (kept []types.Object, keyKept int) {
	if bl.sel == nil {
		return contents, len(contents)
	}
	kept = slices.DeleteFunc(contents, func(o types.Object) bool {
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
	return kept, keyKept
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

	// The channel is made before the printer starts, and the printer has its own done channel: the listing closes the
	// channel the printer reads once it has handed on every page.
	if versions {
		bl.versions = make(chan []types.ObjectIdentifier, bl.threads)
	} else {
		bl.objects = make(chan []types.Object, bl.threads)
	}
	if !versions && !bl.serial && min(listWorkers, bl.threads) > 1 {
		if err := bl.listInOrder(); err != nil {
			return err
		}
		return bl.writeErr
	}
	bl.keyOrder = true // ls prints in key order (docs/commands/ls.md)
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
	if err == nil {
		err = bl.writeErr
	}

	return err

}

// listInOrder lists the objects for ls, printing them in key order: by several key ranges at once (listOrdered), or one page
// at a time as listRange does where the listing is bounded, in a directory bucket or done in a page.
func (bl *BucketLister) listInOrder() error {
	prefix, rl := bl.sel.listPrefix(bl.source), bl.sel.rangeListing(bl.source.Host)
	render := func(objects []types.Object) lsPage {
		kept, _ := bl.selectPage(objects)
		return bl.objectPage(kept)
	}
	emit := func(objects []types.Object) { _ = bl.put(render(objects)) } // kept in writeErr, and it stops the listing
	ordered := func(input s3.ListObjectsV2Input, first *s3.ListObjectsV2Output) error {
		return listOrdered(bl.ctx, bl.svc, input, first, min(listWorkers, bl.threads), prefix, render, bl.put)
	}
	err := listRangeWith(bl.ctx, bl.svc, bl.source.Host, prefix, rl, bl.sel.levelOnly(), emit, ordered)
	if err != nil && bl.ctx.Err() != nil {
		err = nil // stopped on purpose (stop)
	}
	if err != nil {
		err = fmt.Errorf("listing s3://%s: %w", bl.source.Host, err)
	}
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

// listWorkers is how many folders, or key ranges of a flat key space, a listing lists at once beside the serial one, at
// most: the -c of the command caps it (issue 188), and --no-parallel-listing makes it none.
const listWorkers = 16

// maxDescend is how many levels a listing goes down to find more than one folder to list in parallel: the prefix
// "data" (no "/"), or a bucket whose keys are all under one folder, has a single folder at its first level.
const maxDescend = 4

// maxFanOutFolders is the most first-level folders a listing's first page may hold for it to list its folders in
// parallel. A first page of 1,000 keys spread over more folders means many small ones, where a request per folder
// would cost more requests than the one listing saves.
const maxFanOutFolders = 4

// listRange lists bucket under prefix for a command, giving each page's objects to emit. A listing bounded by
// --start-after or --stop-at (rl) is listed one page at a time, from --start-after, and stops once a page ends past
// --stop-at: emit is called from one goroutine, in key order. Any other is listed by listAllObjects, with up to workers
// listings at once. A bounded listing isn't listed by folder in parallel: it is the one a large job is split or resumed
// by, so it is usually a part of a prefix already, and the folders or key ranges listed alongside would have to keep to
// its range.
//
// With level, the caller wants only the keys of the prefix's own level (selection.levelOnly): the listing has a
// delimiter, so that what is in a folder below costs one entry, not a page for every 1,000 keys. A flat level is shared
// out by key range as listAllObjects does it. If the first request with a delimiter fails, every key is listed.
func listRange(ctx context.Context, api s3.ListObjectsV2APIClient, bucket, prefix string, rl *rangeListing, level bool,
	workers int, emit func([]types.Object)) error {
	return listRangeWith(ctx, api, bucket, prefix, rl, level, emit, func(input s3.ListObjectsV2Input,
		first *s3.ListObjectsV2Output) error {
		switch {
		case workers < 2:
			return listSerially(ctx, api, input, first, emit)
		case aws.ToString(input.Delimiter) != "":
			return listWithSpans(ctx, api, input, first, 0, workers, prefix, splitGuesses, emit)
		}
		return listInParallel(ctx, api, input, first, workers, prefix, emit)
	})
}

// listRangeWith is listRange, with parallel to list input from first, its first page, where more follow that may be
// listed in parallel: not in a bounded listing or a directory bucket. The other listings give their pages to emit.
func listRangeWith(ctx context.Context, api s3.ListObjectsV2APIClient, bucket, prefix string, rl *rangeListing, level bool,
	emit func([]types.Object), parallel func(input s3.ListObjectsV2Input, first *s3.ListObjectsV2Output) error) error {
	after := rl.startAfter()
	bounded := after != "" || rl.mayStop()
	input := s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: nonEmpty(prefix), StartAfter: nonEmpty(after)}
	var first *s3.ListObjectsV2Output
	if level && !isDirectoryBucket(bucket) {
		in := input
		in.Delimiter = aws.String("/")
		page, err := api.ListObjectsV2(ctx, &in)
		switch {
		case err != nil && ctx.Err() != nil:
			return err
		case err != nil:
			zap.S().Debugf("listing: every key under %q, as its level can't be listed alone: %v", prefix, err)
		default:
			input, first = in, page
		}
	}
	if bounded {
		return listBounded(ctx, &pager{api: api, input: input, first: first}, rl, emit)
	}
	if first == nil {
		page, err := api.ListObjectsV2(ctx, &input)
		if err != nil {
			return err
		}
		first = page
	}
	if isDirectoryBucket(bucket) || !aws.ToBool(first.IsTruncated) || aws.ToString(first.NextContinuationToken) == "" {
		return listSerially(ctx, api, input, first, emit) // no new token is its failure
	}
	return parallel(input, first)
}

// listBounded gives emit the objects of each of pages until one ends past --stop-at (rl).
func listBounded(ctx context.Context, pages *pager, rl *rangeListing, emit func([]types.Object)) error {
	for pages.more() {
		page, err := pages.next(ctx)
		if err != nil {
			return err
		}
		contents := page.Contents
		// Once the page's last key is past --stop-at, no later page of a listing in order has one to keep.
		rl.keys(len(contents), func(i int) string { return aws.ToString(contents[i].Key) })
		// So once its last folder is, where the listing has a delimiter: what follows sorts after that too.
		last := ""
		if n := len(contents); n > 0 {
			last = aws.ToString(contents[n-1].Key)
		}
		if n := len(page.CommonPrefixes); n > 0 {
			last = max(last, aws.ToString(page.CommonPrefixes[n-1].Prefix))
		}
		past := last != "" && rl.stop(last)
		if len(contents) > 0 {
			emit(contents)
		}
		if past {
			return nil
		}
	}
	return nil
}

// listAllObjects lists every object in bucket under prefix ("" for all), giving each page's objects to emit, and
// returns the first listing failure.
//
// A listing that fits in one page, workers below 2, a directory bucket, or a first page whose keys fall in more than
// maxFanOutFolders folders lists serially, one page after another from that first page, as before. Any other listing
// also goes on serially from its first page, never waiting for anything else, while up to workers listings go on
// alongside it, ahead of it. If the first page's keys are in folders, those list a folder each, in full: the serial
// listing drops the keys of folders already taken that way, and jumps past a run of them once they are listed
// (listWithFolders); once every folder is taken, idle workers help with the huge ones (hugefolders.go). If they are in
// none, or in one folder that holds everything and has no folder of its own to start with, those list a range of keys
// each, and each listing stops where the next range began (listWithSpans). So it is meant never to be slower than the
// serial listing, only faster where the listings ahead of it save it pages. Pages then arrive in no particular order, and
// emit is called from several goroutines at once.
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
	if workers < 2 || isDirectoryBucket(bucket) || !aws.ToBool(first.IsTruncated) {
		return listSerially(ctx, api, input, first, emit)
	}
	return listInParallel(ctx, api, input, first, workers, prefix, emit)
}

// listInParallel is listAllObjects from first, input's first page, with more to come.
func listInParallel(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	first *s3.ListObjectsV2Output, workers int, prefix string, emit func([]types.Object)) error {
	switch {
	case fewBigFolders(first, prefix):
		return listWithFolders(ctx, api, input, first, workers, emit)
	case firstLevelFolders(first.Contents, prefix, 1) == 0:
		return listWithSpans(ctx, api, input, first, 0, workers, prefix, splitGuesses, emit)
	}
	return listSerially(ctx, api, input, first, emit)
}

// sideIdleTimeout is how long a connection of sidePool's stays open idle: the folder listings keep theirs busy, so
// once the listing is done its connections close soon after, rather than after the SDK's 90 s.
const sideIdleTimeout = 10 * time.Second

// sidePool is api with an HTTP connection pool of its own, for the delimited listing and the folders listed
// alongside the serial listing, when api is an S3 client on the SDK's BuildableClient: the same client settings
// (proxy, TLS, timeouts, the connection cap and how many it keeps idle: keepIdleConnections) on a separate
// http.Transport, whose idle connections close after sideIdleTimeout. Otherwise api.
//
// The serial listing goes one request at a time, so it keeps one connection, and that connection's TCP window grows
// with its 1,000-key pages. Sharing a pool with the folder listings, it could lose that connection to one of them,
// and wait for a new one (a TCP and TLS handshake) or land on one that had carried only small replies, whose window
// was still small: on the listing benchmark's mixed layout (S3 about 250 ms away), a page then took about 1 s instead
// of 250 ms, and du 1.4 times master's time (PR 194). With the folder listings on a pool of their own, the serial
// listing doesn't compete with them for its connection; it stays on the shared pool, as a serial listing always has.
func sidePool(api s3.ListObjectsV2APIClient) s3.ListObjectsV2APIClient {
	c, ok := api.(*s3.Client)
	if !ok {
		return api
	}
	b, ok := c.Options().HTTPClient.(*awshttp.BuildableClient)
	if !ok {
		return api
	}
	// A copy, on a clone of b's transport. The SDK clones it again when it first builds the client, so it can't be
	// closed from here: the idle timeout closes its connections instead.
	own := b.WithTransportOptions(func(t *http.Transport) { t.IdleConnTimeout = sideIdleTimeout })
	return withOptions{api, func(o *s3.Options) { o.HTTPClient = own }}
}

// withOptions is an S3 listing client whose every call takes opt.
type withOptions struct {
	api s3.ListObjectsV2APIClient
	opt func(*s3.Options)
}

func (w withOptions) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	return w.api.ListObjectsV2(ctx, in, append(opts[:len(opts):len(opts)], w.opt)...)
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
	first *s3.ListObjectsV2Output // where set, the first page, listed already
	done  bool
}

func newPager(api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input) *pager {
	return &pager{api: api, input: input}
}

// more says whether there is a page left to list.
func (p *pager) more() bool { return !p.done }

// next lists the next page.
func (p *pager) next(ctx context.Context) (*s3.ListObjectsV2Output, error) {
	page := p.first
	p.first = nil
	if page == nil {
		var err error
		if page, err = p.api.ListObjectsV2(ctx, &p.input); err != nil {
			return nil, err
		}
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

// eachVersionsPage gives do each page of a versions listing, until its end or do says not to go on. A truncated page with no
// new marker is errNoContinuation, as with pager: the SDK's paginator would start again from the first page, for ever.
// With level, only the versions of the prefix's own level are wanted (selection.levelOnly), and they are listed as
// listRange lists its keys: with a delimiter, or if the first request with one fails, with every other version.
func eachVersionsPage(ctx context.Context, svc *s3.Client, input s3.ListObjectVersionsInput, level bool,
	do func(*s3.ListObjectVersionsOutput) bool, opts ...func(*s3.Options)) error {
	if level {
		input.Delimiter = aws.String("/")
	}
	for first := true; ; first = false {
		page, err := svc.ListObjectVersions(ctx, &input, opts...)
		if err != nil && first && level && ctx.Err() == nil {
			zap.S().Debugf("listing: every version under %q, as its level can't be listed alone: %v", aws.ToString(input.Prefix), err)
			input.Delimiter = nil
			page, err = svc.ListObjectVersions(ctx, &input, opts...)
		}
		if err != nil {
			return err
		}
		if !do(page) || !aws.ToBool(page.IsTruncated) {
			return nil
		}
		key, version := aws.ToString(page.NextKeyMarker), aws.ToString(page.NextVersionIdMarker)
		if key == "" || key == aws.ToString(input.KeyMarker) && version == aws.ToString(input.VersionIdMarker) {
			return fmt.Errorf("%w (prefix %q)", errNoContinuation, aws.ToString(input.Prefix))
		}
		input.KeyMarker, input.VersionIdMarker = page.NextKeyMarker, page.NextVersionIdMarker
	}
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

// smallFolderKeys is the size under which a folder listed in one page counts as small: listing it on its own costs a
// request and saves the serial listing nothing.
const smallFolderKeys = 100

// minFoldersToJudge is how many folders of a level must be listed before the level can be judged mostly small, and no
// more of its folders are listed on their own: by the parallel listing (where the judgement only saves requests, as
// the serial listing goes on either way) and by sync's join (syncJoin.mostlySmall, which then lists the rest of the
// level serially). Set from the listing benchmark's trace on several layouts (issue 259): fewer would judge the
// smallfirst layout (a big folder, a dozen one-key folders, then folders of 1,000) by its small folders alone, which
// finish first, and list its big ones serially; more would cost the mixed layout (thousands of one-key folders)
// another round of requests before it goes serial.
const minFoldersToJudge = 32

// race is what the serial listing and the folders listed alongside it share, under mu. A folder is taken (claimed) for
// listing on its own only while the serial listing has seen no key at or after it, so none of its keys. Once the
// folder's listing has its first page (owned), the serial listing drops the folder's keys. If the serial listing
// reaches one of its keys first, the folder is given back (revoked): the serial listing gives its keys, and its own
// listing is cancelled and gives none, so the listing never waits for the first page of a folder it has passed (on a
// level of one-key folders, the requests still in flight once the serial listing is done). A folder the serial
// listing reaches first is never taken that way, but the serial listing may hand over what is left of a huge one it is in
// (handOver, hugefolders.go): the folder is then split at the last key given. So each key is given once: by the serial
// listing, or by the listing of the folder taken or handed over.
type race struct {
	mu     sync.Mutex
	chosen bool   // a level is chosen: until then no folder may be taken
	level  string // the chosen level's prefix ("" for a bucket's top)
	seen   string // the greatest key the serial listing has seen ("" before any)
	over   bool   // the serial listing is done: no folder may be taken
	// refused is set once a folder's listing is refused (AccessDenied): a policy that limits s3:ListBucket to the
	// prefix given refuses every folder's, so no more are taken.
	refused bool
	taken   map[string]*taken // the folders taken, by name (level + name + "/")
	// next is, after a folder of the level, the folder right after it with no key between, as the delimited listing
	// gave them ("" if a key or the level's end comes next). It is set only once the whole level has been read, in
	// order (feedLevel): until then the serial listing jumps past one folder at a time.
	next map[string]string
	// flat is the prefix of the level gone down into, if it starts with a page of keys in no folder: no level is, or will
	// be, chosen then. Otherwise "".
	flat   string
	listed int // folders taken and listed
	small  int // of those, the ones of one page of under smallFolderKeys keys

	// For the workers that help with folders still being listed (hugefolders.go):
	shared *folderHelp
	sent   bool // every folder of the level has been given out
	owns   int  // folders whose own listing has answered
	// stay is set once a listing from a start-after hasn't answered as it should: the serial listing then jumps past no
	// folder, and hands none over (noJumps).
	stay bool
	// greatest is the last entry of the level, and beside whether a key comes after the folder gone down into, at a level
	// above: what a jump should find (missing). Set only once each level has been read in full, whole then too for the
	// level's.
	greatest string
	beside   bool
	whole    bool
	// within is the folder all the keys of the serial listing's last pages were in ("" for none), pages of them.
	within string
	pages  int
}

// taken is a folder listed on its own: done once listed, last its greatest key ("" if it had none). owned once its
// listing has its first page, from when the serial listing drops its keys; revoked if the serial listing
// reached one of its keys before that, and gives them instead (stop cancels its listing).
type taken struct {
	done    bool
	last    string
	owned   bool
	more    bool // it has more than a page
	revoked bool
	stop    context.CancelFunc
}

// folderOf is the folder of the chosen level that key is in, or "" for a key in none (at the level itself, or outside
// it, beside a level gone down into).
func (r *race) folderOf(key string) string {
	if !r.chosen || !strings.HasPrefix(key, r.level) {
		return ""
	}
	i := strings.IndexByte(key[len(r.level):], '/')
	if i < 0 {
		return ""
	}
	return key[:len(r.level)+i+1]
}

// take claims folder for listing on its own, unless the serial listing is done or has seen a key at or after it.
func (r *race) take(folder string) (*taken, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.chosen || r.over || r.refused || r.seen >= folder { // Go compares strings by bytes: S3's UTF-8 binary key order
		return nil, false
	}
	t := &taken{}
	r.taken[folder] = t
	return t, true
}

// own is the first page of folder t's own listing arriving: false if the folder was revoked, and its listing is to give
// nothing. Otherwise the folder is its listing's from now on: the serial listing drops its keys. more: it has another page.
func (r *race) own(t *taken, more bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.revoked {
		return false
	}
	t.owned, t.more = true, more
	r.owns++
	return true
}

// starting notes stop, the cancel of folder t's listing, before its first request: false if t was already revoked.
func (r *race) starting(t *taken, stop context.CancelFunc) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	t.stop = stop
	return !t.revoked
}

// isRevoked says whether t was given back to the serial listing.
func (r *race) isRevoked(t *taken) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return t.revoked
}

// listedFolder notes a taken folder listed: its greatest key, and whether it was small.
func (r *race) listedFolder(t *taken, last string, small bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t.done, t.last = true, last
	r.listed++
	if small {
		r.small++
	}
}

// mostlySmall says whether enough of the folders listed on their own were small that listing more of them costs
// requests and saves the serial listing nothing: at least minFoldersToJudge listed, and 3 in 4 of them small.
func (r *race) mostlySmall() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.listed >= minFoldersToJudge && r.small*4 >= r.listed*3
}

// passed says whether the serial listing has seen a key at or after folder, or is done, or a folder was refused:
// folder can't be taken.
func (r *race) passed(folder string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.over || r.refused || r.seen >= folder
}

// stopped says whether no more folders are to be listed alongside: they turned out mostly small, or one was refused.
func (r *race) stopped() bool {
	return r.mostlySmall() || r.isRefused()
}

// isRefused says whether a folder's listing was refused.
func (r *race) isRefused() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refused
}

// refuse notes folder's listing refused before its first page, and gives the folder back to the serial listing: not
// owned, none of its keys were dropped (the serial listing revokes a folder whose key it reaches first, and never
// jumps past one whose listing hasn't answered), so the serial listing gives them all.
func (r *race) refuse(folder string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refused = true
	delete(r.taken, folder)
}

// done says whether the serial listing is done.
func (r *race) done() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.over
}

// end marks the serial listing done.
func (r *race) end() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.over = true
}

// flatten notes that level, gone down into, starts with a page of keys in no folder: there are none to take.
func (r *race) flatten(level string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.flat = level
}

// flatLevel is the level flatten noted, or "". No folder was, or will be, taken once there is one.
func (r *race) flatLevel() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.flat
}

// sift is one serial page's keys: the ones to give (those in no folder taken), and where to go on from (StartAfter), if
// the page ends in a folder taken: past it and the folders taken right after it, as far as that can be told (past; "" to
// go on with the page's continuation token). Keys must come in ascending order, as S3 lists them: a key at or before one
// already seen is an error, since a server that lists out of order would have keys given twice or missed.
func (r *race) sift(keys []types.Object) (give []types.Object, after string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	end := "" // the folder taken that the page ends in
	for _, o := range keys {
		key := aws.ToString(o.Key)
		if r.seen != "" && key <= r.seen {
			return nil, "", fmt.Errorf("%w: %q after %q%s", errKeyOrder, key, r.seen, serialHint)
		}
		r.seen = key
		if f := r.folderOf(key); f != "" && r.taken[f] != nil {
			if t := r.taken[f]; !t.owned {
				// Reached before its listing's first page: the serial listing gives the folder's keys, and its own
				// listing is cancelled. It saved the serial listing nothing: small, for the judgement.
				t.revoked = true
				delete(r.taken, f)
				if t.stop != nil {
					t.stop()
				}
				r.listed++
				r.small++
			} else {
				end = f
				continue
			}
		}
		end = ""
		give = append(give, o)
	}
	if len(keys) > 0 {
		f := r.folderOf(r.seen)
		if r.folderOf(aws.ToString(keys[0].Key)) != f {
			f = "" // the page began before it
		}
		if f != r.within {
			r.within, r.pages = f, 0
		}
		r.pages++
	}
	if end == "" {
		return give, "", nil
	}
	// Past end and each folder taken right after it: the delimited listing gave nothing between them, so every key up to
	// there is theirs, and given by their listings.
	return give, r.past(end), nil
}

// errFeedListing is a failure of the delimited listing that finds the folders to list alongside: any error of its
// pager (refused, throttled, a malformed reply), or its pages out of order.
type errFeedListing struct{ err error }

func (e errFeedListing) Error() string { return e.err.Error() }
func (e errFeedListing) Unwrap() error { return e.err }

// errKeyOrder is a listing whose keys don't come in ascending order.
var errKeyOrder = errors.New("the listing's keys aren't in ascending order")

// serial lists input's pages one at a time after first, whose keys listWithFolders has already given, giving the
// keys in no folder taken to emit, and going on past a run of folders taken and listed with StartAfter instead of
// the continuation token. It never waits for the folders: one taken but not yet listed is paged through, its keys
// dropped once the folder's listing has its first page, and given if not (sift revokes the folder). Once every folder has
// been given out, it hands the rest of a huge one it is in to an idle worker (handOver), and jumps past such folders before
// they are listed (past). side lists what it hands over.
//
// If there turn out to be no folders to take (flatLevel), it stops at the page it has just listed, unless that is the
// last, and returns it, its keys not given, with how many pages it has given before it: listWithSpans goes on from there.
func (r *race) serial(ctx context.Context, api, side s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	first *s3.ListObjectsV2Output, emit func([]types.Object)) (rest *s3.ListObjectsV2Output, given int, err error) {
	page := first
	var pages *pager
	for ; ; given++ {
		after := ""
		if page != first {
			give, a, err := r.sift(page.Contents)
			if err != nil {
				return nil, given, err
			}
			if aws.ToBool(page.IsTruncated) && r.flatLevel() != "" {
				return page, given, nil
			}
			if len(give) > 0 {
				emit(give)
			}
			after = a
			if after == "" && aws.ToBool(page.IsTruncated) {
				after = r.handOver(ctx, side, input, emit)
			}
		}
		if !aws.ToBool(page.IsTruncated) {
			return nil, given, nil
		}
		switch {
		case after != "":
			in := input
			in.StartAfter = aws.String(after)
			pages = newPager(api, in)
		case pages == nil:
			if aws.ToString(first.NextContinuationToken) == "" {
				return nil, given, fmt.Errorf("%w (prefix %q)", errNoContinuation, aws.ToString(input.Prefix))
			}
			in := input
			in.ContinuationToken = first.NextContinuationToken
			pages = newPager(api, in)
		}
		next, err := pages.next(ctx)
		if token := page.NextContinuationToken; after != "" && ctx.Err() == nil && aws.ToString(token) != "" &&
			((err != nil && strings.HasSuffix(after, lastChar)) || (err == nil && r.missing(next, after))) {
			// Either a jump past a folder still being listed failed, which goes to a name no key has, as a store may refuse;
			// or a jump found nothing, where there is more. So page through the folder.
			if err == nil {
				err = errJumpedToNothing
			}
			r.noJumps(err)
			in := input
			in.ContinuationToken = token
			pages = newPager(api, in)
			next, err = pages.next(ctx)
		}
		if err != nil {
			return nil, given, err
		}
		page = next
	}
}

// listFolder lists folder, taken as t, giving its pages to emit. A folder of one page it then notes listed. One of more is
// shared with the workers that have no folder left to take (hugefolders.go), and the last to finish notes it listed (leave).
//
// A folder whose first request is refused (AccessDenied: an IAM policy that limits s3:ListBucket to exactly the prefix
// given, with s3:prefix and StringEquals) has given no key yet. It goes back to the serial listing (race.refuse), no
// more folders are taken, and the command goes on as master's serial listing did under that policy, rather than
// failing (for rm -r, after deleting some keys). A refusal after its first page, or any other failure, fails the
// listing. A folder revoked before its first page (race.sift) gives nothing, whatever its request returned.
func (r *race) listFolder(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	folder string, t *taken, emit func([]types.Object)) error {
	input.Prefix = aws.String(folder)
	pages := newPager(api, input)
	own, stop := context.WithCancel(ctx) // its first request, cancelled if the serial listing reaches the folder first
	defer stop()
	if !r.starting(t, stop) {
		return nil
	}
	page, err := pages.next(own)
	switch {
	case r.isRevoked(t):
		return nil // the serial listing gives its keys: this page, or the failure of its cancelled request, is dropped
	case accessDenied(err):
		zap.S().Debugf("listing %q: refused, no more folders listed alongside: %v", folder, err)
		r.refuse(folder)
		return nil
	case err != nil:
		return err
	case !r.own(t, pages.more()):
		return nil
	case pages.more(): // by key range from here, for idle workers to help with
		f := newHugeFolder(ctx, input, t, page, pages, "", 0, r.shared.notify)
		r.shared.begin(f)
		if err := f.list(ctx, api, nil, emit); err != nil {
			return err
		}
		r.leave(f)
		return nil
	}
	n, last := len(page.Contents), ""
	if n > 0 {
		last = aws.ToString(page.Contents[n-1].Key)
		emit(page.Contents)
	}
	r.listedFolder(t, last, n < smallFolderKeys)
	return nil
}

// accessDenied says whether err is S3's AccessDenied.
func accessDenied(err error) bool {
	var ae smithy.APIError
	return errors.As(err, &ae) && ae.ErrorCode() == "AccessDenied"
}

// listWithFolders lists input's prefix serially from first (race.serial), and alongside it lists with up to workers
// at once the folders of a level of it that the serial listing hasn't reached (race.feed). It returns the first
// failure, after cancelling the rest; once the serial listing is done it waits only for the folders already taken.
//
// A prefix whose keys are all in one folder with no folders of its own to start with has none to list alongside: the
// serial listing then stops, and listWithSpans lists the rest by key range.
func listWithFolders(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	first *s3.ListObjectsV2Output, workers int, emit func([]types.Object)) error {
	side := sidePool(api) // the requests alongside the serial listing: not on its connection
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

	r := &race{taken: map[string]*taken{}, next: map[string]string{}, shared: newFolderHelp(workers)}
	// The first page's keys first, before any folder can be taken: the folder they are in is the serial listing's.
	give, _, err := r.sift(first.Contents)
	if err != nil {
		return err
	}
	if len(give) > 0 {
		emit(give)
	}
	feedCtx, stopFeed := context.WithCancel(ctx) // ends the delimited listing once the serial listing is done
	defer stopFeed()
	folders := make(chan string)
	var (
		rest  *s3.ListObjectsV2Output // the serial listing's page to go on from by key range; nil: it listed them all
		given int                     // the pages it gave before that
	)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for folder := range folders {
				if t, ok := r.take(folder); ok {
					if err := r.listFolder(ctx, side, input, folder, t, emit); err != nil {
						fail(err)
					}
				}
			}
			if err := r.help(ctx, side, emit); err != nil {
				fail(err)
			}
		})
	}
	wg.Go(func() {
		var err error
		rest, given, err = r.serial(ctx, api, side, input, first, emit)
		r.end()
		r.shared.change(func() { r.shared.serial = false })
		stopFeed()
		if err != nil {
			fail(err)
		}
	})
	// A failure of the delimited listing's requests (refused by an IAM policy on the delimiter, a server that doesn't
	// take one, throttling or errors left after retries, a malformed reply) only stops the folders being listed
	// alongside: the serial listing gives the keys of every folder not taken, and each folder taken is listed in full.
	// Its pages out of order are the same: the jumps it would link (race.next) are only set once its whole level is
	// read in order. Anything else wrong with it (a folder outside the level) fails the listing, as does any failure
	// of a folder taken but a refused first request (listFolder).
	err = r.feed(feedCtx, side, input, folders)
	if err == nil && !r.stopped() {
		r.mu.Lock()
		r.sent = true
		r.mu.Unlock()
	}
	if err != nil && feedCtx.Err() == nil && !r.done() {
		if fe := (errFeedListing{}); errors.As(err, &fe) {
			zap.S().Debugf("listing %q: no more folders listed alongside: %v", aws.ToString(input.Prefix), fe.err)
		} else {
			fail(err)
		}
	}
	close(folders)
	wg.Wait()

	switch {
	case firstErr != nil:
		return firstErr
	case rest != nil && ctx.Err() == nil:
		level := r.flatLevel()
		return listWithSpans(ctx, api, input, rest, given, workers, level, func(prefix string, page []types.Object) []string {
			if n := len(page); n > 0 && strings.HasPrefix(aws.ToString(page[n-1].Key), level) {
				prefix = level // no split points past the folder: a change to its own name (a date, say) is past every key
			}
			return splitGuesses(prefix, page)
		}, emit)
	}
	return ctx.Err() // the caller's cancel; nil when the listing finished
}

// feed lists input's prefix with Delimiter "/" and sends its folders that the serial listing hasn't reached, in key
// order, until the level's folders turn out mostly small or the serial listing is done. A level of a single folder is
// gone down into, up to maxDescend levels, so that there are folders to list on their own; the level whose folders are
// sent is chosen (race.level) before the first is sent. A folder that isn't one level below the level (S3 gives none)
// is an error: taken, the serial listing wouldn't know its keys for its own, and they would be given twice.
//
// If the level gone down into starts with a full page of keys in no folder, none are sent, and the listing goes on by
// key range (race.flatten), as one that starts so at its top does: to look here for folders after them would be to list
// the level twice, a page at a time. The listing by key range finds them, usually with one delimited page, once its
// keys run into a folder (folderpoints.go).
func (r *race) feed(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	folders chan<- string) error {
	prefix := aws.ToString(input.Prefix)
	for depth := 0; ; depth++ {
		only, err := r.feedLevel(ctx, api, input, prefix, depth < maxDescend, depth > 0, folders)
		if err != nil || only == "" {
			return err
		}
		prefix = only
	}
}

// feedLevel lists prefix with Delimiter "/" and sends its folders, noting for each the folder right after it, if the
// level has no key between them (race.next), once the whole level has been read. With descend, a level of a single
// folder sends none and returns that folder, for feed to go down into. With below, the level is one gone down into: if
// its first page has no folder and isn't the last, it is flat (race.flatten), and is read no further.
func (r *race) feedLevel(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input,
	prefix string, descend, below bool, folders chan<- string) (only string, err error) {
	level := input
	level.Prefix = aws.String(prefix)
	level.Delimiter = aws.String("/")
	var (
		chosen bool   // the level is race.level: its folders are sent
		first  string // with descend, the level's first folder, held until a second shows there are several
		after  *entry // the entry right after first, once read
		prev   string // the folder before the entry being read, once chosen
		latest string // the greatest entry of the pages read so far
		// links is race.next for the level, set there only at its end: each page is sorted, but a jump along a link
		// also trusts that no later page has an entry between its two folders. A server whose pages overlap would
		// have the serial listing skip a key without a word, and sync --delete delete its copy; one read only in part
		// (the serial listing done first, or the level's folders mostly small) can't be trusted either.
		links = map[string]string{}
	)
	note := func(e entry) {
		if prev != "" {
			next := "" // a key between them, or the level's end: the serial listing jumps no further than prev
			if e.folder {
				next = e.name
			}
			links[prev] = next
		}
		prev = ""
		if e.folder {
			prev = e.name
		}
	}
	var queue []string // the page's folders to send, once its entries are all noted
	add := func(e entry) {
		note(e)
		if e.folder {
			queue = append(queue, e.name)
		}
	}
	choose := func() {
		r.mu.Lock()
		r.chosen, r.level = true, prefix
		r.mu.Unlock()
		chosen = true
		if first == "" {
			return
		}
		add(entry{name: first, folder: true})
		if after != nil && !after.folder {
			note(*after) // a key after first: no jump past first on to the next folder
		}
	}
	pages := newPager(api, level)
	for pages.more() {
		if chosen && r.stopped() {
			return "", nil
		}
		page, err := pages.next(ctx)
		if err != nil {
			return "", errFeedListing{err}
		}
		if below && latest == "" && len(page.Contents) > 0 && len(page.CommonPrefixes) == 0 && pages.more() {
			r.flatten(prefix)
			return "", nil
		}
		entries := levelEntries(page)
		// Out of order across pages, or repeated on one (sorted, each page's own order can't be wrong): no links, and
		// no more folders; the serial listing goes on. A repeated folder would link to itself.
		for _, e := range entries {
			if latest != "" && e.name <= latest {
				return "", errFeedListing{fmt.Errorf("%w: listing %q with a delimiter, %q came after %q", errKeyOrder,
					prefix, e.name, latest)}
			}
			latest = e.name
		}
		queue = queue[:0]
		for _, e := range entries {
			if e.folder && (len(e.name) <= len(prefix) || !strings.HasPrefix(e.name, prefix) ||
				strings.IndexByte(e.name[len(prefix):], '/') != len(e.name)-len(prefix)-1) {
				return "", fmt.Errorf("listing %q: the server gave the folder %q, which isn't one level below it",
					prefix, e.name)
			}
			if !chosen {
				switch {
				case first == "" && e.folder && descend:
					first = e.name
					continue
				case first == "" && !e.folder:
					continue // a key before the level's first folder: the serial listing gives it, nothing to note
				case first != "" && !e.folder:
					if after == nil {
						after = &e
					}
					continue
				}
				// A second folder, or the first without descend: the level is the one to list by folder.
				choose()
			}
			add(e)
		}
		if chosen && !pages.more() {
			// The level read in full, each page after the one before: its links hold, before its last folders are
			// sent, which waits for workers.
			note(entry{}) // the level's end
			r.mu.Lock()
			maps.Copy(r.next, links)
			r.greatest, r.whole = latest, true
			r.mu.Unlock()
		}
		for _, f := range queue {
			if r.stopped() {
				return "", nil
			}
			if r.passed(f) {
				continue
			}
			select {
			case folders <- f:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
	}
	if !chosen && first != "" {
		if after != nil {
			r.mu.Lock()
			r.beside = true
			r.mu.Unlock()
		}
		return first, nil // descend is set: first was held only then
	}
	return "", nil // the level's folders sent, or none
}

// entry is one of a delimited listing's keys or folders.
type entry struct {
	name   string
	folder bool
}

// levelEntries is a delimited page's keys and folders, merged in key order.
func levelEntries(page *s3.ListObjectsV2Output) []entry {
	out := make([]entry, 0, len(page.Contents)+len(page.CommonPrefixes))
	for _, o := range page.Contents {
		out = append(out, entry{name: aws.ToString(o.Key)})
	}
	for _, cp := range page.CommonPrefixes {
		out = append(out, entry{name: aws.ToString(cp.Prefix), folder: true})
	}
	slices.SortFunc(out, func(a, b entry) int { return strings.Compare(a.name, b.name) })
	return out
}
