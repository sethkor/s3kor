package main

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// undelete: brings back what rm deleted in a versioned bucket, by removing the delete markers on top of each key's
// newest version (https://github.com/sethkor/s3kor/issues/367).
//
// It must never delete an object version. Every delete it sends is of deleteMarkers, which only newDeleteMarker makes,
// from an entry S3 listed as a delete marker, with a version ID that can't come to name anything else. A marker with
// the ID null is refused: a bucket whose versioning is suspended makes those, and an object uploaded there after the
// listing would take over the ID.

// undelete's flags and arguments; undelete itself is made in the command table (commands.go).
var (
	undeleteQuiet     = undelCmd.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	undeleteRecursive = undelCmd.Flag("recursive", "Undelete every deleted key under the prefix. --newer-than "+
		"and --older-than go by when its newest delete marker was made; --min-size and --max-size are refused, as a "+
		"marker has no size").Short('r').Default("false").Bool()
	undeleteConcurrent = concurrentFlag(undelCmd, DefaultConcurrent, "With -r or a wildcard: the most requests, each "+
		"removing up to 1,000 delete markers, at once, starting at 3 and adapting to S3's throttling.")
	undeletePath   = undelCmd.Arg("S3Uri", "S3 URL").Required().String()
	undeleteSelect = selectFlagsFor(undelCmd)
)

func init() {
	addCommand(undelCmd, command{run: runUndelete, quiet: undeleteQuiet})
}

func runUndelete(sess *awsSession, rep reporter) error {
	u, err := newUndeleter(sess, *pDetectRegion, *undeletePath, *undeleteRecursive, *undeleteConcurrent, undeleteSelect, rep)
	if err != nil {
		return asSetupError(err)
	}
	u.dryRun = *pDryRun
	return u.undelete()
}

// undeleteBatch is the most markers one DeleteObjects request takes.
const undeleteBatch = 1000

// nullVersion is the version ID of whatever was written while the bucket's versioning wasn't enabled.
const nullVersion = "null"

// deleteMarker is a delete marker that undelete may remove. Only newDeleteMarker makes one.
type deleteMarker struct {
	key, versionID string
}

// newDeleteMarker is m as a marker to remove. It refuses one with no version ID, whose delete would add a marker
// instead, and one with the ID null, which could name an object by the time of the delete.
func newDeleteMarker(m types.DeleteMarkerEntry) (deleteMarker, error) {
	switch id := aws.ToString(m.VersionId); id {
	case "":
		return deleteMarker{}, errors.New("not undeleted: its delete marker was listed without a version ID")
	case nullVersion:
		return deleteMarker{}, errors.New("not undeleted: its delete marker has the version ID null (made while the " +
			"bucket's versioning was suspended), which an object uploaded meanwhile would take over; if nothing is " +
			"writing to the key, remove the marker with rm --version-id null, then run undelete again")
	default:
		return deleteMarker{key: aws.ToString(m.Key), versionID: id}, nil
	}
}

// undeleter is one run of undelete.
type undeleter struct {
	source    url.URL
	sel       *selection
	recursive bool
	dryRun    bool
	threads   int // --concurrent: the most DeleteObjects calls in flight (deleteLimit)
	svc       *s3.Client
	rep       reporter

	// interleaved: a page had a marker before a version, as S3 lists them and a server that lists a page's versions
	// first never does. Then the order listed is the order made, whatever the dates.
	interleaved bool

	mu       sync.Mutex
	failures deleteErrorList
}

// newUndeleter makes the undeleter of source, a key, a prefix (with -r) or a pattern, refusing what it can't work on.
func newUndeleter(sess *awsSession, detectRegion bool, source string, recursive bool, threads int, sf *selectFlags,
	rep reporter) (*undeleter, error) {
	u, err := parseLocation(source)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "s3" {
		return nil, errors.New("usage: s3kor undelete <S3Uri>")
	}
	if isDirectoryBucket(u.Host) {
		return nil, fmt.Errorf("%s is a directory bucket, which keeps no versions, so nothing in it can be undeleted", u.Host)
	}
	sel, err := resolveSelection(u, sf, recursive)
	if err != nil {
		return nil, err
	}
	if sel.hasAttrs() && sel.attrs.hasSize() {
		return nil, errors.New("undelete can't take --min-size or --max-size: a delete marker has no size; give " +
			"--newer-than or --older-than, which compare when it was made")
	}
	// Without -r, one object's key, as for rm.
	if !recursive && !sel.hasPattern() && (len(u.Path) < 2 || strings.HasSuffix(u.Path, "/")) {
		return nil, errors.New("must pass an object in the bucket to undelete, not just the bucket name or a folder, " +
			"or use --recursive instead")
	}
	svc, err := checkBucket(sess, detectRegion, u.Host)
	if err != nil {
		return nil, err
	}
	return &undeleter{source: *u, sel: sel, recursive: recursive, threads: threads, svc: svc, rep: rep}, nil
}

// undeleteReporter is a reporter whose summary can be made undelete's up front, so a run with nothing to undelete says so.
type undeleteReporter interface{ markUndelete() }

func (u *undeleter) undelete() error {
	if m, ok := u.rep.(undeleteReporter); ok {
		m.markUndelete()
	}
	u.rep.start(layoutCount)
	defer u.rep.finish()
	u.run()
	if len(u.failures.errorList) > 0 {
		return u.failures
	}
	return nil
}

// failed records and reports a failure.
func (u *undeleter) failed(err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.failures.errorList = append(u.failures.errorList, deleteError{error: err})
	u.rep.failed(err)
}

// notUndeleted is failed for one key.
func (u *undeleter) notUndeleted(key string, err error) {
	uri := s3URI(u.source.Host, key)
	u.failed(objectError{src: uri, err: fmt.Errorf("%s: %w", uri, err)})
}

// run lists the versions and removes the markers, up to undeleteBatch in a request and several requests at once
// (deleteLimit). When the listing fails part way, the keys listed in full before that are still undeleted.
func (u *undeleter) run() {
	one := "" // the one key named, without -r or a wildcard
	if !u.recursive && !u.sel.hasPattern() {
		one = strings.TrimPrefix(u.source.Path, "/")
		if !u.sel.matchKey(one) {
			u.rep.note(s3URI(u.source.Host, one) + ": left out by " + u.sel.keyFilterNames() + ", so nothing is undeleted")
			return
		}
	}
	limit := newDeleteLimit(u.threads)
	var wg sync.WaitGroup
	var batch []undeletion
	size := 0 // the batch's markers
	flush := func() {
		if len(batch) == 0 {
			return
		}
		full := batch
		batch, size = nil, 0
		limit.acquire()
		wg.Go(func() {
			defer limit.release()
			u.remove(full, limit)
		})
	}
	listed, unsure, unsureOrdered := false, int64(0), int64(0)
	err := u.eachKey(one, func(v *keyVersions) {
		listed = true
		un, ok := u.decide(v, one != "")
		if !ok {
			return
		}
		switch {
		case v.unsure() && v.ordered:
			unsureOrdered++
		case v.unsure():
			unsure++
		}
		if size+len(un.markers) > undeleteBatch {
			flush()
		}
		batch, size = append(batch, un), size+len(un.markers)
	})
	flush()
	wg.Wait()
	switch {
	case err != nil:
		u.failed(fmt.Errorf("listing versions in s3://%s: %w", u.source.Host, err))
	case one != "" && !listed:
		u.notUndeleted(one, errors.New("no such key: it has no version and no delete marker"))
	}
	if !u.interleaved {
		unsure += unsureOrdered
	}
	if unsure > 0 {
		u.rep.note(plural(unsure, "key") + " had delete markers that the listing doesn't show to be above or below the " +
			"newest version, which were left alone: if one is still deleted, run undelete again")
	}
}

// undeletion is a key to bring back: the delete markers on top of its newest version, all of them.
type undeletion struct {
	key     string
	markers []deleteMarker
}

// decide is the undeletion to make of a key, or ok false where there is none, once it has reported why. one: it is the
// one key named, so what a prefix leaves out without a word gets a note.
func (u *undeleter) decide(v *keyVersions, one bool) (un undeletion, ok bool) {
	uri := s3URI(u.source.Host, v.key)
	note := func(why string) {
		if one {
			u.rep.note(uri + ": " + why)
		}
	}
	if v.current == nil {
		note("not deleted, so there is nothing to undelete")
		return un, false
	}
	// The newest marker's date decides for the key: with only some of its markers removed, it would stay deleted.
	if !u.sel.keepAttrs(v.key, 0, aws.ToTime(v.current.LastModified)) {
		note("deleted at a time that --newer-than or --older-than leaves out, so nothing is undeleted")
		return un, false
	}
	if !v.found {
		note("it has a delete marker but no version left, so there is nothing to bring back")
		u.rep.found(1, 0)
		u.rep.done(objectEvent{op: opSkip, src: uri, reason: reasonNoVersion})
		return un, false
	}
	un.key = v.key
	for _, m := range v.onTop() {
		d, err := newDeleteMarker(m)
		if err != nil {
			u.notUndeleted(v.key, err)
			return un, false
		}
		un.markers = append(un.markers, d)
	}
	// Oldest first: were only some of them removed, the newest, whose date --newer-than goes by, should still be there
	// for the next run.
	slices.Reverse(un.markers)
	return un, true
}

// remove removes the markers of a batch of keys, in the place of limit's its caller has taken: with one request, unless
// one key alone has more than fit. A key is undeleted once all its markers are gone.
func (u *undeleter) remove(batch []undeletion, limit *deleteLimit) {
	u.rep.found(int64(len(batch)), 0)
	failed := map[string]bool{} // by key
	if !u.dryRun {
		var markers []deleteMarker
		for _, un := range batch {
			markers = append(markers, un.markers...)
		}
		for part := range slices.Chunk(markers, undeleteBatch) {
			if u.removeMarkers(part, limit, failed); len(failed) > 0 {
				break // there is another part only for a key with too many for one, whose newest markers then stay
			}
		}
	}
	for _, un := range batch {
		if !failed[un.key] {
			u.rep.done(objectEvent{op: opUndelete, src: s3URI(u.source.Host, un.key), markers: int64(len(un.markers)),
				dryRun: u.dryRun})
		}
	}
}

// removeMarkers removes up to undeleteBatch markers with a DeleteObjects, the only request of undelete's that changes
// anything, and adds the key of each one it couldn't to failed.
func (u *undeleter) removeMarkers(markers []deleteMarker, limit *deleteLimit, failed map[string]bool) {
	ids := make([]types.ObjectIdentifier, len(markers))
	for i, m := range markers {
		ids[i] = types.ObjectIdentifier{Key: aws.String(m.key), VersionId: aws.String(m.versionID)}
	}
	retryer := newDeleteRetryer(limit)
	out, err := deleteKeys(context.Background(), u.svc, &s3.DeleteObjectsInput{
		Bucket: aws.String(u.source.Host),
		Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)},
	}, retryer, true) // in order, so a key's newest marker stays if an older one does (decide)
	if err != nil {
		batch := &failedBatch{err: err}
		for _, m := range markers {
			if inXML(m.key) && !failed[m.key] {
				failed[m.key] = true
				batch.add(s3URI(u.source.Host, m.key), "")
			}
		}
		for _, k := range batch.keys {
			u.failed(k)
		}
	}
	throttled := false
	for _, e := range out.Errors { // with Quiet set, only what S3 couldn't delete
		throttled = throttled || throttleCode(aws.ToString(e.Code))
		failed[aws.ToString(e.Key)] = true
		u.failed(keyFailed{uri: s3URI(u.source.Host, aws.ToString(e.Key)), versionID: aws.ToString(e.VersionId),
			code: aws.ToString(e.Code), message: aws.ToString(e.Message)})
	}
	switch {
	case err != nil: // its retries have told limit
	case throttled:
		limit.throttled(retryer.sent)
	default:
		limit.succeeded(retryer.sent)
	}
}

// versionEntry is one entry of a versions listing: a version, or a delete marker (marker not nil).
type versionEntry struct {
	key      string
	latest   bool
	modified time.Time
	marker   *types.DeleteMarkerEntry
}

// keyVersions is what undelete needs to know of a key's versions, built up an entry at a time (add), so they may span
// pages, and there may be any number of them.
//
// S3 lists a key's versions and markers in one sequence, newest first, so the markers before the first version are the
// ones on top of it. Another server may list a page's versions first, then its markers. The latest of a deleted key
// that has a version on the page then isn't the first entry, and the dates decide: a marker newer than every version
// is on top, and one as old as the newest version, to the second, may be on either side of it, so it is left alone.
type keyVersions struct {
	key     string
	current *types.DeleteMarkerEntry // the current version, where that is a delete marker
	ordered bool                     // the first entry was the latest, as S3 lists them
	started bool
	found   bool      // it has a version
	newest  time.Time // the newest version's date
	above   []types.DeleteMarkerEntry
	below   []types.DeleteMarkerEntry // after a version, and the latest, or not older than the versions before it
}

func (v *keyVersions) add(e versionEntry) {
	if !v.started {
		v.started, v.ordered = true, e.latest
	}
	switch {
	case e.marker == nil:
		v.found = true
		if e.modified.After(v.newest) {
			v.newest = e.modified
		}
	case !v.found:
		v.above = append(v.above, *e.marker)
	case e.latest || !e.modified.Before(v.newest):
		v.below = append(v.below, *e.marker)
	}
	if e.latest && e.marker != nil {
		v.current = e.marker
	}
}

// onTop is the delete markers to remove from a key whose current version is one: that one, and every other on top of the
// newest version.
func (v *keyVersions) onTop() []types.DeleteMarkerEntry {
	if v.ordered {
		return v.above
	}
	return slices.DeleteFunc(slices.Concat(v.above, v.below), func(m types.DeleteMarkerEntry) bool {
		return !aws.ToBool(m.IsLatest) && !aws.ToTime(m.LastModified).After(v.newest)
	})
}

// unsure reports whether a marker onTop leaves alone could be on top after all: where the dates decide, one as old as
// the newest version, and where the order does, one that is newer than it all the same. S3 has those too, below an object
// uploaded in parts, whose date is when its upload began: run drops them once it knows the order can be trusted.
func (v *keyVersions) unsure() bool {
	if v.ordered {
		return slices.ContainsFunc(v.below, func(m types.DeleteMarkerEntry) bool {
			return aws.ToTime(m.LastModified).After(v.newest)
		})
	}
	return slices.ContainsFunc(slices.Concat(v.above, v.below), func(m types.DeleteMarkerEntry) bool {
		return !aws.ToBool(m.IsLatest) && aws.ToTime(m.LastModified).Equal(v.newest)
	})
}

// eachKey lists the versions under the source, one page at a time, and gives do each selected key in key order, once all
// its versions are listed. With one ("" for none) it gives that key alone, and stops after it. After a failure, the key
// that was being read isn't given: the rest of it isn't known.
func (u *undeleter) eachKey(one string, do func(*keyVersions)) error {
	in := s3.ListObjectVersionsInput{Bucket: aws.String(u.source.Host), Prefix: nonEmpty(u.sel.listPrefix(u.source))}
	rl := u.sel.rangeListing(u.source.Host)
	if one == "" {
		in.KeyMarker = nonEmpty(rl.startAfter()) // the keys after it; matchKey keeps the range exact either way
	}
	var order []bool
	var open *keyVersions // the key being read
	err := eachVersionsPage(context.Background(), u.svc, in, u.sel.levelOnly(), func(page *s3.ListObjectVersionsOutput) bool {
		if i := slices.Index(order, true); i >= 0 && slices.Contains(order[i:], false) {
			u.interleaved = true
		}
		for _, e := range pageEntries(page, order) {
			if one != "" && e.key != one || !u.sel.matchKey(e.key) {
				continue
			}
			if open != nil && open.key != e.key {
				do(open)
				open = nil
			}
			if open == nil {
				open = &keyVersions{key: e.key}
			}
			open.add(e)
		}
		rl.keys(len(page.Versions), func(i int) string { return aws.ToString(page.Versions[i].Key) })
		rl.keys(len(page.DeleteMarkers), func(i int) string { return aws.ToString(page.DeleteMarkers[i].Key) })
		next := aws.ToString(page.NextKeyMarker)
		if one != "" {
			return next <= one // S3 lists in key order, so a key before any that it starts
		}
		return !rl.stop(next)
	}, withVersionOrder(&order))
	if err != nil {
		return err
	}
	if open != nil {
		do(open)
	}
	return nil
}

// pageEntries is a page's versions and delete markers in one list, in the order the server listed them (order, from
// withVersionOrder: whether each is a marker; versions first where that isn't known), then sorted by key. S3's are in key
// order already: the sort brings each key's together for a server that lists a page's versions before its markers.
func pageEntries(page *s3.ListObjectVersionsOutput, order []bool) []versionEntry {
	versions, markers := page.Versions, page.DeleteMarkers
	marked := 0
	for _, marker := range order {
		if marker {
			marked++
		}
	}
	if len(order) != len(versions)+len(markers) || marked != len(markers) {
		order = slices.Concat(make([]bool, len(versions)), slices.Repeat([]bool{true}, len(markers)))
	}
	entries := make([]versionEntry, 0, len(order))
	for _, marker := range order {
		if marker {
			m := markers[0]
			markers = markers[1:]
			entries = append(entries, versionEntry{key: aws.ToString(m.Key), latest: aws.ToBool(m.IsLatest),
				modified: aws.ToTime(m.LastModified), marker: &m})
			continue
		}
		v := versions[0]
		versions = versions[1:]
		entries = append(entries, versionEntry{key: aws.ToString(v.Key), latest: aws.ToBool(v.IsLatest),
			modified: aws.ToTime(v.LastModified)})
	}
	slices.SortStableFunc(entries, func(a, b versionEntry) int { return strings.Compare(a.key, b.key) })
	return entries
}

// withVersionOrder has a ListObjectVersions request note in order, for each entry of its page, whether it is a delete
// marker. S3 lists versions and markers in one sequence, but the SDK gives them as two lists, which don't say which
// marker is above which version, and their dates, to the second, can be the same.
func withVersionOrder(order *[]bool) func(*s3.Options) {
	read := func(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (
		middleware.DeserializeOutput, middleware.Metadata, error) {
		*order = nil // an earlier attempt's
		out, metadata, err := next.HandleDeserialize(ctx, in)
		resp, ok := out.RawResponse.(*smithyhttp.Response)
		if err != nil || !ok || resp.StatusCode != http.StatusOK {
			return out, metadata, err
		}
		body, readErr := io.ReadAll(resp.Body)
		var again io.Reader = bytes.NewReader(body)
		if readErr != nil {
			again = io.MultiReader(again, failingReader{readErr}) // the SDK meets the failure too, and may retry
		}
		resp.Body = struct {
			io.Reader
			io.Closer
		}{again, resp.Body}
		*order = versionOrder(body)
		return out, metadata, nil
	}
	return func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			// Between the transport and the SDK's own reading of the body.
			return stack.Deserialize.Insert(middleware.DeserializeMiddlewareFunc("s3korVersionOrder", read),
				"OperationDeserializer", middleware.After)
		})
	}
}

// failingReader fails every read with err.
type failingReader struct{ err error }

func (f failingReader) Read([]byte) (int, error) { return 0, f.err }

// versionOrder is, for each Version and DeleteMarker of a ListObjectVersions response, in its order, whether it is a
// marker. For a body that isn't valid XML, which the SDK refuses, it is those before the fault.
func versionOrder(body []byte) []bool {
	var order []bool
	d := xml.NewDecoder(bytes.NewReader(body))
	for depth := 0; ; {
		tok, err := d.Token()
		if err != nil {
			return order
		}
		switch el := tok.(type) {
		case xml.StartElement:
			if name := el.Name.Local; depth == 1 && (name == "Version" || name == "DeleteMarker") {
				order = append(order, name == "DeleteMarker")
			}
			depth++
		case xml.EndElement:
			depth--
		}
	}
}
