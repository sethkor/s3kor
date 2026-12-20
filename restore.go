package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// restore: ask S3 to restore archived objects, so a later cp, mv or sync can read them
// (https://github.com/sethkor/s3kor/issues/221). The command is made in the command table (commands.go).
var (
	restoreQuiet      *bool
	restoreRecursive  *bool
	restoreDays       *int32
	restoreTier       *string
	restoreConcurrent *int
	restoreVersionID  *string
	restoreSelect     *selectFlags
	restorePath       *string
)

// defaultRestoreDays is how long a restored copy of a GLACIER or DEEP_ARCHIVE object stays readable. A week, rather
// than the 1 day the console suggests: s3kor doesn't wait for the restore (up to 48 hours for DEEP_ARCHIVE in Bulk),
// so the copy must outlast a weekend between the restore finishing and someone running the copy; a lapsed copy means
// paying for the retrieval again, while each extra day costs only that day's STANDARD storage for the copy.
const defaultRestoreDays = 7

func init() {
	restoreQuiet = restoreCmd.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	restoreRecursive = restoreCmd.Flag("recursive", "Restore every archived object under the prefix").Short('r').
		Default("false").Bool()
	restoreDays = restoreCmd.Flag("days", "How many days a restored GLACIER or DEEP_ARCHIVE object stays readable "+
		"(billed as STANDARD storage meanwhile); not sent for Intelligent-Tiering, whose objects move back to its "+
		"Frequent Access tier").Default(fmt.Sprint(defaultRestoreDays)).Int32()
	restoreTier = restoreCmd.Flag("tier", "Retrieval tier: Standard, Bulk (cheapest, slowest) or Expedited (not for "+
		"DEEP_ARCHIVE)").Default(string(types.TierStandard)).
		Enum(string(types.TierStandard), string(types.TierBulk), string(types.TierExpedited))
	restoreConcurrent = concurrentFlag(restoreCmd, DefaultConcurrent, "Maximum number of objects to work on at once.")
	restoreVersionID = versionIDFlag(restoreCmd.Flag("version-id", "Restore this version of the object; without -r").
		PlaceHolder("ID"))
	restoreSelect = selectFlagsFor(restoreCmd)
	restorePath = restoreCmd.Arg("S3Uri", "s3://bucket/key, or with -r s3://bucket/prefix").Required().String()
	addCommand(restoreCmd, command{run: runRestore, quiet: restoreQuiet})
}

// The reasons on a restore's events (objectEvent.reason).
const (
	reasonAlreadyRestored = "already_restored" // opRestore: S3 had a restored copy already, and extended its expiry
	reasonInProgress      = "in_progress"      // opRestore: a restore of the object was already under way
	reasonNotArchived     = "not_archived"     // opSkip: the object can be read as it is
)

// runRestore is restore.
func runRestore(sess *awsSession, rep reporter) error {
	r, err := newRestorer(sess, *pDetectRegion, *restorePath, *restoreRecursive, *restoreVersionID, *restoreDays,
		*restoreTier, *restoreConcurrent, restoreSelect)
	if err != nil {
		return asSetupError(err)
	}
	r.rep, r.dryRun = rep, *pDryRun
	if m, ok := rep.(restoreMarker); ok {
		m.markRestore()
	}
	return r.run()
}

// restoreMarker is a reporter whose summary can be made restore's up front, so a restore with nothing to restore, or
// only failures, still says so in restore's words.
type restoreMarker interface{ markRestore() }

// restorer restores the archived objects a restore names.
type restorer struct {
	svc       *s3.Client
	source    url.URL
	sel       *selection
	recursive bool
	versionID string
	days      int32
	tier      types.Tier
	threads   int
	rep       reporter
	dryRun    bool

	mu       sync.Mutex
	failures deleteErrorList // the per-object failures; rm's list type, so main counts them (failureCount)
}

// newRestorer checks restore's arguments and makes its restorer, with a client in the bucket's region.
func newRestorer(sess *awsSession, detectRegion bool, uri string, recursive bool, versionID string, days int32,
	tier string, threads int, sf *selectFlags) (*restorer, error) {
	if versionID != "" {
		if _, _, err := versionedObject(uri, recursive, sf); err != nil {
			return nil, err
		}
	}
	if days < 1 {
		return nil, fmt.Errorf("--days must be at least 1, not %d", days)
	}
	u, err := parseLocation(uri)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "s3" {
		return nil, errors.New("usage: s3kor restore <S3Uri>: restore needs an S3 object or prefix")
	}
	sel, err := resolveSelection(u, sf, recursive)
	if err != nil {
		return nil, err
	}
	if !recursive && !sel.hasPattern() && (len(u.Path) < 2 || strings.HasSuffix(u.Path, "/")) {
		return nil, errors.New("must pass an object in the bucket to restore, not just the bucket name or a folder, " +
			"or use --recursive instead")
	}
	svc, err := checkBucket(sess, detectRegion, u.Host)
	if err != nil {
		return nil, err
	}
	return &restorer{svc: svc, source: *u, sel: sel, recursive: recursive, versionID: versionID, days: days,
		tier: types.Tier(tier), threads: threads, rep: silentReporter{}}, nil
}

// run restores what the restorer names, and reports each object and failure.
func (r *restorer) run() error {
	r.rep.start(layoutCount)
	err := r.restoreAll()
	r.rep.finish()
	return err
}

func (r *restorer) restoreAll() error {
	if !r.recursive && !r.sel.hasPattern() {
		r.restoreOne(strings.TrimPrefix(r.source.Path, "/"))
	} else if err := r.restoreListed(); err != nil {
		r.mu.Lock()
		r.failures.errorList = append([]deleteError{{error: err}}, r.failures.errorList...)
		r.mu.Unlock()
		r.rep.failed(err)
	}
	if len(r.failures.errorList) > 0 {
		return r.failures
	}
	return nil
}

// restoreOne restores the one object named, read with a HeadObject for its storage class, size and date.
func (r *restorer) restoreOne(key string) {
	uri := s3URI(r.source.Host, key)
	if !r.sel.matchKey(key) {
		r.rep.note(uri + ": left out by " + r.sel.keyFilterNames() + ", so nothing is restored")
		return
	}
	in := &s3.HeadObjectInput{Bucket: aws.String(r.source.Host), Key: aws.String(key)}
	if r.versionID != "" {
		in.VersionId = aws.String(r.versionID)
	}
	h, err := r.svc.HeadObject(context.Background(), in)
	if err != nil {
		r.fail(objectError{err: fmt.Errorf("restoring %s: %w", uri, err), src: uri, versionID: r.versionID})
		return
	}
	if !r.sel.keepAttrs(key, aws.ToInt64(h.ContentLength), aws.ToTime(h.LastModified)) {
		r.rep.note(attrOutNote(uri, "restored"))
		return
	}
	r.rep.found(1, 0)
	r.restoreObject(key, r.versionID, string(h.StorageClass), aws.ToInt64(h.ContentLength))
}

// restoreListed lists the prefix, as rm -r does, and restores the archived objects it selects, --concurrent at once.
func (r *restorer) restoreListed() error {
	lister := NewBucketListerWithSvc(r.source, r.sel, false, r.threads, r.svc)
	pages := make(chan []types.Object, r.threads)
	lister.objects = pages
	listed := make(chan error, 1)
	go func() { listed <- lister.listObjects(false) }()

	threads := make(semaphore, r.threads)
	var wg sync.WaitGroup
	for page := range pages {
		r.rep.found(int64(len(page)), 0)
		for _, o := range page {
			threads.acquire(1)
			wg.Add(1)
			go func(o types.Object) {
				defer wg.Done()
				defer threads.release(1)
				r.restoreObject(aws.ToString(o.Key), "", string(o.StorageClass), aws.ToInt64(o.Size))
			}(o)
		}
	}
	wg.Wait()
	return <-listed
}

// restorableClass reports whether objects of the storage class (as a listing or HeadObject gives it; "" is STANDARD)
// may need a restore before they can be read. GLACIER_IR is read at once, like the other classes.
func restorableClass(class string) bool {
	switch types.StorageClass(class) {
	case types.StorageClassGlacier, types.StorageClassDeepArchive, types.StorageClassIntelligentTiering:
		return true
	}
	return false
}

// restoreRequest is the RestoreObject request for an object of the class. Intelligent-Tiering takes no Days: its
// restored object moves back to its Frequent Access tier for good, and S3 refuses Days for it.
func (r *restorer) restoreRequest(class string) *types.RestoreRequest {
	req := &types.RestoreRequest{GlacierJobParameters: &types.GlacierJobParameters{Tier: r.tier}}
	if types.StorageClass(class) != types.StorageClassIntelligentTiering {
		req.Days = aws.Int32(r.days)
	}
	return req
}

// restoreObject restores one listed object of the storage class, unless it isn't archived, and reports it.
func (r *restorer) restoreObject(key, versionID, class string, size int64) {
	if class == "" {
		class = string(types.StorageClassStandard)
	}
	uri := s3URI(r.source.Host, key)
	ev := objectEvent{op: opRestore, src: uri, versionID: versionID, bytes: size, storageClass: class}
	if !restorableClass(class) {
		ev.op, ev.reason = opSkip, reasonNotArchived
		r.rep.done(ev)
		return
	}
	if r.tier == types.TierExpedited && types.StorageClass(class) == types.StorageClassDeepArchive {
		r.fail(objectError{err: fmt.Errorf("%s: DEEP_ARCHIVE has no Expedited retrieval; give --tier Standard "+
			"or Bulk", uri), src: uri, versionID: versionID})
		return
	}
	if r.dryRun {
		ev.dryRun = true
		r.rep.done(ev)
		return
	}
	in := &s3.RestoreObjectInput{Bucket: aws.String(r.source.Host), Key: aws.String(key),
		RestoreRequest: r.restoreRequest(class)}
	if versionID != "" {
		in.VersionId = aws.String(versionID)
	}
	out, err := r.svc.RestoreObject(context.Background(), in)
	if err != nil {
		var ae smithy.APIError
		switch {
		case errors.As(err, &ae) && ae.ErrorCode() == "RestoreAlreadyInProgress":
			ev.reason = reasonInProgress
			r.rep.done(ev)
		case errors.As(err, &ae) && types.StorageClass(class) == types.StorageClassIntelligentTiering &&
			(ae.ErrorCode() == "InvalidObjectState" || ae.ErrorCode() == "ObjectAlreadyInActiveTierError"):
			// A listing can't tell an Intelligent-Tiering object's tier: S3 refuses to restore one that isn't in
			// an archive tier, which can be read as it is.
			ev.op, ev.reason = opSkip, reasonNotArchived
			r.rep.done(ev)
		default:
			r.fail(objectError{err: fmt.Errorf("restoring %s: %w", uri, err), src: uri, versionID: versionID})
		}
		return
	}
	// 202 Accepted starts a restore; 200 OK means S3 had a restored copy already and only moved its expiry.
	if raw, ok := awsmiddleware.GetRawResponse(out.ResultMetadata).(*smithyhttp.Response); ok &&
		raw.StatusCode == http.StatusOK {
		ev.reason = reasonAlreadyRestored
	}
	r.rep.done(ev)
}

// fail records and reports an object's failure.
func (r *restorer) fail(err error) {
	r.mu.Lock()
	r.failures.errorList = append(r.failures.errorList, deleteError{error: err})
	r.mu.Unlock()
	r.rep.failed(err)
}
