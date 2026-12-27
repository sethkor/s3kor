package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// newMover is mv's copier: cp's, with the same flags but --dest-profile, --accelerate, --tar and --version-id (opts
// are cp's, such as withTransferSizes and withOverwrite), whose reporter deletes each source once its copy is checked
// (moveReporter); an object the overwrite flags keep is a failure, its source kept. Without -r an S3 source moves that one key, not the
// keys it prefixes as cp's listing would: mv deletes what it lists. A recursive move within one bucket whose source
// and destination prefixes overlap is refused: the listing could find the objects it has just written, and one
// object could be copied over another still to be moved.
func newMover(detectRegion bool, source, dest string, threads int, recursive bool, rep reporter, sess *awsSession,
	template transfermanager.UploadObjectInput, opts ...copierOption) (*BucketCopier, error) {
	if rep == nil {
		rep = silentReporter{}
	}
	cp, err := NewBucketCopier(detectRegion, source, dest, threads, rep, sess, template, "", recursive, false, opts...)
	if err != nil {
		return nil, err
	}
	// cp.source is the source's folder when it has wildcards (resolveSelection), which the checks take as the prefix.
	// A pattern can select keys in folders below it (**), so it's checked for overlap as -r is.
	src, dst := cp.source, cp.dest
	if err = overlappingMove(src.Scheme, src.Host, src.Path, dst.Scheme, dst.Host, dst.Path,
		recursive || cp.sel.hasPattern()); err != nil {
		return nil, err
	}
	if !recursive && src.Scheme == "s3" && !cp.sel.hasPattern() && (len(src.Path) < 2 || strings.HasSuffix(src.Path, "/")) {
		return nil, fmt.Errorf("mv %s: without -r, give one object's key (not ending in /); -r moves everything under a prefix", source)
	}
	if cp.srcLister != nil && !recursive && !cp.sel.hasPattern() {
		cp.srcLister.onlyKey = strings.TrimPrefix(src.Path, "/")
	}
	cp.rep = &moveReporter{reporter: rep, cp: cp}
	cp.claim = destinationClaims()
	cp.requireTags = true
	if cp.repeats != nil {
		cp.repeats.once = true
	}
	return cp, nil
}

// destinationClaims is mv's BucketCopier.claim: the first object to claim a destination gets it, and any other is
// refused, so it isn't copied and its source is kept. Two sources can name one destination: keys a local path cleans
// to one file (a//b and a/b, x/../a), keys joinKey makes one, keys differing only in case on a case-insensitive file
// system (macOS's and Windows' defaults), and on Windows names differing only by trailing dots or spaces (a. and a).
// cp would just overwrite; mv would then delete both sources and lose the first. Local paths are compared as
// localClaim folds them everywhere, which on Linux refuses a few moves that were safe. Keys differing only in Unicode
// normalisation (é as one code point or two), which macOS also stores as one file, aren't folded (the README says
// so). The claims are kept for the whole run: about 100 bytes and the destination's name for each object moved.
func destinationClaims() func(dst string) bool {
	var claimed sync.Map
	return func(dst string) bool {
		if !strings.HasPrefix(dst, "s3://") {
			dst = localClaim(dst)
		}
		_, taken := claimed.LoadOrStore(dst, true)
		return !taken
	}
}

// localClaim is the form of a local destination path that destinationClaims compares: lower case, with each element's
// trailing dots and spaces removed, as Windows does to a file name (an element of only dots, . or .., is kept). The
// elements are split at / and the OS's own separator (\ on Windows only).
func localClaim(path string) string {
	elems := strings.FieldsFunc(strings.ToLower(path), func(r rune) bool { return r == '/' || r == filepath.Separator })
	for i, e := range elems {
		if t := strings.TrimRight(e, ". "); t != "" {
			elems[i] = t
		}
	}
	return strings.Join(elems, "/")
}

// claimCopy is asked before an S3 to S3 copy of src to dst is sent. Under mv (cp.claim set) it refuses an object that
// would be copied onto itself, before the copy could rewrite it (--metadata-directive REPLACE, --metadata, --tags), and
// one whose destination another source has claimed. cp sends every copy.
func (cp *BucketCopier) claimCopy(src, dst string) error {
	if cp.claim == nil {
		return nil
	}
	// Claimed first, even onto itself: another source going to that key would overwrite an object that is kept.
	claimed := cp.claim(dst)
	switch {
	case src == dst:
		return fmt.Errorf("%s: not moved, as it would be copied onto itself", src)
	case !claimed:
		return errClaimed(src, dst)
	}
	return nil
}

// errClaimed is the failure of an object whose destination another source of the move has taken.
func errClaimed(src, dst string) error {
	return fmt.Errorf("%s: not moved: another source of this move is going to %s, so it is kept", src, dst)
}

// overlappingMove refuses a recursive move from S3 to S3 within one bucket where one of the source and destination
// prefixes holds the other (newMover says why). The destination's keys start with its path and a /, as s3DestKey
// joins them, unless it is the bucket itself.
func overlappingMove(srcScheme, srcBucket, srcPath, dstScheme, dstBucket, dstPath string, recursive bool) error {
	if !recursive || srcScheme != "s3" || dstScheme != "s3" || srcBucket != dstBucket {
		return nil
	}
	from := strings.TrimPrefix(srcPath, "/")
	to := strings.Trim(dstPath, "/")
	if to != "" {
		to += "/"
	}
	if strings.HasPrefix(to, from) || strings.HasPrefix(from, to) {
		return fmt.Errorf("mv -r s3://%s/%s to s3://%s/%s: the source and destination overlap; move them through "+
			"another prefix or bucket", srcBucket, from, dstBucket, to)
	}
	return nil
}

// moveReporter is mv's reporter: when the copier reports an object copied, it checks the copy and deletes the source
// (removeSource), then reports a move. If either fails, the object is reported as a failure instead, with its source
// kept. The copier calls done from the object's worker, before it closes its error channel, so the failure can go
// there and the worker's thread waits for the delete.
type moveReporter struct {
	reporter
	cp *BucketCopier
	// unconditional is set once the endpoint has answered 501 to a delete's If-Match: deleteObject sends no more, but
	// for a source checkNotSource found gone.
	unconditional atomic.Bool
	// keepSource, when set (linkMoves), reports whether a local source whose copy has been checked is to stay.
	keepSource func(path string) bool
}

func (m *moveReporter) done(ev objectEvent) {
	if ev.op == opKept { // --no-clobber or an --if-* flag kept the destination: not copied, so a failure, source kept
		m.cp.errors <- copyError{error: fmt.Errorf("%s: not moved: %s exists and was kept (--no-clobber, "+
			"--if-size-differ or --if-source-newer), so the source is kept too", ev.src, ev.dst)}
		return
	}
	if ev.op == opSkip && ev.reason == reasonArchived { // --skip-archived: not copied, not a failure, source kept
		m.reporter.done(ev)
		return
	}
	if ev.op == opSkip { // not copied (mv asks for no other skip): a failure, source kept
		m.cp.errors <- copyError{error: fmt.Errorf("%s: not moved: it wasn't copied (%s), so the source is kept", ev.src, ev.op)}
		return
	}
	if err := m.removeSource(context.Background(), ev); err != nil {
		m.cp.errors <- copyError{error: err}
		return
	}
	ev.op = opMove
	m.reporter.done(ev)
}

// splitURI splits an s3://bucket/key the copier reported (s3URI) into its bucket and key. A bucket name has no /.
func splitURI(uri string) (bucket, key string, ok bool) {
	rest, found := strings.CutPrefix(uri, "s3://")
	if !found {
		return "", "", false
	}
	bucket, key, _ = strings.Cut(rest, "/")
	return bucket, key, true
}

// removeSource checks that ev's destination has the source's size (a HeadObject of an S3 destination, a stat of a
// local one; a folder marker's folder only has to exist), then deletes the source: a DeleteObject conditional on the
// version copied (deleteObject), which in a versioned bucket adds a delete marker as aws s3 mv does, or removing the
// local file, which is kept if its size or modification time changed since it was opened. An object copied onto
// itself is never deleted.
func (m *moveReporter) removeSource(ctx context.Context, ev objectEvent) error {
	if ev.src == ev.dst {
		return fmt.Errorf("%s: not moved, as it would be copied onto itself", ev.src)
	}
	if bucket, key, ok := splitURI(ev.dst); ok {
		h, err := m.cp.destSvc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil {
			return fmt.Errorf("%s: copied to %s, but the copy couldn't be checked, so the source is kept: %w", ev.src, ev.dst, err)
		}
		if got := aws.ToInt64(h.ContentLength); got != ev.bytes {
			return fmt.Errorf("%s: copied to %s, but the copy is %d bytes, not %d, so the source is kept", ev.src, ev.dst, got, ev.bytes)
		}
	} else {
		info, err := os.Stat(ev.dst)
		if err != nil {
			return fmt.Errorf("%s: copied to %s, but the copy couldn't be checked, so the source is kept: %w", ev.src, ev.dst, err)
		}
		if !info.IsDir() && info.Size() != ev.bytes {
			return fmt.Errorf("%s: copied to %s, but the copy is %d bytes, not %d, so the source is kept", ev.src, ev.dst, info.Size(), ev.bytes)
		}
	}

	if _, _, ok := splitURI(ev.src); !ok {
		// A file that changed since it was opened for the upload keeps its change: it isn't removed. An edit that keeps
		// the size still changes the modification time.
		if info, err := os.Stat(ev.src); err == nil && info.Size() != ev.bytes {
			return fmt.Errorf("%s: copied to %s, but it has changed since (%d bytes, not %d), so it is kept", ev.src, ev.dst, info.Size(), ev.bytes)
		} else if err == nil && !ev.modTime.IsZero() && !info.ModTime().Equal(ev.modTime) {
			return fmt.Errorf("%s: copied to %s, but it was modified since it was opened, so it is kept", ev.src, ev.dst)
		}
	}

	if bucket, key, ok := splitURI(ev.src); ok {
		gone, err := m.checkNotSource(ctx, bucket, key, ev)
		if err != nil {
			return err
		}
		return m.deleteObject(ctx, bucket, key, ev, gone)
	}
	if m.keepSource != nil && m.keepSource(ev.src) {
		return nil
	}
	if err := os.Remove(ev.src); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%s: copied to %s, but not deleted: %w", ev.src, ev.dst, err)
	}
	return nil
}

// deleteObject deletes the S3 source bucket/key of ev with If-Match: ev.etag, the version that was copied, so an
// object overwritten since its copy is kept and fails instead: S3 answers 412 Precondition Failed. AWS evaluates the
// condition against the current version only, which is the one a DeleteObject without a version ID marks deleted. A
// 409 ConditionalRequestConflict (a write of the key in flight at once) fails the object too; any other error,
// another kind of 409 included, is reported as it is.
//
// A source that has gone (sourceGone: AWS answers 404 for one, SeaweedFS 412) is moved, not a failure: its copy has been
// checked, and the likeliest reason is a first attempt that deleted it but whose answer was lost, so it was sent again
// (https://github.com/sethkor/s3kor/issues/354). Someone else's delete looks the same, so it isn't reported.
//
// A throttled delete waits at most deleteMaxBackoff before each retry (newDeleteRetryer), as rm's do: with the 300 s of
// other requests, one unlucky delete held up the end of a move (https://github.com/sethkor/s3kor/issues/345).
//
// An endpoint that doesn't implement the condition (501) gets the delete again without it, as writeOnce does
// for --no-clobber; unlike writeOnce, mv then stops sending the condition for the rest of the run (m.unconditional),
// and says so once. Without an ETag (a source listed without one), the delete is plain.
//
// gone says that checkNotSource has seen the source gone (only when ev has an ETag). An object at the key now was
// written since, so a plain delete is never sent (https://github.com/sethkor/s3kor/issues/358): the condition goes even
// after an earlier 501, and a 501 to it fails the object with nothing deleted. It isn't counted as moved: only the
// delete's answer tells a key that has gone from a bucket that has (a HeadObject's 404 is the same for both).
func (m *moveReporter) deleteObject(ctx context.Context, bucket, key string, ev objectEvent, gone bool) error {
	in := &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if ev.etag != "" && (gone || !m.unconditional.Load()) {
		in.IfMatch = aws.String(ev.etag)
	}
	_, err := m.cp.svc.DeleteObject(ctx, in, newDeleteRetryer(nil).use)
	if err != nil && in.IfMatch != nil && conditionalUnsupported(err) {
		if m.unconditional.CompareAndSwap(false, true) {
			m.note("the endpoint doesn't implement If-Match on deletes (501), so mv deletes each source " +
				"without checking that it is still the version copied")
		}
		if gone {
			return fmt.Errorf("%s: copied to %s, but the source was gone when it was checked, and the endpoint can't "+
				"delete only the version copied, so nothing was deleted: %w", ev.src, ev.dst, err)
		}
		in.IfMatch = nil
		_, err = m.cp.svc.DeleteObject(ctx, in, newDeleteRetryer(nil).use)
	}
	if err == nil {
		return nil
	}
	nowGone, exists := m.sourceGone(ctx, bucket, key, err)
	if nowGone {
		return nil
	}
	if in.IfMatch != nil && (isPreconditionFailed(err) || conditionalConflict(err)) {
		what := "changed or was deleted" // a 409, or a 412 whose HeadObject failed, doesn't say which
		if exists {
			what = "changed"
		}
		return fmt.Errorf("%s: copied to %s, but not deleted: the source %s after its copy, "+
			"so it is left as it is now: %w", ev.src, ev.dst, what, err)
	}
	return fmt.Errorf("%s: copied to %s, but not deleted: %w", ev.src, ev.dst, err)
}

// sourceGone reports whether err, from a delete of the source bucket/key, means that nothing is there any more: a
// NoSuchKey, or a 412 when a HeadObject then finds nothing, as SeaweedFS answers for a key that has gone. Any other 404
// proves nothing about the key (the bucket or the access point has gone, or a proxy answered), nor does a HeadObject
// that fails in any other way, so then the delete's error stands. exists reports that the HeadObject found an object.
func (m *moveReporter) sourceGone(ctx context.Context, bucket, key string, err error) (gone, exists bool) {
	if isPreconditionFailed(err) {
		_, err = m.cp.svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		return isNotFound(err), err == nil
	}
	var ae smithy.APIError
	return errors.As(err, &ae) && ae.ErrorCode() == "NoSuchKey", false
}

// checkNotSource refuses to delete an S3 source that an S3 to S3 copy into another bucket name may have overwritten:
// a second name for the source's bucket, such as an access point alias, gets past the onto-itself checks, which
// compare names as typed, so the copy can land on the source itself and the delete would then remove the only copy
// (https://github.com/sethkor/s3kor/issues/142). ETags can't tell: a copy of the same content has the same one. So
// the source is headed after the copy, and the move fails, keeping the source, when
//   - its version is the one the copy made (destVersion; a versioned bucket), or
//   - its LastModified is no longer the listed one (modTime), to the second, as a HEAD gives it: the copy, or another
//     writer, has replaced it since it was listed.
//
// This fails closed: a source overwritten by anyone else in between is kept too, as the delete's If-Match would keep
// most of those anyway. It can miss only in a bucket without versioning, for a copy made within the same second as
// the source's own last write. Within one bucket name there is nothing to check (claimCopy has refused dst == src),
// and nothing for a download, whose destination is a file. It costs one HeadObject of the source per object moved
// between two bucket names.
//
// gone reports that the HeadObject found nothing: deleteObject then never sends a plain delete.
func (m *moveReporter) checkNotSource(ctx context.Context, bucket, key string, ev objectEvent) (gone bool, err error) {
	dstBucket, _, ok := splitURI(ev.dst)
	if !ok || dstBucket == bucket || ev.modTime.IsZero() {
		return false, nil
	}
	h, err := m.cp.svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if isNotFound(err) && ev.etag != "" {
		// It has gone: deleteObject finds that too, and counts it as moved. Only with an ETag for its condition: a plain
		// delete would delete an object written there since.
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("%s: copied to %s, but the source couldn't be checked, so it is kept: %w", ev.src, ev.dst, err)
	}
	if ev.destVersion != "" && ev.destVersion != "null" && aws.ToString(h.VersionId) == ev.destVersion {
		return false, fmt.Errorf("%s: copied to %s, which is the source itself (another name for its bucket, such as an "+
			"access point alias), so it is not deleted", ev.src, ev.dst)
	}
	if !aws.ToTime(h.LastModified).Equal(ev.modTime.Truncate(time.Second)) {
		return false, fmt.Errorf("%s: copied to %s, but the source has been written since it was listed (by this copy, if %s "+
			"is another name for its bucket, such as an access point alias), so it is not deleted", ev.src, ev.dst, ev.dst)
	}
	return false, nil
}

// missingKey is the error for a one-key mv (no -r), or a cp to the copy's own name (toName), whose key the listing
// didn't find: aws s3 mv and cp fail there too, and a script checking the exit code would otherwise take the object
// as moved or copied. done is "moved" or "copied".
func missingKey(cp *BucketCopier, done string) error {
	if cp.srcLister == nil || cp.srcLister.onlyKey == "" || cp.srcLister.onlyKeyFound.Load() ||
		cp.srcLister.versionID != "" { // listVersion reads the one key itself, and fails the listing if it's not there
		return nil
	}
	return fmt.Errorf("%s: no such object, nothing %s", s3URI(cp.source.Host, cp.srcLister.onlyKey), done)
}
