package main

// cp -r from S3 to a tar archive that is itself an S3 object (--tar s3://bucket/key):
// https://github.com/sethkor/s3kor/issues/297. The archive is tar.go's, written into a pipe that the upload of a stream
// (uploadStream, stdio.go) reads.

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

const (
	// tarContentType and tarManifestContentType are the uploaded archive's and manifest's Content-Types, without
	// --content-type (which is the archive's alone) or --no-guess-mime-type.
	tarContentType         = "application/x-tar"
	tarManifestContentType = "application/x-ndjson"
	// tarBlock is tar's block size: every header, and each entry's data, is padded to whole blocks.
	tarBlock = 512
	// tarTrailer is the two zero blocks that end an archive.
	tarTrailer = 2 * tarBlock
	// tarMetadataAllowance is what tarEstimate adds per object for the metadata that a listing doesn't give (its
	// headers and user metadata, up to 2 KB of it), which goes in the entry's PAX header.
	tarMetadataAllowance = 4 << 10
)

// errTarStopped is why an upload stopped when the archive can't be completed: an object or the listing failed, which is
// reported on its own.
var errTarStopped = errors.New("the archive is incomplete")

// isS3URI reports whether location is an S3 URI, as parseLocation takes one.
func isS3URI(location string) bool {
	return strings.HasPrefix(strings.ToLower(location), "s3://")
}

// tarObjectKey is the bucket and key that --flag's S3 URI names. Leading /s are dropped, as every upload's
// destination drops them.
func tarObjectKey(flag, uri string) (bucket, key string, err error) {
	bucket, key, err = splitS3URI(uri)
	if err != nil {
		return "", "", fmt.Errorf("--%s: %w", flag, err)
	}
	key = strings.TrimLeft(key, "/")
	if key == "" || strings.HasSuffix(key, "/") {
		return "", "", fmt.Errorf("--%s %s: name the object to write, s3://bucket/key (not ending in /)", flag, uri)
	}
	return bucket, key, nil
}

// validateTarUpload checks an S3 --tar and its --tar-manifest, a file or another S3 object.
func validateTarUpload(tarPath, manifest string) error {
	bucket, key, err := tarObjectKey("tar", tarPath)
	if err != nil || !isS3URI(manifest) {
		return err
	}
	mBucket, mKey, err := tarObjectKey("tar-manifest", manifest)
	if err == nil && mBucket == bucket && mKey == key {
		err = errors.New("--tar-manifest must be a different object from --tar")
	}
	return err
}

// tarUpload is a tarCopier's state when the archive is uploaded to S3.
type tarUpload struct {
	key string
	// cancel stops the run (tarCopier.ctx): the listing, the downloads and the upload, which is then aborted.
	cancel context.CancelCauseFunc
	// manifestFile is --tar-manifest's local file, and manifest uploads its S3 object (its dest is where): one of them,
	// or neither.
	manifestFile string
	manifest     *BucketCopier
	// split is --tar-split's state, or nil: key, manifestFile and manifest's dest are then those of the piece being
	// written.
	split *tarSplit
	// spoolDirs are where an archive's manifest may be spooled (newTarArchive).
	spoolDirs []string
}

// newArchive makes an archive to upload: its writer goes nowhere until uploadArchive gives it the upload's pipe.
func (u *tarUpload) newArchive() (*tarArchive, error) {
	archive, err := newTarArchive(io.Discard, nil, nil, u.spoolDirs)
	if err != nil {
		return nil, err
	}
	archive.whole = true
	return archive, nil
}

// withTarUpload marks a copier as --tar's to S3: what it uploads is the archive, not copies of the source's objects.
// It goes before the other options, which check that.
func withTarUpload() copierOption {
	return func(cp *BucketCopier) error {
		cp.tarUpload = true
		return nil
	}
}

// NewTarUploader makes the copier for cp -r s3://... --tar s3://bucket/key: NewTarCopier's, with the archive uploaded
// through the destination's client (destProfile's, if given). manifestPath is a file, an S3 URI or "". Nothing is
// written here, but a manifest file that can't be is a setup error.
func NewTarUploader(detectRegion bool, source, tarPath, manifestPath string, threads int, rep reporter,
	sess *awsSession, template transfermanager.UploadObjectInput, destProfile string, accelerate bool,
	opts ...copierOption) (*BucketCopier, error) {
	if err := validateCpArgs(source, "", tarPath, manifestPath, true, destProfile); err != nil {
		return nil, err
	}
	cp, err := NewBucketCopier(detectRegion, source, tarPath, threads, rep, sess, template, destProfile, true,
		accelerate, append([]copierOption{withTarUpload()}, opts...)...)
	if err != nil {
		return nil, err
	}
	_, key, err := tarObjectKey("tar", tarPath)
	if err != nil {
		return nil, err
	}
	up := &tarUpload{key: key, cancel: func(error) {}}
	if cp.tarSplitSize == 0 { // with it, the pieces' keys are what is written, and newTarSplit checks them
		if err := cp.outsideSource("tar", key, cp); err != nil {
			return nil, err
		}
	}
	spoolBeside := ""
	switch {
	case isS3URI(manifestPath):
		if up.manifest, err = cp.newManifestCopier("tar-manifest", detectRegion, manifestPath, sess, destProfile, accelerate); err != nil {
			return nil, err
		}
	case manifestPath != "":
		first := manifestPath
		if cp.tarSplitSize > 0 {
			first = manifestNames(manifestPath).piece(1)
		}
		if err := checkWritable(first); err != nil {
			return nil, fmt.Errorf("--tar-manifest: %w", err)
		}
		up.manifestFile, spoolBeside = manifestPath, manifestPath
	}
	if cp.tarSplitSize > 0 {
		if up.split, err = cp.newTarSplit(detectRegion, up, manifestPath, sess, destProfile, accelerate); err != nil {
			return nil, err
		}
	}
	up.spoolDirs = spoolDirs(tarPath, false, spoolBeside)
	archive, err := up.newArchive()
	if err != nil {
		return nil, err
	}
	cp.tar = &tarCopier{
		path:    tarPath,
		archive: archive,
		buffer:  newPartSemaphore(tarBufferBytes / tarBufferUnit),
		ctx:     context.Background(),
		upload:  up,
	}
	return cp, nil
}

// newManifestCopier makes the copier that uploads the manifest, or --tar-split's index, to uri, --flag's, with the
// archive's credentials and flags, but always in STANDARD (in a directory bucket, its own class): it says what is in the archive, so reading it mustn't take a restore. The headers that describe the archive itself
// (--content-type, --content-encoding and the like) aren't the manifest's.
func (cp *BucketCopier) newManifestCopier(flag string, detectRegion bool, uri string, sess *awsSession, destProfile string,
	accelerate bool) (*BucketCopier, error) {
	dest, err := parseLocation(uri)
	if err != nil {
		return nil, err
	}
	if err := literalDest(dest, cp.selectFlags); err != nil {
		return nil, err
	}
	_, key, err := tarObjectKey(flag, uri)
	if err != nil {
		return nil, err
	}
	svc := cp.destSvc
	if dest.Host != cp.dest.Host {
		destSess, err := destinationSession(sess, destProfile, accelerate, false)
		if err != nil {
			return nil, err
		}
		if svc, err = checkBucket(destSess, detectRegion, dest.Host); err != nil {
			return nil, err
		}
	}
	m := &BucketCopier{dest: *dest, destSvc: svc, template: cp.flagTemplate,
		overwrite: cp.overwrite, noGuessMimeType: cp.noGuessMimeType, threads: cp.threads, rep: silentReporter{}}
	m.dest.Path = "/" + key
	t := &m.template
	t.Bucket, t.StorageClass = aws.String(dest.Host), tmtypes.StorageClassStandard
	t.ContentType, t.ContentEncoding, t.ContentDisposition, t.CacheControl, t.Expires = nil, nil, nil, nil, nil
	if isDirectoryBucket(dest.Host) { // the archive's bucket may not be one, or the other way round
		given := cp.given
		given.storageClass = false // the archive's alone
		if err := directoryBucketTemplate(t, dest.Host, given); err != nil {
			return nil, err
		}
	}
	m.uploadManager = newTransferManager(svc, m.sizes, m.putOptions)
	if flag == "tar-manifest" && cp.tarSplitSize > 0 { // newTarSplit checks each piece's
		return m, nil
	}
	return m, cp.outsideSource(flag, key, m)
}

// outsideSource refuses an object to be written, key in to's bucket, that the source being archived would take: this
// run wouldn't read it (S3 shows it only once it's complete), but the next one would archive this one's archive. It
// is allowed where --exclude or another key filter leaves it out. Buckets of one name count as one bucket unless their
// endpoints are clearly different storage.
func (cp *BucketCopier) outsideSource(flag, key string, to *BucketCopier) error {
	if to.dest.Host != cp.source.Host ||
		clearlyDifferentEndpoints(cp.svc.Options().BaseEndpoint, to.destSvc.Options().BaseEndpoint) {
		return nil
	}
	if !strings.HasPrefix(key, cp.sel.listPrefix(cp.source)) || !cp.sel.matchKey(key) {
		return nil
	}
	return fmt.Errorf("--%s %s is inside the source being archived, so the next run would archive it too: write it "+
		"outside the source, or leave it out with --exclude", flag, s3URI(to.dest.Host, key))
}

// checkWritable checks that the manifest's file can be written, before an upload of hours, and leaves what is there as
// it was: a file it has to make to find out is removed again. A pipe or a device isn't opened: that can block.
func checkWritable(path string) error {
	info, err := os.Stat(path)
	exists := err == nil
	if exists && !info.Mode().IsRegular() && !info.IsDir() {
		return nil
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE, 0o666)
	if err != nil {
		return err
	}
	err = f.Close()
	if !exists {
		err = errors.Join(err, os.Remove(linkTarget(path)))
	}
	return err
}

// tarEstimate adds up the size of the archive of a listing's objects.
type tarEstimate struct {
	objects  int64
	bytes    int64 // the entries: headers, data and padding
	manifest int64 // the manifest's lines
	// skipArchived is --skip-archived. archived is then the entries and manifest lines of the objects in an archived
	// class: a listing doesn't say which of them are restored, so they may be left out or not.
	skipArchived bool
	archived     int64
	// refused is how many keys no archive can hold, and refusals why, for the first few.
	refused  int64
	refusals []string
}

// tarRefusalsShown is how many of the keys that can't be archived the error names.
const tarRefusalsShown = 5

// sha256Placeholder is as long as the SHA-256 in a manifest line.
var sha256Placeholder = strings.Repeat("0", 64)

// add counts object as addSmall and addLarge archive it, but for the metadata a listing doesn't give.
func (e *tarEstimate) add(object types.Object) {
	key, marker := aws.ToString(object.Key), isFolderMarker(object)
	name, err := tarName(key, marker)
	if err != nil {
		if e.refused++; e.refused <= tarRefusalsShown {
			e.refusals = append(e.refusals, fmt.Sprintf("%s: %v", key, err))
		}
		return
	}
	if name == "" {
		return
	}
	meta := objectMeta{}.withListing(object)
	meta.lastModified = meta.lastModified.Truncate(time.Second) // as the Last-Modified header gives it
	size, typ, sum := aws.ToInt64(object.Size), byte(tar.TypeReg), sha256Placeholder
	if marker {
		typ, sum = tar.TypeDir, ""
	}
	hdr := tarHeader(name, typ, size, key, meta)
	n, err := tarHeaderSize(hdr)
	if err != nil {
		return
	}
	rec := newManifestRecord(hdr, key, meta)
	rec.SHA256 = sum
	line, err := json.Marshal(rec)
	if err != nil {
		return
	}
	if e.skipArchived && (object.StorageClass == types.ObjectStorageClassGlacier ||
		object.StorageClass == types.ObjectStorageClassDeepArchive) {
		e.archived += n + tarPadded(size) + int64(len(line)) + 1 + tarMetadataAllowance
		return
	}
	e.objects++
	e.bytes += n + tarPadded(size)
	e.manifest += int64(len(line)) + 1
}

// known is the archive's size as far as the listing tells it, so the least it will be.
func (e *tarEstimate) known() int64 {
	n, err := tarHeaderSize(manifestHeader(e.manifest))
	if err != nil {
		n = tarBlock
	}
	return e.bytes + n + tarPadded(e.manifest) + tarTrailer
}

// most is known with room for every object's metadata.
func (e *tarEstimate) most() int64 {
	return e.known() + e.objects*tarMetadataAllowance
}

// unusable is why nothing can be archived from the listing, or nil: a key that no archive can hold, or no object.
func (e *tarEstimate) unusable() error {
	if e.refused > 0 {
		return fmt.Errorf("not written: %d of the source's keys can't be archived, so leave them out with --exclude "+
			"(up to %d are named): %s", e.refused, tarRefusalsShown, strings.Join(e.refusals, "; "))
	}
	if e.objects == 0 && e.archived == 0 {
		return asSetupError(errors.New("not written: the source has no object to archive, so check its bucket, prefix " +
			"and filters"))
	}
	return nil
}

// tarPadded is n rounded up to whole tar blocks.
func tarPadded(n int64) int64 {
	return (n + tarBlock - 1) / tarBlock * tarBlock
}

// byteCounter counts what is written to it.
type byteCounter int64

func (c *byteCounter) Write(p []byte) (int, error) {
	*c += byteCounter(len(p))
	return len(p), nil
}

// tarHeaderSize is how many bytes hdr takes in an archive, its PAX records included.
func tarHeaderSize(hdr *tar.Header) (int64, error) {
	var n byteCounter
	err := tar.NewWriter(&n).WriteHeader(hdr)
	return int64(n), err
}

// tarPartSize is the part size for an archive of up to most bytes: what fits it in S3's 10,000 parts with a tenth to
// spare, for objects added or grown between the listing that sized it and the one that is archived. The largest archive
// taken, maxObjectSize, gets its tenth too, so the parts are of up to about 577 MiB; most can be more than that, by
// archived objects that --skip-archived may skip, and the parts then grow no further.
func tarPartSize(most int64) int64 {
	return stdinPartSize(0, min(most+most/10, maxObjectSize+maxObjectSize/10))
}

// estimateTar lists the source once to size the archive. It keeps only the totals, so a listing of any length costs no
// memory, but it is a listing more: a request per 1,000 objects. also, if not nil, is given each object too.
func (cp *BucketCopier) estimateTar(ctx context.Context, also func(types.Object)) (tarEstimate, error) {
	lister := NewBucketListerWithSvc(cp.source, cp.sel, false, cp.srcLister.threads, cp.svc)
	lister.serial = cp.serialListing
	defer context.AfterFunc(ctx, lister.stop)()
	go listObjectsReported(lister, false, "source")
	est := tarEstimate{skipArchived: cp.skipArchived}
	for page := range lister.objects {
		for _, object := range page {
			est.add(object)
			if also != nil {
				also(object)
			}
		}
	}
	if ctx.Err() != nil { // a stopped listing gives no error of its own
		return est, errors.New("interrupted before the upload started, so nothing was written")
	}
	return est, lister.listError()
}

// stop ends the run after a failure, which its caller reports: an archive missing an object isn't uploaded, so
// nothing more is worth reading.
func (u *tarUpload) stop() {
	u.cancel(errTarStopped)
}

// addFailure reports a failure found once collectErrors has ended.
func (cp *BucketCopier) addFailure(bucket, key string, err error) {
	ce := copyError{error: err, upload: &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}}
	cp.errorList.errorList = append(cp.errorList.errorList, ce)
	cp.rep.failed(ce)
}

// copyS3ToS3Tar is copyS3ToTar for an S3 --tar: one archive (uploadArchive), or with --tar-split several, one after
// another (tarsplit.go).
func (cp *BucketCopier) copyS3ToS3Tar() {
	defer cp.wg.Done() // copy() added one
	t, up := cp.tar, cp.tar.upload
	defer func() { t.archive.discard() }() // the last one, with --tar-split

	interrupted, stop := streamContext()
	defer stop()
	go func() {
		<-interrupted.Done()
		stop() // a second interrupt ends s3kor
	}()
	ctx, cancel := context.WithCancelCause(interrupted)
	defer cancel(nil)
	t.ctx, up.cancel = ctx, cancel

	if up.split != nil {
		cp.copySplitTar(ctx, interrupted)
		return
	}
	sizes, proceed := cp.prepareTarUpload(ctx)
	if !proceed {
		close(cp.errors)
		return
	}
	cp.reportTotals(func() { foundObjects(cp.rep, cp.srcLister.sizeChan) })
	go listObjectsReported(cp.srcLister, true, "source")
	cp.uploadArchive(ctx, interrupted, sizes, cp.listedObjects())
}

// uploadedTar is an archive that uploadArchive wrote.
type uploadedTar struct {
	size    int64
	etag    string
	objects int64 // the entries, but for the manifest
	bytes   int64 // the objects' sizes
}

// tarResult is how uploadArchive ended.
type tarResult int

const (
	tarFailed   tarResult = iota // reported
	tarUploaded                  // the archive is at its key, and its manifest written, or that failure reported
	tarEmpty                     // --tar-split: every object of it was skipped, so there is no archive, and no failure
)

// uploadArchive uploads one archive, of the objects next gives, to up.key. The object at the key appears only when the
// upload completes, and that takes the pipe's writing end being closed without an error, which happens in one place:
// once every object has been archived (or skipped by --skip-archived), with no failure, no interrupt and no error of the
// listing so far. Any other way out closes it with an error, which aborts the upload. The manifest is written only after
// the upload has succeeded. It closes cp.errors, and every failure is in errorList when it returns.
func (cp *BucketCopier) uploadArchive(ctx, interrupted context.Context, sizes transferSizes,
	next func() (types.Object, bool)) (uploadedTar, tarResult) {
	t, up := cp.tar, cp.tar.upload
	archive, cancel := t.archive, up.cancel
	pr, pw := io.Pipe()
	archive.out.Reset(pw)
	defer context.AfterFunc(ctx, func() {
		_ = pw.CloseWithError(context.Cause(ctx)) // no effect once it's closed, so a complete archive stays one
		archive.failed.Store(true)                // no more downloads
		cp.srcLister.stop()
	})()
	body := &countingReader{r: pr}
	var empty atomic.Bool // set before the pipe closes for that, which then isn't a failure of the run
	var etag string       // read once uploaded has the upload's error
	uploaded := make(chan error, 1)
	go func() {
		var err error
		etag, err = cp.uploadStream(ctx, up.key, body, tarContentType, sizes)
		if err != nil && !empty.Load() {
			cancel(err) // before the pipe closes, so this is the cause and not the write that then fails
		}
		_ = pr.CloseWithError(errTarStopped) // a write still waiting ends
		uploaded <- err
	}()

	cp.archiveObjects(next)
	close(cp.errors)
	cp.ewg.Wait() // every failure is in errorList now, and no one else adds to it

	var archiveErr error
	// ctx.Err() first: once it is set, reportObject drops the failures the stop itself caused.
	switch {
	case ctx.Err() != nil || len(cp.errorList.errorList) != 0 || cp.srcLister.listError() != nil:
		up.stop()
	case archive.entries == 0 && up.split != nil:
		empty.Store(true)
		_ = pw.CloseWithError(errTarStopped)
	case archive.entries == 0: // --skip-archived skipped them all, or they went since they were counted
		archiveErr = errors.New("no object was left to archive")
	default:
		archiveErr = archive.end()
		if archiveErr == nil && up.split != nil {
			archiveErr = cp.voidTarIndex(ctx) // this archive may be about to replace one that it lists
		}
		if archiveErr == nil {
			_ = pw.Close() // the archive is whole: the upload may complete
		}
	}
	if archiveErr != nil {
		cancel(archiveErr)
	}
	err := <-uploaded

	dst := s3URI(cp.dest.Host, up.key)
	failed := err != nil
	fail := func(why string) {
		cp.addFailure(cp.dest.Host, up.key, cp.withLeftover(up.key, notUploaded(why, err)))
	}
	switch {
	case err == nil:
		note := fmt.Sprintf("uploaded %s: %s", dst, humanBytes(body.n))
		if class := cp.template.StorageClass; class != "" { // none sent to a directory bucket
			note += ", " + string(class)
		}
		cp.rep.note(note)
		cp.writeTarManifest(ctx, dst)
		return uploadedTar{size: body.n, etag: etag, objects: archive.entries, bytes: archive.bytes}, tarUploaded
	case empty.Load() && ctx.Err() == nil:
		return uploadedTar{}, tarEmpty
	case interrupted.Err() != nil:
		fail("interrupted")
	case errors.Is(context.Cause(ctx), errTarStopped):
		fail("the archive would be incomplete (see the other errors)")
	case archiveErr != nil && errors.Is(context.Cause(ctx), archiveErr):
		// The upload's own error can be only that it was cancelled, so give the cause, a full TMPDIR say.
		fail(fmt.Sprintf("the archive couldn't be made (%v)", archiveErr))
	case cp.keptMeanwhile(err) && up.split != nil:
		fail("an object was made at its key during the run, and --no-clobber keeps it")
	case cp.keptMeanwhile(err):
		failed = false
		// Created since keepObject looked: the condition kept it. It can be this run's own, if S3's answer to a first try
		// was lost, so say that a manifest asked for isn't there.
		cp.rep.done(objectEvent{op: opKept, src: s3URI(cp.source.Host, strings.TrimPrefix(cp.source.Path, "/")), dst: dst})
		if up.manifest != nil || up.manifestFile != "" {
			cp.rep.note(fmt.Sprintf("no manifest was written: %s was created during the run (its own is its last entry, %s)",
				dst, tarManifestName))
		}
	default:
		fail(cp.uploadFailure(err, sizes, body.n))
	}
	if where := up.manifestURI(); failed && where != "" {
		cp.rep.note(fmt.Sprintf("no manifest was written: any already at %s is an older archive's", where))
	}
	return uploadedTar{}, tarFailed
}

// manifestURI is where --tar-manifest is to be written, or "" without one.
func (u *tarUpload) manifestURI() string {
	if u.manifest != nil {
		return s3URI(u.manifest.dest.Host, strings.TrimPrefix(u.manifest.dest.Path, "/"))
	}
	return u.manifestFile
}

// keptMeanwhile reports whether err is --no-clobber's: an object made at the archive's key during the run was kept.
func (cp *BucketCopier) keptMeanwhile(err error) bool {
	return cp.overwrite.noClobber && isPreconditionFailed(err)
}

// notUploaded is the archive's failure: why it isn't at its key, and err, the upload's error. It says so if the archive
// may be there all the same, and if the abort failed too.
func notUploaded(why string, err error) error {
	_, left := uploadLeft(err)
	var multipart transfermanager.MultipartUploadError
	switch {
	case maybeWritten(err):
		return fmt.Errorf("may have been written: %s after all of the archive was read and before S3 confirmed it, so "+
			"check whether it is there (if not, S3 may hold its parts until they are aborted): %w",
			why, err)
	case left: // withLeftover says how to abort it
		return fmt.Errorf("not written: %s, so the upload was given up, but aborting it failed: %w", why, err)
	case errors.As(err, &multipart):
		return fmt.Errorf("not written: %s, so the upload was aborted: %w", why, err)
	}
	return fmt.Errorf("not written: %s, and nothing was uploaded: %w", why, err)
}

// maybeWritten reports whether the upload that failed with err may have made its object: the request that makes it
// (PutObject or CompleteMultipartUpload) was the one that failed, and not by S3 refusing it. An interrupt, or a lost
// answer, leaves S3 to finish it. Of S3's answers, 404 can follow a first try that succeeded (the upload is gone), and
// so can 412 (its own object is there).
func maybeWritten(err error) bool {
	for _, oe := range operationErrors(err) {
		if oe.OperationName != "PutObject" && oe.OperationName != "CompleteMultipartUpload" {
			continue
		}
		var re *awshttp.ResponseError
		if !errors.As(oe.Err, &re) {
			return true
		}
		switch code := re.HTTPStatusCode(); code {
		case http.StatusNotFound, http.StatusRequestTimeout, http.StatusPreconditionFailed:
			return true
		default:
			return code != http.StatusNotImplemented && (code < 400 || code > 499)
		}
	}
	return false
}

// operationErrors is every AWS request's error in err: a failed upload joins its abort's to its own, and errors.As
// finds only the first.
func operationErrors(err error) []*smithy.OperationError {
	if oe, ok := err.(*smithy.OperationError); ok {
		return []*smithy.OperationError{oe}
	}
	var found []*smithy.OperationError
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		if inner := e.Unwrap(); inner != nil {
			found = operationErrors(inner)
		}
	case interface{ Unwrap() []error }:
		for _, inner := range e.Unwrap() {
			found = append(found, operationErrors(inner)...)
		}
	}
	return found
}

// prepareTarUpload does what comes before the upload: --no-clobber's check, and the archive's size, which gives the
// parts and an S3KOR_OPT_ class. proceed is false if there is to be no upload, which it has reported.
func (cp *BucketCopier) prepareTarUpload(ctx context.Context) (sizes transferSizes, proceed bool) {
	up := cp.tar.upload
	dst := s3URI(cp.dest.Host, up.key)
	fail := func(err error) (transferSizes, bool) {
		cp.errors <- copyError{error: err, upload: &transfermanager.UploadObjectInput{
			Bucket: aws.String(cp.dest.Host), Key: aws.String(up.key)}}
		return transferSizes{}, false
	}
	kept, err := cp.keepObject(up.key, 0, time.Time{})
	if err != nil {
		return fail(err)
	}
	if kept {
		cp.rep.done(objectEvent{op: opKept, src: s3URI(cp.source.Host, strings.TrimPrefix(cp.source.Path, "/")), dst: dst})
		if up.manifest != nil || up.manifestFile != "" {
			cp.rep.note(fmt.Sprintf("no manifest was written: %s was there already (its own is its last entry, %s)", dst,
				tarManifestName))
		}
		return transferSizes{}, false
	}
	if where, err := cp.manifestKept(); err != nil {
		return fail(fmt.Errorf("not written: checking for the manifest %s: %w", where, err))
	} else if where != "" {
		return fail(fmt.Errorf("not written: its manifest %s exists, and --no-clobber keeps it", where))
	}
	est, err := cp.estimateTar(ctx, nil)
	if err != nil {
		return fail(err)
	}
	if err := est.unusable(); err != nil {
		return fail(err)
	}
	if est.most() > maxObjectSize {
		return fail(asSetupError(fmt.Errorf("not written: the archive of %d objects would be up to %s, over the 5 TiB "+
			"that s3kor uploads as one archive: split it into several with --tar-split, e.g. --tar-split 1TiB",
			est.objects, humanBytes(est.most()))))
	}
	if cp.optimize != nil {
		cp.template.StorageClass = tmtypes.StorageClass(cp.optimizeStorageClass(est.known()))
	}
	return transferSizes{part: tarPartSize(est.most() + est.archived)}, true
}

// manifestKept names the manifest if it exists already and --no-clobber keeps it: the archive would then sit beside
// another one's manifest, so neither is written. "" otherwise.
func (cp *BucketCopier) manifestKept() (string, error) {
	up := cp.tar.upload
	switch {
	case !cp.overwrite.noClobber:
	case up.manifest != nil:
		key := strings.TrimPrefix(up.manifest.dest.Path, "/")
		where := s3URI(up.manifest.dest.Host, key)
		if kept, err := up.manifest.keepObject(key, 0, time.Time{}); err != nil || kept {
			return where, err
		}
	case up.manifestFile != "":
		if _, err := os.Lstat(up.manifestFile); !errors.Is(err, fs.ErrNotExist) {
			return up.manifestFile, err
		}
	}
	return "", nil
}

// uploadFailure is why the archive's own upload failed with err, at sizes after read bytes of it.
func (cp *BucketCopier) uploadFailure(err error, sizes transferSizes, read int64) string {
	switch {
	case read > sizes.largestStream():
		restored := ""
		if cp.skipArchived { // left out of the 5 TiB check
			restored = ", or many of its GLACIER and DEEP_ARCHIVE objects are restored, so archive it in parts"
		}
		return fmt.Sprintf("the archive outgrew the %s its listing allowed for (%d parts of %s): the source grew "+
			"meanwhile, so run it again, or its objects have very many metadata entries, so archive it in parts%s",
			humanBytes(sizes.largestStream()), uploadPartLimit, formatSize(sizes.partSize()), restored)
	case cp.overwrite.noClobber && conditionalUnsupported(err):
		return "the endpoint doesn't support the conditional write --no-clobber needs"
	}
	return "the upload failed"
}

// writeTarManifest writes the manifest of the archive just uploaded to dst. If it can't, the archive stays, and holds
// the same manifest as its last entry.
func (cp *BucketCopier) writeTarManifest(ctx context.Context, dst string) {
	up, spool := cp.tar.upload, cp.tar.archive.spool
	if up.manifest == nil && up.manifestFile == "" {
		return
	}
	bucket, key := "", up.manifestFile
	size, err := spool.Seek(0, io.SeekEnd)
	if err == nil {
		_, err = spool.Seek(0, io.SeekStart)
	}
	switch {
	case err != nil:
	case up.manifest != nil:
		m := up.manifest
		bucket, key = m.dest.Host, strings.TrimPrefix(m.dest.Path, "/")
		_, err = m.uploadStream(ctx, key, spool, tarManifestContentType, transferSizes{part: stdinPartSize(0, max(size, 1))})
	default:
		err = writeManifestFile(up.manifestFile, spool, cp.overwrite.noClobber)
	}
	if err == nil {
		return
	}
	err = fmt.Errorf("(the manifest) not written: %w; the archive %s is complete, with the manifest as its last entry, "+
		"%s, so don't use one already there: it isn't this archive's", err, dst, tarManifestName)
	if up.manifest != nil {
		cp.addFailure(bucket, key, err)
		return
	}
	ce := copyError{error: fmt.Errorf("%s %w", up.manifestFile, err)}
	cp.errorList.errorList = append(cp.errorList.errorList, ce)
	cp.rep.failed(ce)
}

// writeManifestFile writes the manifest to path, over what is there unless noClobber. A file it made and couldn't
// finish is removed, and one that was there is emptied: cut off between two lines, it would pass for a complete one.
func writeManifestFile(path string, manifest io.Reader, noClobber bool) error {
	_, statErr := os.Lstat(path)
	flags := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	if noClobber {
		flags = os.O_WRONLY | os.O_CREATE | os.O_EXCL
	}
	f, err := os.OpenFile(path, flags, 0o666)
	if err != nil {
		return err
	}
	info, infoErr := f.Stat()
	_, err = io.Copy(f, manifest)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	switch {
	case err == nil:
	case errors.Is(statErr, fs.ErrNotExist):
		_ = os.Remove(path)
	case infoErr == nil && info.Mode().IsRegular():
		_ = os.Truncate(path, 0)
	}
	return err
}

// countingReader counts what is read through it.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}
