package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
)

// copyerror stores the error and the input object that generated the error.  Since it could be one of 4 types of input
// we use pointers rather than having a different error struct for each input type
type copyError struct {
	error    error
	download *transfermanager.DownloadObjectInput
	upload   *transfermanager.UploadObjectInput
	copy     *s3.CopyObjectInput
	multi    *MultiCopyInput
	// src is the S3 source the failure read, s3://bucket/key, where none of the inputs above names it: a server-side
	// CopyObject (copy names only the destination), and a copy through --dest-profile. Empty otherwise.
	src string
	// size is the source object's, where reading it failed: a --skip-archived skip counts it on the size bar.
	size int64
}

type copyErrorList struct {
	errorList []copyError
}

func (ce copyError) Error() string {
	var errString string

	if ce.download != nil {
		errString = *ce.download.Key + " "
	} else if ce.upload != nil {
		errString = *ce.upload.Key + " "
	} else if ce.copy != nil {
		errString = *ce.copy.Key + " "
	} else if ce.multi != nil {
		errString = *ce.multi.Input.Key + " "
	}

	return errString + ce.error.Error()
}

func (cel copyErrorList) Error() string {
	if len(cel.errorList) > 0 {
		out := make([]string, len(cel.errorList))
		for i, err := range cel.errorList {
			out[i] = err.Error()
		}
		return strings.Join(out, "\n")
	}
	return ""
}

// BucketCopier stores everything we need to copy srcObjects to or from a bucket
type BucketCopier struct {
	source          url.URL
	dest            url.URL
	recursive       bool
	rep             reporter // what the copy says it does (--output)
	uploadManager   *transfermanager.Client
	downloadManager *transfermanager.Client
	svc             *s3.Client
	destSvc         *s3.Client
	destFlags       string // the flags that make another s3kor command reach the destination (withLeftover)
	// serverSide: an S3 to S3 copy with one set of credentials (no --dest-profile), which runs inside S3
	// (CopyObject, UploadPartCopy) through destSvc, whichever Region each bucket is in. Otherwise each object is
	// downloaded through svc and uploaded through destSvc (remoteCopy).
	serverSide  bool
	wg          sync.WaitGroup
	ewg         sync.WaitGroup
	files       chan fileJob
	fileCounter chan int64
	//versions is not impleented yet
	//versions        chan []types.ObjectIdentifier
	srcObjects chan []types.Object
	sizeChan   chan objectCounter
	threads    semaphore
	// sizes are --part-size and --multipart-threshold (transfer.go); zero is the default.
	sizes transferSizes
	// downloadParts bounds the parts of large-object downloads in flight (downloadPartsFor).
	downloadParts *partSemaphore
	template      transfermanager.UploadObjectInput
	optimize      *string
	flagTemplate  transfermanager.UploadObjectInput // template as the flags give it, before directoryBucketTemplate
	given         uploadFlagsGiven                  // whether --storage-class was given, for a directory bucket (directoryBucketTemplate)
	srcLister     *BucketLister
	totals        sync.WaitGroup // the goroutines reporting the totals (reportTotals)
	errors        chan copyError
	errorList     copyErrorList
	tar           *tarCopier // --tar (tar.go), or nil
	// tarUpload is set for --tar to S3 (withTarUpload, tars3.go): dest is the archive's, uploaded from here.
	tarUpload bool
	// tarSplitSize is --tar-split (withTarSplit, tarsplit.go), 0 without it.
	tarSplitSize int64
	// dryRun (--dry-run) reports each object as it would be copied, and copies nothing (wouldDo).
	dryRun bool
	// skipArchived (--skip-archived) skips a source S3 won't read because it's archived, rather than failing it
	// (skipIfArchived).
	skipArchived bool
	// serialListing (--no-parallel-listing) lists each side one page at a time (BucketLister.serial).
	serialListing bool

	// overwrite is --no-clobber, --if-size-differ and --if-source-newer (overwrite.go); zero overwrites.
	overwrite overwritePolicy
	// noGuessMimeType is --no-guess-mime-type, and replaceMetadata --metadata-directive REPLACE (objectprops.go).
	noGuessMimeType bool
	replaceMetadata bool

	// largeUploads and smallUploads bound the memory of uploads in flight (uploader.go).
	largeUploads semaphore
	smallUploads *partSemaphore

	// streams (withStreams: cp and cat) makes a source or destination of - stdin or stdout rather than a file named
	// -; stdin and stdout are then the stream of cp - s3://... and of cp s3://... - or cat (stdio.go), nil otherwise.
	streams bool
	stdin   io.Reader
	stdout  io.Writer
	// expectedSize is --expected-size, stdin's size or more if given (0 otherwise), for its part size (stdinPartSize)
	// and an s3kor optimisation class's choice.
	expectedSize int64

	// claim, when set (mv), is asked for each download's file and server-side copy's key before it is written, and
	// refuses (false) one that another object of this run has claimed: see destinationClaims.
	claim func(dst string) bool
	// requireTags, when set (mv), makes a multipart S3 to S3 copy read the source's tags even when its HeadObject gave
	// no tag count, and fail if they can't be read: see Copyer.TagsRequired.
	requireTags bool

	// selectFlags are the command's --include, --exclude and --raw (withSelection), nil for none; sel is the source's
	// selection worked out from them (resolveSelection), nil for every key or file under the source.
	selectFlags *selectFlags
	sel         *selection

	// bandwidth is --max-bandwidth, which its clients already keep to; nil without it (bandwidth.go).
	bandwidth *bandwidth

	// list, when set (--files-from), is what to copy, rather than what is under the source (keylist.go).
	list *keyList
	// repeats is what of list has been taken, so that a key listed again isn't copied twice at once; nil without a list.
	repeats *listedRepeats

	// single is set for cp and mv without -r whose source names one file or one key (no wildcard, not a bucket, not
	// ending in /), and toName when the destination then names the copy itself rather than a folder to put it in
	// (singleDestination): as aws s3 cp does, cp s3://b/x.txt s3://b/y.txt writes y.txt. Without toName, a single
	// source's keys go under the destination relative to the source's folder (s3://b/dir/x.txt into s3://b/p/ is
	// p/x.txt), and an upload keeps the file's name. sync is always recursive, so it has neither.
	single bool
	toName bool

	// links is what the walk of a local source does with symbolic links (--follow-symlinks, symlinks.go).
	links sourceLinks
	// uploadsDone, when set (mv --follow-symlinks, with -r or --files-from), is called once every upload has ended, before errors is closed.
	uploadsDone func()
	// times gives each downloaded file its object's modification time: sync's, nil for cp and mv (filetime.go).
	times *objectTimes
}

// withSelection gives the copier the command's --include, --exclude and --raw. Without it, a wildcard in an S3 key is
// refused.
func withSelection(sf *selectFlags) copierOption {
	return func(cp *BucketCopier) error {
		cp.selectFlags = sf
		return nil
	}
}

// collectErrors processes any any errors passed via the error channel
// and stores them in the errorList
func (cp *BucketCopier) collectErrors() {
	defer cp.ewg.Done()
	for err := range cp.errors {
		if cp.skipArchived && cp.skipIfArchived(err) {
			continue
		}
		cp.errorList.errorList = append(cp.errorList.errorList, err)
		cp.rep.failed(err)
		if cp.tar != nil && cp.tar.upload != nil {
			cp.tar.upload.stop()
		}
	}
}

// skipIfArchived reports err as a skipped object, with a note, and returns true, where it is S3 refusing to read an
// archived source (archivedCount): --skip-archived (https://github.com/sethkor/s3kor/issues/221). It isn't a failure,
// so it doesn't set the exit code or stop sync --delete, and mv keeps the source (moveReporter). Any other error is
// left to the caller (false).
func (cp *BucketCopier) skipIfArchived(err copyError) bool {
	// Not to stdout (cp s3://... -): an empty stream with exit 0 would pass for an empty object.
	if cp.stdout != nil || archivedCount(err) == 0 {
		return false
	}
	src := err.src
	if src == "" {
		src, _, _ = failedObject(err)
	}
	what := src
	if what == "" { // the error's own text names the object
		what = err.Error()
	}
	class, tier := archivedTier(err)
	why := class
	switch {
	case class == "": // an S3-compatible store that doesn't say
		why = "archived"
	case tier != "":
		why += " (" + tier + ")"
	}
	cp.rep.note(what + ": skipped: " + why + ", so S3 won't read it until it's restored (--skip-archived)")
	cp.rep.done(objectEvent{op: opSkip, src: src, bytes: err.size, reason: reasonArchived, storageClass: class})
	return true
}

// withSkipArchived is the copierOption for --skip-archived.
func withSkipArchived(skip bool) copierOption {
	return func(cp *BucketCopier) error {
		cp.skipArchived = skip
		return nil
	}
}

// withParallelListing sets whether the listings may go by folder or key range in parallel (--parallel-listing).
func withParallelListing(parallel bool) copierOption {
	return func(cp *BucketCopier) error {
		cp.serialListing = !parallel
		return nil
	}
}

// skipArchivedApplies reports whether command takes --skip-archived: cp, mv and sync, but not cp to stdout
// (skipIfArchived), nor cat, which have no file to leave out.
func skipArchivedApplies(command string) bool {
	switch command {
	case cp.FullCommand():
		return *cpDestination != stdio
	case mvCmd.FullCommand(), syncOp.FullCommand():
		return true
	}
	return false
}

// skipArchivedFlag adds --skip-archived to cmd.
func skipArchivedFlag(cmd *kingpin.CmdClause) *bool {
	return cmd.Flag("skip-archived", "Skip a source object S3 won't read until it's restored (GLACIER, DEEP_ARCHIVE, "+
		"an Intelligent-Tiering archive tier), with a note, rather than failing it (exit 1).").Bool()
}

// wouldDo reports, for --dry-run, an object that would be copied (or deleted) without --dry-run.
func (cp *BucketCopier) wouldDo(ev objectEvent) {
	ev.dryRun = true
	cp.rep.done(ev)
}

func (cp *BucketCopier) optimizeStorageClass(size int64) string {
	return optimizedStorageClass(*cp.optimize, size)
}

// optimizedClass is what one of the s3kor optimisation classes picks: class for an object over size, else STANDARD.
type optimizedClass struct {
	class types.StorageClass
	over  int64
}

// optimizedClasses are the s3kor optimisation classes (constants.go).
var optimizedClasses = map[string]optimizedClass{
	StorageClassOptimizeIA:          {types.StorageClassStandardIa, StorageClassOptimizeIASize},
	StorageClassOptimizeGlacier:     {types.StorageClassGlacier, StorageClassOptimizeGlacierSize},
	StorageClassOptimizeDeepArchive: {types.StorageClassDeepArchive, StorageClassOptimizeDeepArchiveSize},
}

// optimizedStorageClass maps one of the s3kor optimisation classes and an object size to a real S3 storage class.
func optimizedStorageClass(class string, size int64) string {
	if o, ok := optimizedClasses[class]; ok && size > o.over {
		return string(o.class)
	}
	return string(types.StorageClassStandard)
}

// listObjectsReported runs a bucket listing in a goroutine. A listing failure is kept in the lister (listError) and
// reported with the command's other failures.
func listObjectsReported(lister *BucketLister, withSize bool, what string) {
	if err := lister.listObjects(withSize); err != nil {
		zap.S().Debugf("listing %s objects failed: %v", what, err)
	}
}

// uploadPaths gives the local file to open and the object key for a file to upload. The walk (cwalk) gives each file's
// path relative to the source folder, so a walked file keeps its folders under the destination, with forward slashes.
// A single file (cp without -r, or a walk whose source is itself a file, which it reports with an empty path) keeps
// only its base name. The key has no leading "/" and no "//" where the parts join: aws-sdk-go-v2 sends a key as it
// is, where v1 removed those from the request path.
func (cp *BucketCopier) uploadPaths(file fileJob) (local string, key string) {
	if cp.toName {
		return cp.source.Path, strings.TrimLeft(cp.dest.Path, "/")
	}
	if !cp.recursive || file.path == "" {
		return cp.source.Path, joinKey(cp.dest.Path, filepath.Base(cp.source.Path))
	}
	return filepath.Join(cp.source.Path, file.path), joinKey(cp.dest.Path, filepath.ToSlash(file.path))
}

// s3DestKey gives the destination key for a source object's key in an S3 to S3 copy or sync, with or without
// --dest-profile (sethkor/s3kor#56). A source ending in "/" copies what is under it, as does a source with no path at
// all (s3://bucket); any other source path keeps its prefix under the destination. The key has no leading "/" and no
// "//" where the parts join (aws-sdk-go v1 removed those from the request path; v2 sends the key as it is). A single
// source without -r (cp.single) is the exception: its key is the destination's own (toName), or goes under the
// destination relative to the source's folder, as aws s3 cp puts it.
func (cp *BucketCopier) s3DestKey(key string) string {
	if cp.toName {
		return strings.TrimLeft(cp.dest.Path, "/")
	}
	if cp.single {
		return joinKey(cp.dest.Path, key[len(sourceFolder(cp.source.Path)):])
	}
	if strings.HasSuffix(cp.source.Path, "/") {
		key = key[len(cp.source.Path)-1:]
	}
	return joinKey(cp.dest.Path, key)
}

// localDest is where a download of key goes: the destination itself when it names the file (toName), else under the
// destination folder (localPath), relative to the source's folder for a single source (single).
func (cp *BucketCopier) localDest(key string) (string, error) {
	if cp.toName {
		return cp.dest.Path, nil
	}
	if cp.single {
		return localPath(cp.dest.Path, key[len(sourceFolder(cp.source.Path)):])
	}
	return localPath(cp.dest.Path, key)
}

// sourceFolder is the folder part of an S3 source's path, without the URL path's leading / (a key's own leading /,
// s3://b//x, is kept, as the lister keeps it): up to and including the last /, or "" for a key at the bucket's root.
// Every key a source lists starts with it.
func sourceFolder(path string) string {
	key := strings.TrimPrefix(path, "/")
	return key[:strings.LastIndex(key, "/")+1]
}

// singleCopy gives a copier's single and toName (see BucketCopier) for source and dest: neither when many is set
// (-r, a wildcard, or a stream).
func singleCopy(source, dest url.URL, many bool) (single, toName bool) {
	if many || !singleSource(source) {
		return false, false
	}
	return true, singleDestination(dest)
}

// singleSource reports whether source, without -r and with no wildcard, is one file or names one key: any local
// path (NewBucketCopier refuses a folder without -r), or an S3 key that isn't empty and doesn't end in /.
func singleSource(source url.URL) bool {
	if source.Scheme != "s3" {
		return true
	}
	key := strings.TrimPrefix(source.Path, "/")
	return key != "" && !strings.HasSuffix(key, "/")
}

// singleDestination reports whether dest, for a single source (singleSource), names the copy itself, as aws s3 cp
// takes it: an S3 key that isn't empty and doesn't end in /, or a local path that doesn't end in a separator and
// isn't an existing folder (a symbolic link to one counts as one). Otherwise the copy goes into dest. A path that
// can't be read (no permission, a dangling link) counts as a name: writing the file then fails with the reason. An
// S3 key's leading /s are dropped, as joinKey drops them for any destination.
func singleDestination(dest url.URL) bool {
	if dest.Scheme == "s3" {
		key := strings.TrimLeft(dest.Path, "/")
		return key != "" && !strings.HasSuffix(key, "/")
	}
	if dest.Path == "" || strings.HasSuffix(dest.Path, "/") || strings.HasSuffix(dest.Path, string(filepath.Separator)) {
		return false
	}
	info, err := os.Stat(dest.Path)
	return err != nil || !info.IsDir()
}

// joinKey joins an S3 URI's path (with or without a leading or trailing "/") and a key below it.
func joinKey(destPath, key string) string {
	destPath = strings.Trim(destPath, "/")
	key = strings.TrimLeft(key, "/")
	if destPath == "" {
		return key
	}
	return destPath + "/" + key
}

// listingErrors turns the listing failures of the given listers into copy errors.
func listingErrors(listers ...*BucketLister) []copyError {
	var errs []copyError
	for _, l := range listers {
		if err := l.listError(); err != nil {
			errs = append(errs, copyError{error: err})
		}
	}
	return errs
}

func (cp *BucketCopier) copyFile(file fileJob) {
	var logger = zap.S()

	defer cp.repeats.ended(file.path)
	local, key := cp.uploadPaths(file)
	if cp.notStarted(local) {
		return
	}
	kept, err := cp.keepObject(key, file.info.Size(), file.info.ModTime())
	if err != nil {
		cp.errors <- copyError{error: fmt.Errorf("%s: %w", s3URI(cp.dest.Host, key), err)}
		return
	}
	if kept {
		cp.rep.done(objectEvent{op: opKept, src: local, dst: s3URI(cp.dest.Host, key), bytes: file.info.Size()})
		return
	}
	if cp.dryRun {
		cp.wouldDo(objectEvent{op: opUpload, src: local, dst: s3URI(cp.dest.Host, key), bytes: file.info.Size()})
		return
	}
	f, err := os.Open(local)
	if err != nil {
		logger.Debugf("failed to open file %q, %v", file.path, err)
		cp.errors <- copyError{error: err}
	} else {
		// The modification time as the file is opened, for mv's check that it hasn't changed since (removeSource):
		// the walk's could predate an edit made before the open, which is uploaded.
		modTime := file.info.ModTime()
		if info, err := f.Stat(); err == nil {
			modTime = info.ModTime()
		}
		// Upload the file to S3.
		input := cp.template
		input.Key = aws.String(key)
		input.Body = f
		// The transfer manager sends it with the PutObject, or the CreateMultipartUpload of a file over one part.
		input.ContentType = cp.uploadContentType(local)

		if cp.optimize != nil {
			input.StorageClass = tmtypes.StorageClass(cp.optimizeStorageClass(file.info.Size()))
		}
		parts := &partProgress{rep: cp.rep}
		kept, err = cp.writeOnce(key, false, func(ifNoneMatch *string) error {
			if _, err := f.Seek(0, io.SeekStart); err != nil { // a write again without the condition starts over
				return err
			}
			input.IfNoneMatch = ifNoneMatch // on the PutObject, or the CompleteMultipartUpload of a file in parts
			_, err := cp.uploadManager.UploadObject(context.Background(), &input, parts.listen)
			return err
		})
		closeErr := f.Close()

		// One failure per object: a failed upload's Close error adds nothing, and a failed Close isn't done.
		switch {
		case kept:
			cp.rep.done(objectEvent{op: opKept, src: local, dst: s3URI(cp.dest.Host, key), bytes: file.info.Size()})
		case err != nil:
			cp.errors <- copyError{
				error:  cp.withLeftover(key, err),
				upload: &input,
			}
		case closeErr != nil:
			cp.errors <- copyError{error: closeErr}
		default:
			cp.rep.done(objectEvent{op: opUpload, src: local, dst: s3URI(cp.dest.Host, key), bytes: file.info.Size(),
				reported: parts.reported.Load(), modTime: modTime})
		}
	}
}

func (cp *BucketCopier) processFiles() {
	defer cp.wg.Done()

	u := cp.newUploader()
	for file := range cp.files {
		u.start(file)
	}
	u.wait() // don't continue until every upload has ended
	if cp.uploadsDone != nil {
		cp.uploadsDone()
	}
	close(cp.errors)

}

// reportTotals runs feed, one of foundFiles or foundObjects, in a goroutine; finish waits for it, so every total is
// reported before the summary.
func (cp *BucketCopier) reportTotals(feed func()) {
	cp.totals.Add(1)
	go func() {
		defer cp.totals.Done()
		feed()
	}()
}

// foundFiles reports the walk's file sizes to rep as they come, until the walk closes sizes.
func foundFiles(rep reporter, sizes <-chan int64) {
	for size := range sizes {
		rep.found(1, size)
	}
}

// foundObjects reports the listing's pages (their object count and size) to rep as they come, until the listing
// closes pages.
func foundObjects(rep reporter, pages <-chan objectCounter) {
	for page := range pages {
		rep.found(int64(page.count), page.size)
	}
}

// downloadObjects returns the function that downloads one object. Its caller (downloader) holds a --concurrent thread
// for it and, for a large object (isLargeDownload), its downloadPartSlots of cp.downloadParts; it gives back the slots,
// then the thread, so once every thread is free every slot is too. Calling it for a large object without its slots is
// a misuse that breaks the slot count: the release takes tokens of slots other downloads hold, waiting until it has
// taken as many as it gives back (for good, if no more downloads come), so later downloads get more part slots than
// the cap allows.
func (cp *BucketCopier) downloadObjects() func(object types.Object) {
	var dirs sync.Map

	return func(object types.Object) {
		defer cp.threads.release(1) // deferred first, so given back last
		defer cp.repeats.ended(aws.ToString(object.Key))
		large := cp.sizes.isLargeDownload(object.Size)
		if large {
			defer cp.downloadParts.release(cp.sizes.downloadPartSlots(aws.ToInt64(object.Size)))
		}
		if cp.notStarted(s3URI(cp.source.Host, aws.ToString(object.Key))) {
			return
		}
		theFilePath, err := cp.localDest(aws.ToString(object.Key))
		if err != nil {
			cp.errors <- copyError{error: err}
			return
		}

		key := aws.ToString(object.Key)
		if !isFolderMarker(object) && !namesFile(key) {
			// localPath cleans a trailing /, /. or /.. away, so this would become a file named after a folder.
			cp.errors <- copyError{error: fmt.Errorf("%s: not copied, its key doesn't end in a file name", key)}
			return
		}
		if cp.dryRun {
			// keepFile only reads, so a dry run shows what --no-clobber and the --if-* flags would keep.
			if !isFolderMarker(object) {
				kept, err := cp.keepFile(theFilePath, aws.ToInt64(object.Size), aws.ToTime(object.LastModified))
				if err != nil {
					cp.errors <- copyError{error: err}
					return
				}
				if kept {
					cp.rep.done(objectEvent{op: opKept, src: s3URI(cp.source.Host, key), dst: theFilePath,
						bytes: aws.ToInt64(object.Size)})
					return
				}
			}
			cp.wouldDo(objectEvent{op: opDownload, src: s3URI(cp.source.Host, key), dst: theFilePath, bytes: aws.ToInt64(object.Size)})
			return
		}
		// A key ending in / is a folder marker (the S3 console's "Create folder"), not a file: make the folder, as an
		// empty one would be, rather than fail to create a file over it (sethkor/s3kor#73).
		if isFolderMarker(object) {
			if err := os.MkdirAll(theFilePath, 0o755); err != nil {
				cp.errors <- copyError{error: err}
				return
			}
			cp.rep.done(objectEvent{op: opDownload, src: s3URI(cp.source.Host, key), dst: theFilePath,
				etag: aws.ToString(object.ETag)})
			return
		}

		theDir := filepath.Dir(theFilePath)

		_, ok := dirs.Load(theDir)
		if !ok {

			_, err := os.Lstat(theDir)

			if err != nil {
				if os.IsNotExist(err) {
					err = os.MkdirAll(theDir, os.ModePerm)
				}
				if err != nil {
					cp.errors <- copyError{error: err}
					return
				}
			}

			dirs.Store(theDir, true)

			// Up to the root: filepath.Dir returns a root (/, C:\, a UNC share) or . unchanged, so that ends the loop
			// on every platform (on Windows, checking only / and . never ended for an absolute destination).
			for parent := filepath.Dir(theDir); parent != theDir; parent = filepath.Dir(theDir) {
				theDir = parent
				dirs.Store(theDir, true)
			}
		}

		if cp.claim != nil && !cp.claim(theFilePath) {
			cp.errors <- copyError{error: errClaimed(s3URI(cp.source.Host, key), theFilePath)}
			return
		}
		kept, err := cp.keepFile(theFilePath, aws.ToInt64(object.Size), aws.ToTime(object.LastModified))
		// A file that exists is opened without truncating it (createFile), and emptied only at the download's first
		// write (downloadFile): a download refused before anything is written (an archived object, one deleted
		// since the listing, access denied) leaves the file it would have replaced as it was
		// (https://github.com/sethkor/s3kor/issues/225), and one this download created (made) is removed again.
		var theFile *downloadFile
		var made string
		if err == nil && !kept {
			var f *os.File
			if f, made, err = cp.createFile(theFilePath); err == nil {
				theFile = newDownloadFile(f)
			}
			kept = errors.Is(err, os.ErrExist) // --no-clobber: one made since keepFile looked
		}
		if kept {
			cp.rep.done(objectEvent{op: opKept, src: s3URI(cp.source.Host, key), dst: theFilePath,
				bytes: aws.ToInt64(object.Size)})
			return
		}
		if err != nil {
			cp.errors <- copyError{error: err}
			return
		}

		downloadInput := transfermanager.DownloadObjectInput{
			Bucket:   aws.String(cp.source.Host),
			Key:      object.Key,
			WriterAt: theFile,
		}

		var size, reported int64
		var etag *string // the version read, which mv's delete of the source is conditional on
		if large {
			size, reported, etag, err = cp.downloadLarge(&downloadInput)
		} else {
			size, etag, err = downloadWhole(context.Background(), cp.svc, cp.source.Host, key, theFile)
		}
		if err != nil {
			if made == "" && theFile.regular && theFile.changed.Load() {
				// The old file was emptied and part of the object written: empty it again, so a later sync or
				// --if-size-differ doesn't take a part for the object.
				_ = theFile.f.Truncate(0)
			}
			_ = theFile.f.Close() // or every failed download holds a file descriptor until s3kor exits
			if made != "" {
				// The file was made for this download (O_EXCL): none is left, as for an object never copied; left
				// partial, a re-run with --no-clobber would keep it.
				_ = os.Remove(made)
			}
			cp.errors <- copyError{
				error:    err,
				download: &downloadInput,
				size:     aws.ToInt64(object.Size),
			}
			return
		}

		if theFile.regular {
			err = theFile.f.Truncate(size) // an empty object writes nothing, so its old file is emptied here
		}
		if closeErr := theFile.f.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			cp.errors <- copyError{error: err}
			return
		}
		if theFile.regular {
			cp.times.set(theFilePath, object.LastModified)
		}
		cp.rep.done(objectEvent{op: opDownload, src: s3URI(cp.source.Host, key), dst: theFilePath, bytes: size,
			reported: reported, etag: aws.ToString(etag)})
	}
}

// downloadWholeAttempts is how many times downloadWhole reads an object whose body fails part way. A failed request is
// retried by the client's retryer instead, and a failed write to the file isn't retried at all.
const downloadWholeAttempts = 3

// bodyReader records an error from reading the response body, so a failed read, worth another attempt, can be told
// apart from a failed write to the file (a full disk), which isn't.
type bodyReader struct {
	io.Reader
	err error
}

func (r *bodyReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

// maxDownloadParts is the ceiling, at the default part size (transferSizes.maxDownloadParts), on the parts that
// large-object downloads (over the multipart threshold, through the transfer manager) hold in flight at once, across all of them: each part in flight takes a part-sized (5 MiB) buffer
// from the transfer manager's pool, about 12 MiB per object in an offline test, so --concurrent 200 on a bucket of
// large objects held about 2.5 GB (https://github.com/sethkor/s3kor/issues/87). 200 parts is 1,000 MiB of part
// buffers in use at most (plus the pool's idle ones), and about 300 to 500 MiB of heap in practice: the figures above
// TestCopyS3ToFileLargeObjectsMemoryBounded (memory_test.go), 182 to 308 MiB for 120 parts in flight, are about 1.5
// to 2.5 MiB per part.
const maxDownloadParts = 200

// downloadLarge downloads an object over one part through the transfer manager and returns its size, how many of
// its bytes it reported to cp.rep as progress, part by part, and the ETag of the version read (the transfer manager
// pins every part to the first one's). The caller holds the object's downloadPartSlots of cp.downloadParts while it
// runs.
func (cp *BucketCopier) downloadLarge(in *transfermanager.DownloadObjectInput) (size, reported int64, etag *string, err error) {
	parts := &partProgress{rep: cp.rep}
	out, err := cp.downloadManager.DownloadObject(context.Background(), in, parts.listen)
	if err != nil {
		return 0, 0, nil, err
	}
	return aws.ToInt64(out.ContentLength), parts.reported.Load(), out.ETag, nil
}

// partProgress is a transfer manager progress listener for one object's download or upload: it reports the bytes to
// rep as each part moves, so a large object moves the size bar as it goes rather than all at once at the end. reported
// is how many it has reported, for the object's done event.
type partProgress struct {
	rep      reporter
	reported atomic.Int64
}

// OnObjectBytesTransferred reports what moved since the last event. An event carries the object's running total, and
// the parts' goroutines can deliver theirs out of order, so only a total higher than any before reports anything.
func (p *partProgress) OnObjectBytesTransferred(_ context.Context, e *transfermanager.ObjectBytesTransferredEvent) {
	p.advance(e.BytesTransferred)
}

// advance reports how far total, an attempt's running total, goes past the highest reported yet. A write sent again
// (writeOnce's retry without If-None-Match) starts its total from 0, so its bytes count only once they pass the
// first attempt's, and the progress bar isn't counted twice.
func (p *partProgress) advance(total int64) {
	for {
		old := p.reported.Load()
		if total <= old {
			return
		}
		if p.reported.CompareAndSwap(old, total) {
			p.rep.progress(total - old)
			return
		}
	}
}

// listen is a transfer manager option that registers p for one call (the call's options are a copy).
func (p *partProgress) listen(o *transfermanager.Options) {
	o.ObjectProgressListeners.Register(p)
}

// downloadFile is a download's local file, opened without truncating one that was there before (createFile). The
// first write empties it, as os.Create would have, so none of the old file's bytes are left among the object's; a
// download that fails before that leaves the old file as it was. A run killed part way can still leave part of the
// object (with gaps, where the transfer manager wrote parts out of order), as before. Only a regular file is
// truncated: a device (/dev/null) or a pipe can't be, and needs no emptying (os.Create's O_TRUNC didn't touch one
// either). It has no ReadFrom, so io.Copy writes through Write.
type downloadFile struct {
	f        *os.File
	regular  bool // a regular file, which can be truncated
	once     sync.Once
	emptyErr error
	changed  atomic.Bool // whether the download has started changing it
}

// newDownloadFile wraps f, a download's file from createFile.
func newDownloadFile(f *os.File) *downloadFile {
	info, err := f.Stat()
	return &downloadFile{f: f, regular: err == nil && info.Mode().IsRegular()}
}

// change empties the file before the download's first change to it, once.
func (d *downloadFile) change() error {
	d.once.Do(func() {
		d.changed.Store(true)
		if d.regular {
			d.emptyErr = d.f.Truncate(0)
		}
	})
	return d.emptyErr
}

func (d *downloadFile) Write(p []byte) (int, error) {
	if err := d.change(); err != nil {
		return 0, err
	}
	return d.f.Write(p)
}

// WriteAt is called from the transfer manager's part goroutines; change's once makes the others wait for the first.
func (d *downloadFile) WriteAt(p []byte, off int64) (int, error) {
	if err := d.change(); err != nil {
		return 0, err
	}
	return d.f.WriteAt(p, off)
}

func (d *downloadFile) Seek(offset int64, whence int) (int64, error) { return d.f.Seek(offset, whence) }

// Truncate is downloadWhole's reset before a retry: before the first write there is nothing to undo, so the old file
// is left as it was in case the retry is refused too.
func (d *downloadFile) Truncate(size int64) error {
	if !d.changed.Load() || !d.regular {
		return nil
	}
	return d.f.Truncate(size)
}

// wholeTarget is where downloadWhole writes: the download's file (a downloadFile, or an *os.File in tests).
type wholeTarget interface {
	io.WriteSeeker
	Truncate(size int64) error
}

// downloadWhole downloads a whole object into f with getWhole, streamed through io.Copy's 32 KiB buffer, and returns
// its size and the ETag of the version read. A retried read starts the file again.
func downloadWhole(ctx context.Context, svc *s3.Client, bucket, key string, f wholeTarget) (int64, *string, error) {
	n, out, err := getWhole(ctx, svc, bucket, key, nil, f, func() error {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		return f.Truncate(0)
	})
	if err != nil {
		return 0, nil, err
	}
	return n, out.ETag, nil
}

// getWhole downloads a whole object into w with one GetObject, and returns its size and the response (its body
// closed). It is for objects of at most one part, which the transfer manager would also fetch in one request, but
// only after taking a part-sized (5 MiB) buffer from its pool for each: at --concurrent 200, a bucket of small
// objects held about 1 GB that way (https://github.com/sethkor/s3kor/issues/85). The checksum is validated, as the
// transfer manager does. A body that fails part way, or ends short, is read again from the start after reset, pinned
// to ifMatch, or when that is nil to the first response's ETag, so w never mixes two versions: an object replaced in
// between fails instead.
func getWhole(ctx context.Context, svc *s3.Client, bucket, key string, ifMatch *string, w io.Writer,
	reset func() error) (int64, *s3.GetObjectOutput, error) {
	var err error
	etag := ifMatch
	for attempt := 0; attempt < downloadWholeAttempts; attempt++ {
		if attempt > 0 {
			if err := reset(); err != nil {
				return 0, nil, err
			}
		}
		var out *s3.GetObjectOutput
		out, err = svc.GetObject(ctx, &s3.GetObjectInput{
			Bucket:       aws.String(bucket),
			Key:          aws.String(key),
			IfMatch:      etag,
			ChecksumMode: types.ChecksumModeEnabled,
		})
		if err != nil {
			return 0, nil, err // the retryer has already had its attempts
		}
		if etag == nil {
			etag = out.ETag
		}
		body := &bodyReader{Reader: out.Body}
		var n int64
		n, err = io.Copy(w, body)
		_ = out.Body.Close()
		if err != nil && body.err == nil {
			return 0, nil, err // writing failed: another read won't help
		}
		if err == nil && out.ContentLength != nil && n != *out.ContentLength {
			err = fmt.Errorf("read %d bytes, want %d", n, *out.ContentLength)
		}
		if err == nil {
			return n, out, nil
		}
	}
	return 0, nil, err
}

func (cp *BucketCopier) downloadAllObjects() {
	defer cp.wg.Done()
	d := cp.newDownloader()
	for item := range cp.srcObjects {
		for _, object := range item {
			d.start(object)
		}
	}
	d.wait()
	close(cp.errors)
}

// largeQueueSize is how many large objects can wait for part slots before start waits too: a fixed number, not
// scaled by --concurrent, so the queue stays well under 1 MB.
const largeQueueSize = 1000

// downloader starts downloads so that small objects never wait behind large ones waiting for part slots
// (https://github.com/sethkor/s3kor/issues/90). A small object takes a --concurrent thread and starts at once. A large
// one goes into a queue that one goroutine works through in order: it takes the object's part slots, then a thread,
// then starts the download, which gives back the slots and then the thread. Nothing that holds a thread ever waits
// for slots, so the two semaphores can't deadlock, and a large object waiting for its slots holds no thread,
// goroutine or file. --concurrent still bounds the downloads in flight, large ones included.
type downloader struct {
	cp         *BucketCopier
	download   func(types.Object)
	large      chan types.Object
	dispatched chan struct{} // closed once every queued large object has started
}

func (cp *BucketCopier) newDownloader() *downloader {
	d := &downloader{
		cp:         cp,
		download:   cp.downloadObjects(),
		large:      make(chan types.Object, largeQueueSize),
		dispatched: make(chan struct{}),
	}
	go func() {
		defer close(d.dispatched)
		for object := range d.large {
			cp.downloadParts.acquire(cp.sizes.downloadPartSlots(aws.ToInt64(object.Size)))
			cp.threads.acquire(1)
			go d.download(object)
		}
	}()
	return d
}

// start starts object's download. It waits for a thread (a small object) or for room in the queue (a large one), not
// for the download. Safe to call from several goroutines, but not after wait.
func (d *downloader) start(object types.Object) {
	if d.cp.sizes.isLargeDownload(object.Size) {
		d.large <- object
		return
	}
	d.cp.threads.acquire(1)
	go d.download(object)
}

// wait waits until every download started has ended.
func (d *downloader) wait() {
	close(d.large)
	<-d.dispatched
	d.cp.threads.acquire(cap(d.cp.threads))
}

// copyObjectTemplate is the server-side copy input for the upload template's flags: ACL, storage class and
// encryption, the KMS key included, and --tags (TaggingDirective REPLACE). An s3kor optimize class is set per object instead (copyObjects).
func copyObjectTemplate(template transfermanager.UploadObjectInput, destBucket string) s3.CopyObjectInput {
	in := s3.CopyObjectInput{
		ACL:                  types.ObjectCannedACL(template.ACL),
		Bucket:               aws.String(destBucket),
		ServerSideEncryption: types.ServerSideEncryption(template.ServerSideEncryption),
		SSEKMSKeyId:          template.SSEKMSKeyID,
		StorageClass:         types.StorageClass(template.StorageClass),
	}
	if template.Tagging != nil { // --tags: the copy has these instead of the source's
		in.TaggingDirective = types.TaggingDirectiveReplace
		in.Tagging = template.Tagging
	}
	return in
}

// replaceHeaders sets h on a CopyObject with MetadataDirective REPLACE, so the copy has these instead of the source's.
func replaceHeaders(in *s3.CopyObjectInput, h objectHeaders) {
	in.MetadataDirective = types.MetadataDirectiveReplace
	in.Metadata = h.Metadata
	in.CacheControl = h.CacheControl
	in.ContentDisposition = h.ContentDisposition
	in.ContentEncoding = h.ContentEncoding
	in.ContentLanguage = h.ContentLanguage
	in.ContentType = h.ContentType
	in.Expires = h.Expires
}

func (cp *BucketCopier) copyObjects() func(object types.Object) {

	copyTemplate := copyObjectTemplate(cp.template, cp.dest.Host)
	// A multipart copy's requests go to the destination's Region; its HEAD and tagging read of the source, to the
	// source's.
	cm := NewCopyerWithClient(cp.destSvc, func(c *Copyer) {
		c.SourceS3 = cp.svc
		c.TagsRequired = cp.requireTags
		c.FullChecksum = fullObjectChecksums(cp.destSvc, cp.dest.Host)
	})

	return func(object types.Object) {
		defer cp.threads.release(1)
		copyInput := copyTemplate
		key := aws.ToString(object.Key)
		defer cp.repeats.ended(key)
		size := aws.ToInt64(object.Size)
		if cp.notStarted(s3URI(cp.source.Host, key)) {
			return
		}

		copyInput.CopySource = aws.String(copySource(cp.source.Host, key))
		copyInput.CopySourceIfMatch = object.ETag // the listed version, whose size chose CopyObject or multipart
		copyInput.Key = aws.String(cp.s3DestKey(key))
		if err := cp.claimCopy(s3URI(cp.source.Host, key), s3URI(cp.dest.Host, aws.ToString(copyInput.Key))); err != nil {
			cp.errors <- copyError{error: err}
			return
		}
		if cp.replaceMetadata { // --metadata-directive REPLACE; a multipart copy creates its upload with these too
			replaceHeaders(&copyInput, cp.copyHeaders(objectHeaders{}, key))
		}

		if cp.optimize != nil {
			copyInput.StorageClass = types.StorageClass(cp.optimizeStorageClass(size))
		}
		kept, err := cp.keepObject(aws.ToString(copyInput.Key), size, aws.ToTime(object.LastModified))
		if err != nil {
			cp.errors <- copyError{error: err, copy: &copyInput}
			return
		}
		if kept {
			cp.rep.done(objectEvent{op: opKept, src: s3URI(cp.source.Host, key),
				dst: s3URI(cp.dest.Host, aws.ToString(copyInput.Key)), bytes: size})
			return
		}
		if cp.dryRun {
			cp.wouldDo(objectEvent{op: opCopy, src: s3URI(cp.source.Host, key), dst: s3URI(cp.dest.Host, aws.ToString(copyInput.Key)), bytes: size})
			return
		}

		parts := &partProgress{rep: cp.rep} // a multipart copy's parts, as they are copied
		// The source version copied, which mv's delete of the source is conditional on: CopySourceIfMatch pins the copy
		// to the listed one. A source listed without an ETag is copied unpinned, and then deleted without a condition.
		etag := aws.ToString(object.ETag)
		var destVersion string // the version the copy made, in a versioned bucket (mv's checkNotSource)
		if size <= MaxCopyPartSize {

			// The destination bucket's client, in its Region.
			kept, err = cp.writeOnce(aws.ToString(copyInput.Key), true, func(ifNoneMatch *string) error {
				copyInput.IfNoneMatch = ifNoneMatch
				out, err := cp.destSvc.CopyObject(context.Background(), &copyInput)
				if err == nil {
					destVersion = aws.ToString(out.VersionId)
				}
				return err
			})

			if err != nil {
				cp.errors <- copyError{
					error: err,
					copy:  &copyInput,
					src:   s3URI(cp.source.Host, key),
					size:  size,
				}
				return
			}

		} else {

			cmi := MultiCopyInput{
				Input:  &copyInput,
				Bucket: aws.String(cp.source.Host),
				Key:    aws.String(key),
			}

			kept, err = cp.writeOnce(aws.ToString(copyInput.Key), true, func(ifNoneMatch *string) error {
				copyInput.IfNoneMatch = ifNoneMatch // on the CompleteMultipartUpload
				// This attempt's parts: a retry without the condition copies them all again.
				var attempt atomic.Int64
				out, err := cm.Copy(&cmi, func(c *Copyer) {
					c.PartCopied = func(bytes int64) { parts.advance(attempt.Add(bytes)) }
				})
				if err == nil {
					etag = aws.ToString(out.SourceETag) // the listed one, or without one, the version the parts read
					destVersion = aws.ToString(out.VersionID)
				}
				return err
			})

			if err != nil {
				cp.errors <- copyError{
					error: cp.withLeftover(aws.ToString(copyInput.Key), err),
					multi: &cmi,
					size:  size,
				}
				return
			}
		}

		op := opCopy
		if kept {
			op = opKept
		}
		cp.rep.done(objectEvent{op: op, src: s3URI(cp.source.Host, key), dst: s3URI(cp.dest.Host, aws.ToString(copyInput.Key)),
			bytes: size, reported: parts.reported.Load(), etag: etag, modTime: aws.ToTime(object.LastModified),
			destVersion: destVersion})
	}
}

func (cp *BucketCopier) copyAllObjects() {
	defer cp.wg.Done()

	copyObjectsFunc := cp.copyObjects()

	allThreads := cap(cp.threads)

	//we need one thread to update the progress bar and another to do the downloads

	for item := range cp.srcObjects {
		for _, object := range item {
			cp.threads.acquire(1)
			go copyObjectsFunc(object)
		}
	}
	cp.threads.acquire(allThreads)
	close(cp.errors)
}

func (cp *BucketCopier) checkPath(path string) (isDir bool, err error) {
	absPath, err := filepath.Abs(path)
	if err == nil {
		info, err := os.Lstat(absPath)
		if err == nil {
			return info.IsDir(), err
		}
	}
	return false, errors.New("The user-provided path " + path + " does not exist")
}

// localPath is where the object key downloads to under the local folder dest. A key that would land outside dest is
// refused: S3 allows any key, so a bucket's ../ segments (or ..\ on Windows) could otherwise write anywhere the user
// can (sethkor/s3kor#77). aws s3 cp refuses such keys too. The check is on the path's text: a symlink already inside
// dest is followed, as before.
func localPath(dest, key string) (string, error) {
	path := filepath.Join(dest, filepath.FromSlash(key))
	rel, err := filepath.Rel(filepath.Clean(dest), path)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%s: not copied, its key would put it outside %s", key, dest)
	}
	return path, nil
}

// namesFile reports whether key's last element can be a file's name: not empty (a key ending in /, or \ on Windows),
// . or .. (sethkor/s3kor#76).
func namesFile(key string) bool {
	k := filepath.FromSlash(key)
	base := k[strings.LastIndexAny(k, "/"+string(filepath.Separator))+1:]
	return base != "" && base != "." && base != ".."
}

// isFolderMarker reports whether object is a folder marker: an empty object whose key ends in /, as the S3 console's
// "Create folder" makes. One with content isn't: skipping it would lose its data without a word, so it still fails.
func isFolderMarker(object types.Object) bool {
	return strings.HasSuffix(aws.ToString(object.Key), "/") && aws.ToInt64(object.Size) == 0
}

func (cp *BucketCopier) copyS3ToS3() {
	cp.reportTotals(func() { foundObjects(cp.rep, cp.srcLister.sizeChan) })
	// List Objects
	go cp.findObjects()

	if cp.serverSide {
		cp.threads = make(semaphore, serverSideCopies(cp.srcLister.threads))
		cp.copyAllObjects()
	} else {
		rp := newRemoteCopier(cp)
		rp.remoteCopy()
	}
}

func (cp *BucketCopier) copyFileToS3() {
	_, err := cp.checkPath(cp.source.Path)

	if err != nil {
		cp.errors <- copyError{error: err}
		close(cp.errors)
		cp.wg.Done() // copy() added one, so it's done here too, or copy() waits forever
		return
	}

	if cp.recursive {

		go cp.findFiles()
		cp.reportTotals(func() { foundFiles(cp.rep, cp.fileCounter) })
		cp.processFiles()

	} else {
		// A single file: NewBucketCopier refuses a directory without -r. Stat, so a symbolic link given as the source
		// has its target's size, which is what is uploaded (and what mv checks before removing the link).
		info, err := os.Stat(cp.source.Path)
		if err != nil {
			cp.errors <- copyError{error: err}
		} else if !fileSelected(cp.sel, cp.source.Path, "", nil) {
			cp.rep.note(cp.source.Path + ": left out by " + cp.sel.keyFilterNames() + ", so nothing is copied")
		} else if !fileAttrsKept(cp.sel, cp.source.Path, info) {
			cp.rep.note(attrOutNote(cp.source.Path, "copied"))
		} else {
			cp.rep.found(1, info.Size())
			cp.copyFile(fileJob{
				path: cp.source.Path,
				info: info,
			})
		}

		close(cp.errors)
		cp.wg.Done() // copy() added one

	}
}

func (cp *BucketCopier) copyS3ToFile() {
	var err error
	// With toName the destination is the file to write; downloadObjects makes a missing parent folder, as aws s3 cp
	// does.
	if !cp.toName {
		if cp.recursive {
			// Like aws s3 cp --recursive, a local destination folder that doesn't exist yet is created
			// (https://github.com/sethkor/s3kor/issues/73); not by a --dry-run, which changes nothing, nor for a
			// --files-from list, which may be empty: each download makes its own folder.
			if !cp.dryRun && cp.list == nil {
				err = os.MkdirAll(cp.dest.Path, 0o755)
			}
		} else {
			_, err = cp.checkPath(cp.dest.Path)
		}
	}

	if err != nil {
		cp.errors <- copyError{error: err}
		close(cp.errors)
		cp.wg.Done() // as copyFileToS3: balance copy()'s Add, or copy() waits forever
		return
	}

	cp.reportTotals(func() { foundObjects(cp.rep, cp.srcLister.sizeChan) })
	go cp.findObjects()
	cp.downloadAllObjects()
	cp.ewg.Wait()
}

func (cp *BucketCopier) copy() error {
	cp.wg.Add(1)
	cp.rep.start(layoutCountAndBytes)
	go cp.collectErrors()

	if cp.stdin != nil {
		// Upload stdin to S3
		cp.copyStdinToS3()
	} else if cp.stdout != nil {
		// Download from S3 to stdout
		cp.copyS3ToStdout()
	} else if cp.tar != nil {
		// Download from S3 into a tar archive, a file or an S3 object
		cp.copyS3ToTar()
	} else if cp.source.Scheme == "s3" && cp.dest.Scheme == "s3" {
		// S3 to S3
		cp.copyS3ToS3()
	} else if cp.source.Scheme != "s3" {
		// Upload to S3
		cp.copyFileToS3()
	} else {
		// Download from S3
		cp.copyS3ToFile()
	}

	cp.wg.Wait()
	cp.ewg.Wait()
	return cp.finish(cp.srcLister)
}

// finish reports the listers' failures with the others, ends the report and returns the copy's error: the list of
// failures, or nil.
func (cp *BucketCopier) finish(listers ...*BucketLister) error {
	cp.linkNotes()
	if note := cp.repeats.note(); note != "" {
		cp.rep.note(note)
	}
	for _, l := range listers {
		if note := l.filteredOutNote(); note != "" {
			cp.rep.note(note)
		}
	}
	for _, le := range listingErrors(listers...) {
		cp.errorList.errorList = append(cp.errorList.errorList, le)
		cp.rep.failed(le)
	}
	cp.totals.Wait()
	cp.rep.finish()
	if len(cp.errorList.errorList) > 0 {
		return cp.errorList
	}
	return nil
}

// destinationSession returns the session for the destination bucket's client: a new one for destProfile if given,
// else sess. accelerate (--accelerate) applies to this session only, never to the source's: requests to the accelerate
// endpoint fail for a bucket without Transfer Acceleration, and only uploads gain from it (sethkor/s3kor#38). It is
// also left off when sourceIsS3 and there is no destProfile: that copy runs server-side through the source's client,
// so the destination's client is only used to check the bucket. A destProfile session takes neither
// --custom-endpoint-url nor --region: its endpoint, if any, is the profile's own (endpoint_url, or its services
// section), used path-style, and its region the profile's, else customEndpointRegion when it has an endpoint. It
// takes --request-payer and --no-verify-ssl from sess, but not --no-sign-request: it signs with destProfile's
// credentials, so a public bucket can be copied into one of your own.
func destinationSession(sess *awsSession, destProfile string, accelerate bool, sourceIsS3 bool) (*awsSession, error) {
	if destProfile != "" {
		opts := append([]func(*config.LoadOptions) error{withRetries(), withSDKLog(), config.WithSharedConfigProfile(destProfile)},
			accessLoadOptions(sess.insecure, false)...)
		cfg, err := config.LoadDefaultConfig(context.Background(), opts...)
		if err != nil {
			return nil, err
		}
		trackCredentials(&cfg, "--dest-profile", destProfile)
		destSess := &awsSession{cfg: cfg, accelerate: accelerate, requestPayer: sess.requestPayer, insecure: sess.insecure,
			bandwidth: sess.bandwidth}
		withEndpointRegion(destSess)
		return destSess, checkAccelerate(destSess)
	}
	if accelerate && !sourceIsS3 {
		accelerated := *sess
		accelerated.accelerate = true
		return &accelerated, checkAccelerate(&accelerated)
	}
	return sess, nil
}

// accelerateIgnored reports whether --accelerate does nothing for this copy: a download, or an S3 to S3 copy with
// the same credentials, which runs server-side (destinationSession).
func accelerateIgnored(sourceIsS3, destIsS3 bool, destProfile string) bool {
	return !destIsS3 || (sourceIsS3 && destProfile == "")
}

// checkAccelerate refuses --accelerate with a custom endpoint: Transfer Acceleration is AWS's own endpoint, and
// aws-sdk-go-v2 refuses it with the path-style addressing a custom endpoint uses.
func checkAccelerate(sess *awsSession) error {
	if sess.accelerate && sess.hasCustomEndpoint() {
		return errors.New("--accelerate can't be used with a custom endpoint (--custom-endpoint-url, or the profile's endpoint_url)")
	}
	return nil
}

// NewBucketCopier creates a new BucketCopier struct initialized with all variables needed to copy srcObjects in and out of
// a bucket
func NewBucketCopier(detectRegion bool, source string, dest string, threads int, rep reporter, sess *awsSession, template transfermanager.UploadObjectInput, destProfile string, recursive bool, accelerate bool, opts ...copierOption) (*BucketCopier, error) {

	sourceURL, err := parseLocation(source) // - is a local path to it: withStreams makes it stdin or stdout
	if err != nil {
		return nil, err
	}

	destURL, err := parseLocation(dest)
	if err != nil {
		return nil, err
	}

	if sourceURL.Scheme != "s3" && destURL.Scheme != "s3" {
		return nil, errors.New("usage: aws s3 cp <LocalPath> <S3Uri> or <S3Uri> <LocalPath> or <S3Uri> <S3Uri>")

	}

	template.Bucket = aws.String(destURL.Host)
	if rep == nil {
		rep = silentReporter{}
	}

	if limit := openFileLimit(); capConcurrent(threads, limit) < threads {
		capped := capConcurrent(threads, limit)
		rep.note(fmt.Sprintf("--concurrent %d is near the open file limit (%d): using %d", threads, limit, capped))
		threads = capped
	}

	cp := &BucketCopier{
		source:    *sourceURL,
		dest:      *destURL,
		recursive: recursive,
		rep:       rep,
		threads:   make(semaphore, threads),
		sizeChan:  make(chan objectCounter, threads),
		wg:        sync.WaitGroup{},
		template:  template,
		errors:    make(chan copyError, threads),
	}
	for _, opt := range opts {
		if err := opt(cp); err != nil {
			return nil, err
		}
	}
	if sess.bandwidth != nil {
		if sourceURL.Scheme == "s3" && destURL.Scheme == "s3" && destProfile == "" && !cp.tarUpload {
			rep.note("--max-bandwidth has no effect here: this copy runs inside AWS, not over your link")
			sess = sess.unlimited()
		} else {
			cp.bandwidth = sess.bandwidth
			threads = sess.bandwidth.copies(threads)
			cp.threads = make(semaphore, threads)
		}
	}
	if cp.sel, err = resolveSelection(&cp.source, cp.selectFlags, recursive); err != nil {
		return nil, err
	}
	if err = literalDest(&cp.dest, cp.selectFlags); err != nil {
		return nil, err
	}
	// A stream (- or cat) is one object: a pattern or a filter would choose among several. A - is never an S3 URI,
	// so it is never read as a pattern itself.
	if cp.streams && (source == stdio || dest == stdio) && cp.sel != nil {
		if cp.sel.hasPattern() {
			return nil, errors.New("- is one stream, of one object: it takes no wildcards (give --raw if * or ? " +
				"are part of the key)")
		}
		return nil, errors.New("- is one stream, of one object: --include, --exclude, the size and date filters, " +
			"--start-after and --stop-at have no use with it")
	}

	cp.flagTemplate = cp.template
	if cp.dest.Scheme == "s3" && isDirectoryBucket(cp.dest.Host) {
		if err = directoryBucketTemplate(&cp.template, cp.dest.Host, cp.given); err != nil {
			return nil, err
		}
	}

	//check to see if we are using an s3kor optimization class, we need some special handling now and later
	switch class := string(cp.template.StorageClass); class {
	case StorageClassOptimizeIA, StorageClassOptimizeGlacier, StorageClassOptimizeDeepArchive:
		cp.optimize = &class
		cp.template.StorageClass = tmtypes.StorageClassStandard
	}

	if cp.streams && source == stdio {
		cp.stdin = os.Stdin
	} else if cp.source.Scheme != "s3" {
		_, err = cp.checkPath(cp.source.Path)

		if err != nil {
			return nil, err
		}
		// aws s3 cp refuses a directory without --recursive too; s3kor once copied nothing and exited 0. Stat, not
		// checkPath's Lstat, so a symlink to a directory is refused the same way.
		if info, statErr := os.Stat(cp.source.Path); statErr == nil && info.IsDir() && !recursive {
			return nil, fmt.Errorf("%s is a directory: add -r (--recursive) to copy it", source)
		}
	}

	// A single source without -r names its own destination or goes into it (see BucketCopier.single). Not for a
	// stream: stdin's key is the destination's (copyStdinToS3), and stdout has no name.
	cp.single, cp.toName = singleCopy(cp.source, cp.dest, recursive || cp.sel.hasPattern() ||
		(cp.streams && (source == stdio || dest == stdio)))

	// A recursive copy from S3 creates a missing local destination folder when it starts (copyS3ToFile), and a single
	// object's download makes the file it names (toName).
	if cp.streams && dest == stdio {
		cp.stdout = os.Stdout
	} else if cp.dest.Scheme != "s3" && (!recursive || cp.source.Scheme != "s3") && (!cp.toName || cp.source.Scheme != "s3") {
		_, err = cp.checkPath(cp.dest.Path)

		if err != nil {
			return nil, err
		}
	}

	// Each bucket is checked in its own goroutine, so each gets its own error: a shared one is a data race and can
	// lose the error of the bucket that failed.
	var destSvc *s3.Client
	var destSess *awsSession
	var srcErr, destErr error
	var wg sync.WaitGroup
	if sourceURL.Scheme == "s3" {
		wg.Add(1)
		go func() {
			defer wg.Done() // after the results are assigned, so wg.Wait() sees them
			cp.svc, srcErr = checkBucket(sess, detectRegion, cp.source.Host)
		}()
	}

	// --tar to S3 uploads what it reads, as a local source's copy does.
	fromS3 := sourceURL.Scheme == "s3" && !cp.tarUpload
	if accelerate && accelerateIgnored(fromS3, destURL.Scheme == "s3", destProfile) {
		why := "it speeds up uploads to the destination bucket only, not downloads"
		if destURL.Scheme == "s3" {
			why = "an S3 to S3 copy without --dest-profile runs inside AWS"
		}
		rep.note("--accelerate has no effect here: " + why)
	}

	if destURL.Scheme == "s3" {
		destSess, err = destinationSession(sess, destProfile, accelerate, fromS3)
		if err != nil {
			wg.Wait() // let the source bucket check finish before returning
			return nil, fmt.Errorf("--dest-profile %s: %w", destProfile, err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			destSvc, destErr = checkBucket(destSess, detectRegion, cp.dest.Host)
		}()
	}

	wg.Wait()
	if srcErr != nil {
		return nil, srcErr
	}
	if destErr != nil {
		return nil, destErr
	}

	if cp.svc == nil {
		cp.svc = destSvc
	}

	// Every request about the destination goes to the destination bucket's own client, in its Region: a copy is
	// sent to the destination's Region, wherever the source is (sethkor/s3kor#196). With the same credentials, the
	// two clients differ only in Region, and the copy still runs server-side.
	if cp.dest.Scheme == "s3" {
		cp.uploadManager = newTransferManager(destSvc, cp.sizes, cp.putOptions)
		cp.destSvc = destSvc
		cp.destFlags = destSess.rerunFlags(destSvc)
		cp.serverSide = cp.source.Scheme == "s3" && destProfile == ""
	}

	if cp.source.Scheme == "s3" {
		cp.downloadManager = newTransferManager(cp.svc, cp.sizes)
		cp.downloadParts = newPartSemaphore(cp.sizes.downloadPartsFor(threads))
		cp.srcLister = NewBucketListerWithSvc(cp.source, cp.sel, false, threads, cp.svc)
		cp.srcObjects = make(chan []types.Object, threads)
		cp.srcLister.objects = cp.srcObjects
		cp.srcLister.threads = threads
		cp.srcLister.serial = cp.serialListing
		cp.srcLister.sizeChan = cp.sizeChan
		if cp.toName {
			// Copied to one name, so only the key itself, not the others it prefixes (x.txt.bak too would overwrite it).
			cp.srcLister.onlyKey = strings.TrimPrefix(cp.source.Path, "/") // as the lister and mv take the key
		}
	} else {
		cp.largeUploads = make(semaphore, cp.sizes.largeUploadsFor(threads))
		cp.smallUploads = newPartSemaphore(smallUploadSlotsTotal)
		cp.files = make(chan fileJob, bigChanSize)
		cp.fileCounter = make(chan int64, threads*2)
	}

	cp.ewg.Add(1)
	return cp, nil
}
