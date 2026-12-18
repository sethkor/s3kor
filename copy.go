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
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/vbauerster/mpb/v5"
	"github.com/vbauerster/mpb/v5/decor"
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

// The different type of progress bars.  We have one for counting files and another for counting sizes
type copyPb struct {
	count    *mpb.Bar
	fileSize *mpb.Bar
}

// BucketCopier stores everything we need to copy srcObjects to or from a bucket
type BucketCopier struct {
	source          url.URL
	dest            url.URL
	recursive       bool
	quiet           bool
	uploadManager   *transfermanager.Client
	downloadManager *transfermanager.Client
	svc             *s3.Client
	destSvc         *s3.Client
	bars            copyPb
	wg              sync.WaitGroup
	ewg             sync.WaitGroup
	files           chan fileJob
	fileCounter     chan int64
	//versions is not impleented yet
	//versions        chan []types.ObjectIdentifier
	srcObjects chan []types.Object
	sizeChan   chan objectCounter
	threads    semaphore
	// downloadParts bounds the parts of large-object downloads in flight (downloadPartsFor).
	downloadParts *partSemaphore
	template      transfermanager.UploadObjectInput
	optimize      *string
	srcLister     *BucketLister
	errors        chan copyError
	errorList     copyErrorList

	// largeUploads bounds the uploads of files over one part in flight (largeUploadsFor).
	largeUploads semaphore
}

// collectErrors processes any any errors passed via the error channel
// and stores them in the errorList
func (cp *BucketCopier) collectErrors() {
	defer cp.ewg.Done()
	for err := range cp.errors {
		cp.errorList.errorList = append(cp.errorList.errorList, err)
		//fmt.Println("ERROR: " + err.Error())
	}
}

func (cp *BucketCopier) updateBars(count int64, size int64, timeSince time.Duration) {
	if !cp.quiet {

		cp.bars.count.IncrInt64(count)
		if cp.bars.fileSize != nil {
			cp.bars.fileSize.IncrInt64(size)
		}
	}
}

func (cp *BucketCopier) optimizeStorageClass(size int64) string {
	return optimizedStorageClass(*cp.optimize, size)
}

// optimizedStorageClass maps one of the s3kor optimisation classes and an object size to a real S3 storage class.
func optimizedStorageClass(class string, size int64) string {
	switch class {
	case StorageClassOptimizeIA:
		if size > StorageClassOptimizeIASize {
			return string(types.StorageClassStandardIa)
		}
	case StorageClassOptimizeGlacier:
		if size > StorageClassOptimizeGlacierSize {
			return string(types.StorageClassGlacier)
		}
	case StorageClassOptimizeDeepArchive:
		if size > StorageClassOptimizeDeepArchiveSize {
			return string(types.StorageClassDeepArchive)
		}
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
	if !cp.recursive || file.path == "" {
		return cp.source.Path, joinKey(cp.dest.Path, filepath.Base(cp.source.Path))
	}
	return filepath.Join(cp.source.Path, file.path), joinKey(cp.dest.Path, filepath.ToSlash(file.path))
}

// s3DestKey gives the destination key for a source object's key in an S3 to S3 copy or sync, with or without
// --dest-profile (sethkor/s3kor#56). A source ending in "/" copies what is under it, as does a source with no path at
// all (s3://bucket); any other source path keeps its prefix under the destination. The key has no leading "/" and no
// "//" where the parts join (aws-sdk-go v1 removed those from the request path; v2 sends the key as it is).
func (cp *BucketCopier) s3DestKey(key string) string {
	if strings.HasSuffix(cp.source.Path, "/") {
		key = key[len(cp.source.Path)-1:]
	}
	return joinKey(cp.dest.Path, key)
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

	local, key := cp.uploadPaths(file)
	f, err := os.Open(local)
	if err != nil {
		logger.Debugf("failed to open file %q, %v", file.path, err)
		cp.errors <- copyError{error: err}
	} else {
		// Upload the file to S3.
		input := cp.template
		input.Key = aws.String(key)
		input.Body = f

		if cp.optimize != nil {
			input.StorageClass = tmtypes.StorageClass(cp.optimizeStorageClass(file.info.Size()))
		}
		_, err = cp.uploadManager.UploadObject(context.Background(), &input)

		if err != nil {
			cp.errors <- copyError{
				error:  err,
				upload: &input,
			}
		}
		err = f.Close()
		if err != nil {
			cp.errors <- copyError{
				error: err,
			}
			return
		}
	}
}

// uploadFile returns the function that uploads one file. Its caller (uploader) holds a --concurrent thread for it
// and, for a large file (isLargeUpload), one of cp.largeUploads; it gives back that one, then the thread.
func (cp *BucketCopier) uploadFile() func(file fileJob) {

	return func(file fileJob) {
		defer cp.threads.release(1) // deferred first, so given back last
		if isLargeUpload(file.info.Size()) {
			defer cp.largeUploads.release(1)
		}
		start := time.Now()
		cp.copyFile(file) // the walk sends regular files only
		cp.updateBars(1, file.info.Size(), time.Since(start))
	}
}

func (cp *BucketCopier) processFiles() {
	defer cp.wg.Done()

	u := cp.newUploader()
	for file := range cp.files {
		u.start(file)
	}
	u.wait() // don't continue until every upload has ended
	close(cp.errors)

}

// uploadPartBuffers is how many part-sized (5 MiB) buffers an upload of a file over transferPartSize holds while in
// flight, whatever the file's size: the transfer manager reads the first part into a buffer of its own, then fills a
// pool of transferConcurrency+1 part buffers for the rest (feature/s3/transfermanager's UploadObject). About 35 MiB.
const uploadPartBuffers = transferConcurrency + 2

// maxLargeUploads is the ceiling on uploads of files over transferPartSize in flight at once: 28, whose part buffers
// come to 196 (980 MiB) at most, as many as large downloads may hold (maxDownloadParts). Without it each such upload
// --concurrent allowed held its own, about 9 GB at -c 256. A file of up to 5 MiB is one PutObject, holding a buffer
// of its size, and takes none.
const maxLargeUploads = maxDownloadParts / uploadPartBuffers

// largeUploadsFor is how many uploads of files over one part may be in flight at once with threads files in flight:
// threads, up to maxLargeUploads, and at least 1.
func largeUploadsFor(threads int) int {
	return max(1, min(threads, maxLargeUploads))
}

// isLargeUpload reports whether a file of size bytes uploads through the transfer manager in parts
// (MultipartUploadThreshold is transferPartSize+1), holding uploadPartBuffers, rather than with one PutObject.
func isLargeUpload(size int64) bool {
	return size > transferPartSize
}

// uploader starts uploads as downloader starts downloads: a small file takes a --concurrent thread and starts at
// once; a large one goes into a queue that one goroutine works through in order, taking one of cp.largeUploads, then
// a thread, then starting the upload, which gives back both, the thread last. Nothing that holds a thread waits for
// cp.largeUploads, so the two can't deadlock, small files never wait behind large ones, and a large file waiting
// for its turn holds no thread, goroutine or open file.
type uploader struct {
	cp         *BucketCopier
	upload     func(fileJob)
	large      chan fileJob
	dispatched chan struct{} // closed once every queued large file has started
}

func (cp *BucketCopier) newUploader() *uploader {
	u := &uploader{
		cp:         cp,
		upload:     cp.uploadFile(),
		large:      make(chan fileJob, largeQueueSize),
		dispatched: make(chan struct{}),
	}
	go func() {
		defer close(u.dispatched)
		for file := range u.large {
			cp.largeUploads.acquire(1)
			cp.threads.acquire(1)
			go u.upload(file)
		}
	}()
	return u
}

// start starts file's upload. It waits for a thread (a small file) or for room in the queue (a large one), not for
// the upload. Not safe after wait.
func (u *uploader) start(file fileJob) {
	if isLargeUpload(file.info.Size()) {
		u.large <- file
		return
	}
	u.cp.threads.acquire(1)
	go u.upload(file)
}

// wait waits until every upload started has ended.
func (u *uploader) wait() {
	close(u.large)
	<-u.dispatched
	u.cp.threads.acquire(cap(u.cp.threads))
}

// ignoreCompleteUntilListed stops the bars completing before their final total is known. mpb v5's IncrInt64 completes a
// bar once current >= total unless SetTotal(n, false) has turned that off, and a download can finish before the
// listing's first SetTotal: the bar then completed at 0 and dropped every later increment
// (https://github.com/sethkor/s3kor/issues/89). copy and sync complete the bars with SetTotal(n, true) at the end.
func (pb copyPb) ignoreCompleteUntilListed() {
	pb.count.SetTotal(0, false)
	if pb.fileSize != nil {
		pb.fileSize.SetTotal(0, false)
	}
}

func (pb copyPb) updateBar(fileSize <-chan int64) {
	var fileCount int64
	var fileSizeTotal int64

	for size := range fileSize {
		fileCount++
		fileSizeTotal += size
		pb.count.SetTotal(fileCount, false)
		if pb.fileSize != nil {
			pb.fileSize.SetTotal(fileSizeTotal, false)
		}
	}

}

func (pb copyPb) updateBarListObjects(fileSize <-chan objectCounter) {
	var fileCount int64
	var fileSizeTotal int64

	for size := range fileSize {
		fileCount += int64(size.count)
		fileSizeTotal += size.size
		pb.count.SetTotal(fileCount, false)
		if pb.fileSize != nil {
			pb.fileSize.SetTotal(fileSizeTotal, false)
		}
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
		large := isLargeDownload(object)
		if large {
			defer cp.downloadParts.release(downloadPartSlots(aws.ToInt64(object.Size)))
		}
		start := time.Now()
		theFilePath, err := localPath(cp.dest.Path, aws.ToString(object.Key))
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
		// A key ending in / is a folder marker (the S3 console's "Create folder"), not a file: make the folder, as an
		// empty one would be, rather than fail to create a file over it (sethkor/s3kor#73).
		if isFolderMarker(object) {
			if err := os.MkdirAll(theFilePath, 0o755); err != nil {
				cp.errors <- copyError{error: err}
				return
			}
			cp.updateBars(1, 0, time.Since(start))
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

		theFile, err := os.Create(theFilePath)
		if err != nil {
			cp.errors <- copyError{error: err}
			return
		}

		downloadInput := transfermanager.DownloadObjectInput{
			Bucket:   aws.String(cp.source.Host),
			Key:      object.Key,
			WriterAt: theFile,
		}

		var size int64
		if large {
			size, err = cp.downloadLarge(&downloadInput)
		} else {
			size, err = downloadWhole(context.Background(), cp.svc, cp.source.Host, key, theFile)
		}
		if err != nil {
			_ = theFile.Close() // or every failed download holds a file descriptor until s3kor exits
			cp.errors <- copyError{
				error:    err,
				download: &downloadInput,
			}
			return
		}

		cp.updateBars(1, size, time.Since(start))

		err = theFile.Close()
		if err != nil {
			cp.errors <- copyError{error: err}
			return
		}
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

// maxDownloadParts is the ceiling on the parts that large-object downloads (over transferPartSize, through the
// transfer manager) hold in flight at once, across all of them: each part in flight takes a part-sized (5 MiB) buffer
// from the transfer manager's pool, about 12 MiB per object in an offline test, so --concurrent 200 on a bucket of
// large objects held about 2.5 GB (https://github.com/sethkor/s3kor/issues/87). 200 parts is 1,000 MiB of part
// buffers in use at most (plus the pool's idle ones), and about 300 to 500 MiB of heap in practice: the figures above
// TestCopyS3ToFileLargeObjectsMemoryBounded (memory_test.go), 182 to 308 MiB for 120 parts in flight, are about 1.5
// to 2.5 MiB per part.
const maxDownloadParts = 200

// downloadPartsFor is how many parts large-object downloads may hold in flight at once with threads objects in
// flight: as many as threads large objects would use, transferConcurrency each, up to maxDownloadParts. So -c 8 gives
// 40, and -c 40 or more, the default 256 included, gives 200: 40 objects of five or more parts at once (over 20 MiB),
// more of smaller ones. Never below transferConcurrency, so one download's downloadPartSlots always fit. A download takes its
// slots before it creates its file. --concurrent still bounds the objects in flight, small ones included.
func downloadPartsFor(threads int) int {
	return max(transferConcurrency, min(transferConcurrency*threads, maxDownloadParts))
}

// downloadPartSlots is how many of cp.downloadParts' slots a download of a size-byte object takes: its parts, at most the
// transfer manager's transferConcurrency. An unknown size (0: the listing gave none) takes the most.
func downloadPartSlots(size int64) int {
	if size <= 0 {
		return transferConcurrency
	}
	return int(min((size+transferPartSize-1)/transferPartSize, transferConcurrency))
}

// downloadLarge downloads an object over one part through the transfer manager and returns its size. The caller
// holds the object's downloadPartSlots of cp.downloadParts while it runs.
func (cp *BucketCopier) downloadLarge(in *transfermanager.DownloadObjectInput) (int64, error) {
	out, err := cp.downloadManager.DownloadObject(context.Background(), in)
	if err != nil {
		return 0, err
	}
	return aws.ToInt64(out.ContentLength), nil
}

// downloadWhole downloads a whole object into f with getWhole, streamed through io.Copy's 32 KiB buffer, and returns
// its size. A retried read starts the file again.
func downloadWhole(ctx context.Context, svc *s3.Client, bucket, key string, f *os.File) (int64, error) {
	n, _, err := getWhole(ctx, svc, bucket, key, nil, f, func() error {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		return f.Truncate(0)
	})
	return n, err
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

// isLargeDownload reports whether object downloads through the transfer manager in parts (over transferPartSize, or
// of unknown size), holding part slots, rather than with one GetObject.
func isLargeDownload(object types.Object) bool {
	return object.Size == nil || *object.Size > transferPartSize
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
			cp.downloadParts.acquire(downloadPartSlots(aws.ToInt64(object.Size)))
			cp.threads.acquire(1)
			go d.download(object)
		}
	}()
	return d
}

// start starts object's download. It waits for a thread (a small object) or for room in the queue (a large one), not
// for the download. Safe to call from several goroutines, but not after wait.
func (d *downloader) start(object types.Object) {
	if isLargeDownload(object) {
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
// encryption, the KMS key included. An s3kor optimize class is set per object instead (copyObjects).
func copyObjectTemplate(template transfermanager.UploadObjectInput, destBucket string) s3.CopyObjectInput {
	return s3.CopyObjectInput{
		ACL:                  types.ObjectCannedACL(template.ACL),
		Bucket:               aws.String(destBucket),
		ServerSideEncryption: types.ServerSideEncryption(template.ServerSideEncryption),
		SSEKMSKeyId:          template.SSEKMSKeyID,
		StorageClass:         types.StorageClass(template.StorageClass),
	}
}

func (cp *BucketCopier) copyObjects() func(object types.Object) {

	copyTemplate := copyObjectTemplate(cp.template, cp.dest.Host)
	cm := NewCopyerWithClient(cp.svc)

	return func(object types.Object) {
		defer cp.threads.release(1)
		start := time.Now()
		copyInput := copyTemplate
		key := aws.ToString(object.Key)
		size := aws.ToInt64(object.Size)

		copyInput.CopySource = aws.String(url.QueryEscape(cp.source.Host + "/" + key))
		copyInput.CopySourceIfMatch = object.ETag // the listed version, whose size chose CopyObject or multipart
		copyInput.Key = aws.String(cp.s3DestKey(key))

		if cp.optimize != nil {
			copyInput.StorageClass = types.StorageClass(cp.optimizeStorageClass(size))
		}

		if size <= MaxCopyPartSize {

			// The uploader's client: the destination's, which is the source's for a server-side copy.
			_, err := cp.destSvc.CopyObject(context.Background(), &copyInput)

			if err != nil {
				cp.errors <- copyError{
					error: err,
					copy:  &copyInput,
				}
				return
			}

		} else {

			cmi := MultiCopyInput{
				Input:  &copyInput,
				Bucket: aws.String(cp.source.Host),
				Key:    aws.String(key),
			}

			_, err := cm.Copy(&cmi)

			if err != nil {
				cp.errors <- copyError{
					error: err,
					multi: &cmi,
				}
				return
			}
		}

		cp.updateBars(1, size, time.Since(start))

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

// counterWidth is the counters' fixed width, so the two bars line up. It isn't mpb's DSyncWidth: v5 starts a goroutine
// per synced column on every render, and one that misses its bar's width waits forever, so a long copy gathered
// thousands of them (https://github.com/sethkor/s3kor/issues/85).
var counterWidth = decor.WC{W: 24}

func (cp *BucketCopier) setupBars(opts ...mpb.ContainerOption) *mpb.Progress {
	progress := mpb.New(append([]mpb.ContainerOption{mpb.WithWaitGroup(&cp.wg)}, opts...)...)

	cp.bars.count = progress.AddBar(0,
		mpb.PrependDecorators(
			// simple name decorator
			decor.Name("Files", decor.WC{W: 6}),
			decor.CountersNoUnit(" %d / %d", counterWidth),
		),
		mpb.AppendDecorators(
			// replace empty decorator with "done" message, OnComplete event
			decor.OnComplete(
				// Empty decorator
				decor.Name(""), "Done!",
			),
		),
	)

	cp.bars.fileSize = progress.AddBar(0,
		mpb.PrependDecorators(
			decor.Name("Size ", decor.WC{W: 6}),
			decor.Counters(decor.UnitKB, "% .1f / % .1f", counterWidth),
		),
		mpb.AppendDecorators(
			decor.Percentage(),
			decor.Name(" "),
			decor.AverageSpeed(decor.UnitKB, "% .1f"),
			decor.OnComplete(
				// Empty decorator
				decor.Name(""), " Done!",
			),
		),
	)

	cp.bars.ignoreCompleteUntilListed()

	return progress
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

func (cp *BucketCopier) copyS3ToS3(progress *mpb.Progress) {
	if !cp.quiet {
		go cp.bars.updateBarListObjects(cp.srcLister.sizeChan)
	}
	// List Objects
	go listObjectsReported(cp.srcLister, true, "source")

	//check to see if src and dest bucket are using the same credentials
	if cp.destSvc == cp.svc {
		cp.threads = make(semaphore, serverSideCopies(cp.srcLister.threads))
		cp.copyAllObjects()
	} else {
		rp := newRemoteCopier(cp, progress)
		rp.remoteCopy()
	}
}

func (cp *BucketCopier) copyFileToS3() {
	_, err := cp.checkPath(cp.source.Path)

	if err != nil {
		cp.errors <- copyError{error: err}
		close(cp.errors)
		cp.wg.Done() // copy() added one whatever --quiet is, so it's done here too, or copy() waits forever
		return
	}

	if cp.recursive {

		if !cp.quiet {
			go walkFiles(cp.source.Path, cp.files, cp.fileCounter, cp.errors)
			go cp.bars.updateBar(cp.fileCounter)

		} else {
			go walkFilesQuiet(cp.source.Path, cp.files, cp.errors)
		}
		cp.processFiles()

	} else {
		// A single file: NewBucketCopier refuses a directory without -r.
		info, err := os.Lstat(cp.source.Path)
		if err != nil {
			cp.errors <- copyError{error: err}
		} else {
			cp.copyFile(fileJob{
				path: cp.source.Path,
				info: info,
			})
		}

		if !cp.quiet {
			cp.bars.count.SetTotal(1, true)
			if cp.bars.fileSize != nil && info != nil {
				cp.bars.fileSize.SetTotal(info.Size(), true)
			}
		}
		close(cp.errors)
		cp.wg.Done() // copy() added one whatever --quiet is

	}
}

func (cp *BucketCopier) copyS3ToFile() {
	var err error
	if cp.recursive {
		// Like aws s3 cp --recursive, a local destination folder that doesn't exist yet is created (sethkor/s3kor#73).
		err = os.MkdirAll(cp.dest.Path, 0o755)
	} else {
		_, err = cp.checkPath(cp.dest.Path)
	}

	if err != nil {
		cp.errors <- copyError{error: err}
		close(cp.errors)
		cp.wg.Done() // as copyFileToS3: balance copy()'s Add, or copy() waits forever
		return
	}

	withSize := false

	if !cp.quiet {
		withSize = true
		go cp.bars.updateBarListObjects(cp.srcLister.sizeChan)
	} else {
		close(cp.sizeChan)
	}
	// List Objects
	go listObjectsReported(cp.srcLister, withSize, "source")
	cp.downloadAllObjects()
	cp.ewg.Wait()
}

func (cp *BucketCopier) copy() error {

	var progress *mpb.Progress
	cp.wg.Add(1)

	if !cp.quiet {
		progress = cp.setupBars()
	}

	var err error

	go cp.collectErrors()

	if cp.source.Scheme == "s3" && cp.dest.Scheme == "s3" {
		// S3 to S3
		cp.copyS3ToS3(progress)
	} else if cp.source.Scheme != "s3" {
		// Upload to S3
		cp.copyFileToS3()
	} else {
		// Download from S3
		cp.copyS3ToFile()
	}

	cp.wg.Wait()

	if progress != nil {

		if !cp.quiet {
			cp.bars.count.SetTotal(cp.bars.count.Current(), true)
			if cp.bars.fileSize != nil {
				cp.bars.fileSize.SetTotal(cp.bars.fileSize.Current(), true)
			}
		}
		progress.Wait()
	}

	cp.ewg.Wait()
	cp.errorList.errorList = append(cp.errorList.errorList, listingErrors(cp.srcLister)...)
	if len(cp.errorList.errorList) > 0 {
		err = cp.errorList
	}
	return err
}

// destinationSession returns the session for the destination bucket's client: a new one for destProfile if given,
// else sess. accelerate (--accelerate) applies to this session only, never to the source's: requests to the accelerate
// endpoint fail for a bucket without Transfer Acceleration, and only uploads gain from it (sethkor/s3kor#38). It is
// also left off when sourceIsS3 and there is no destProfile: that copy runs server-side through the source's client,
// so the destination's client is only used to check the bucket. A destProfile session takes neither
// --custom-endpoint-url nor --region: its endpoint, if any, is the profile's own (endpoint_url, or its services
// section), used path-style, and its region the profile's, else customEndpointRegion when it has an endpoint.
func destinationSession(sess *awsSession, destProfile string, accelerate bool, sourceIsS3 bool) (*awsSession, error) {
	if destProfile != "" {
		cfg, err := config.LoadDefaultConfig(context.Background(),
			withRetries(),
			config.WithSharedConfigProfile(destProfile),
		)
		if err != nil {
			return nil, err
		}
		destSess := &awsSession{cfg: cfg, accelerate: accelerate}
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
func NewBucketCopier(detectRegion bool, source string, dest string, threads int, quiet bool, sess *awsSession, template transfermanager.UploadObjectInput, destProfile string, recursive bool, accelerate bool) (*BucketCopier, error) {

	sourceURL, err := parseLocation(source)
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

	if limit := openFileLimit(); capConcurrent(threads, limit) < threads {
		capped := capConcurrent(threads, limit)
		if !quiet {
			fmt.Fprintf(os.Stderr, "s3kor: --concurrent %d is near the open file limit (%d): using %d\n", threads, limit, capped)
		}
		threads = capped
	}

	cp := &BucketCopier{
		source:    *sourceURL,
		dest:      *destURL,
		recursive: recursive,
		quiet:     quiet,
		threads:   make(semaphore, threads),
		sizeChan:  make(chan objectCounter, threads),
		wg:        sync.WaitGroup{},
		template:  template,
		errors:    make(chan copyError, threads),
	}

	//check to see if we are using an s3kor optimization class, we need some special handling now and later
	switch class := string(template.StorageClass); class {
	case StorageClassOptimizeIA, StorageClassOptimizeGlacier, StorageClassOptimizeDeepArchive:
		cp.optimize = &class
		cp.template.StorageClass = tmtypes.StorageClassStandard
	}

	if cp.source.Scheme != "s3" {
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

	// A recursive copy from S3 creates a missing local destination folder when it starts (copyS3ToFile).
	if cp.dest.Scheme != "s3" && (!recursive || cp.source.Scheme != "s3") {
		_, err = cp.checkPath(cp.dest.Path)

		if err != nil {
			return nil, err
		}
	}

	// Each bucket is checked in its own goroutine, so each gets its own error: a shared one is a data race and can
	// lose the error of the bucket that failed.
	var destSvc *s3.Client
	var srcErr, destErr error
	var wg sync.WaitGroup
	if sourceURL.Scheme == "s3" {
		wg.Add(1)
		go func() {
			defer wg.Done() // after the results are assigned, so wg.Wait() sees them
			cp.svc, srcErr = checkBucket(sess, detectRegion, cp.source.Host)
		}()
	}

	if accelerate && !quiet && accelerateIgnored(sourceURL.Scheme == "s3", destURL.Scheme == "s3", destProfile) {
		why := "it speeds up uploads to the destination bucket only, not downloads"
		if destURL.Scheme == "s3" {
			why = "an S3 to S3 copy without --dest-profile runs inside AWS"
		}
		fmt.Fprintln(os.Stderr, "s3kor: --accelerate has no effect here:", why)
	}

	if destURL.Scheme == "s3" {
		destSess, err := destinationSession(sess, destProfile, accelerate, sourceURL.Scheme == "s3")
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

	if cp.dest.Scheme == "s3" {
		if destProfile != "" {
			cp.uploadManager = newTransferManager(destSvc)
			cp.destSvc = destSvc
		} else {
			cp.uploadManager = newTransferManager(cp.svc)
			cp.destSvc = cp.svc
		}
	}

	if cp.source.Scheme == "s3" {
		cp.downloadManager = newTransferManager(cp.svc)
		cp.downloadParts = newPartSemaphore(downloadPartsFor(threads))
		cp.srcLister, err = NewBucketListerWithSvc(source, false, threads, cp.svc)
		if err != nil {
			return nil, err
		}
		cp.srcObjects = make(chan []types.Object, threads)
		cp.srcLister.objects = cp.srcObjects
		cp.srcLister.threads = threads
		cp.srcLister.sizeChan = cp.sizeChan
	} else {
		cp.largeUploads = make(semaphore, largeUploadsFor(threads))
		cp.files = make(chan fileJob, bigChanSize)
		cp.fileCounter = make(chan int64, threads*2)
	}

	cp.ewg.Add(1)
	return cp, nil
}
