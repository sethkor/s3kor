package main

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// BucketSyncer stores everything we need to sync srcObjects to or from a bucket
type BucketSyncer struct {
	*BucketCopier // we reuse a lot of the BucketCopier structs and methods to get things done
	destObjects   chan []types.Object
	destLister    *BucketLister
	destMap       map[string]objDateSize //map where the key is the absolute path and the value is objDateSize

	// --delete (syncdelete.go): deleteExtra turns it on, maxDelete is --max-delete or -1 for no limit, and seen holds
	// what the source has, keyed as destMap is, so the rest of destMap can be deleted.
	deleteExtra bool
	maxDelete   int
	seen        map[string]struct{}
	// excludedAt holds destination keys or paths --delete keeps: S3 to local, those of source keys the selection
	// leaves out whose download path isn't the key (excludedSource), and in every direction those of source keys or
	// files the size and date filters leave out (attrOutSource). The listing and walk add to it in their own
	// goroutines, under excludedMu.
	excludedAt map[string]struct{}
	excludedMu sync.Mutex
	// linked holds, local to S3 with --delete, each symbolic link the walk found below the source folder: its
	// destination key, to the link's local path. --delete keeps that key and every key under it (linkedKept), as the
	// walk neither uploads nor follows a link (https://github.com/sethkor/s3kor/issues/146). The walk adds to it in
	// its own goroutines, under excludedMu.
	linked   map[string]string
	linkHits []linkHit // what deleteCandidates kept for linked, which linkedKept reports

	// How it decides what to copy (synccompare.go): mode, and with --checksum the checker that compares content.
	mode    compareMode
	checker *contentChecker

	// reportOnly is compare (compare.go): each source is reported as the same, differing or only in the source, and
	// nothing is copied.
	reportOnly bool
	// strict is compare --strict: with --checksum, a pair that can't be compared by content is a failure (exit 2),
	// not the same by size alone. uncomparable counts those failures, which don't stop compare reporting what only
	// the destination has: the source was listed in full.
	strict       bool
	uncomparable atomic.Int64
}

// objDateSize stores mod time and sizes to use when checking if a file or object should by synced. It holds values,
// not the SDK's *time.Time and *int64: each pointer kept its own small allocation live as long as the map, nearly
// doubling the map's memory, which grows with the destination's size (https://github.com/sethkor/s3kor/issues/211).
type objDateSize struct {
	modified int64 // Unix nanoseconds, from modifiedNanos
	size     int64
}

// newObjDateSize is the destination's entry for a modification time and a size.
func newObjDateSize(modified time.Time, size int64) objDateSize {
	return objDateSize{modifiedNanos(modified), size}
}

// modTime is the entry's modification time, the zero time if it had none. A time clamped by modifiedNanos comes back
// as the end of the range it was clamped to.
func (d objDateSize) modTime() time.Time {
	if d.modified == math.MinInt64 {
		return time.Time{}
	}
	return time.Unix(0, d.modified)
}

// The times UnixNano can give: about 1678 to 2262. Outside them it wraps.
var minNanoTime, maxNanoTime = time.Unix(0, math.MinInt64+1), time.Unix(0, math.MaxInt64)

// modifiedNanos is t in Unix nanoseconds. A missing time (zero) is older than any other, so it never skips a copy, and
// a time UnixNano can't hold is clamped to its range, so it keeps its order rather than wrapping: two such times
// compare equal, and an equal time copies.
func modifiedNanos(t time.Time) int64 {
	switch {
	case t.IsZero():
		return math.MinInt64
	case t.Before(minNanoTime):
		return math.MinInt64 + 1
	case t.After(maxNanoTime):
		return math.MaxInt64
	}
	return t.UnixNano()
}

// obj2Map takes the result of listing objects in S3 and places them into the destmap so that they can be compared
// with the source of the sync
func (sy *BucketSyncer) obj2Map(wg *sync.WaitGroup) {
	defer wg.Done()
	for objSlice := range sy.destObjects {
		for _, obj := range objSlice {
			sy.destMap[aws.ToString(obj.Key)] = newObjDateSize(aws.ToTime(obj.LastModified), aws.ToInt64(obj.Size))
		}
	}
}

// file2Map takes the result of a file walk places them into the destmap so that they can be compared
// with the source of the sync
func (sy *BucketSyncer) file2Map(wg *sync.WaitGroup) {
	defer wg.Done()
	for file := range sy.files {
		// Keyed like the objects it is compared with: a download writes each key under the folder as it is, and
		// the walk gives the path relative to it, with \ on Windows (sethkor/s3kor#39).
		sy.destMap[filepath.ToSlash(file.path)] = newObjDateSize(file.info.ModTime(), file.info.Size())
	}
}

func (sy *BucketSyncer) syncS3ToS3() {
	defer sy.wg.Done()

	// Start listing the destination bucket first thing.  drop the results into a map so we can compare later
	go listObjectsReported(sy.destLister, false, "destination")
	var wg sync.WaitGroup
	wg.Add(1)
	go sy.obj2Map(&wg)

	sy.reportTotals(func() { foundObjects(sy.rep, sy.srcLister.sizeChan) })

	//list the source objects now, these drive the UI
	go listObjectsReported(sy.srcLister, true, "source")

	copyObjectsFunc := sy.copyObjects()

	if sy.serverSide {
		sy.threads = make(semaphore, serverSideCopies(sy.srcLister.threads))
	}

	allThreads := cap(sy.threads)

	rp := newRemoteCopier(sy.BucketCopier)

	//wait here until the destination listing is complete
	wg.Wait()
	if sy.destListingFailed() {
		sy.srcLister.stop()       // nothing to compare against: stop listing the source (sethkor/s3kor#46)
		for range sy.srcObjects { // drain what was listed; the destination's failure is reported by sync()
		}
		sy.threads.acquire(allThreads)
		close(sy.errors)
		return
	}
	for item := range sy.srcObjects {
		for _, object := range item {
			key := aws.ToString(object.Key)
			// The destination's key, prefix and all, as the copy writes it (sethkor/s3kor#39).
			destKey := sy.s3DestKey(key)
			sy.sawSource(destKey)
			details, ok := sy.destMap[destKey]
			src := s3URI(sy.source.Host, key)
			sy.decide(ok, details, aws.ToTime(object.LastModified), aws.ToInt64(object.Size), src,
				func() string { return s3URI(sy.dest.Host, destKey) },
				func() (sameContent, string) {
					return compareObjects(sy.svc, sy.source.Host, key, sy.destSvc, sy.dest.Host, destKey)
				},
				func() {
					sy.threads.acquire(1)
					if sy.serverSide {
						go copyObjectsFunc(object)
					} else {
						go rp.remoteCopyObject(object)
					}
				},
				func() { sy.rep.done(objectEvent{op: opSkip, src: src, bytes: aws.ToInt64(object.Size)}) })
		}
	}
	sy.checker.wait()
	sy.threads.acquire(allThreads)
	close(sy.errors)
}

// destListingFailed reports whether the destination listing failed. Without it there is nothing to compare against,
// so sync transfers nothing rather than copying every object again.
func (sy *BucketSyncer) destListingFailed() bool {
	return sy.destLister.listError() != nil
}

func (sy *BucketSyncer) syncFileToS3() {
	defer sy.wg.Done()

	// Start listing the destination bucket first thing.  Drop the results into a map so we can compare later
	go listObjectsReported(sy.destLister, false, "destination")
	var wg sync.WaitGroup
	wg.Add(1)
	go sy.obj2Map(&wg)

	_, err := sy.checkPath(sy.source.Path)

	if err != nil {
		sy.errors <- copyError{error: err}
		close(sy.errors) // or sync() waits forever for the error collector
		return
	}

	var onLink func(string)
	// sync --delete only: compare (seen without deleteExtra) still reports a key under a link as only in the
	// destination, never as agreement. Recorded before the selection, so a link --exclude leaves out still keeps its
	// keys: what --delete can't see, it doesn't delete.
	if sy.deleteExtra {
		sy.linked = make(map[string]string)
		onLink = func(path string) {
			local, key := sy.uploadPaths(fileJob{path: path})
			sy.excludedMu.Lock()
			sy.linked[key] = local
			sy.excludedMu.Unlock()
		}
	}
	go walkFilesLinks(sy.source.Path, sy.sel, sy.files, sy.fileCounter, sy.errors, onLink)
	sy.reportTotals(func() { foundFiles(sy.rep, sy.fileCounter) })

	allThreads := cap(sy.threads)

	//wait here until the destination listing is complete
	wg.Wait()
	if sy.destListingFailed() {
		for range sy.files { // drain the walk, which may still report errors; the listing failure is reported by sync()
		}
		sy.threads.acquire(allThreads)
		close(sy.errors)
		return
	}
	u := sy.newUploader()
	for file := range sy.files {
		local, key := sy.uploadPaths(file) // the key the upload writes, prefix and all (sethkor/s3kor#39)
		sy.sawSource(key)
		details, ok := sy.destMap[key]
		sy.decide(ok, details, file.info.ModTime(), file.info.Size(), local,
			func() string { return s3URI(sy.dest.Host, key) },
			func() (sameContent, string) {
				return compareFileAndObject(sy.destSvc, local, file.info.Size(), sy.dest.Host, key)
			},
			func() { u.start(file) },
			func() { sy.rep.done(objectEvent{op: opSkip, src: local, bytes: file.info.Size()}) })
	}
	sy.checker.wait() // before u.wait: a comparison may still start an upload
	u.wait()
	close(sy.errors)
}

func (sy *BucketSyncer) syncObjToFile(wg *sync.WaitGroup, d *downloader) func(item []types.Object) {
	return func(item []types.Object) {
		defer wg.Done()

		for _, object := range item {
			key := aws.ToString(object.Key)
			src := s3URI(sy.source.Host, key)
			if sy.reportOnly {
				// compare: a key a download refuses is a failure, exit 2, not a key only in the source
				// (https://github.com/sethkor/s3kor/issues/219): one that would land outside the folder (localPath),
				// or one that doesn't end in a file name and isn't a folder marker (namesFile). Named by its URI, as
				// compare's other lines are.
				if _, err := localPath(sy.dest.Path, key); err != nil {
					sy.errors <- copyError{error: fmt.Errorf("%s: can't be compared, its key would put it outside %s",
						src, sy.dest.Path)}
					continue
				}
				if !isFolderMarker(object) && !namesFile(key) {
					sy.errors <- copyError{error: fmt.Errorf("%s: can't be compared, its key doesn't end in a file name", src)}
					continue
				}
			}
			skip := func() { sy.rep.done(objectEvent{op: opSkip, src: src, bytes: aws.ToInt64(object.Size)}) }
			if isFolderMarker(object) {
				upToDate := sy.markerUpToDate(object)
				if sy.reportOnly { // compare: the folder is there (the same) or not (only in the source)
					missing, there := sy.verdicts(upToDate, src, sy.downloadPath(key), 0, 0)
					if upToDate {
						there()
					} else {
						missing()
					}
					continue
				}
				if upToDate {
					skip()
				} else {
					d.start(object)
				}
				continue
			}
			details, ok := sy.destMap[key]
			sy.decide(ok, details, aws.ToTime(object.LastModified), aws.ToInt64(object.Size), src,
				func() string { return sy.downloadPath(key) },
				func() (sameContent, string) {
					path, err := localPath(sy.dest.Path, key)
					if err != nil {
						return contentDiffers, "" // downloadObjects refuses it and reports it (sethkor/s3kor#77)
					}
					return compareFileAndObject(sy.svc, path, details.size, sy.source.Host, key)
				},
				func() { d.start(object) }, skip)
		}
	}
}

// markerUpToDate reports whether a folder marker needs no download: its folder already exists, whatever the compare
// mode. The local walk lists only files, so a marker is never in destMap, and without the folder check every sync
// would make its folder again and count it as copied (sethkor/s3kor#76).
func (sy *BucketSyncer) markerUpToDate(object types.Object) bool {
	path, err := localPath(sy.dest.Path, aws.ToString(object.Key)) // as downloadObjects makes it
	if err != nil {
		return false // downloadObjects refuses it and reports it (sethkor/s3kor#77)
	}
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func (sy *BucketSyncer) syncS3ToFile() {
	defer sy.wg.Done()

	if _, err := os.Lstat(sy.dest.Path); sy.dryRun && os.IsNotExist(err) {
		close(sy.files) // a dry run doesn't make the folder (sync): there is nothing in it to compare with yet
	} else {
		if _, err := sy.checkPath(sy.dest.Path); err != nil {
			sy.errors <- copyError{error: err}
			close(sy.errors) // or sync() waits forever for the error collector
			return
		}
		go walkFilesQuiet(sy.dest.Path, sy.files, sy.errors)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go sy.file2Map(&wg)

	// List Objects
	go listObjectsReported(sy.srcLister, false, "source")

	d := sy.newDownloader()
	syncObjToFileFunc := sy.syncObjToFile(&wg, d)

	wg.Wait()

	for item := range sy.srcObjects {
		if sy.seen != nil {
			for _, object := range item {
				if rel, ok := sy.localRel(aws.ToString(object.Key)); ok {
					sy.sawSource(rel)
				}
			}
		}
		sy.rep.found(int64(len(item)), 0)
		wg.Add(1)
		go syncObjToFileFunc(item)
	}
	wg.Wait()
	sy.checker.wait() // before d.wait: a comparison may still start a download
	d.wait()
	close(sy.errors)

}

func (sy *BucketSyncer) sync() error {
	// Refused before anything is copied (exit 2), as a missing local source is.
	if err := sy.checkDelete(); err != nil {
		return asSetupError(err)
	}
	// Like aws s3 sync, a local destination folder that doesn't exist yet is created; not by a --dry-run.
	if sy.source.Scheme == "s3" && sy.dest.Scheme != "s3" && sy.dest.Path != "" && !sy.dryRun {
		if err := os.MkdirAll(sy.dest.Path, 0o755); err != nil {
			return asSetupError(err)
		}
	}

	sy.wg.Add(1)
	// A count only: the totals include objects already up to date, which transfer no bytes.
	sy.rep.start(layoutCount)
	go sy.collectErrors()

	if sy.source.Scheme == "s3" && sy.dest.Scheme == "s3" {
		//S3 to S3
		sy.syncS3ToS3()
	} else if sy.source.Scheme != "s3" {
		/// Sync to S3
		sy.syncFileToS3()
	} else {
		// Sync from S3
		sy.syncS3ToFile()
	}

	sy.wg.Wait()
	sy.ewg.Wait()
	if sy.deleteExtra {
		sy.deleteMissing() // after every copy has ended, and only if none failed
	}
	return sy.finish(sy.srcLister, sy.destLister)
}

// NewSync creates a new BucketSyncer struct initialized with all variables needed to sync files and objects in and out of
// a bucket. opts are cp's copierOptions (sync passes withTransferSizes, withObjectProps and others), passed on to
// NewBucketCopier as they are.
func NewSync(detectRegion bool, source string, dest string, threads int, rep reporter, sess *awsSession, template transfermanager.UploadObjectInput, destProfile string, accelerate bool, opts ...copierOption) (*BucketSyncer, error) {

	sy := &BucketSyncer{
		destMap: make(map[string]objDateSize),
	}

	sourceURL, err := parseLocation(source)
	if err != nil {
		return nil, err
	}
	destURL, err := parseLocation(dest)
	if err != nil {
		return nil, err
	}
	if sourceURL.Scheme != "s3" && destURL.Scheme != "s3" {
		return nil, errors.New("usage: s3kor sync <LocalPath> <S3Uri> or <S3Uri> <LocalPath> or <S3Uri> <S3Uri>")
	}

	// A missing local destination folder is made when the sync starts (sync), so a --dry-run makes none.

	sy.BucketCopier, err = NewBucketCopier(detectRegion, source, dest, threads, rep, sess, template, destProfile, true, accelerate, opts...)
	if err != nil {
		return nil, err
	}

	sy.files = make(chan fileJob, bigChanSize)

	// Some BucketCopier attributes not used for syncing We should zero them so the gc frees
	// them up

	//versions is not implemented yet
	//sy.versions = nil
	if sy.srcLister != nil {
		sy.srcLister.versions = nil
	}

	// Thee attributes are specific to a syncer
	if sy.dest.Scheme == "s3" {
		sy.destLister = NewBucketListerWithSvc(sy.dest, nil, false, threads, sy.destSvc) // all of it: deleteCandidates filters
		sy.destObjects = make(chan []types.Object, threads)
		sy.destLister.objects = sy.destObjects
	}
	return sy, nil
}
