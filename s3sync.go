package main

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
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
}

// objDateSize stores mod time and sizes to use when checking if a file or object should by synced
type objDateSize struct {
	lastModified *time.Time
	size         *int64
}

// obj2Map takes the result of listing objects in S3 and places them into the destmap so that they can be compared
// with the source of the sync
func (sy *BucketSyncer) obj2Map(wg *sync.WaitGroup) {
	defer wg.Done()
	for objSlice := range sy.destObjects {
		for _, obj := range objSlice {
			sy.destMap[aws.ToString(obj.Key)] = objDateSize{obj.LastModified, obj.Size}
		}
	}
}

// file2Map takes the result of a file walk places them into the destmap so that they can be compared
// with the source of the sync
func (sy *BucketSyncer) file2Map(wg *sync.WaitGroup) {
	defer wg.Done()
	for file := range sy.files {
		modTime := file.info.ModTime()
		size := file.info.Size()
		// Keyed like the objects it is compared with: a download writes each key under the folder as it is, and
		// the walk gives the path relative to it, with \ on Windows (sethkor/s3kor#39).
		sy.destMap[filepath.ToSlash(file.path)] = objDateSize{&modTime, &size}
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

	if sy.destSvc == sy.svc {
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
			copyObj := true
			// The destination's key, prefix and all, as the copy writes it (sethkor/s3kor#39).
			destKey := sy.s3DestKey(aws.ToString(object.Key))
			sy.sawSource(destKey)
			if details, ok := sy.destMap[destKey]; ok {
				if details.lastModified.After(aws.ToTime(object.LastModified)) && *details.size == aws.ToInt64(object.Size) {
					copyObj = false
				}
			}
			if copyObj {
				sy.threads.acquire(1)
				if sy.destSvc == sy.svc {
					go copyObjectsFunc(object)
				} else {
					go rp.remoteCopyObject(object)
				}

			} else {
				sy.rep.done(objectEvent{op: opSkip, src: s3URI(sy.source.Host, aws.ToString(object.Key)), bytes: aws.ToInt64(object.Size)})
			}
		}
	}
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

	go walkFiles(sy.source.Path, sy.sel, sy.files, sy.fileCounter, sy.errors)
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
		copyFile := true
		_, key := sy.uploadPaths(file) // the key the upload writes, prefix and all (sethkor/s3kor#39)
		sy.sawSource(key)
		if details, ok := sy.destMap[key]; ok {
			if details.lastModified.After(file.info.ModTime()) && *details.size == file.info.Size() {
				copyFile = false
			}
		}
		if copyFile {
			u.start(file)
		} else {
			local, _ := sy.uploadPaths(file)
			sy.rep.done(objectEvent{op: opSkip, src: local, bytes: file.info.Size()})
		}
	}
	u.wait()
	close(sy.errors)
}

func (sy *BucketSyncer) syncObjToFile(wg *sync.WaitGroup, d *downloader) func(item []types.Object) {
	return func(item []types.Object) {
		defer wg.Done()

		for _, object := range item {
			if !sy.fileUpToDate(object) {
				d.start(object)
			} else {
				sy.rep.done(objectEvent{op: opSkip, src: s3URI(sy.source.Host, aws.ToString(object.Key)), bytes: aws.ToInt64(object.Size)})
			}
		}
	}
}

// fileUpToDate reports whether object needs no download: the local file is newer and the same size, or, for a folder
// marker, its folder already exists. The local walk lists only files, so a marker is never in destMap, and without the
// folder check every sync would make its folder again and count it as copied (sethkor/s3kor#76).
func (sy *BucketSyncer) fileUpToDate(object types.Object) bool {
	if isFolderMarker(object) {
		path, err := localPath(sy.dest.Path, aws.ToString(object.Key)) // as downloadObjects makes it
		if err != nil {
			return false // downloadObjects refuses it and reports it (sethkor/s3kor#77)
		}
		info, err := os.Stat(path)
		return err == nil && info.IsDir()
	}
	details, ok := sy.destMap[aws.ToString(object.Key)]
	return ok && details.lastModified.After(aws.ToTime(object.LastModified)) && *details.size == aws.ToInt64(object.Size)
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
// a bucket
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
