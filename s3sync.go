package main

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/vbauerster/mpb/v5"
	"github.com/vbauerster/mpb/v5/decor"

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

	if !sy.quiet {

		go sy.bars.updateBarListObjects(sy.srcLister.sizeChan)
	}

	//list the source objects now, these drive the UI
	go listObjectsReported(sy.srcLister, true, "source")

	copyObjectsFunc := sy.copyObjects()

	if sy.destSvc == sy.svc {
		sy.threads = make(semaphore, serverSideCopies(sy.srcLister.threads))
	}

	allThreads := cap(sy.threads)

	rp := newRemoteCopier(sy.BucketCopier, nil)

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
			if details, ok := sy.destMap[sy.s3DestKey(aws.ToString(object.Key))]; ok {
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
				if !sy.quiet {
					sy.bars.count.Increment()
				}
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

	if !sy.quiet {
		go walkFiles(sy.source.Path, sy.files, sy.fileCounter, sy.errors)

		go sy.bars.updateBar(sy.fileCounter)

	} else {
		go walkFilesQuiet(sy.source.Path, sy.files, sy.errors)
	}

	uploadFileFunc := sy.uploadFile()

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
	for file := range sy.files {
		copyFile := true
		_, key := sy.uploadPaths(file) // the key the upload writes, prefix and all (sethkor/s3kor#39)
		if details, ok := sy.destMap[key]; ok {
			if details.lastModified.After(file.info.ModTime()) && *details.size == file.info.Size() {
				copyFile = false
			}
		}
		if copyFile {
			sy.threads.acquire(1)
			go uploadFileFunc(file)
		} else {
			if !sy.quiet {
				sy.bars.count.IncrInt64(1)
			}
		}

	}
	sy.threads.acquire(allThreads)
	close(sy.errors)
}

func (sy *BucketSyncer) syncObjToFile(wg *sync.WaitGroup) func(item []types.Object) {

	downloadFileFunc := sy.downloadObjects()

	return func(item []types.Object) {
		defer wg.Done()

		for _, object := range item {
			if !sy.fileUpToDate(object) {
				sy.threads.acquire(1)
				downloadFileFunc(object)
			} else {
				if !sy.quiet {
					sy.bars.count.IncrInt64(1)
				}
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

	_, err := sy.checkPath(sy.dest.Path)
	if err != nil {
		sy.errors <- copyError{error: err}
		close(sy.errors) // or sync() waits forever for the error collector
		return
	}

	go walkFilesQuiet(sy.dest.Path, sy.files, sy.errors)
	var wg sync.WaitGroup
	wg.Add(1)
	go sy.file2Map(&wg)

	if sy.quiet {
		close(sy.sizeChan)
	}

	// List Objects
	go listObjectsReported(sy.srcLister, false, "source")

	var total int64 = 1

	syncObjToFileFunc := sy.syncObjToFile(&wg)

	wg.Wait()

	for item := range sy.srcObjects {
		total = total + int64(len(item))

		if !sy.quiet {
			sy.bars.count.SetTotal(total, false)
		}
		wg.Add(1)
		go syncObjToFileFunc(item)

	}

	if !sy.quiet {
		sy.bars.count.SetTotal(total-1, false)
	}
	wg.Wait()
	close(sy.errors)

}

func (sy *BucketSyncer) setupBars(opts ...mpb.ContainerOption) *mpb.Progress {
	progress := mpb.New(append([]mpb.ContainerOption{mpb.WithWaitGroup(&sy.wg)}, opts...)...)

	sy.bars.count = progress.AddBar(0,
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

	sy.bars.ignoreCompleteUntilListed()

	return progress
}

func (sy *BucketSyncer) sync() error {

	var progress *mpb.Progress
	sy.wg.Add(1)

	if !sy.quiet {
		progress = sy.setupBars()
	}

	var err error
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

	if progress != nil {
		if !sy.quiet {
			sy.bars.count.SetTotal(sy.bars.count.Current(), true)
		}
		progress.Wait()
	}

	sy.ewg.Wait()
	sy.errorList.errorList = append(sy.errorList.errorList, listingErrors(sy.srcLister, sy.destLister)...)
	if len(sy.errorList.errorList) > 0 {
		err = sy.errorList
	}
	return err
}

// NewSync creates a new BucketSyncer struct initialized with all variables needed to sync files and objects in and out of
// a bucket
func NewSync(detectRegion bool, source string, dest string, threads int, quiet bool, sess *awsSession, template transfermanager.UploadObjectInput, destProfile string, accelerate bool) (*BucketSyncer, error) {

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

	// Like aws s3 sync, a local destination directory that doesn't exist yet is created.
	if sourceURL.Scheme == "s3" && destURL.Scheme != "s3" && destURL.Path != "" {
		if err = os.MkdirAll(destURL.Path, 0o755); err != nil {
			return nil, err
		}
	}

	sy.BucketCopier, err = NewBucketCopier(detectRegion, source, dest, threads, quiet, sess, template, destProfile, true, accelerate)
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
		sy.destLister, err = NewBucketListerWithSvc(dest, false, threads, sy.destSvc)
		if err != nil {
			return nil, err
		}
		sy.destObjects = make(chan []types.Object, threads)
		sy.destLister.objects = sy.destObjects
	}
	return sy, nil
}
