package main

import (
	"errors"
	"fmt"
	"net/url"
	"sync"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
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
	objects  chan []*s3.Object
	versions chan []*s3.ObjectIdentifier
	sizeChan chan objectCounter
	wg       sync.WaitGroup
	svc      *s3.S3
	threads  int

	errMu   sync.Mutex
	listErr error // a listing failure, for listings run in a goroutine; see listError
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
func (bl *BucketLister) processListObjectsVersionsOutput(exactMatchKey string) func(versions []*s3.ObjectVersion, deleters []*s3.DeleteMarkerEntry) {

	if exactMatchKey == "" {
		return func(versions []*s3.ObjectVersion, deleters []*s3.DeleteMarkerEntry) {
			defer bl.wg.Done()
			objectList := make([]*s3.ObjectIdentifier, len(versions)+len(deleters))
			objectPos := 0

			for _, item := range versions {
				objectList[objectPos] = &s3.ObjectIdentifier{Key: item.Key, VersionId: item.VersionId}
				objectPos++
			}

			for _, item := range deleters {
				objectList[objectPos] = &s3.ObjectIdentifier{Key: item.Key, VersionId: item.VersionId}
				objectPos++
			}

			bl.versions <- objectList
		}
	}
	return func(versions []*s3.ObjectVersion, deleters []*s3.DeleteMarkerEntry) {
		defer bl.wg.Done()
		objectList := make([]*s3.ObjectIdentifier, 0, len(versions)+len(deleters))

		for _, item := range versions {
			if *item.Key == exactMatchKey {
				objectList = append(objectList, &s3.ObjectIdentifier{Key: item.Key, VersionId: item.VersionId})
			}
		}

		for _, item := range deleters {
			if *item.Key == exactMatchKey {
				objectList = append(objectList, &s3.ObjectIdentifier{Key: item.Key, VersionId: item.VersionId})
			}
		}
		bl.versions <- objectList
	}
}

// Process the output of a list object operation.  Stores the srcObjects found in a channel of Object Identifiers.  Also
// optionally stores size and count of cobjects in a seperate channel
func (bl *BucketLister) processListObjectsOutput(withSize bool) func(contents []*s3.Object) {

	return func(contents []*s3.Object) {
		defer bl.wg.Done()

		bl.objects <- contents

		if withSize {

			var fileSizeTotal int64
			objectPos := 0

			for _, item := range contents {
				objectPos++
				if withSize {
					fileSizeTotal += *item.Size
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
	if len(bl.source.Path) > 0 {
		listVersionsInput.Prefix = aws.String(bl.source.Path[1:])
	}

	var exactMatchKey string
	if exactMatch {
		exactMatchKey = bl.source.Path[1:]
	}
	processListObjectsVersionsOutputFunc := bl.processListObjectsVersionsOutput(exactMatchKey)

	err := bl.svc.ListObjectVersionsPages(&listVersionsInput, func(result *s3.ListObjectVersionsOutput, lastPage bool) bool {

		if len(result.Versions)+len(result.DeleteMarkers) > 0 {
			bl.wg.Add(1)
			go processListObjectsVersionsOutputFunc(result.Versions, result.DeleteMarkers)
		}
		return true
	})

	bl.wg.Wait()

	if err != nil {
		err = fmt.Errorf("listing versions in s3://%s: %w", bl.source.Host, err)
		bl.setListError(err)
	}

	return err
}

// Prints objets found in the list operation
func (bl *BucketLister) printAllObjects(versions bool) {
	if versions {
		for item := range bl.versions {
			for _, object := range item {
				fmt.Println(*object.VersionId + " " + *object.Key)
			}
		}
	} else {
		for item := range bl.objects {
			for _, object := range item {
				fmt.Println(*object.Key)
			}
		}
	}

}

// listObjects lists srcObjects in a bucket
func (bl *BucketLister) listObjects(withSize bool) error {
	defer close(bl.objects)

	listInput := s3.ListObjectsV2Input{
		Bucket: aws.String(bl.source.Host),
	}

	if len(bl.source.Path) > 0 {
		listInput.Prefix = aws.String(bl.source.Path[1:])
	}

	processListObjectsOutputFunc := bl.processListObjectsOutput(withSize)

	err := bl.svc.ListObjectsV2Pages(&listInput, func(result *s3.ListObjectsV2Output, lastPage bool) bool {

		if len(result.Contents) > 0 {
			bl.wg.Add(1)
			go processListObjectsOutputFunc(result.Contents)
		}
		return true
	})

	bl.wg.Wait()

	if err != nil {
		err = fmt.Errorf("listing s3://%s: %w", bl.source.Host, err)
		bl.setListError(err)
	}
	return err
}

// List srcObjects for a bucket whose details are stored in the srcLister receiver.  Can list versions too
func (bl *BucketLister) List(versions bool) error {

	// The channel is made before the printer starts, and the printer has its own done channel: bl.wg is the
	// listing's, which waits on it before closing the channel the printer reads.
	if versions {
		bl.versions = make(chan []*s3.ObjectIdentifier, bl.threads)
	} else {
		bl.objects = make(chan []*s3.Object, bl.threads)
	}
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

	return err

}

func initBucketLister(source string, versions bool, threads int) (*BucketLister, error) {
	sourceURL, err := url.Parse(source)
	if err != nil {
		return nil, err
	}

	if sourceURL.Scheme != "s3" {
		return nil, errors.New("usage: aws s3 ls <S3Uri> ")

	}

	//construct a new structure.  Initialize resultsChan and sizechan even though they may be overridden
	bl := &BucketLister{
		source:   *sourceURL,
		wg:       sync.WaitGroup{},
		sizeChan: make(chan objectCounter, threads),
		threads:  threads,
	}

	if versions {
		bl.versions = make(chan []*s3.ObjectIdentifier)
	} else {
		bl.objects = make(chan []*s3.Object)
	}
	return bl, nil
}

// NewBucketLister creates a new BucketLister struct initialized with all variables needed to list a bucket
func NewBucketLister(detectRegion bool, source string, versions bool, threads int, sess *session.Session) (*BucketLister, error) {

	bl, err := initBucketLister(source, versions, threads)

	if err == nil {
		bl.svc, err = checkBucket(sess, detectRegion, bl.source.Host)
	}

	return bl, err
}

// NewBucketListerWithSvc creates a new BucketLister struct initialized with all variables needed to list a bucket
func NewBucketListerWithSvc(source string, versions bool, threads int, svc *s3.S3) (*BucketLister, error) {

	bl, err := initBucketLister(source, versions, threads)

	if err == nil {
		bl.svc = svc
	}

	return bl, err
}
