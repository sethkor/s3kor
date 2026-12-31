package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
)

// MaxCopyParts is the maximum allowed number of parts in a multi-part copy
// on Amazon S3.
const MaxCopyParts = 10000

// MinCopyPartSize is the minimum allowed part size when copying a part to
// Amazon S3.  Should be 5MB
const MinCopyPartSize int64 = 1024 * 1024 * 5

// MaxCopyPartSize is the maximum allowed part size when copying a part to
// Amazon S3.  Should be 5GB
const MaxCopyPartSize int64 = 1024 * 1024 * 1024 * 5

// DefaultCopyPartSize is the default part size of a copy. S3 copies a part at about 100 MiB/s whatever its size, so a
// copy's speed is how many it has in flight: 128 MiB parts, 64 at once, copied 5.5 GiB in about 2 s, where 5 GiB parts
// took 55 to 65 s (https://github.com/sethkor/s3kor/issues/422).
const DefaultCopyPartSize int64 = 128 << 20

// DefaultCopyConcurrency is how many parts of an object a copy has in flight without ExtraSlots.
const DefaultCopyConcurrency = 5

// extraCopyParts is the most parts of an object a copy has in flight beyond those, as Copyer.ExtraSlots allows.
const extraCopyParts = 64 - DefaultCopyConcurrency

// maxExtraCopyParts is the size of a copy's ExtraSlots, which all its objects share.
const maxExtraCopyParts = 512

// extraCopySlots is ExtraSlots for a process that may have limit files open (0: no limit): each part in flight holds a
// connection, so at most a tenth of them, beside the 80% capConcurrent leaves the objects.
func extraCopySlots(limit uint64) semaphore {
	if limit == 0 {
		return make(semaphore, maxExtraCopyParts)
	}
	return make(semaphore, min(maxExtraCopyParts, limit/10))
}

// copyPartSize is the part size to copy an object of size bytes in: DefaultCopyPartSize, or larger where that would
// take more than MaxCopyParts parts (over about 1.2 TiB).
func copyPartSize(size int64) int64 {
	return max(DefaultCopyPartSize, (size+MaxCopyParts-1)/MaxCopyParts)
}

// A MultiCopyFailure wraps a failed S3 multipart copy. An error returned
// will satisfy this interface when a multi part copy failed to copy all
// chucks to S3. In the case of a failure the CopyID is needed to operate on
// the chunkThreads, if any, which were copyed.
//
// Example:
//
//	u := s3manager.NewCopyer(opts)
//	output, err := u.copy(input)
//	if err != nil {
//	    if multierr, ok := err.(s3manager.MultiCopyFailure); ok {
//	        // Process error and its associated uploadID
//	        fmt.Println("Error:", multierr.Code(), multierr.Message(), multierr.CopyID())
//	    } else {
//	        // Process error generically
//	        fmt.Println("Error:", err.Error())
//	    }
//	}
type MultiCopyFailure interface {
	error

	// Returns the copy id for the S3 multipart copy that failed.
	CopyID() string
}

// codedError is an error with a code and a message, wrapping the error that caused it, if any: what aws-sdk-go v1's
// awserr.New made, with the same text.
type codedError struct {
	code    string
	message string
	origErr error
}

func (e codedError) Error() string { return sprintError(e.code, e.message, "", e.origErr) }
func (e codedError) Unwrap() error { return e.origErr }

// sprintError formats an error as aws-sdk-go v1's awserr.SprintError did.
func sprintError(code, message, extra string, origErr error) string {
	msg := fmt.Sprintf("%s: %s", code, message)
	if extra != "" {
		msg = fmt.Sprintf("%s\n\t%s", msg, extra)
	}
	if origErr != nil {
		msg = fmt.Sprintf("%s\ncaused by: %s", msg, origErr.Error())
	}
	return msg
}

// A multiCopyError wraps the copy ID of a failed s3 multipart copy.
// Composed of BaseError for code, message, and original error
//
// Should be used for an error that occurred failing a S3 multipart copy,
// and a copy ID is available. If an uploadID is not available a more relevant
type multiCopyError struct {
	codedError

	// ID for multipart copy which failed.
	copyID string
}

// Error returns the string representation of the error.
//
// # See apierr.BaseError ErrorWithExtra for output format
//
// Satisfies the error interface.
func (m multiCopyError) Error() string {
	extra := fmt.Sprintf("copy id: %s", m.copyID)
	return sprintError(m.code, m.message, extra, m.origErr)
}

// String returns the string representation of the error.
// Alias for Error to satisfy the stringer interface.
func (m multiCopyError) String() string {
	return m.Error()
}

// CopyID returns the id of the S3 copy which failed.
func (m multiCopyError) CopyID() string {
	return m.copyID
}

// CopyOutput represents a response from the Copy() call.
type CopyOutput struct {
	// The version of the object that was copyed. Will only be populated if
	// the S3 Bucket is versioned. If the bucket is not versioned this field
	// will not be set.
	VersionID *string

	// The ID for a multipart copy to S3. In the case of an error the error
	// can be cast to the MultiCopyFailure interface to extract the copy ID.
	CopyID string

	// SourceETag is the ETag of the source version copied: every part is pinned to it (mv's delete of the source is
	// conditional on it).
	SourceETag *string
}

// WithCopyerRequestOptions appends to the Copyer's API request options.
func WithCopyerRequestOptions(opts ...func(*s3.Options)) func(*Copyer) {
	return func(u *Copyer) {
		u.RequestOptions = append(u.RequestOptions, opts...)
	}
}

// The Copyer structure that calls Copy(). It is safe to call Copy()
// on this structure for multiple srcObjects and across concurrent goroutines.
// Mutating the Copyer's properties is not safe to be done concurrently.
type Copyer struct {
	// The buffer size (in bytes) to use when buffering data into chunkThreads and
	// sending them as parts to S3. The minimum allowed part size is 5MB, and
	// if this value is set to zero, the DefaultCopyPartSize value will be used.
	PartSize int64

	// The number of goroutines to spin up in parallel per call to Copy when
	// sending parts. If this is set to zero, the DefaultCopyConcurrency value
	// will be used.
	//
	// The concurrency pool is not shared between calls to Copy.
	Concurrency int

	// ExtraSlots, if set, lets a copy have up to extraCopyParts more parts in flight, each holding one of these slots,
	// which copies running at once share. A copy never waits for one: it always has its own Concurrency.
	ExtraSlots semaphore

	// Setting this value to true will cause the SDK to avoid calling
	// AbortMultipartCopy on a failure, leaving all successfully copyed
	// parts on S3 for manual recovery.
	//
	// Note that storing parts of an incomplete multipart copy counts towards
	// space usage on S3 and will add additional costs if not cleaned up.
	LeavePartsOnError bool

	// MaxCopyParts is the max number of parts which will be copyed to S3.
	// Will be used to calculate the partsize of the object to be copyed.
	// E.g: 5GB file, with MaxCopyParts set to 100, will copy the file
	// as 100, 50MB parts. With a limited of s3.MaxCopyParts (10,000 parts).
	//
	// MaxCopyParts must not be used to limit the total number of bytes copyed.
	// Use a type like to io.LimitReader (https://golang.org/pkg/io/#LimitedReader)
	// instead. An io.LimitReader is helpful when copying an unbounded reader
	// to S3, and you know its maximum size. Otherwise the reader's io.EOF returned
	// error must be used to signal end of stream.
	//
	// Defaults to package const's MaxCopyParts value.
	MaxCopyParts int

	// The client to use when copying to S3: the destination bucket's, in its Region. Every request about the copy
	// (CreateMultipartUpload, UploadPartCopy, Complete and Abort) goes to it.
	S3 CopyAPIClient

	// SourceS3, if set, is the source bucket's client, for the requests about the source object itself (its
	// HeadObject and GetObjectTagging), which must reach the source's Region (sethkor/s3kor#196). Unset, S3 is used.
	SourceS3 CopyAPIClient

	// List of request options that will be passed down to individual API
	// operation requests made by the copyer.
	RequestOptions []func(*s3.Options)

	// PartCopied, if set, is called with each part's size as the part is copied, from the part's goroutine, so a
	// progress bar can follow a multipart copy.
	PartCopied func(bytes int64)

	// TagsRequired, when set (mv), reads the source's tags with requiredSourceTagging: even when its HeadObject gave no
	// tag count, failing the copy, before its upload is created, if they can't be read.
	TagsRequired bool

	// FullChecksum, when set, asks S3 for a full-object CRC64NVME checksum of the copy (fullObjectChecksums). S3 works out
	// each part's itself, as it reads the part, and gives it with the part copied.
	FullChecksum bool
}

// CopyAPIClient is the S3 API the Copyer uses (aws-sdk-go v1's s3iface.S3API, which v2 doesn't have).
type CopyAPIClient interface {
	HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	CreateMultipartUpload(context.Context, *s3.CreateMultipartUploadInput, ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error)
	UploadPartCopy(context.Context, *s3.UploadPartCopyInput, ...func(*s3.Options)) (*s3.UploadPartCopyOutput, error)
	CompleteMultipartUpload(context.Context, *s3.CompleteMultipartUploadInput, ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error)
	AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
	GetObjectTagging(context.Context, *s3.GetObjectTaggingInput, ...func(*s3.Options)) (*s3.GetObjectTaggingOutput, error)
}

// source is the client for requests about the source object: SourceS3, or S3 when it isn't set.
func (c Copyer) source() CopyAPIClient {
	if c.SourceS3 != nil {
		return c.SourceS3
	}
	return c.S3
}

// NewCopyer creates a new Copyer instance to copy srcObjects to S3. Pass In
// additional functional options to customize the copyer's behavior. Requires a
// aws.Config in order to create a S3 service client.
//
// Example:
//
//	// The session the S3 Copyer will use
//	sess := session.Must(session.NewSession())
//
//	// Create an copyer with the session and default options
//	copyer := s3manager.NewCopyer(sess)
//
//	// Create an copyer with the session and custom options
//	copyer := s3manager.NewCopyer(session, func(u *s3manager.Copyer) {
//	     u.PartSize = 64 * 1024 * 1024 // 64MB per part
//	})
func NewCopyer(cfg aws.Config, options ...func(*Copyer)) *Copyer {
	u := &Copyer{
		S3:                s3.NewFromConfig(cfg),
		PartSize:          DefaultCopyPartSize,
		Concurrency:       DefaultCopyConcurrency,
		LeavePartsOnError: false,
		MaxCopyParts:      MaxCopyParts,
	}

	for _, option := range options {
		option(u)
	}

	return u
}

// NewCopyerWithClient creates a new Copyer instance to copy srcObjects to S3. Pass in
// additional functional options to customize the copyer's behavior. Requires
// a S3 service client to make S3 API calls.
//
// Example:
//
//	// The session the S3 Copyer will use
//	sess := session.Must(session.NewSession())
//
//	// S3 service client the Copy manager will use.
//	s3Svc := s3.New(sess)
//
//	// Create an copyer with S3 client and default options
//	copyer := s3manager.NewCopyerWithClient(s3Svc)
//
//	// Create an copyer with S3 client and custom options
//	copyer := s3manager.NewCopyerWithClient(s3Svc, func(u *s3manager.Copyer) {
//	     u.PartSize = 64 * 1024 * 1024 // 64MB per part
//	})
func NewCopyerWithClient(svc CopyAPIClient, options ...func(*Copyer)) *Copyer {
	u := &Copyer{
		S3:                svc,
		PartSize:          DefaultCopyPartSize,
		Concurrency:       DefaultCopyConcurrency,
		LeavePartsOnError: false,
		MaxCopyParts:      MaxCopyParts,
	}

	for _, option := range options {
		option(u)
	}

	return u
}

// Copy copys an object to S3, intelligently buffering large files into
// smaller chunkThreads and sending them in parallel across multiple goroutines. You
// can configure the buffer size and concurrency through the Copyer's parameters.
//
// Additional functional options can be provided to configure the individual
// copy. These options are copies of the Copyer instance Copy is called from.
// Modifying the options will not impact the original Copyer instance.
//
// Use the WithCopyerRequestOptions helper function to pass in request
// options that will be applied to all API operations made with this copyer.
//
// It is safe to call this method concurrently across goroutines.
//
// Example:
//
//	// Copy input parameters
//	upParams := &s3manager.MultiCopyInput{
//	    Bucket: &bucketName,
//	    Key:    &keyName,
//	    Body:   file,
//	}
//
//	// Perform an copy.
//	result, err := copyer.Copy(upParams)
//
//	// Perform copy with options different than the those in the Copyer.
//	result, err := copyer.Copy(upParams, func(u *s3manager.Copyer) {
//	     u.PartSize = 10 * 1024 * 1024 // 10MB part size
//	     u.LeavePartsOnError = true    // Don't delete the parts if the copy fails.
//	})
func (c Copyer) Copy(input *MultiCopyInput, options ...func(*Copyer)) (*CopyOutput, error) {
	return c.CopyWithContext(context.Background(), input, options...)
}

// CopyWithContext copys an object to S3, intelligently buffering large
// files into smaller chunkThreads and sending them in parallel across multiple
// goroutines. You can configure the buffer size and concurrency through the
// Copyer's parameters.
//
// CopyWithContext is the same as Copy with the additional support for
// Context input parameters. The Context must not be nil. A nil Context will
// cause a panic. Use the context to add deadlining, timeouts, etc. The
// CopyWithContext may create sub-contexts for individual underlying requests.
//
// Additional functional options can be provided to configure the individual
// copy. These options are copies of the Copyer instance Copy is called from.
// Modifying the options will not impact the original Copyer instance.
//
// Use the WithCopyerRequestOptions helper function to pass in request
// options that will be applied to all API operations made with this copyer.
//
// It is safe to call this method concurrently across goroutines.
func (c Copyer) CopyWithContext(ctx context.Context, input *MultiCopyInput, opts ...func(*Copyer)) (*CopyOutput, error) {
	i := copyer{in: input, cfg: c, ctx: ctx}

	for _, opt := range opts {
		opt(&i.cfg)
	}
	i.cfg.RequestOptions = append(i.cfg.RequestOptions, func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, awsmiddleware.AddUserAgentKey("S3Manager"))
	})

	return i.copy()
}

// internal structure to manage a copy to S3.
type copyer struct {
	ctx context.Context
	cfg Copyer

	in *MultiCopyInput

	parts int64

	head *s3.HeadObjectOutput
}

// internal logic for deciding whether to copy a single part or use a
// multipart copy.
func (c *copyer) copy() (*CopyOutput, error) {
	c.init()

	if c.cfg.PartSize <= MinCopyPartSize {
		msg := fmt.Sprintf("part size must be at least %d bytes", MinCopyPartSize)
		return nil, codedError{code: "ConfigError", message: msg}
	}

	// The source object, not the destination key, which doesn't exist yet.
	ho := s3.HeadObjectInput{
		Bucket:  c.in.Bucket,
		Key:     c.in.Key,
		IfMatch: c.in.Input.CopySourceIfMatch, // the listed version, as the parts are then pinned to it
	}

	// do a head object to get all information we need to copy in parts
	var err error
	c.head, err = c.cfg.source().HeadObject(c.ctx, &ho)

	if err != nil {
		return nil, codedError{code: "HeadObject", message: "head object failed", origErr: err}
	}

	c.parts = copyParts(aws.ToInt64(c.head.ContentLength), c.cfg.PartSize)
	// Checked before the upload is created: S3 would refuse only the part past its limit, after the others copied.
	if limit := int64(min(c.cfg.MaxCopyParts, MaxCopyParts)); c.parts > limit {
		msg := fmt.Sprintf("the copy needs %d parts, more than the limit of %d: adjust PartSize to fit", c.parts, limit)
		return nil, codedError{code: "TotalPartsExceeded", message: msg}
	}

	mu := multicopyer{copyer: c}
	return mu.copy()
}

// init will initialize all default options.
func (c *copyer) init() {
	if c.cfg.Concurrency == 0 {
		c.cfg.Concurrency = DefaultCopyConcurrency
	}
	if c.cfg.PartSize == 0 {
		c.cfg.PartSize = DefaultCopyPartSize
	}
	if c.cfg.MaxCopyParts == 0 {
		c.cfg.MaxCopyParts = MaxCopyParts
	}
}

// internal structure to manage a specific multipart copy to S3.
type multicopyer struct {
	*copyer
	wg       sync.WaitGroup
	m        sync.Mutex
	err      error
	uploadID string
	parts    completedParts
}

// keeps track of a single chunk of data being sent to S3.
type copyChunk struct {
	start  int64
	finish int64
	num    int32
}

// completedParts is a wrapper to make parts sortable by their part number,
// since S3 required this list to be sent in sorted order.
type completedParts []types.CompletedPart

func (a completedParts) Len() int      { return len(a) }
func (a completedParts) Swap(i, j int) { a[i], a[j] = a[j], a[i] }
func (a completedParts) Less(i, j int) bool {
	return aws.ToInt32(a[i].PartNumber) < aws.ToInt32(a[j].PartNumber)
}

// copyParts is how many parts of partSize bytes cover size bytes: the last part may be short, never empty.
func copyParts(size, partSize int64) int64 {
	return (size + partSize - 1) / partSize
}

// copy will perform a multipart copy using the firstBuf buffer containing
// the first chunk of data.
func (u *multicopyer) copy() (*CopyOutput, error) {

	params := createMultipartUploadInput(u.in.Input)
	// CopyObject would copy the source's metadata and tags itself; a multipart upload is a new object, so they're set
	// here: the source's, unless the input replaces them (--metadata-directive REPLACE, --tags), when
	// createMultipartUploadInput has already taken the input's.
	if u.in.Input.MetadataDirective != types.MetadataDirectiveReplace {
		headersFromHead(u.head).toMultipart(params)
	}
	if u.in.Input.TaggingDirective != types.TaggingDirectiveReplace {
		read := sourceTagging
		if u.cfg.TagsRequired {
			read = requiredSourceTagging
		}
		tagging, err := read(u.ctx, u.cfg.source(), aws.ToString(u.in.Bucket), aws.ToString(u.in.Key), u.head.TagCount,
			u.cfg.RequestOptions...)
		if err != nil {
			return nil, err
		}
		params.Tagging = tagging
	}

	if u.cfg.FullChecksum {
		params.ChecksumAlgorithm, params.ChecksumType = types.ChecksumAlgorithmCrc64nvme, types.ChecksumTypeFullObject
	}

	// Create the multipart
	resp, err := u.cfg.S3.CreateMultipartUpload(u.ctx, params, u.cfg.RequestOptions...)
	if err != nil {
		return nil, err
	}
	u.uploadID = *resp.UploadId

	// Create the workers
	ch := make(chan copyChunk)
	for i := 0; i < u.cfg.Concurrency; i++ {
		u.wg.Add(1)
		go u.readChunk(ch)
	}

	// Send the parts (copyer.copy checked their count against MaxCopyParts)
	own := make(semaphore, extraCopyParts)
	var first int64
	last := u.cfg.PartSize - 1 // ranges are inclusive: each part is bytes first..first+PartSize-1
	for i := int32(0); int64(i) < u.copyer.parts; i++ {

		if last >= aws.ToInt64(u.head.ContentLength) {
			last = aws.ToInt64(u.head.ContentLength) - 1
		}
		chunk := copyChunk{start: first, finish: last, num: i + 1}
		u.dispatch(chunk, ch, own)
		first = last + 1
		last = last + u.cfg.PartSize
	}

	// Close the channel, wait for workers, and complete copy
	close(ch)
	u.wg.Wait()
	complete := u.complete()

	if err := u.geterr(); err != nil {
		return nil, &multiCopyError{
			codedError: codedError{
				code:    "MultipartCopy",
				message: "copy multipart failed",
				origErr: err,
			},
			copyID: u.uploadID,
		}
	}

	return &CopyOutput{
		VersionID:  complete.VersionId,
		CopyID:     u.uploadID,
		SourceETag: u.head.ETag,
	}, nil
}

// readChunk runs in worker goroutines to pull chunkThreads off of the ch channel
// and send() them as CopyPart requests.
func (u *multicopyer) readChunk(ch chan copyChunk) {
	defer u.wg.Done()
	for data := range ch {
		u.sendOrSkip(data)
	}
}

// dispatch gives a part to a worker with nothing to do, or, with none, to the first of a worker and a slot of ExtraSlots
// to come free, with a place in own. A slot is held for one part only, so that objects copying at once take turns at
// them. A nil ExtraSlots never gives one.
func (u *multicopyer) dispatch(chunk copyChunk, ch chan<- copyChunk, own semaphore) {
	select {
	case ch <- chunk:
		return
	default:
	}
	select {
	case ch <- chunk:
	case own <- empty{}:
		select {
		case ch <- chunk:
			own.release(1)
		case u.cfg.ExtraSlots <- empty{}:
			u.wg.Go(func() { u.sendExtra(chunk, own) })
		}
	}
}

// sendExtra copies one part beyond Concurrency, then gives back the place in own and the slot of ExtraSlots it holds.
func (u *multicopyer) sendExtra(data copyChunk, own semaphore) {
	defer own.release(1)
	defer u.cfg.ExtraSlots.release(1)
	u.sendOrSkip(data)
}

// sendOrSkip copies a part, or skips it if one has failed.
func (u *multicopyer) sendOrSkip(data copyChunk) {
	if u.geterr() == nil {
		if err := u.send(data); err != nil {
			u.seterr(err)
		}
	}
}

// send performs an CopyPart request and keeps track of the completed
// part information.
func (u *multicopyer) send(c copyChunk) error {
	params := &s3.UploadPartCopyInput{
		Bucket:               u.in.Input.Bucket,
		Key:                  u.in.Input.Key,
		CopySource:           u.in.Input.CopySource,
		CopySourceIfMatch:    u.head.ETag, // every part from the version copyer.copy headed
		CopySourceRange:      aws.String(fmt.Sprintf("bytes=%d-%d", c.start, c.finish)),
		UploadId:             &u.uploadID,
		SSECustomerAlgorithm: u.in.Input.SSECustomerAlgorithm,
		SSECustomerKey:       u.in.Input.SSECustomerKey,
		PartNumber:           aws.Int32(c.num),
	}
	resp, err := u.cfg.S3.UploadPartCopy(u.ctx, params, u.cfg.RequestOptions...)

	if err != nil {
		return err
	}

	completed := types.CompletedPart{ETag: resp.CopyPartResult.ETag, PartNumber: aws.Int32(c.num)}
	if u.cfg.FullChecksum {
		completed.ChecksumCRC64NVME = resp.CopyPartResult.ChecksumCRC64NVME
	}
	if u.cfg.PartCopied != nil {
		u.cfg.PartCopied(c.finish - c.start + 1) // the range is inclusive
	}

	u.m.Lock()
	u.parts = append(u.parts, completed)
	u.m.Unlock()

	return nil
}

// geterr is a thread-safe getter for the error object
func (u *multicopyer) geterr() error {
	u.m.Lock()
	defer u.m.Unlock()

	return u.err
}

// seterr is a thread-safe setter for the error object
func (u *multicopyer) seterr(e error) {
	u.m.Lock()
	defer u.m.Unlock()

	u.err = e
}

// fail will abort the multipart unless LeavePartsOnError is set to true.
func (u *multicopyer) fail() {
	if u.cfg.LeavePartsOnError {
		return
	}

	params := &s3.AbortMultipartUploadInput{
		Bucket:   u.in.Input.Bucket,
		Key:      u.in.Input.Key,
		UploadId: &u.uploadID,
	}
	// Not with u.ctx, which an interrupt has cancelled.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(u.ctx), streamAbortTimeout)
	defer cancel()
	_, err := u.cfg.S3.AbortMultipartUpload(ctx, params, u.cfg.RequestOptions...)
	if err != nil {
		zap.S().Debugf("failed to abort multipart copy, %v", err)
		u.seterr(errors.Join(u.geterr(), &abortFailed{uploadID: u.uploadID, err: err}))
	}
}

// complete successfully completes a multipart copy and returns the response.
func (u *multicopyer) complete() *s3.CompleteMultipartUploadOutput {
	if u.geterr() != nil {
		u.fail()
		return nil
	}

	// Parts must be sorted in PartNumber order.
	sort.Sort(u.parts)

	params := &s3.CompleteMultipartUploadInput{
		Bucket:          u.in.Input.Bucket,
		Key:             u.in.Input.Key,
		UploadId:        &u.uploadID,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: u.parts},
		IfNoneMatch:     u.in.Input.IfNoneMatch, // --no-clobber
	}
	if u.cfg.FullChecksum {
		params.ChecksumType = types.ChecksumTypeFullObject
	}
	resp, err := u.cfg.S3.CompleteMultipartUpload(u.ctx, params, u.cfg.RequestOptions...)
	if err != nil {
		u.seterr(err)
		u.fail()
	}

	return resp
}

// createMultipartUploadInput copies the fields that a CopyObjectInput and a CreateMultipartUploadInput share, as
// aws-sdk-go v1's awsutil.Copy did.
func createMultipartUploadInput(in *s3.CopyObjectInput) *s3.CreateMultipartUploadInput {
	return &s3.CreateMultipartUploadInput{
		ACL:                       in.ACL,
		Bucket:                    in.Bucket,
		BucketKeyEnabled:          in.BucketKeyEnabled,
		CacheControl:              in.CacheControl,
		ChecksumAlgorithm:         in.ChecksumAlgorithm,
		ContentDisposition:        in.ContentDisposition,
		ContentEncoding:           in.ContentEncoding,
		ContentLanguage:           in.ContentLanguage,
		ContentType:               in.ContentType,
		ExpectedBucketOwner:       in.ExpectedBucketOwner,
		Expires:                   in.Expires,
		GrantFullControl:          in.GrantFullControl,
		GrantRead:                 in.GrantRead,
		GrantReadACP:              in.GrantReadACP,
		GrantWriteACP:             in.GrantWriteACP,
		Key:                       in.Key,
		Metadata:                  in.Metadata,
		ObjectLockLegalHoldStatus: in.ObjectLockLegalHoldStatus,
		ObjectLockMode:            in.ObjectLockMode,
		ObjectLockRetainUntilDate: in.ObjectLockRetainUntilDate,
		RequestPayer:              in.RequestPayer,
		SSECustomerAlgorithm:      in.SSECustomerAlgorithm,
		SSECustomerKey:            in.SSECustomerKey,
		SSECustomerKeyMD5:         in.SSECustomerKeyMD5,
		SSEKMSEncryptionContext:   in.SSEKMSEncryptionContext,
		SSEKMSKeyId:               in.SSEKMSKeyId,
		ServerSideEncryption:      in.ServerSideEncryption,
		StorageClass:              in.StorageClass,
		Tagging:                   in.Tagging,
		WebsiteRedirectLocation:   in.WebsiteRedirectLocation,
	}
}
