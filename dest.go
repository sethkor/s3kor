package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/vbauerster/mpb/v5"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const chunkSize int64 = 5 * 1024 * 1024

// maxParts is S3's limit on the parts of one multipart upload.
const maxParts = 10000

// partSize is the part size for a --dest-profile multipart copy of size bytes: chunkSize, or larger where that many
// parts would pass maxParts (objects over about 48.8 GiB).
func partSize(size int64) int64 {
	return max(chunkSize, (size+maxParts-1)/maxParts)
}

type chunk struct {
	buffer io.ReadCloser
	start  int64
	finish int64
	num    int32
}

type remoteCopy struct {
	*BucketCopier
	chunkThreads semaphore
	progress     *mpb.Progress
}

func (rp *remoteCopy) downloadChunks(object types.Object, part int64, chunks chan chunk) {

	// Always closed, on an error too: uploadChunks waits for it, then aborts the upload if a part is missing.
	defer close(chunks)

	// IfMatch ties every part to the listed version (as the HeadObject before it): an object overwritten mid-copy
	// fails with 412 rather than mixing two versions' bytes.
	downloadInput := s3.GetObjectInput{
		Bucket:  aws.String(rp.source.Host),
		Key:     object.Key,
		IfMatch: object.ETag,
	}

	// Parts of part bytes, the last one shorter (ranges are inclusive).
	size := aws.ToInt64(object.Size)
	num := int32(1)
	for first := int64(0); first < size; first += part {
		last := min(first+part, size) - 1
		downloadInput.Range = aws.String(fmt.Sprintf("bytes=%d-%d", first, last))

		rp.chunkThreads.acquire(1)

		// The downloader's client: the source's.
		resp, err := rp.svc.GetObject(context.Background(), &downloadInput)

		if err != nil {
			rp.chunkThreads.release(1)
			rp.errors <- copyError{error: err}
			return
		}

		chunks <- chunk{
			buffer: resp.Body,
			start:  first,
			finish: last,
			num:    num,
		}
		num++
	}
}

// uploadChunk uploads one part. input is a copy for this part alone: the parts upload at once.
func (rp *remoteCopy) uploadChunk(input s3.UploadPartInput, chunk chunk, cmu *types.CompletedMultipartUpload, wg *sync.WaitGroup) {

	defer wg.Done()
	defer rp.chunkThreads.release(1)
	defer func() { _ = chunk.buffer.Close() }()

	buffer, err := io.ReadAll(chunk.buffer)
	if err != nil {
		rp.errors <- copyError{error: err}
		if !rp.quiet && rp.bars.fileSize != nil {
			rp.bars.fileSize.IncrInt64((chunk.finish - chunk.start) + 1)
		}
		return
	}

	writer := bytes.NewReader(buffer)

	input.Body = writer
	input.PartNumber = aws.Int32(chunk.num)

	// The uploader's client: the destination's.
	resp, err := rp.destSvc.UploadPart(context.Background(), &input)

	if !rp.quiet && rp.bars.fileSize != nil {
		rp.bars.fileSize.IncrInt64((chunk.finish - chunk.start) + 1)
	}

	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}

	cmu.Parts[chunk.num-1] = types.CompletedPart{
		ETag:          resp.ETag,
		PartNumber:    aws.Int32(chunk.num),
		ChecksumCRC32: resp.ChecksumCRC32, // nil without a checksum
	}

}

func (rp *remoteCopy) uploadChunks(bucket *string, key *string, uploadID *string, chunks chan chunk, parts int64) {

	var wg sync.WaitGroup

	var cmu types.CompletedMultipartUpload
	cmu.Parts = make([]types.CompletedPart, parts)

	input := s3.UploadPartInput{
		Bucket:   aws.String(rp.dest.Host),
		Key:      key,
		UploadId: uploadID,
	}

	for chunk := range chunks {
		wg.Add(1)
		go rp.uploadChunk(input, chunk, &cmu, &wg)
	}

	wg.Wait()

	if !rp.quiet {
		rp.bars.count.Increment()
	}

	// check to see if all parts are here.   If they are not there must have been an error so abort the multipart upload
	ok := true
	for i := int64(0); i < parts; i++ {
		if cmu.Parts[i].PartNumber == nil {
			ok = false
			break
		}
	}

	var err error

	if ok {
		_, err = rp.destSvc.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{
			MultipartUpload: &cmu,
			Bucket:          bucket,
			Key:             key,
			UploadId:        uploadID,
		})

	} else {
		_, err = rp.destSvc.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
			Bucket:   bucket,
			Key:      key,
			UploadId: uploadID,
		})
	}

	if err != nil {
		rp.errors <- copyError{error: err}
	}

}

func (rp *remoteCopy) copySingleOperationWithDestinationProfile(object types.Object) {

	writeBuffer := &writeAtBuffer{buf: make([]byte, aws.ToInt64(object.Size))}
	downloadInput := transfermanager.DownloadObjectInput{
		Bucket:   aws.String(rp.source.Host),
		Key:      object.Key,
		IfMatch:  object.ETag, // the listed version, whose size sized the buffer
		WriterAt: writeBuffer,
	}

	out, err := rp.downloadManager.DownloadObject(context.Background(), &downloadInput)

	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}

	// Upload the file to S3, with the source's metadata and tags.
	input := rp.template
	headersFromDownload(out).toUpload(&input)
	input.Tagging, err = sourceTagging(context.Background(), rp.svc, rp.source.Host, aws.ToString(object.Key), out.VersionID, out.TagCount)
	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}
	if rp.optimize != nil {
		input.StorageClass = tmtypes.StorageClass(rp.optimizeStorageClass(aws.ToInt64(object.Size)))
	}
	input.Key = aws.String(rp.s3DestKey(aws.ToString(object.Key)))
	input.Body = bytes.NewReader(writeBuffer.bytes())
	_, err = rp.uploadManager.UploadObject(context.Background(), &input)

	if !rp.quiet {
		rp.bars.count.Increment()
		if rp.bars.fileSize != nil {
			rp.bars.fileSize.IncrInt64(aws.ToInt64(object.Size))
		}
	}

	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}

}

// multipartUploadTemplate is the CreateMultipartUpload input for the upload template's flags.
func multipartUploadTemplate(template transfermanager.UploadObjectInput) *s3.CreateMultipartUploadInput {
	return &s3.CreateMultipartUploadInput{
		ACL:                  types.ObjectCannedACL(template.ACL),
		ServerSideEncryption: types.ServerSideEncryption(template.ServerSideEncryption),
		SSEKMSKeyId:          template.SSEKMSKeyID,
		StorageClass:         types.StorageClass(template.StorageClass),
	}
}

func (rp *remoteCopy) remoteCopyObject(object types.Object) {

	defer rp.threads.release(1)

	if aws.ToInt64(object.Size) <= chunkSize {
		rp.chunkThreads.acquire(1)
		rp.copySingleOperationWithDestinationProfile(object)
		rp.chunkThreads.release(1)

		return
	}

	// Create the multipart upload with the flags' ACL, storage class and encryption, as the single-part path's
	// upload template has them, not the source object's storage class.
	params := multipartUploadTemplate(rp.template)
	// The listing has no metadata, so the source object is headed for it. IfMatch: the listed version, whose size
	// sets the parts.
	head, err := rp.svc.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket:  aws.String(rp.source.Host),
		Key:     object.Key,
		IfMatch: object.ETag,
	})
	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}
	headersFromHead(head).toMultipart(params)
	params.Tagging, err = sourceTagging(context.Background(), rp.svc, rp.source.Host, aws.ToString(object.Key), head.VersionId, head.TagCount)
	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}
	if rp.optimize != nil {
		params.StorageClass = types.StorageClass(rp.optimizeStorageClass(aws.ToInt64(object.Size)))
	}
	// The parts carry the SDK's default CRC32 unless checksums are only sent where required, and S3 expects a
	// multipart upload's parts to match the algorithm it was created with (as feature/s3/transfermanager does).
	if rp.destSvc.Options().RequestChecksumCalculation != aws.RequestChecksumCalculationWhenRequired {
		params.ChecksumAlgorithm = types.ChecksumAlgorithmCrc32
	}
	params.Bucket = aws.String(rp.dest.Host)
	params.Key = aws.String(rp.s3DestKey(aws.ToString(object.Key)))

	// Create the multipart
	resp, err := rp.destSvc.CreateMultipartUpload(context.Background(), params)
	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}

	part := partSize(aws.ToInt64(object.Size))
	parts := (aws.ToInt64(object.Size) + part - 1) / part

	chunks := make(chan chunk, 20)

	go rp.downloadChunks(object, part, chunks)

	rp.uploadChunks(params.Bucket, params.Key, resp.UploadId, chunks, parts)

}

func (rp *remoteCopy) remoteCopy() {
	defer rp.wg.Done()
	allThreads := cap(rp.threads)

	//we need one thread to update the progress bar and another to do the downloads

	for item := range rp.srcObjects {

		for _, object := range item {
			rp.threads.acquire(1)
			go rp.remoteCopyObject(object)
		}

	}
	rp.threads.acquire(allThreads)
	close(rp.errors)

}

func newRemoteCopier(cp *BucketCopier, progress *mpb.Progress) *remoteCopy {
	return &remoteCopy{
		BucketCopier: cp,
		chunkThreads: make(semaphore, 5),
		progress:     progress,
	}

}

// writeAtBuffer is an io.WriterAt over a buffer of an object's size, for a download held in memory (aws-sdk-go v1's
// aws.WriteAtBuffer, which v2 has only in the deprecated feature/s3/manager). It grows if a write goes past its end.
type writeAtBuffer struct {
	mu  sync.Mutex
	buf []byte
}

func (b *writeAtBuffer) WriteAt(p []byte, off int64) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if end := off + int64(len(p)); end > int64(len(b.buf)) {
		b.buf = append(b.buf, make([]byte, end-int64(len(b.buf)))...)
	}
	return copy(b.buf[off:], p), nil
}

func (b *writeAtBuffer) bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf
}
