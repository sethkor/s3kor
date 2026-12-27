package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// maxParts is S3's limit on the parts of one multipart upload.
const maxParts = 10000

// remotePartSize is the part size for a --dest-profile multipart copy of size bytes: the part size (--part-size, 5 MiB
// by default), or larger where that many parts would pass maxParts (objects over about 48.8 GiB at 5 MiB).
func (s transferSizes) remotePartSize(size int64) int64 {
	return max(s.partSize(), (size+maxParts-1)/maxParts)
}

type chunk struct {
	buffer io.ReadCloser
	start  int64
	finish int64
	num    int32
}

// remoteCopyParts is how many parts of large objects a --dest-profile copy has in flight at once, over all of them.
const remoteCopyParts = 5

// remoteCopy copies through this machine, for --dest-profile. Its memory has two bounds, by the size of the object:
// chunkThreads counts the parts in flight of objects over the multipart threshold, and smallCopies the bytes of the
// objects copied whole (smallCopySlots), so that small ones run at the full --concurrent. Both are taken holding a
// --concurrent thread, and nothing that holds either waits for a thread or for the other, so they can't deadlock.
type remoteCopy struct {
	*BucketCopier
	chunkThreads semaphore
	smallCopies  *partSemaphore
}

// smallCopySlots is how many of smallCopies' slots a copy of a size-byte object takes: those of an upload of twice its
// size, since it's in memory twice while it uploads, as downloaded and in the transfer manager's own buffer. (While
// the transfer manager fills that buffer it briefly takes more, about three times the size in all.)
func (s transferSizes) smallCopySlots(size int64) int {
	return s.smallUploadSlots(2 * size)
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
		if err := expiredFor(rp.destSvc); err != nil { // no part can be uploaded any more, so none is downloaded
			rp.chunkThreads.release(1)
			src := s3URI(rp.source.Host, aws.ToString(object.Key))
			rp.errors <- copyError{error: fmt.Errorf("%s: not copied: %w", src, err), src: src}
			return
		}

		// The downloader's client: the source's.
		resp, err := rp.svc.GetObject(context.Background(), &downloadInput)

		if err != nil {
			rp.chunkThreads.release(1)
			rp.errors <- copyError{error: err, src: s3URI(rp.source.Host, aws.ToString(object.Key)),
				size: aws.ToInt64(object.Size)}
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
		return
	}

	writer := bytes.NewReader(buffer)

	input.Body = writer
	input.PartNumber = aws.Int32(chunk.num)

	// The uploader's client: the destination's.
	resp, err := rp.destSvc.UploadPart(context.Background(), &input) // sends input.ChecksumAlgorithm, or the SDK's CRC32
	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}
	rp.rep.progress((chunk.finish - chunk.start) + 1)

	cmu.Parts[chunk.num-1] = types.CompletedPart{
		ETag:              resp.ETag,
		PartNumber:        aws.Int32(chunk.num),
		ChecksumCRC32:     resp.ChecksumCRC32, // the one the part was sent with; nil without a checksum
		ChecksumCRC64NVME: resp.ChecksumCRC64NVME,
	}

}

// uploadChunks uploads the parts as downloadChunks reads them, then completes the upload, or aborts it if a part is
// missing. Each part uploaded is reported as progress; the object is reported done, with object's size, once the upload
// is complete.
func (rp *remoteCopy) uploadChunks(object types.Object, bucket *string, key *string, uploadID *string, chunks chan chunk, parts int64) {

	var wg sync.WaitGroup

	var cmu types.CompletedMultipartUpload
	cmu.Parts = make([]types.CompletedPart, parts)

	input := s3.UploadPartInput{
		Bucket:   aws.String(rp.dest.Host),
		Key:      key,
		UploadId: uploadID,
	}
	var checksumType types.ChecksumType
	if fullObjectChecksums(rp.destSvc, rp.dest.Host) { // as remoteCopyObject created the upload
		input.ChecksumAlgorithm, checksumType = types.ChecksumAlgorithmCrc64nvme, types.ChecksumTypeFullObject
	}

	for chunk := range chunks {
		wg.Add(1)
		go rp.uploadChunk(input, chunk, &cmu, &wg)
	}

	wg.Wait()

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
		// Under --no-clobber, writeOnce sends If-None-Match: * on the Complete; to an endpoint that answers 501 it heads
		// the destination and sends it again without the condition only if it isn't there. A 412 with the destination
		// there, or its HEAD refused (403), counts as kept: the Complete carries no source condition.
		var kept bool
		kept, err = rp.writeOnce(aws.ToString(key), false, func(ifNoneMatch *string) error {
			_, err := rp.destSvc.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{
				MultipartUpload: &cmu,
				Bucket:          bucket,
				Key:             key,
				UploadId:        uploadID,
				IfNoneMatch:     ifNoneMatch,
				ChecksumType:    checksumType,
			})
			return err
		})
		if err != nil || kept {
			// A Complete that failed or was refused leaves the upload and its parts: abort it, or they're stored (and
			// billed) for good.
			_, abortErr := rp.destSvc.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
				Bucket: bucket, Key: key, UploadId: uploadID})
			if err != nil && abortErr != nil {
				err = errors.Join(err, &abortFailed{uploadID: aws.ToString(uploadID), err: abortErr})
			}
		}
		if kept {
			size := aws.ToInt64(object.Size)
			rp.rep.done(objectEvent{op: opKept, src: s3URI(rp.source.Host, aws.ToString(object.Key)),
				dst: s3URI(rp.dest.Host, aws.ToString(key)), bytes: size, reported: size})
			return
		}

	} else {
		_, err = rp.destSvc.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
			Bucket:   bucket,
			Key:      key,
			UploadId: uploadID,
		})
		if err != nil {
			err = &abortFailed{uploadID: aws.ToString(uploadID), err: err}
		}
	}

	if err != nil {
		rp.errors <- copyError{error: rp.withLeftover(aws.ToString(key), err)}
		return
	}
	if ok {
		size := aws.ToInt64(object.Size)
		rp.rep.done(objectEvent{op: opCopy, src: s3URI(rp.source.Host, aws.ToString(object.Key)),
			dst: s3URI(rp.dest.Host, aws.ToString(key)), bytes: size, reported: size})
	}
}

// copySingleOperationWithDestinationProfile copies an object of up to one part to the destination profile's bucket:
// one GetObject into a buffer of its size, pinned to the listed version, then one upload. Not the transfer manager's
// DownloadObject, which would also take a part-sized (5 MiB) buffer from its pool
// (https://github.com/sethkor/s3kor/issues/87).
func (rp *remoteCopy) copySingleOperationWithDestinationProfile(object types.Object) {

	// bytes.MinRead over the size: ReadFrom grows a buffer with less free than that before every read, the one that
	// finds EOF included, so a buffer of exactly the size would be copied into one twice as large.
	buf := bytes.NewBuffer(make([]byte, 0, aws.ToInt64(object.Size)+bytes.MinRead))
	_, out, err := getWhole(context.Background(), rp.svc, rp.source.Host, aws.ToString(object.Key), object.ETag, buf,
		func() error { buf.Reset(); return nil })

	if err != nil {
		rp.errors <- copyError{error: err, src: s3URI(rp.source.Host, aws.ToString(object.Key)),
			size: aws.ToInt64(object.Size)}
		return
	}

	// Upload the file to S3, with the source's metadata and tags, or the flags' (copyHeaders, copyTagging).
	input := rp.template
	rp.copyHeaders(headersFromGet(out), aws.ToString(object.Key)).toUpload(&input)
	input.Tagging, err = rp.copyTagging(func() (*string, error) {
		return sourceTagging(context.Background(), rp.svc, rp.source.Host, aws.ToString(object.Key), out.TagCount)
	})
	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}
	if rp.optimize != nil {
		input.StorageClass = tmtypes.StorageClass(rp.optimizeStorageClass(aws.ToInt64(object.Size)))
	}
	input.Key = aws.String(rp.s3DestKey(aws.ToString(object.Key)))
	kept, err := rp.writeOnce(aws.ToString(input.Key), false, func(ifNoneMatch *string) error {
		input.Body = bytes.NewReader(buf.Bytes())
		input.IfNoneMatch = ifNoneMatch
		_, err := rp.uploadManager.UploadObject(context.Background(), &input)
		return err
	})
	if err != nil {
		rp.errors <- copyError{error: rp.withLeftover(aws.ToString(input.Key), err)}
		return
	}
	op := opCopy
	if kept {
		op = opKept
	}
	rp.rep.done(objectEvent{op: op, src: s3URI(rp.source.Host, aws.ToString(object.Key)),
		dst: s3URI(rp.dest.Host, aws.ToString(input.Key)), bytes: aws.ToInt64(object.Size)})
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
	defer rp.repeats.ended(aws.ToString(object.Key))

	if rp.notStarted(s3URI(rp.source.Host, aws.ToString(object.Key))) {
		return
	}
	destKey := rp.s3DestKey(aws.ToString(object.Key))
	if err := rp.claimCopy(aws.ToString(object.Key), s3URI(rp.dest.Host, destKey)); err != nil {
		rp.errors <- copyError{error: err}
		return
	}
	kept, err := rp.keepObject(destKey, aws.ToInt64(object.Size), aws.ToTime(object.LastModified))
	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}
	if kept {
		rp.rep.done(objectEvent{op: opKept, src: s3URI(rp.source.Host, aws.ToString(object.Key)),
			dst: s3URI(rp.dest.Host, destKey), bytes: aws.ToInt64(object.Size)})
		return
	}
	if rp.dryRun {
		key := aws.ToString(object.Key)
		rp.wouldDo(objectEvent{op: opCopy, src: s3URI(rp.source.Host, key), dst: s3URI(rp.dest.Host, destKey),
			bytes: aws.ToInt64(object.Size)})
		return
	}

	if aws.ToInt64(object.Size) <= rp.sizes.multipartThreshold() {
		slots := rp.sizes.smallCopySlots(aws.ToInt64(object.Size))
		rp.smallCopies.acquire(slots)
		defer rp.smallCopies.release(slots)
		rp.copySingleOperationWithDestinationProfile(object)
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
	rp.copyHeaders(headersFromHead(head), aws.ToString(object.Key)).toMultipart(params)
	params.Tagging, err = rp.copyTagging(func() (*string, error) {
		return sourceTagging(context.Background(), rp.svc, rp.source.Host, aws.ToString(object.Key), head.TagCount)
	})
	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}
	if rp.optimize != nil {
		params.StorageClass = types.StorageClass(rp.optimizeStorageClass(aws.ToInt64(object.Size)))
	}
	// S3 expects a multipart upload's parts to match the algorithm it was created with: CRC64NVME on AWS
	// (fullObjectChecksums), else the SDK's default CRC32, or none where checksums are only sent when required.
	if fullObjectChecksums(rp.destSvc, rp.dest.Host) {
		params.ChecksumAlgorithm, params.ChecksumType = types.ChecksumAlgorithmCrc64nvme, types.ChecksumTypeFullObject
	} else if rp.destSvc.Options().RequestChecksumCalculation != aws.RequestChecksumCalculationWhenRequired {
		params.ChecksumAlgorithm = types.ChecksumAlgorithmCrc32
	}
	params.Bucket = aws.String(rp.dest.Host)
	params.Key = aws.String(destKey)

	// Create the multipart
	resp, err := rp.destSvc.CreateMultipartUpload(context.Background(), params)
	if err != nil {
		rp.errors <- copyError{error: err}
		return
	}

	part := rp.sizes.remotePartSize(aws.ToInt64(object.Size))
	parts := (aws.ToInt64(object.Size) + part - 1) / part

	chunks := make(chan chunk, 20)

	go rp.downloadChunks(object, part, chunks)

	rp.uploadChunks(object, params.Bucket, params.Key, resp.UploadId, chunks, parts)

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

func newRemoteCopier(cp *BucketCopier) *remoteCopy {
	return &remoteCopy{
		BucketCopier: cp,
		chunkThreads: make(semaphore, remoteCopyParts),
		smallCopies:  newPartSemaphore(smallUploadSlotsTotal),
	}
}
