package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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

// remoteObjectParts is the most parts of one large object a --dest-profile copy has in flight at once.
const remoteObjectParts = 20

// remoteCopySlots is the budget for the parts of large objects a --dest-profile copy has in flight at once, over all of
// them, in slots of transferPartSize: 100 parts of 5 MiB, or 500 MiB of larger ones (remotePartSlots). A part is held
// whole from its download to the end of its upload.
const remoteCopySlots = 100

// remotePartSlots is how many of remoteCopySlots a part of part bytes takes: its size, but no more than leaves room for
// transferConcurrency parts at once. So the parts hold 500 MiB at most, or 5 parts where --part-size, or an object that
// needs larger parts to fit in 10,000 (over about 1 TiB), makes 5 of them more than that.
func remotePartSlots(part int64) int {
	return int(min((part+transferPartSize-1)/transferPartSize, remoteCopySlots/transferConcurrency))
}

// partBuffer gives a buffer of part bytes to a part that holds its slots of partBuffers: one an earlier part has finished
// with, of any object, or else a new one. Buffers are only ever of whole parts, and only of the run's part size, the one
// nearly every object has, are kept, until the run ends: a part gives its buffer back before its slots, so there are
// never more of them than the slots allow. A part of an object that needs larger ones (over about 48.8 GiB) has a new
// buffer, and drops an idle one for each slot it holds, so that the two kinds together stay inside the slots too.
func (rp *remoteCopy) partBuffer(part int64) []byte {
	if part == rp.sizes.partSize() {
		select {
		case buf := <-rp.idleBuffers:
			return buf
		default:
		}
		return make([]byte, part)
	}
	for range remotePartSlots(part) {
		select {
		case <-rp.idleBuffers:
		default:
		}
	}
	return make([]byte, part)
}

// keepBuffer gives buf, from partBuffer, to a later part.
func (rp *remoteCopy) keepBuffer(buf []byte) {
	if int64(len(buf)) == rp.sizes.partSize() {
		select {
		case rp.idleBuffers <- buf:
		default:
		}
	}
}

// objectParts is how many parts of one object the copy has in flight at once: transferConcurrency for each
// --concurrent thread, up to remoteObjectParts, and just those of one thread under --max-bandwidth, where more would
// only share the limit.
func (rp *remoteCopy) objectParts() int {
	if rp.bandwidth != nil {
		return transferConcurrency
	}
	return min(transferConcurrency*max(1, cap(rp.threads)), remoteObjectParts)
}

// remoteCopy copies through this machine, for --dest-profile. Its memory has two bounds, by the size of the object:
// partBuffers the parts in flight of objects over the multipart threshold (remotePartSlots), and smallCopies the
// bytes of the objects copied whole (smallCopySlots), so that small ones run at the full --concurrent. Both are taken holding a
// --concurrent thread, and nothing that holds either waits for a thread or for the other, so they can't deadlock.
type remoteCopy struct {
	*BucketCopier
	partBuffers *partSemaphore
	idleBuffers chan []byte // of partBuffers' parts, for the next ones (partBuffer)
	smallCopies *partSemaphore
}

// smallCopySlots is how many of smallCopies' slots a copy of a size-byte object takes: those of an upload of twice its
// size, since it's in memory twice while it uploads, as downloaded and in the transfer manager's own buffer. (While
// the transfer manager fills that buffer it briefly takes more, about three times the size in all.)
func (s transferSizes) smallCopySlots(size int64) int {
	return s.smallUploadSlots(2 * size)
}

// copyParts copies object, in parts of part bytes, to the multipart upload uploadID of key, and gives the parts to complete
// it with. Each part is reported as progress. The first part that fails ends the copy: no more are read, and those in
// flight are cancelled.
func (rp *remoteCopy) copyParts(ctx context.Context, object types.Object, key, uploadID *string, part int64) ([]types.CompletedPart, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	size := aws.ToInt64(object.Size)
	done := make([]types.CompletedPart, (size+part-1)/part)
	var wg sync.WaitGroup
	slots, atOnce := remotePartSlots(part), make(semaphore, rp.objectParts())
	release := func() {
		rp.partBuffers.release(slots)
		atOnce.release(1)
	}
	for i := range done {
		atOnce.acquire(1)
		rp.partBuffers.acquire(slots)
		if err := expiredFor(rp.destSvc); err != nil { // no part can be uploaded any more, so none is downloaded
			cancel(fmt.Errorf("not copied: %w", err))
		}
		if ctx.Err() != nil {
			release()
			break
		}
		wg.Go(func() {
			defer release()
			first := int64(i) * part
			buf := rp.partBuffer(part)
			var err error
			// The last part is shorter.
			if done[i], err = rp.copyPart(ctx, object, key, uploadID, int32(i+1), first, buf[:min(part, size-first)]); err != nil {
				cancel(err)
				return
			}
			rp.keepBuffer(buf)
		})
	}
	wg.Wait()
	return done, context.Cause(ctx)
}

// copyPart copies the len(buf) bytes of object from first as part num of the upload, through buf.
func (rp *remoteCopy) copyPart(ctx context.Context, object types.Object, key, uploadID *string, num int32, first int64, buf []byte) (types.CompletedPart, error) {
	// The source's client. Every part is of the listed version (as the HeadObject before it): an object overwritten
	// mid-copy fails with 412 rather than mixing two versions' bytes.
	err := fetchPartInto(ctx, rp.svc, rp.source.Host, aws.ToString(object.Key), object.ETag, first, buf)
	if err != nil {
		return types.CompletedPart{}, err
	}
	input := s3.UploadPartInput{
		Bucket:     aws.String(rp.dest.Host),
		Key:        key,
		UploadId:   uploadID,
		PartNumber: aws.Int32(num),
		Body:       bytes.NewReader(buf),
	}
	if fullObjectChecksums(rp.destSvc, rp.dest.Host) { // as remoteCopyObject created the upload
		if err := partCRC64NVME(&input); err != nil {
			return types.CompletedPart{}, err
		}
	}
	resp, err := rp.destSvc.UploadPart(ctx, &input) // with that checksum, the SDK's CRC32 or none (remoteCopyObject)
	if err != nil {
		return types.CompletedPart{}, err
	}
	rp.rep.progress(int64(len(buf)))
	return types.CompletedPart{
		ETag:              resp.ETag,
		PartNumber:        aws.Int32(num),
		ChecksumCRC32:     resp.ChecksumCRC32, // the one the part was sent with; nil without a checksum
		ChecksumCRC64NVME: resp.ChecksumCRC64NVME,
	}, nil
}

// complete completes the upload of parts. kept is writeOnce's: --no-clobber found the destination there.
func (rp *remoteCopy) complete(ctx context.Context, key, uploadID *string, parts []types.CompletedPart) (kept bool, err error) {
	var checksumType types.ChecksumType
	if fullObjectChecksums(rp.destSvc, rp.dest.Host) { // as remoteCopyObject created the upload
		checksumType = types.ChecksumTypeFullObject
	}
	// Under --no-clobber, writeOnce sends If-None-Match: * on the Complete; to an endpoint that answers 501 it heads
	// the destination and sends it again without the condition only if it isn't there. A 412 with the destination
	// there, or its HEAD refused (403), counts as kept: the Complete carries no source condition.
	return rp.writeOnce(aws.ToString(key), false, func(ifNoneMatch *string) error {
		_, err := rp.destSvc.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
			MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
			Bucket:          aws.String(rp.dest.Host),
			Key:             key,
			UploadId:        uploadID,
			IfNoneMatch:     ifNoneMatch,
			ChecksumType:    checksumType,
		})
		return err
	})
}

// copyInParts copies object to params' key as a multipart upload in parts of part bytes. An upload that isn't completed,
// kept ones included, is aborted, or its parts would be stored (and billed) for good.
func (rp *remoteCopy) copyInParts(ctx context.Context, object types.Object, params *s3.CreateMultipartUploadInput, part int64) (kept bool, err error) {
	resp, err := rp.destSvc.CreateMultipartUpload(ctx, params)
	if err != nil {
		return false, err
	}
	parts, err := rp.copyParts(ctx, object, params.Key, resp.UploadId, part)
	if err == nil {
		kept, err = rp.complete(ctx, params.Key, resp.UploadId, parts)
	}
	if err == nil && !kept {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), streamAbortTimeout) // an interrupt has cancelled ctx
	defer cancel()
	_, abortErr := rp.destSvc.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket: params.Bucket, Key: params.Key, UploadId: resp.UploadId})
	if err != nil && abortErr != nil {
		err = errors.Join(err, &abortFailed{uploadID: aws.ToString(resp.UploadId), err: abortErr})
	}
	return kept, err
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
		return rp.interruptible(aws.ToString(input.Key), func(ctx context.Context) error {
			_, err := rp.uploadManager.UploadObject(ctx, &input)
			return err
		})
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
	if err := rp.claimCopy(object, s3URI(rp.dest.Host, destKey)); err != nil {
		rp.notClaimed(object, err)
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

	src, size := s3URI(rp.source.Host, aws.ToString(object.Key)), aws.ToInt64(object.Size)
	err = rp.interruptible(destKey, func(ctx context.Context) (err error) {
		kept, err = rp.copyInParts(ctx, object, params, rp.sizes.remotePartSize(size))
		return err
	})
	if err != nil {
		var left *abortFailed
		if rp.skipArchived && archivedCount(err) > 0 && errors.As(err, &left) { // skipped, but not the upload it left
			rp.errors <- copyError{error: fmt.Errorf("%s: %w", src, rp.withLeftover(destKey, left))}
		} else {
			err = rp.withLeftover(destKey, err)
		}
		rp.errors <- copyError{error: fmt.Errorf("%s: %w", src, err), src: src, size: size}
		return
	}
	op := opCopy
	if kept {
		op = opKept
	}
	rp.rep.done(objectEvent{op: op, src: src, dst: s3URI(rp.dest.Host, destKey), bytes: size, reported: size})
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
		partBuffers:  newPartSemaphore(remoteCopySlots),
		idleBuffers:  make(chan []byte, remoteCopySlots),
		smallCopies:  newPartSemaphore(smallUploadSlotsTotal),
	}
}
