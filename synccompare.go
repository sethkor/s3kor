package main

import (
	"context"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"hash/crc64"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// compareMode is how sync decides whether a source differs from its destination (README: Choosing what sync copies,
// https://github.com/sethkor/s3kor/issues/116).
type compareMode int

const (
	compareTimeAndSize compareMode = iota // the default: copy unless the destination is newer and the same size
	compareSizeOnly                       // --size-only: copy only when the sizes differ
	compareChecksum                       // --checksum: compare same-sized pairs by content
)

// syncCompareMode is the mode sync's flags choose.
func syncCompareMode(sizeOnly, checksum bool) (compareMode, error) {
	switch {
	case sizeOnly && checksum:
		return 0, errors.New("--size-only and --checksum can't be given together")
	case sizeOnly:
		return compareSizeOnly, nil
	case checksum:
		return compareChecksum, nil
	}
	return compareTimeAndSize, nil
}

// verdict is what the listing alone says about a source whose destination exists.
type verdict int

const (
	verdictCopy  verdict = iota
	verdictSkip          // up to date
	verdictCheck         // the same size: --checksum reads both sides to decide
)

// newerAndSameSize is the default rule's skip: the destination is newer than the source and the same size.
func newerAndSameSize(dest objDateSize, srcModified time.Time, srcSize int64) bool {
	return dest.modified > modifiedNanos(srcModified) && dest.size == srcSize
}

// quick is the verdict the listings give for a source against its destination, in mode m.
func (m compareMode) quick(dest objDateSize, srcModified time.Time, srcSize int64) verdict {
	switch m {
	case compareSizeOnly:
		if dest.size == srcSize {
			return verdictSkip
		}
	case compareChecksum:
		if dest.size == srcSize {
			return verdictCheck
		}
	default:
		if newerAndSameSize(dest, srcModified, srcSize) {
			return verdictSkip
		}
	}
	return verdictCopy
}

// sameContent is what a content comparison found.
type sameContent int

const (
	contentUnknown sameContent = iota // nothing both sides have can be compared: fall back to the default rule
	contentSame
	contentDiffers
	// contentFailed: reading either side failed (a HeadObject, or a local file that can't be opened or read). sync
	// falls back as for contentUnknown; compare, which must not call a pair it never read the same, reports a failure.
	contentFailed
)

// checksumConcurrency is the most --checksum comparisons at once (each a HeadObject or two and perhaps a local file
// read), below --concurrent when that is lower. They run beside the transfers, each holding a file or a connection.
const checksumConcurrency = 16

// contentChecker runs --checksum's comparisons, at most cap(slots) at once, and warns once per run about anything
// it can't compare.
type contentChecker struct {
	slots semaphore
	wg    sync.WaitGroup
	warn  sync.Once
	rep   reporter
}

func newContentChecker(threads int, rep reporter) *contentChecker {
	return &contentChecker{slots: make(semaphore, max(1, min(threads, checksumConcurrency))), rep: rep}
}

// run runs f in a goroutine of its own once a slot is free.
func (c *contentChecker) run(f func()) {
	c.slots.acquire(1)
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer c.slots.release(1)
		f()
	}()
}

// wait waits for every comparison run started. A nil checker (no --checksum) has none.
func (c *contentChecker) wait() {
	if c != nil {
		c.wg.Wait()
	}
}

// fellBack says, once per run, that name (and perhaps others) couldn't be compared by content, and why, and what
// they are compared by instead: size and modification time (sync), or size alone (compare, sizeOnly).
func (c *contentChecker) fellBack(name, why string, sizeOnly bool) {
	instead := "size and modification time"
	if sizeOnly {
		instead = "size alone"
	}
	c.warn.Do(func() {
		c.rep.note(fmt.Sprintf("--checksum: %s can't be compared by content (%s); it and any others like it are "+
			"compared by %s instead (README: Comparing with --checksum)", name, why, instead))
	})
}

// decide copies or skips one source against its destination (found says whether there is one): from the listings
// where the mode allows, else, for --checksum's same-sized pairs, once compare has read both sides, in a checker
// goroutine. A pair compare can't tell apart falls back to the default rule. name is the source, for the warning;
// dst gives its destination, which compare reports (reportOnly) in place of copying or skipping.
func (sy *BucketSyncer) decide(found bool, dest objDateSize, srcModified time.Time, srcSize int64, name string,
	dst func() string, compare func() (sameContent, string), copyIt, skip func()) {
	if sy.reportOnly {
		copyIt, skip = sy.verdicts(found, name, dst(), srcSize, dest.size)
	}
	if !found {
		copyIt()
		return
	}
	switch sy.mode.quick(dest, srcModified, srcSize) {
	case verdictSkip:
		skip()
		return
	case verdictCopy:
		copyIt()
		return
	}
	sy.checker.run(func() {
		same, why := compare()
		if same == contentFailed {
			if sy.reportOnly {
				sy.errors <- copyError{error: fmt.Errorf("--checksum: %s can't be compared: %s", name, why)}
				return
			}
			same = contentUnknown
		}
		if same == contentUnknown && sy.strict {
			sy.uncomparable.Add(1)
			sy.errors <- copyError{error: fmt.Errorf("--checksum --strict: %s can't be compared by content: %s", name, why)}
			return
		}
		if same == contentUnknown {
			// compare (reportOnly) never compares times: a pair it can't compare by content, the same size, is
			// the same.
			sy.checker.fellBack(name, why, sy.reportOnly)
			same = contentDiffers
			if sy.reportOnly || newerAndSameSize(dest, srcModified, srcSize) {
				same = contentSame
			}
		}
		if same == contentSame {
			skip()
		} else {
			copyIt()
		}
	})
}

// withCompare sets how sync compares, and with --checksum makes its checker.
func (sy *BucketSyncer) withCompare(mode compareMode) {
	sy.mode = mode
	if mode == compareChecksum {
		sy.checker = newContentChecker(cap(sy.threads), sy.rep)
	}
}

// checksumAlgo is one of S3's additional checksums: its HeadObject field and how to compute it.
type checksumAlgo struct {
	name    string
	newHash func() hash.Hash
	value   func(*s3.HeadObjectOutput) *string
}

// crc64NVME is the CRC-64/NVME table (polynomial 0xad93d23594c93659, reflected), S3's CRC64NVME checksum. hash/crc64
// starts from and ends with all ones, as CRC-64/NVME does.
var crc64NVME = crc64.MakeTable(0x9a6c9329ac4bc9b5)

var crc32c = crc32.MakeTable(crc32.Castagnoli)

// checksumAlgos are S3's additional checksums, cheapest to compute first: a comparison uses the first one available.
var checksumAlgos = []checksumAlgo{
	{"CRC64NVME", func() hash.Hash { return crc64.New(crc64NVME) }, func(h *s3.HeadObjectOutput) *string { return h.ChecksumCRC64NVME }},
	{"CRC32C", func() hash.Hash { return crc32.New(crc32c) }, func(h *s3.HeadObjectOutput) *string { return h.ChecksumCRC32C }},
	{"CRC32", func() hash.Hash { return crc32.NewIEEE() }, func(h *s3.HeadObjectOutput) *string { return h.ChecksumCRC32 }},
	{"SHA1", sha1.New, func(h *s3.HeadObjectOutput) *string { return h.ChecksumSHA1 }},
	{"SHA256", sha256.New, func(h *s3.HeadObjectOutput) *string { return h.ChecksumSHA256 }},
}

// remoteObject is what a HeadObject says about an object's content.
type remoteObject struct {
	size int64
	etag string            // without its quotes
	why  string            // why the ETag isn't an MD5 (SSE-KMS, SSE-C), or ""
	sums map[string]string // checksumAlgo name to the value S3 gives: base64, with -N for a composite of N parts
	// firstPart is the size of the object's part 1, for a value with -N: a HeadObject with PartNumber 1.
	firstPart func() (int64, error)
}

// objectHeader is the S3 call a comparison makes; *s3.Client has it.
type objectHeader interface {
	HeadObject(ctx context.Context, in *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
}

// headRemote reads what bucket/key's HeadObject says about its content, checksums included.
func headRemote(ctx context.Context, svc objectHeader, bucket, key string) (*remoteObject, error) {
	h, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		ChecksumMode: types.ChecksumModeEnabled})
	if err != nil {
		return nil, err
	}
	r := &remoteObject{size: aws.ToInt64(h.ContentLength), etag: strings.Trim(aws.ToString(h.ETag), `"`),
		sums: map[string]string{}}
	// On AWS, a HeadObject of an SSE-C object without its key fails (400), so that object falls back with the
	// HeadObject error instead; this covers a server that answers.
	switch {
	case aws.ToString(h.SSECustomerAlgorithm) != "":
		r.why = "an SSE-C object's ETag isn't its MD5"
	case h.ServerSideEncryption == types.ServerSideEncryptionAwsKms || h.ServerSideEncryption == types.ServerSideEncryptionAwsKmsDsse:
		r.why = "an SSE-KMS object's ETag isn't its MD5"
	}
	for _, a := range checksumAlgos {
		if v := aws.ToString(a.value(h)); v != "" {
			r.sums[a.name] = v
		}
	}
	etag := h.ETag
	r.firstPart = sync.OnceValues(func() (int64, error) {
		p, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
			PartNumber: aws.Int32(1), IfMatch: etag})
		if err != nil {
			return 0, err
		}
		if aws.ToInt32(p.PartsCount) == 0 {
			return 0, errors.New("no part sizes")
		}
		return aws.ToInt64(p.ContentLength), nil
	})
	return r, nil
}

// splitParts splits an ETag or checksum value into its digest and the part count after its "-" (0 for none).
// Neither hex nor standard base64 has a "-".
func splitParts(v string) (digest string, parts int) {
	digest, n, ok := strings.Cut(v, "-")
	if !ok {
		return v, 0
	}
	parts, err := strconv.Atoi(n)
	if err != nil || parts < 1 {
		return v, -1 // not a form we know
	}
	return digest, parts
}

// isMD5ETag reports whether etag is an MD5's form: 32 hex digits, perhaps with -N.
func isMD5ETag(etag string) bool {
	digest, parts := splitParts(etag)
	if parts < 0 || len(digest) != 32 {
		return false
	}
	_, err := hex.DecodeString(digest)
	return err == nil
}

// partSizeFits reports whether an object of size bytes in parts of part bytes (the last one shorter) has n parts.
func partSizeFits(size, part int64, n int) bool {
	return part > 0 && n > 0 && (size+part-1)/part == int64(n)
}

// errLocalRead marks a local file that couldn't be opened or read, in localValue's errors: a failure, not a pair
// that can't be compared by content.
var errLocalRead = errors.New("reading the local file")

var errPartLayout = errors.New("its parts aren't all the size of the first")

// digestParts reads r and gives its digest with newHash: of it whole with part 0, else S3's multipart form, the
// digest of its parts' digests, each part part bytes (the last shorter), and the number of parts.
func digestParts(r io.Reader, newHash func() hash.Hash, part int64) ([]byte, int, error) {
	if part <= 0 {
		h := newHash()
		if _, err := io.Copy(h, r); err != nil {
			return nil, 0, err
		}
		return h.Sum(nil), 0, nil
	}
	outer := newHash()
	parts := 0
	for {
		h := newHash()
		n, err := io.CopyN(h, r, part)
		if n > 0 {
			_, _ = outer.Write(h.Sum(nil)) // a hash's Write never fails
			parts++
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, 0, err
		}
	}
	return outer.Sum(nil), parts, nil
}

// localValue is the file at path's value in the form of want, an ETag (hex) or a checksum (base64) of r: whole, or,
// for a want with -N, in parts of r's part size.
func localValue(path string, size int64, want string, newHash func() hash.Hash, encode func([]byte) string,
	r *remoteObject) (string, error) {
	_, n := splitParts(want)
	if n < 0 {
		return "", fmt.Errorf("%q is in no form s3kor knows", want)
	}
	var part int64
	if n > 0 {
		p, err := r.firstPart()
		if err != nil {
			return "", fmt.Errorf("its part size can't be read: %w", err)
		}
		if !partSizeFits(size, p, n) {
			return "", errPartLayout
		}
		part = p
	}
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errLocalRead, err)
	}
	defer func() { _ = f.Close() }()
	digest, parts, err := digestParts(f, newHash, part)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errLocalRead, err)
	}
	v := encode(digest)
	if n > 0 {
		v += "-" + strconv.Itoa(parts)
	}
	return v, nil
}

// fileVsObject compares the local file at path, size bytes, with r: by the first checksum S3 has for it, else by its
// ETag where that is an MD5's form. why says why it couldn't, with contentUnknown.
func fileVsObject(path string, size int64, r *remoteObject) (sameContent, string) {
	if r.size != size {
		return contentDiffers, ""
	}
	why := "the object has no checksum and its ETag isn't an MD5"
	for _, a := range checksumAlgos {
		want, ok := r.sums[a.name]
		if !ok {
			continue
		}
		got, err := localValue(path, size, want, a.newHash, base64.StdEncoding.EncodeToString, r)
		if errors.Is(err, errLocalRead) {
			return contentFailed, err.Error()
		}
		if err != nil {
			why = a.name + ": " + err.Error()
			continue
		}
		return sameIf(got == want), ""
	}
	switch {
	case r.why != "" && len(r.sums) > 0:
		return contentUnknown, why + "; " + r.why
	case r.why != "":
		return contentUnknown, r.why
	case !isMD5ETag(r.etag):
		return contentUnknown, why
	}
	got, err := localValue(path, size, r.etag, md5.New, hex.EncodeToString, r)
	if errors.Is(err, errLocalRead) {
		return contentFailed, err.Error()
	}
	if err != nil {
		return contentUnknown, "ETag: " + err.Error()
	}
	return sameIf(got == r.etag), ""
}

func sameIf(same bool) sameContent {
	if same {
		return contentSame
	}
	return contentDiffers
}

// objectVsObject compares two objects: by a checksum both have, else by their ETags where both are an MD5's form.
// Values of the same form that differ prove the content does only where both have the same parts: a copy made
// with another part size has another multipart ETag or composite checksum for the same content.
func objectVsObject(src, dst *remoteObject) (sameContent, string) {
	if src.size != dst.size {
		return contentDiffers, ""
	}
	why := "no checksum both have, and their ETags aren't both MD5s"
	for _, a := range checksumAlgos {
		sv, ok1 := src.sums[a.name]
		dv, ok2 := dst.sums[a.name]
		if !ok1 || !ok2 {
			continue
		}
		same, w := compareValues(sv, dv, src, dst)
		if same != contentUnknown {
			return same, ""
		}
		why = a.name + ": " + w
	}
	switch {
	case src.why != "":
		return contentUnknown, src.why
	case dst.why != "":
		return contentUnknown, dst.why
	case !isMD5ETag(src.etag) || !isMD5ETag(dst.etag):
		return contentUnknown, why
	}
	same, w := compareValues(src.etag, dst.etag, src, dst)
	if same == contentUnknown {
		return same, "ETag: " + w
	}
	return same, ""
}

// compareValues compares two objects' values of one kind (a checksum, or MD5 ETags).
func compareValues(a, b string, ra, rb *remoteObject) (sameContent, string) {
	if a == b {
		return contentSame, ""
	}
	_, na := splitParts(a)
	_, nb := splitParts(b)
	switch {
	case na < 0 || nb < 0:
		return contentUnknown, "a value in no form s3kor knows"
	case na == 0 && nb == 0:
		return contentDiffers, ""
	case na != nb:
		return contentUnknown, "they're in different parts"
	}
	pa, errA := ra.firstPart()
	pb, errB := rb.firstPart()
	if err := errors.Join(errA, errB); err != nil {
		return contentUnknown, "the part sizes can't be read: " + err.Error()
	}
	if pa != pb {
		return contentUnknown, "they're in different parts"
	}
	return contentDiffers, ""
}

// compareFileAndObject is --checksum's comparison of a local file with an object (either may be the source).
func compareFileAndObject(svc objectHeader, path string, size int64, bucket, key string) (sameContent, string) {
	r, err := headRemote(context.Background(), svc, bucket, key)
	if err != nil {
		return contentFailed, "HeadObject: " + err.Error()
	}
	return fileVsObject(path, size, r)
}

// compareObjects is --checksum's comparison of two objects.
func compareObjects(srcSvc objectHeader, srcBucket, srcKey string, destSvc objectHeader, destBucket, destKey string) (sameContent, string) {
	ctx := context.Background()
	src, err := headRemote(ctx, srcSvc, srcBucket, srcKey)
	if err != nil {
		return contentFailed, "HeadObject: " + err.Error()
	}
	dst, err := headRemote(ctx, destSvc, destBucket, destKey)
	if err != nil {
		return contentFailed, "HeadObject: " + err.Error()
	}
	return objectVsObject(src, dst)
}
