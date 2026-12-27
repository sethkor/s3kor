// Package checksum compares content for sync and compare's --checksum: a local file with an S3 object, or two objects,
// by the checksums S3 keeps or an ETag that is an MD5, without downloading either
// (https://github.com/sethkor/s3kor/issues/116).
package checksum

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
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// Result is what a content comparison found.
type Result int

const (
	Unknown Result = iota // nothing both sides have can be compared: fall back to the default rule
	Same
	Differs
	// Unproven: the values differ, but of an object with more parts than are read (maxPartChecks), so it may be that only
	// the part sizes do. sync takes the pair as different, compare as Unknown.
	Unproven
	// Failed: reading either side failed (a HeadObject, or a local file that can't be opened or read). sync
	// falls back as for Unknown; compare, which must not call a pair it never read the same, reports a failure.
	Failed
)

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
	// part is the size of one of the object's parts, for a value with -N: a HeadObject with its PartNumber. firstPart is
	// part 1's, read once.
	part      func(num int) (int64, error)
	firstPart func() (int64, error)
}

// ObjectHeader is the S3 call a comparison makes; *s3.Client has it.
type ObjectHeader interface {
	HeadObject(ctx context.Context, in *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
}

// headRemote reads what bucket/key's HeadObject says about its content, checksums included.
func headRemote(ctx context.Context, svc ObjectHeader, bucket, key string) (*remoteObject, error) {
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
	r.part = func(num int) (int64, error) {
		p, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
			PartNumber: aws.Int32(int32(num)), IfMatch: etag})
		if err != nil {
			return 0, err
		}
		if aws.ToInt32(p.PartsCount) == 0 {
			return 0, errors.New("no part sizes")
		}
		return aws.ToInt64(p.ContentLength), nil
	}
	r.firstPart = sync.OnceValues(func() (int64, error) { return r.part(1) })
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

// partReads is how many parts' sizes sameParts reads at once, and maxPartChecks the most parts that it reads them for:
// an object can have 10,000, and nothing less than each one's size shows that two layouts are the same.
const (
	partReads     = 16
	maxPartChecks = 1000
)

var errManyParts = fmt.Errorf("more than %d parts, too many to read each one's size", maxPartChecks)

// sameParts reports whether a and b give the same size for each of parts 2 to n-1. With the same first part and the
// same size in all, that makes the last the same too, so values over the n parts that differ mean that the content
// does. It is asked only of two that differ, as each part's size is a request. It starts at the end, where a layout
// whose first part fits but isn't even is likeliest to show it. Of more than maxPartChecks parts it reads the last few
// alone: errManyParts if they are the same.
func sameParts(n int, a, b func(num int) (int64, error)) (bool, error) {
	first := 2
	if n > maxPartChecks {
		first = n - partReads
	}
	var next atomic.Int64
	next.Store(int64(n))
	var uneven atomic.Bool
	var failed error
	var once sync.Once
	var wg sync.WaitGroup
	for range min(partReads, n-2) {
		wg.Go(func() {
			for {
				num := int(next.Add(-1))
				if num < first || uneven.Load() {
					return
				}
				pa, errA := a(num)
				pb, errB := b(num)
				if err := errors.Join(errA, errB); err != nil {
					once.Do(func() { failed = err })
					uneven.Store(true)
				} else if pa != pb {
					uneven.Store(true)
				}
			}
		})
	}
	wg.Wait()
	if n > maxPartChecks && !uneven.Load() {
		return false, errManyParts
	}
	return !uneven.Load(), failed
}

// provenDifferent is nil if a file's value in the form of want, which differs from it, shows that the content does, or
// why it doesn't: where want has -N, the object's parts must all be of the first one's size, as the file's were taken.
func (r *remoteObject) provenDifferent(want string) error {
	_, n := splitParts(want)
	if n == 0 {
		return nil
	}
	first, err := r.firstPart()
	if err != nil {
		return err
	}
	same, err := sameParts(n, r.part, func(int) (int64, error) { return first, nil })
	if err != nil {
		return fmt.Errorf("its part sizes can't be read: %w", err)
	}
	if !same {
		return errPartLayout
	}
	return nil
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
// ETag where that is an MD5's form. why says why it couldn't, with Unknown.
func fileVsObject(path string, size int64, r *remoteObject) (Result, string) {
	if r.size != size {
		return Differs, ""
	}
	why := "the object has no checksum and its ETag isn't an MD5"
	unknown := Unknown // or Unproven, if a value differs
	for _, a := range checksumAlgos {
		want, ok := r.sums[a.name]
		if !ok {
			continue
		}
		got, err := localValue(path, size, want, a.newHash, base64.StdEncoding.EncodeToString, r)
		if errors.Is(err, errLocalRead) {
			return Failed, err.Error()
		}
		if err != nil {
			why = a.name + ": " + err.Error()
			continue
		}
		if got == want {
			return Same, ""
		}
		if err := r.provenDifferent(want); err != nil {
			why = a.name + ": " + err.Error()
			unknown = unprovenIf(err, unknown)
			continue
		}
		return Differs, ""
	}
	switch {
	case r.why != "" && len(r.sums) > 0:
		return unknown, why + "; " + r.why
	case r.why != "":
		return unknown, r.why
	case !isMD5ETag(r.etag):
		return unknown, why
	}
	got, err := localValue(path, size, r.etag, md5.New, hex.EncodeToString, r)
	if errors.Is(err, errLocalRead) {
		return Failed, err.Error()
	}
	if err != nil {
		return unknown, "ETag: " + err.Error()
	}
	if got == r.etag {
		return Same, ""
	}
	if err := r.provenDifferent(r.etag); err != nil {
		return unprovenIf(err, unknown), "ETag: " + err.Error()
	}
	return Differs, ""
}

// unprovenIf is Unproven if err is that an object has too many parts to read, else r.
func unprovenIf(err error, r Result) Result {
	if errors.Is(err, errManyParts) {
		return Unproven
	}
	return r
}

// objectVsObject compares two objects: by a checksum both have, else by their ETags where both are an MD5's form.
// Values of the same form that differ prove the content does only where both have the same parts: a copy made
// with another part size has another multipart ETag or composite checksum for the same content.
func objectVsObject(src, dst *remoteObject) (Result, string) {
	if src.size != dst.size {
		return Differs, ""
	}
	why := "no checksum both have, and their ETags aren't both MD5s"
	unknown := Unknown // or Unproven, if a value differs
	for _, a := range checksumAlgos {
		sv, ok1 := src.sums[a.name]
		dv, ok2 := dst.sums[a.name]
		if !ok1 || !ok2 {
			continue
		}
		same, w := compareValues(sv, dv, src, dst)
		switch same {
		case Same, Differs:
			return same, ""
		case Unproven:
			unknown = Unproven
		}
		why = a.name + ": " + w
	}
	switch {
	case src.why != "":
		return unknown, src.why
	case dst.why != "":
		return unknown, dst.why
	case !isMD5ETag(src.etag) || !isMD5ETag(dst.etag):
		return unknown, why
	}
	same, w := compareValues(src.etag, dst.etag, src, dst)
	switch same {
	case Unknown:
		return unknown, "ETag: " + w
	case Unproven:
		return same, "ETag: " + w
	}
	return same, ""
}

// compareValues compares two objects' values of one kind (a checksum, or MD5 ETags).
func compareValues(a, b string, ra, rb *remoteObject) (Result, string) {
	if a == b {
		return Same, ""
	}
	_, na := splitParts(a)
	_, nb := splitParts(b)
	switch {
	case na < 0 || nb < 0:
		return Unknown, "a value in no form s3kor knows"
	case na == 0 && nb == 0:
		return Differs, ""
	case na != nb:
		return Unknown, "they're in different parts"
	}
	pa, errA := ra.firstPart()
	pb, errB := rb.firstPart()
	if err := errors.Join(errA, errB); err != nil {
		return Unknown, "the part sizes can't be read: " + err.Error()
	}
	same := pa == pb
	if same {
		var err error
		if same, err = sameParts(na, ra.part, rb.part); err != nil {
			return unprovenIf(err, Unknown), "the part sizes can't be read: " + err.Error()
		}
	}
	if !same {
		return Unknown, "they're in different parts"
	}
	return Differs, ""
}

// FileAndObject is --checksum's comparison of a local file with an object (either may be the source).
func FileAndObject(svc ObjectHeader, path string, size int64, bucket, key string) (Result, string) {
	r, err := headRemote(context.Background(), svc, bucket, key)
	if err != nil {
		return Failed, "HeadObject: " + err.Error()
	}
	return fileVsObject(path, size, r)
}

// Objects is --checksum's comparison of two objects.
func Objects(srcSvc ObjectHeader, srcBucket, srcKey string, destSvc ObjectHeader, destBucket, destKey string) (Result, string) {
	ctx := context.Background()
	src, err := headRemote(ctx, srcSvc, srcBucket, srcKey)
	if err != nil {
		return Failed, "HeadObject: " + err.Error()
	}
	dst, err := headRemote(ctx, destSvc, destBucket, destKey)
	if err != nil {
		return Failed, "HeadObject: " + err.Error()
	}
	return objectVsObject(src, dst)
}
