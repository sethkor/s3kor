package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// S3's limits on a part of a multipart upload, and on a single PutObject.
const (
	minPartSize = 5 * 1024 * 1024
	maxPartSize = 5 * 1024 * 1024 * 1024
)

// maxDownloadWriteBuffer is the most the transfer manager buffers of a download part at once: each part in flight
// takes a write buffer of the part size, but no more than 8 MiB (feature/s3/transfermanager's maxWriteSize).
const maxDownloadWriteBuffer = 8 * 1024 * 1024

// transferSizes are --part-size and --multipart-threshold: the size of the parts that uploads and downloads go in,
// and the size over which a file or object goes in parts rather than in one request. A zero field is the default,
// transferPartSize, so a BucketCopier made without them works as before.
type transferSizes struct {
	part      int64
	threshold int64
}

// partSize is the part size of uploads and downloads.
func (s transferSizes) partSize() int64 {
	if s.part == 0 {
		return transferPartSize
	}
	return s.part
}

// multipartThreshold is the size over which a file or object goes in parts.
func (s transferSizes) multipartThreshold() int64 {
	if s.threshold == 0 {
		return transferPartSize
	}
	return s.threshold
}

// validate refuses a part size outside S3's 5 MiB to 5 GiB, and a threshold above 5 GiB, which one PutObject can't
// upload. A threshold below the part size is fine: an object between the two goes as one part. 0 is unset (sizeValue
// refuses an explicit 0).
func (s transferSizes) validate() error {
	if s.part != 0 && (s.part < minPartSize || s.part > maxPartSize) {
		return fmt.Errorf("--part-size must be between 5MiB and 5GiB, got %s", formatSize(s.part))
	}
	if s.threshold < 0 || s.threshold > maxPartSize {
		return fmt.Errorf("--multipart-threshold must be at most 5GiB, got %s", formatSize(s.threshold))
	}
	return nil
}

// isLargeUpload reports whether a file of size bytes uploads through the transfer manager in parts, holding
// uploadPartBuffers, rather than with one PutObject.
func (s transferSizes) isLargeUpload(size int64) bool {
	return size > s.multipartThreshold()
}

// largeUploadBytes is about what one upload in parts holds while in flight: uploadPartBuffers part buffers, the
// first of which the transfer manager reads up to the threshold into before it cuts it to a part.
func (s transferSizes) largeUploadBytes() int64 {
	return int64(uploadPartBuffers-1)*s.partSize() + max(s.partSize(), s.multipartThreshold()+1)
}

// largeUploadsFor is how many uploads of files in parts may be in flight at once with threads files in flight:
// threads, up to as many as maxLargeUploads uploads of the default 5 MiB parts would hold (980 MiB), and at least 1.
// So the memory budget stays the same with larger parts: 64 MiB parts allow 2 at once.
func (s transferSizes) largeUploadsFor(threads int) int {
	budget := int64(maxLargeUploads) * transferSizes{}.largeUploadBytes()
	return max(1, min(threads, int(budget/s.largeUploadBytes())))
}

// smallUploadSlots is how many of cp.smallUploads' slots an upload of a size-byte file sent in one PutObject takes:
// its size in smallUploadSlot units, rounded up, at least 1 and at most all of them, so that a file larger than the
// budget (a --multipart-threshold over 512 MiB) still uploads, alone.
func (s transferSizes) smallUploadSlots(size int64) int {
	return int(min(smallUploadSlotsTotal, max(1, (size+smallUploadSlot-1)/smallUploadSlot)))
}

// covers reports whether what was reserved for a file of reserved bytes covers its upload at now bytes: a large
// upload's place covers any size, a small file's slots any small size that needs no more of them.
func (s transferSizes) covers(reserved, now int64) bool {
	if s.isLargeUpload(reserved) {
		return true
	}
	return !s.isLargeUpload(now) && s.smallUploadSlots(now) <= s.smallUploadSlots(reserved)
}

// isLargeDownload reports whether an object of size bytes (nil: unknown) downloads through the transfer manager in
// parts, holding part slots, rather than with one GetObject.
func (s transferSizes) isLargeDownload(size *int64) bool {
	return size == nil || *size > s.multipartThreshold()
}

// maxDownloadParts is the ceiling on download parts in flight: maxDownloadParts at the default part size, fewer for
// parts whose write buffers are larger, so that the memory they hold stays the same. Never below
// transferConcurrency, so one download's slots always fit.
func (s transferSizes) maxDownloadParts() int {
	buffer := min(s.partSize(), maxDownloadWriteBuffer)
	return max(transferConcurrency, int(maxDownloadParts*transferPartSize/buffer))
}

// downloadPartsFor is how many parts large-object downloads may hold in flight at once with threads objects in
// flight: as many as threads large objects would use, transferConcurrency each, up to s.maxDownloadParts. So -c 8
// gives 40, and -c 40 or more, the default 256 included, gives 200 at the default part size: 40 objects of five or
// more parts at once (over 20 MiB), more of smaller ones, and fewer while some are lent more (lendDownload). Never below transferConcurrency, so one download's
// downloadPartSlots always fit. A download takes its slots before it creates its file. --concurrent still bounds the
// objects in flight, small ones included.
func (s transferSizes) downloadPartsFor(threads int) int {
	return max(transferConcurrency, min(transferConcurrency*threads, s.maxDownloadParts()))
}

// downloadPartSlots is how many of cp.downloadParts' slots a download of a size-byte object takes: its parts, at most
// the transfer manager's transferConcurrency. An unknown size (0: the listing gave none) takes the most.
func (s transferSizes) downloadPartSlots(size int64) int {
	if size <= 0 {
		return transferConcurrency
	}
	return int(min((size+s.partSize()-1)/s.partSize(), transferConcurrency))
}

// maxObjectParts is the most parts one object has in flight at once, with idle slots lent to it
// (https://github.com/sethkor/s3kor/issues/421): past it the benchmarks showed no more speed.
const maxObjectParts = 20

// extraParts is how many parts over transferConcurrency an object of size bytes can use, in parts of part bytes.
func extraParts(size, part int64) int {
	return int(max(0, min((size+part-1)/part, maxObjectParts)-transferConcurrency))
}

// uploadPart is the size of the parts a file of size bytes uploads in: partSize, or what the transfer manager raises it
// to (its initSize) for a file that would need more than S3's 10,000 of them.
func (s transferSizes) uploadPart(size int64) int64 {
	if size/s.partSize() >= maxParts {
		return size/maxParts + 1
	}
	return s.partSize()
}

// lendUpload lends an upload of size bytes in parts, which has its place in cp.largeUploads, more places while they are
// idle, and returns how many parts it may have in flight and how many places to give back. A place is the memory of
// uploadPartBuffers parts, and the parts are counted at their real size, larger than --part-size for a huge file, so
// the uploads together hold no more than without lending. It is lent only the places its parts fill, and none if it has
// fewer than another transferConcurrency parts to use them for, which would cost another file its place for little. Not under
// --max-bandwidth: more parts would only share the limit.
func (cp *BucketCopier) lendUpload(size int64) (parts, places int) {
	if cp.bandwidth != nil || !cp.sizes.isLargeUpload(size) {
		return transferConcurrency, 0
	}
	part, place := cp.sizes.uploadPart(size), uploadPartBuffers*cp.sizes.partSize()
	extra := int64(extraParts(size, part))
	if extra < transferConcurrency {
		return transferConcurrency, 0
	}
	placesFor := func(parts int64) int { return int((parts*part + place - 1) / place) }
	places = cp.largeUploads.lend(placesFor(extra))
	extra = min(extra, int64(places)*place/part)
	unused := places - placesFor(extra)
	cp.largeUploads.release(unused)
	return transferConcurrency + int(extra), places - unused
}

// lendDownload lends a download of size bytes in parts, which has its downloadPartSlots, more of cp.downloadParts while
// they are idle, and returns how many: a slot each, to give back. Not under --max-bandwidth, as lendUpload.
func (cp *BucketCopier) lendDownload(size int64) int {
	if cp.bandwidth != nil {
		return 0
	}
	return cp.downloadParts.slots.lend(extraParts(size, cp.sizes.partSize()))
}

// withTransferSizes is the copierOption for --part-size and --multipart-threshold, which it checks.
func withTransferSizes(s transferSizes) copierOption {
	return func(cp *BucketCopier) error {
		cp.sizes = s
		return s.validate()
	}
}

// sizeValue is a kingpin flag value for a size in bytes: a whole number, optionally followed by KB, MB, GB or TB
// (powers of 1,024, as the aws CLI reads multipart_chunksize) or KiB, MiB, GiB or TiB, in any case.
type sizeValue int64

func (v *sizeValue) Set(s string) error {
	n, err := parseSize(s)
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%q: a size must be more than 0", s) // 0 is the unset default
	}
	*v = sizeValue(n)
	return nil
}

func (v *sizeValue) String() string { return strconv.FormatInt(int64(*v), 10) }

// transferSizeFlagsFor adds --part-size and --multipart-threshold to cmd.
func transferSizeFlagsFor(cmd *kingpin.CmdClause) (part, threshold *int64) {
	return sizeFlag(cmd, "part-size", partSizeHelp), sizeFlag(cmd, "multipart-threshold", multipartThresholdHelp)
}

// sizeFlag adds a size flag to cmd, with no default (0).
func sizeFlag(cmd *kingpin.CmdClause, name, help string) *int64 {
	v := new(sizeValue)
	cmd.Flag(name, help).PlaceHolder("SIZE").SetValue(v)
	return (*int64)(v)
}

// sizeUnits are parseSize's suffixes, longest first so that "MiB" isn't read as "B".
var sizeUnits = []struct {
	suffix string
	shift  uint
}{
	{"kib", 10}, {"mib", 20}, {"gib", 30}, {"tib", 40},
	{"kb", 10}, {"mb", 20}, {"gb", 30}, {"tb", 40},
	{"k", 10}, {"m", 20}, {"g", 30}, {"t", 40},
	{"b", 0},
}

// parseSize reads a size such as 8388608, 64MB or 1GiB.
func parseSize(s string) (int64, error) {
	num := strings.ToLower(strings.TrimSpace(s))
	shift := uint(0)
	for _, u := range sizeUnits {
		if strings.HasSuffix(num, u.suffix) {
			num, shift = strings.TrimSpace(strings.TrimSuffix(num, u.suffix)), u.shift
			break
		}
	}
	n, err := strconv.ParseInt(num, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%q is not a size: give bytes, or a whole number with KB, MB, GB or TB", s)
	}
	if n > (1<<62)>>shift {
		return 0, fmt.Errorf("%q is too large", s)
	}
	return n << shift, nil
}

// formatSize writes n in MiB where it is a whole number of them, else in bytes.
func formatSize(n int64) string {
	if n > 0 && n%(1<<20) == 0 {
		return fmt.Sprintf("%dMiB", n>>20)
	}
	return fmt.Sprintf("%d bytes", n)
}

// requestPayerHeader is the header that agrees to pay for a request to a Requester Pays bucket.
const requestPayerHeader = "X-Amz-Request-Payer"

// withRequestPayer is an S3 client option that sends x-amz-request-payer: requester with every request, as
// --request-payer requester asks. A bucket without Requester Pays ignores it.
func withRequestPayer(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, smithyhttp.SetHeaderValue(requestPayerHeader, "requester"))
}

// insecureHTTPClient is an HTTP client like the SDK's own but that doesn't verify the server's TLS certificate, for
// --no-verify-ssl.
func insecureHTTPClient() *awshttp.BuildableClient {
	return awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		if tr.TLSClientConfig == nil {
			tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		tr.TLSClientConfig.InsecureSkipVerify = true //nolint:gosec // only with --no-verify-ssl, which warns on stderr
	})
}

// noVerifySSLWarning is what --no-verify-ssl prints on stderr, every time.
const noVerifySSLWarning = "s3kor: warning: --no-verify-ssl: TLS certificates are not verified, so the connection " +
	"to S3 can be intercepted"

// accessLoadOptions are the config load options for --no-verify-ssl and --no-sign-request, for every session.
// noSign leaves the session's requests unsigned, with anonymous credentials, as for a public bucket.
func accessLoadOptions(noVerifySSL, noSign bool) []func(*config.LoadOptions) error {
	var opts []func(*config.LoadOptions) error
	if noVerifySSL {
		opts = append(opts, config.WithHTTPClient(insecureHTTPClient()))
	}
	if noSign {
		opts = append(opts, config.WithCredentialsProvider(aws.AnonymousCredentials{}))
	}
	return opts
}

// noExpressCredentials stands in, with --no-sign-request, for the session credentials that the SDK signs each request to a
// directory bucket with. The SDK's own provider of them panics without credentials to get them with.
type noExpressCredentials struct{}

func (noExpressCredentials) Retrieve(_ context.Context, bucket string) (aws.Credentials, error) {
	return aws.Credentials{}, fmt.Errorf("%s is a directory bucket, which takes only signed requests: leave out "+
		"--no-sign-request", bucket)
}

// warnNoVerifySSL prints noVerifySSLWarning on stderr when noVerifySSL is set.
func warnNoVerifySSL(noVerifySSL bool) {
	if noVerifySSL {
		fmt.Fprintln(os.Stderr, noVerifySSLWarning)
	}
}
