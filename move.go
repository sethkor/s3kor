package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// mv: cp, then each source deleted once its copy is checked (https://github.com/sethkor/s3kor/issues/119). Declared
// in init, after s3kor.go's commands, so --help lists it after them.
var (
	mvCmd          *kingpin.CmdClause
	mvSource       *string
	mvDestination  *string
	mvQuiet        *bool
	mvRecursive    *bool
	mvConcurrent   *int
	mvSSE          *string
	mvSSEKMSKeyID  *string
	mvACL          *string
	mvStorageClass *string
	mvPartSize     *int64
	mvThreshold    *int64
	mvProps        objectPropsFlags
)

func init() {
	mvCmd = app.Command("mv", "move: copy, then delete each source once its copy is checked")
	mvSource = mvCmd.Arg("source", "file or s3 location").Required().String()
	mvDestination = mvCmd.Arg("destination", "file or s3 location").Required().String()
	mvQuiet = mvCmd.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	mvRecursive = mvCmd.Flag("recursive", "Recursively move").Short('r').Default("false").Bool()
	mvConcurrent = concurrentFlag(mvCmd, DefaultTransferConcurrent, transferConcurrentHelp)
	mvSSE = mvCmd.Flag("sse", "Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms.").
		Default("AES256").Enum("AES256", "aws:kms")
	mvSSEKMSKeyID = mvCmd.Flag("sse-kms-key-id", "The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.").String()
	mvACL = mvCmd.Flag("acl", "Object ACL").Default(string(types.ObjectCannedACLPrivate)).Enum(
		string(types.ObjectCannedACLAuthenticatedRead),
		string(types.ObjectCannedACLAwsExecRead),
		string(types.ObjectCannedACLBucketOwnerFullControl),
		string(types.ObjectCannedACLBucketOwnerRead),
		string(types.ObjectCannedACLPrivate),
		string(types.ObjectCannedACLPublicRead),
		string(types.ObjectCannedACLPublicReadWrite))
	mvStorageClass = mvCmd.Flag("storage-class", "Storage Class").Default(string(types.StorageClassStandard)).Enum(
		string(types.StorageClassStandard),
		string(types.StorageClassStandardIa),
		string(types.StorageClassDeepArchive),
		string(types.StorageClassGlacier),
		string(types.StorageClassOnezoneIa),
		string(types.StorageClassReducedRedundancy),
		string(types.StorageClassIntelligentTiering),
		StorageClassOptimizeIA,
		StorageClassOptimizeGlacier,
		StorageClassOptimizeDeepArchive)
	mvPartSize = sizeFlag(mvCmd, "part-size", partSizeHelp)
	mvThreshold = sizeFlag(mvCmd, "multipart-threshold", multipartThresholdHelp)
	mvProps = objectPropsFlagsFor(mvCmd)
}

// newMover is mv's copier: cp's, with the same flags but --dest-profile, --accelerate, --tar, --version-id,
// --no-clobber, --if-size-differ and --if-source-newer (opts are cp's, such as withTransferSizes), whose reporter
// deletes each source once its copy is checked (moveReporter). Without -r an S3 source moves that one key, not the
// keys it prefixes as cp's listing would: mv deletes what it lists. A recursive move within one bucket whose source
// and destination prefixes overlap is refused: the listing could find the objects it has just written, and one
// object could be copied over another still to be moved.
func newMover(detectRegion bool, source, dest string, threads int, recursive bool, rep reporter, sess *awsSession,
	template transfermanager.UploadObjectInput, opts ...copierOption) (*BucketCopier, error) {
	src, err := parseLocation(source)
	if err != nil {
		return nil, err
	}
	dst, err := parseLocation(dest)
	if err != nil {
		return nil, err
	}
	for _, loc := range []struct {
		uri string
		u   *url.URL
	}{{source, src}, {dest, dst}} {
		if err = literalS3URI(loc.uri, loc.u); err != nil {
			return nil, err
		}
	}
	if err = overlappingMove(src.Scheme, src.Host, src.Path, dst.Scheme, dst.Host, dst.Path, recursive); err != nil {
		return nil, err
	}
	if !recursive && src.Scheme == "s3" && (len(src.Path) < 2 || strings.HasSuffix(src.Path, "/")) {
		return nil, fmt.Errorf("mv %s: without -r, give one object's key (not ending in /); -r moves everything under a prefix", source)
	}
	if rep == nil {
		rep = silentReporter{}
	}
	cp, err := NewBucketCopier(detectRegion, source, dest, threads, rep, sess, template, "", recursive, false, opts...)
	if err != nil {
		return nil, err
	}
	if cp.srcLister != nil && !recursive {
		cp.srcLister.onlyKey = strings.TrimPrefix(src.Path, "/")
	}
	cp.rep = &moveReporter{reporter: rep, cp: cp}
	cp.claim = destinationClaims()
	return cp, nil
}

// destinationClaims is mv's BucketCopier.claim: the first object to claim a destination gets it, and any other is
// refused, so it isn't copied and its source is kept. Two sources can name one destination: keys a local path cleans
// to one file (a//b and a/b, x/../a), keys joinKey makes one, and keys differing only in case on a case-insensitive
// file system (macOS's and Windows' defaults). cp would just overwrite; mv would then delete both sources and lose
// the first. Local paths are compared case-folded everywhere, which on a case-sensitive file system refuses a few
// moves that were safe.
func destinationClaims() func(dst string) bool {
	var claimed sync.Map
	return func(dst string) bool {
		if !strings.HasPrefix(dst, "s3://") {
			dst = strings.ToLower(dst)
		}
		_, taken := claimed.LoadOrStore(dst, true)
		return !taken
	}
}

// errClaimed is the failure of an object whose destination another source of the move has taken.
func errClaimed(src, dst string) error {
	return fmt.Errorf("%s: not moved: another source of this move is going to %s, so it is kept", src, dst)
}

// overlappingMove refuses a recursive move from S3 to S3 within one bucket where one of the source and destination
// prefixes holds the other (newMover says why). The destination's keys start with its path and a /, as s3DestKey
// joins them, unless it is the bucket itself.
func overlappingMove(srcScheme, srcBucket, srcPath, dstScheme, dstBucket, dstPath string, recursive bool) error {
	if !recursive || srcScheme != "s3" || dstScheme != "s3" || srcBucket != dstBucket {
		return nil
	}
	from := strings.TrimPrefix(srcPath, "/")
	to := strings.Trim(dstPath, "/")
	if to != "" {
		to += "/"
	}
	if strings.HasPrefix(to, from) || strings.HasPrefix(from, to) {
		return fmt.Errorf("mv -r s3://%s/%s to s3://%s/%s: the source and destination overlap; move them through "+
			"another prefix or bucket", srcBucket, from, dstBucket, to)
	}
	return nil
}

// moveReporter is mv's reporter: when the copier reports an object copied, it checks the copy and deletes the source
// (removeSource), then reports a move. If either fails, the object is reported as a failure instead, with its source
// kept. The copier calls done from the object's worker, before it closes its error channel, so the failure can go
// there and the worker's thread waits for the delete.
type moveReporter struct {
	reporter
	cp *BucketCopier
}

func (m *moveReporter) done(ev objectEvent) {
	if ev.op == opKept || ev.op == opSkip { // not copied (mv's flags never ask for either): a failure, source kept
		m.cp.errors <- copyError{error: fmt.Errorf("%s: not moved: it wasn't copied (%s), so the source is kept", ev.src, ev.op)}
		return
	}
	if err := m.removeSource(context.Background(), ev); err != nil {
		m.cp.errors <- copyError{error: err}
		return
	}
	ev.op = opMove
	m.reporter.done(ev)
}

// splitURI splits an s3://bucket/key the copier reported (s3URI) into its bucket and key. A bucket name has no /.
func splitURI(uri string) (bucket, key string, ok bool) {
	rest, found := strings.CutPrefix(uri, "s3://")
	if !found {
		return "", "", false
	}
	bucket, key, _ = strings.Cut(rest, "/")
	return bucket, key, true
}

// removeSource checks that ev's destination has the source's size (a HeadObject of an S3 destination, a stat of a
// local one; a folder marker's folder only has to exist), then deletes the source: a DeleteObject, which in a
// versioned bucket adds a delete marker as aws s3 mv does, or removing the local file. An object copied onto itself
// is never deleted.
func (m *moveReporter) removeSource(ctx context.Context, ev objectEvent) error {
	if ev.src == ev.dst {
		return fmt.Errorf("%s: not moved, as it would be copied onto itself", ev.src)
	}
	if bucket, key, ok := splitURI(ev.dst); ok {
		h, err := m.cp.destSvc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil {
			return fmt.Errorf("%s: copied to %s, but the copy couldn't be checked, so the source is kept: %w", ev.src, ev.dst, err)
		}
		if got := aws.ToInt64(h.ContentLength); got != ev.bytes {
			return fmt.Errorf("%s: copied to %s, but the copy is %d bytes, not %d, so the source is kept", ev.src, ev.dst, got, ev.bytes)
		}
	} else {
		info, err := os.Stat(ev.dst)
		if err != nil {
			return fmt.Errorf("%s: copied to %s, but the copy couldn't be checked, so the source is kept: %w", ev.src, ev.dst, err)
		}
		if !info.IsDir() && info.Size() != ev.bytes {
			return fmt.Errorf("%s: copied to %s, but the copy is %d bytes, not %d, so the source is kept", ev.src, ev.dst, info.Size(), ev.bytes)
		}
	}

	if _, _, ok := splitURI(ev.src); !ok {
		// A file that changed size since it was uploaded keeps its change: it isn't removed.
		if info, err := os.Stat(ev.src); err == nil && info.Size() != ev.bytes {
			return fmt.Errorf("%s: copied to %s, but it has changed since (%d bytes, not %d), so it is kept", ev.src, ev.dst, info.Size(), ev.bytes)
		}
	}

	if bucket, key, ok := splitURI(ev.src); ok {
		if _, err := m.cp.svc.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}); err != nil {
			return fmt.Errorf("%s: copied to %s, but not deleted: %w", ev.src, ev.dst, err)
		}
		return nil
	}
	if err := os.Remove(ev.src); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%s: copied to %s, but not deleted: %w", ev.src, ev.dst, err)
	}
	return nil
}

// literalS3URI (every S3 URI parseLocation reads, and ls's and rm's) refuses an S3 URI whose bucket and key as typed
// (splitS3URI, which checks the bucket name) aren't what u, its url.Parse reading that the copier lists and deletes
// by, says: a ?, # or % in the key, or a name that isn't a bucket's, would otherwise move and delete objects other
// than the ones named. A local path passes.
func literalS3URI(uri string, u *url.URL) error {
	if u.Scheme != "s3" {
		return nil
	}
	bucket, key, err := splitS3URI(uri)
	if err != nil {
		return err
	}
	if bucket != u.Host || key != strings.TrimPrefix(u.Path, "/") {
		return fmt.Errorf("%s: a ?, # or %% in the key would be read as another key, so it's refused", uri)
	}
	return nil
}

// missingKey is the error for a one-key mv (no -r) whose key the listing didn't find: aws s3 mv fails there too, and
// a script checking the exit code would otherwise take the object as moved.
func missingKey(cp *BucketCopier) error {
	if cp.srcLister == nil || cp.srcLister.onlyKey == "" || cp.srcLister.onlyKeyFound.Load() {
		return nil
	}
	return fmt.Errorf("%s: no such object, nothing moved", s3URI(cp.source.Host, cp.srcLister.onlyKey))
}
