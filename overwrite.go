package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// overwritePolicy is cp's --no-clobber, --if-size-differ and --if-source-newer: when a destination that already
// exists is kept rather than overwritten. With none set, cp overwrites, as before.
type overwritePolicy struct {
	noClobber     bool
	ifSizeDiffer  bool
	ifSourceNewer bool
}

// overwriteFlags are the flag values for overwritePolicy.
type overwriteFlags struct{ noClobber, ifSizeDiffer, ifSourceNewer *bool }

// overwriteFlagsFor adds the overwrite flags to cmd.
func overwriteFlagsFor(cmd *kingpin.CmdClause) overwriteFlags {
	return overwriteFlags{
		noClobber: cmd.Flag("no-clobber", "Never overwrite: a destination that exists is kept (an atomic "+
			"conditional write to S3).").Bool(),
		ifSizeDiffer: cmd.Flag("if-size-differ", "Overwrite a destination that exists only if its size differs "+
			"from the source's.").Bool(),
		ifSourceNewer: cmd.Flag("if-source-newer", "Overwrite a destination that exists only if the source was "+
			"modified after it.").Bool(),
	}
}

// withOverwrite is the copierOption for the overwrite flags.
func withOverwrite(f overwriteFlags) copierOption {
	return func(cp *BucketCopier) error {
		cp.overwrite = overwritePolicy{noClobber: *f.noClobber, ifSizeDiffer: *f.ifSizeDiffer, ifSourceNewer: *f.ifSourceNewer}
		return nil
	}
}

// checks reports whether the policy looks at an existing destination at all.
func (p overwritePolicy) checks() bool {
	return p.noClobber || p.ifSizeDiffer || p.ifSourceNewer
}

// keep reports whether an existing destination of dstSize bytes, modified at dstTime, is kept for a source of srcSize
// bytes modified at srcTime. Each flag given must allow the overwrite: --no-clobber never does, --if-size-differ only
// for a different size, --if-source-newer only for a source modified after the destination.
func (p overwritePolicy) keep(srcSize int64, srcTime time.Time, dstSize int64, dstTime time.Time) bool {
	return p.noClobber || (p.ifSizeDiffer && srcSize == dstSize) || (p.ifSourceNewer && !srcTime.After(dstTime))
}

// isNotFound reports whether err is S3's answer for an object that doesn't exist (a HeadObject's 404).
func isNotFound(err error) bool {
	var re *awshttp.ResponseError
	return errors.As(err, &re) && re.HTTPStatusCode() == http.StatusNotFound
}

// isPreconditionFailed reports whether err is a 412 Precondition Failed.
func isPreconditionFailed(err error) bool {
	var re *awshttp.ResponseError
	if errors.As(err, &re) && re.HTTPStatusCode() == http.StatusPreconditionFailed {
		return true
	}
	var ae smithy.APIError
	return errors.As(err, &ae) && ae.ErrorCode() == "PreconditionFailed"
}

// conditionalUnsupported reports whether err is an S3-compatible endpoint refusing If-None-Match, which it doesn't
// implement (501 Not Implemented).
func conditionalUnsupported(err error) bool {
	var re *awshttp.ResponseError
	if errors.As(err, &re) && re.HTTPStatusCode() == http.StatusNotImplemented {
		return true
	}
	var ae smithy.APIError
	return errors.As(err, &ae) && ae.ErrorCode() == "NotImplemented"
}

// conditionalConflict reports whether err is S3's 409 ConditionalRequestConflict: a conditional write that lost to
// another write of the same key in flight at the same time.
func conditionalConflict(err error) bool {
	var ae smithy.APIError
	return errors.As(err, &ae) && ae.ErrorCode() == "ConditionalRequestConflict"
}

// isForbidden reports whether err is a 403: from a HeadObject, what S3 answers without s3:ListBucket for an object
// that isn't there, as well as for one that is but can't be read.
func isForbidden(err error) bool {
	var re *awshttp.ResponseError
	return errors.As(err, &re) && re.HTTPStatusCode() == http.StatusForbidden
}

// headDest heads the destination object key: nil, with no error, when it doesn't exist (404).
func (cp *BucketCopier) headDest(key string) (*s3.HeadObjectOutput, error) {
	head, err := cp.destSvc.HeadObject(destinationRead(context.Background()), &s3.HeadObjectInput{
		Bucket: aws.String(cp.dest.Host),
		Key:    aws.String(key),
	})
	if isNotFound(err) {
		return nil, nil
	}
	return head, err
}

// keepObject reports whether the destination object key is kept under cp.overwrite, for a source of srcSize bytes
// modified at srcTime: it heads the object (false when it doesn't exist). Without an overwrite flag it sends nothing.
// Under --no-clobber, on AWS S3 itself (no custom endpoint), a HEAD refused with 403 (no s3:ListBucket) is taken as
// unknown, not kept: the write's If-None-Match, which AWS S3 honours, decides (writeOnce), and the other two flags
// never matter beside --no-clobber. One that exists but can't be headed (its s3:GetObject denied) then fails with the
// write's 412, which counts as kept unless a copy's source condition may have sent it (writeOnce). A custom endpoint
// may ignore the condition, so a 403 there still fails the object. A dry run sends no write to decide, so there the
// 403 fails the object too, saying what a real run would do, rather than report a write that may not happen.
func (cp *BucketCopier) keepObject(key string, srcSize int64, srcTime time.Time) (bool, error) {
	if !cp.overwrite.checks() {
		return false, nil
	}
	head, err := cp.headDest(key)
	if cp.overwrite.noClobber && isForbidden(err) && cp.destSvc.Options().BaseEndpoint == nil {
		if cp.dryRun {
			return false, fmt.Errorf("whether the destination exists is unknown (its HeadObject is refused, 403); "+
				"a real run writes it only if it doesn't (If-None-Match): %w", err)
		}
		return false, nil
	}
	if err != nil || head == nil {
		return false, err
	}
	return cp.overwrite.keep(srcSize, srcTime, aws.ToInt64(head.ContentLength), aws.ToTime(head.LastModified)), nil
}

// keepFile reports whether the local file at path is kept under cp.overwrite, for a source of srcSize bytes modified
// at srcTime (false when it doesn't exist).
func (cp *BucketCopier) keepFile(path string, srcSize int64, srcTime time.Time) (bool, error) {
	if !cp.overwrite.checks() {
		return false, nil
	}
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if info.IsDir() {
		return false, fmt.Errorf("%s is a folder, not a file", path)
	}
	return cp.overwrite.keep(srcSize, srcTime, info.Size(), info.ModTime()), nil
}

// writeOnce runs write, a write of the destination object key, with If-None-Match: * under --no-clobber (nil
// otherwise), so that an object created since keepObject's check is never overwritten: S3 refuses the write with 412,
// and the object is kept. sourceCondition says whether write also carries a source precondition (CopySourceIfMatch on
// a copy), so that a 412 may be the source's (the listed version is gone): the destination is then headed again, and
// only a destination that exists now means kept. Without one (an upload, or a --dest-profile Complete), a 412 can only
// be the destination's, so a HEAD refused with 403 (what keepObject lets through as unknown on AWS S3) counts as kept
// too. An endpoint that doesn't implement the condition (501) gets the destination headed again and, only if it isn't
// there, the write again without the condition: that HEAD keeps an object made since keepObject's check, and it is
// then all the protection there is, so a 403 there fails the object rather than write without knowing. A 409
// ConditionalRequestConflict (another write of the key in flight at once) fails the object, with a message saying so.
// A write that succeeded but whose response was lost is retried by the SDK and refused with 412, so it counts as kept
// though it was written: only the count is wrong, and it can't be told from another writer, so it is accepted
// (https://github.com/sethkor/s3kor/issues/140; the README says so).
func (cp *BucketCopier) writeOnce(key string, sourceCondition bool, write func(ifNoneMatch *string) error) (kept bool,
	err error) {
	if !cp.overwrite.noClobber {
		return false, write(nil)
	}
	err = write(aws.String("*"))
	switch {
	case err == nil:
		return false, nil
	case isPreconditionFailed(err):
		head, headErr := cp.headDest(key)
		if (headErr == nil && head != nil) || (!sourceCondition && isForbidden(headErr)) {
			return true, nil
		}
		return false, err
	case conditionalUnsupported(err):
		head, headErr := cp.headDest(key)
		switch {
		case isForbidden(headErr):
			return false, fmt.Errorf("not written: the endpoint doesn't implement If-None-Match (501), and "+
				"its HeadObject of the destination is refused (403; s3:ListBucket is needed to tell a missing "+
				"object), so whether it exists is unknown: %w", headErr)
		case headErr != nil:
			return false, fmt.Errorf("not written: the endpoint doesn't implement If-None-Match (501), and "+
				"its HeadObject of the destination failed, so whether it exists is unknown: %w", headErr)
		case head != nil:
			return true, nil
		}
		return false, write(nil)
	case conditionalConflict(err):
		return false, fmt.Errorf("not written: another write of this key was in flight at the same time, "+
			"so S3 refused this one (409); run again, and the destination is checked again then: %w", err)
	}
	return false, err
}

// createFile opens the download's local file, and says which file it made (made, "" if none), so a failed download
// can remove it again. It creates it exclusively (O_EXCL); with --no-clobber a file that exists, made since keepFile
// looked, is then never touched, and the error is os.ErrExist. Otherwise one that exists is opened without
// truncating it: the download empties it at its first write (downloadFile). That open creates nothing, so a file
// removed between the two opens, or a dangling link, isn't made by it and reported as one that was there
// (https://github.com/sethkor/s3kor/issues/225): what the path names is then created exclusively, as made.
func (cp *BucketCopier) createFile(path string) (f *os.File, made string, err error) {
	if f, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o666); err == nil {
		return f, path, nil
	}
	if cp.overwrite.noClobber || !errors.Is(err, os.ErrExist) {
		return nil, "", err
	}
	if f, err = os.OpenFile(path, os.O_RDWR, 0); err == nil || !errors.Is(err, os.ErrNotExist) {
		return f, "", err
	}
	// Gone since the first open, or a dangling link: create the file it names (a link's target, as os.Create did),
	// so the link stays and only the file this download made is removed if it fails.
	target := linkTarget(path)
	if f, err = os.OpenFile(target, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o666); err == nil {
		return f, target, nil
	}
	if !errors.Is(err, os.ErrExist) {
		return nil, "", err
	}
	f, err = os.OpenFile(path, os.O_RDWR, 0) // made by someone else since: one that was there
	return f, "", err
}

// linkTarget is the path a chain of symbolic links starting at path ends at: path itself if it isn't a link. A chain
// longer than 40 ends where it got to, which the system then refuses.
func linkTarget(path string) string {
	for range 40 {
		dest, err := os.Readlink(path)
		if err != nil {
			return path
		}
		path = linkedPath(path, dest)
	}
	return path
}

// linkedPath is the path that dest, what the link at path holds, names. A relative one is put after the link's folder,
// everything up to path's last separator, with nothing cleaned: except on Windows, a ".." in either is then resolved as
// the system does, through a linked folder, where filepath.Dir and Join would drop it with the name before it
// (https://github.com/sethkor/s3kor/issues/225). Windows drops it that way itself when it opens the path, so there a
// ".." after a linked folder may still end somewhere other than where the link points. On Windows, one rooted without a
// drive (\foo) is on the link's own drive, and one relative to a drive's current folder (C:foo) is left to the system.
func linkedPath(path, dest string) string {
	volume := filepath.VolumeName(path)
	switch {
	case dest == "" || filepath.IsAbs(dest) || filepath.VolumeName(dest) != "":
		return dest
	case os.IsPathSeparator(dest[0]):
		return volume + dest
	}
	end := len(path)
	for end > len(volume) && !os.IsPathSeparator(path[end-1]) {
		end--
	}
	return path[:end] + dest
}

// ifNoneMatch is the If-None-Match value of a write under --no-clobber, else nil.
func (cp *BucketCopier) ifNoneMatch() *string {
	if cp.overwrite.noClobber {
		return aws.String("*")
	}
	return nil
}
