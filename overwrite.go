package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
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

// keepObject reports whether the destination object key is kept under cp.overwrite, for a source of srcSize bytes
// modified at srcTime: it heads the object (false when it doesn't exist). Without an overwrite flag it sends nothing.
func (cp *BucketCopier) keepObject(key string, srcSize int64, srcTime time.Time) (bool, error) {
	if !cp.overwrite.checks() {
		return false, nil
	}
	head, err := cp.destSvc.HeadObject(destinationRead(context.Background()), &s3.HeadObjectInput{
		Bucket: aws.String(cp.dest.Host),
		Key:    aws.String(key),
	})
	if isNotFound(err) {
		return false, nil
	}
	if err != nil {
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
// and the object is kept. A 412 can also be a source precondition (the listed version is gone), so the destination is
// headed again, and only a destination that exists now means kept. An endpoint that doesn't implement the condition
// (501) gets the write again without it: keepObject's check, just before, is then all there is. A 409
// ConditionalRequestConflict (another write of the key in flight at once) fails the object, with a message saying so.
func (cp *BucketCopier) writeOnce(key string, write func(ifNoneMatch *string) error) (kept bool, err error) {
	if !cp.overwrite.noClobber {
		return false, write(nil)
	}
	err = write(aws.String("*"))
	switch {
	case err == nil:
		return false, nil
	case isPreconditionFailed(err):
		if exists, headErr := cp.keepObject(key, 0, time.Time{}); headErr == nil && exists {
			return true, nil
		}
		return false, err
	case conditionalUnsupported(err):
		return false, write(nil)
	case conditionalConflict(err):
		return false, fmt.Errorf("not written: another write of this key was in flight at the same time, "+
			"so S3 refused this one (409); run again to copy it if the destination should still be checked: %w", err)
	}
	return false, err
}

// createFile creates the download's local file: with --no-clobber exclusively (O_EXCL), so a file made since keepFile
// looked is never truncated, and the error is then os.ErrExist; otherwise as os.Create, truncating one that exists.
func (cp *BucketCopier) createFile(path string) (*os.File, error) {
	if cp.overwrite.noClobber {
		return os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o666)
	}
	return os.Create(path)
}

// ifNoneMatch is the If-None-Match value of a write under --no-clobber, else nil.
func (cp *BucketCopier) ifNoneMatch() *string {
	if cp.overwrite.noClobber {
		return aws.String("*")
	}
	return nil
}
