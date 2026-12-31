package main

import (
	"errors"
	"os"
	"strings"

	"github.com/alecthomas/kingpin/v2"
)

// rm's flags and arguments; rm itself is made in the command table (commands.go).
var (
	rmQuiet     = rm.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	rmRecursive = rm.Flag("recursive", "Delete every key that starts with the one given: s3://bucket/logs takes logs.txt and "+
		"logs-archive/ too, s3://bucket/logs/ only what is in the folder").Short('r').Default("false").Bool()
	rmAllVersions   = rm.Flag("all-versions", "Delete all versions and delete markers").Default("false").Bool()
	rmYes           = rm.Flag("yes", "Don't ask before -r --all-versions deletes a whole bucket's contents; it asks only on a terminal").Default("false").Bool()
	rmMultiParts    = rm.Flag("multi-part", "Also abort the in-progress multipart uploads of the keys rm selects").Default("false").Bool()
	rmMultiPartOnly = rm.Flag("multi-part-only", "Only abort the multipart uploads in progress that rm selects, and delete no object").Default("false").Bool()
	rmUploadID      = uploadIDFlag(rm.Flag("upload-id", "With --multi-part-only, abort the upload with this ID alone (ls --multi-part gives them)").PlaceHolder("ID"))
	rmConcurrent    = concurrentFlag(rm, DefaultConcurrent, "With -r, --all-versions or a wildcard: for deletes, the most requests, each of up to 1,000 objects, at once, starting at 3 and adapting to S3's "+
		"throttling. A value below 16 also lists fewer folders or key ranges at once (docs/concurrency.md).")
	rmParallelListing = parallelListingFlag(rm)
	rmPath            = rm.Arg("S3Uri", "S3 URL").Required().String()
	rmVersionID       = versionIDFlag(rm.Flag("version-id", "Delete this version of the object for good (or this delete "+
		"marker: if it's the current version, the version before it becomes current), rather than adding a delete "+
		"marker; without -r or --all-versions").PlaceHolder("ID"))
	rmSelect  = selectFlagsFor(rm)
	rmKeyList = keyListFlagsFor(rm, "A listed key that isn't there counts as deleted, as S3 doesn't say. ")
)

func init() {
	addCommand(rm, command{run: runRm, quiet: rmQuiet})
}

// uploadIDValue is --upload-id's value: refused empty, as --version-id is (versionIDValue), since --upload-id "" (an
// unset variable, say) taken as no flag would abort every upload rm selects.
type uploadIDValue struct{ s *string }

func (v uploadIDValue) Set(s string) error {
	if s == "" {
		return errors.New("--upload-id needs an upload ID: it was given empty (or -)")
	}
	*v.s = s
	return nil
}

func (v uploadIDValue) String() string { return *v.s }

func uploadIDFlag(f *kingpin.FlagClause) *string {
	s := new(string)
	f.SetValue(uploadIDValue{s})
	return s
}

// checkRmUploads refuses the flags that rm --multi-part (also) and --multi-part-only (only) have no use for, and
// --upload-id without the latter.
func checkRmUploads(also, only, allVersions bool, versionID, uploadID string) error {
	switch {
	case only && (allVersions || versionID != ""):
		return errors.New("--multi-part-only deletes no object, so it can't take --all-versions or --version-id")
	case also && versionID != "":
		return errors.New("--version-id deletes one version of an object, so it can't take --multi-part: abort the " +
			"key's uploads with --multi-part-only")
	case !only && uploadID != "":
		return errors.New("--upload-id needs --multi-part-only")
	}
	return nil
}

// runRm deletes the objects (delete.go), or those --files-from lists (keylist.go).
func runRm(sess *awsSession, rep reporter) error {
	list, err := rmKeyList.open(*rmPath, *rmRecursive, false, rmSelect, ruledOut{"all-versions", *rmAllVersions},
		ruledOut{"version-id", *rmVersionID != ""}, ruledOut{"multi-part", *rmMultiParts},
		ruledOut{"multi-part-only", *rmMultiPartOnly}, ruledOut{"upload-id", *rmUploadID != ""})
	defer list.close()
	if err != nil {
		return asSetupError(err)
	}
	if list != nil {
		deleter, err := newListDeleter(*pDetectRegion, *rmPath, rep, *rmConcurrent, sess)
		if err != nil {
			return asSetupError(err)
		}
		deleter.dryRun = *pDryRun
		return deleter.deleteListed(list)
	}
	var deleter *BucketDeleter
	if err = checkRmUploads(*rmMultiParts, *rmMultiPartOnly, *rmAllVersions, *rmVersionID, *rmUploadID); err == nil && *rmVersionID != "" {
		_, _, err = versionedObject(*rmPath, *rmRecursive || *rmAllVersions, rmSelect)
	}
	if err == nil {
		deleter, err = NewBucketDeleter(*pDetectRegion, *rmPath, rep, *rmConcurrent, *rmAllVersions, *rmRecursive, *rmMultiParts || *rmMultiPartOnly, sess, rmSelect)
	}
	err = asSetupError(err)
	if err == nil {
		deleter.dryRun = *pDryRun
		deleter.versionID = *rmVersionID
		deleter.abortOnly = *rmMultiPartOnly
		deleter.uploadID = *rmUploadID
		deleter.lister.serial = !*rmParallelListing
		if !*rmYes && isConsole(os.Stdin) {
			err = asSetupError(confirmEmpty(deleter, terminalAsker(os.Stdin, os.Stderr, true)))
		}
	}
	if err == nil {
		err = deleter.delete()
	}
	return err
}

// confirmEmpty asks before a delete that leaves nothing of a bucket's contents, and nothing to bring it back from: -r
// --all-versions of the whole bucket, with no filter. Its error is the refusal; there is none where it needn't ask, as
// in a dry run. Unlike restore, rm without a terminal doesn't ask at all, so that no script stops working.
func confirmEmpty(bd *BucketDeleter, ask asker) error {
	if !bd.recursive || bd.versions == nil || bd.sel != nil || bd.dryRun || strings.TrimPrefix(bd.source.Path, "/") != "" {
		return nil
	}
	ok, err := ask("Delete every version of every object in s3://" + bd.source.Host + ", for good?")
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("not confirmed: nothing deleted")
	}
	return nil
}
