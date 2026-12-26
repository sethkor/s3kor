package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// destinationHelp is cp's and mv's help on where a single source goes (https://github.com/sethkor/s3kor/issues/143).
const destinationHelp = "Without -r, one object or file is written to this name, or into it under its own name if it is a bucket, ends in / or is an existing folder."

// cpGiven is whether cp's --storage-class was given. It's declared before the flags that set it: Go initialises
// package variables in order, and a flag waiting for this one would move to the end of --help.
var cpGiven uploadFlagsGiven

// cp's flags and arguments, in the order --help lists them; cp itself is made in the command table (commands.go).
var (
	cpSource      = cp.Arg("source", "file or s3 location, or - for stdin").Required().String()
	cpDestination = cp.Arg("destination", "file or s3 location, or - for stdout (none with --tar). "+
		destinationHelp).Default("").String()
	cpQuiet           = cp.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	cpRecursive       = cp.Flag("recursive", "Recursively copy").Short('r').Default("False").Bool()
	cpConcurrent      = concurrentFlag(cp, DefaultTransferConcurrent, transferConcurrentHelp)
	cpParallelListing = parallelListingFlag(cp)
	cpSSE             = cp.Flag("sse", "Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms. Without it, the bucket's default encryption applies.").PlaceHolder("AES256|aws:kms").Enum("AES256", "aws:kms")
	cpSSEKMSKeyID     = cp.Flag("sse-kms-key-id", "The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.").String()
	cpACL             = cp.Flag("acl", "Object ACL. Without it, none is sent.").Enum(string(types.ObjectCannedACLAuthenticatedRead),
		string(types.ObjectCannedACLAwsExecRead),
		string(types.ObjectCannedACLBucketOwnerFullControl),
		string(types.ObjectCannedACLBucketOwnerRead),
		string(types.ObjectCannedACLPrivate),
		string(types.ObjectCannedACLPublicRead),
		string(types.ObjectCannedACLPublicReadWrite))
	cpStorageClass = cp.Flag("storage-class", "Storage Class").Default(string(types.StorageClassStandard)).IsSetByUser(&cpGiven.storageClass).Enum(string(types.StorageClassStandard),
		string(types.StorageClassStandardIa),
		string(types.StorageClassDeepArchive),
		string(types.StorageClassGlacier),
		string(types.StorageClassOnezoneIa),
		string(types.StorageClassReducedRedundancy),
		string(types.StorageClassIntelligentTiering),
		StorageClassOptimizeIA,
		StorageClassOptimizeGlacier,
		StorageClassOptimizeDeepArchive,
	)
	cpDestProfile           = cp.Flag("dest-profile", "Destination bucket AWS credentials/config file profile to use if different from --profile").String()
	cpAccelerate            = cp.Flag("accelerate", "Upload to the destination bucket through S3 Transfer Acceleration, which the bucket must have enabled").Default("false").Bool()
	cpPartSize, cpThreshold = transferSizeFlagsFor(cp)
	cpProps                 = objectPropsFlagsFor(cp)
	cpOverwrite             = overwriteFlagsFor(cp)
	cpSkipArchived          = skipArchivedFlag(cp)
	cpFollowSymlinks        = followSymlinksFlag(cp)
	cpTar                   = tarFlag(cp.Flag("tar", "With -r from S3: write the objects as one tar archive to FILE (- for stdout, "+
		"or s3://bucket/key to upload it) instead of a folder. No destination argument then.").PlaceHolder("FILE"))
	cpTarManifest = tarFlag(cp.Flag("tar-manifest", "With --tar: also write the archive's manifest to FILE "+
		"(or s3://bucket/key with an S3 --tar, once the archive is uploaded).").
		PlaceHolder("FILE"))
	cpTarSplit = tarSplitFlag(cp.Flag("tar-split", "With --tar s3://bucket/name.tar: write name-00001.tar, name-00002.tar "+
		"and on, each a whole archive of up to SIZE, then name-index.json. For a source over 5 TiB, the most for one "+
		"archive. SIZE needs its unit, from 1GiB to 5TiB: 1TiB is a good start."))
	cpVersionID = versionIDFlag(cp.Flag("version-id", "Copy this version of the source object rather than its current one: "+
		"an S3 source naming one object, without -r or --tar").PlaceHolder("ID"))
	cpExpectedSize = sizeFlag(cp, "expected-size", "With - as the source: stdin's size, or more, e.g. 200GiB. "+
		"Parts are sized to fit it in S3's 10,000 parts (without it, a stream from stdin can be 10,000 parts of --part-size, "+
		"64MiB for stdin by default: 625 GiB). The S3KOR_OPT_* storage classes choose by this size.")
	cpSelect       = selectFlagsFor(cp)
	cpMaxBandwidth = maxBandwidthFlag(cp)
	cpKeyList      = keyListFlagsFor(cp, listedMissingHelp)
)

func init() {
	addCommand(cp, command{run: runCp, quiet: cpQuiet})
	cp.Validate(func(*kingpin.CmdClause) error {
		*cpSource, *cpDestination = stdioArgs(cpRawArgs(), *cpSource, *cpDestination)
		if err := validateStdio(*cpSource, *cpDestination, cpStreamFlags{
			recursive: *cpRecursive, expectedSize: *cpExpectedSize, tar: *cpTar, destProfile: *cpDestProfile, threshold: *cpThreshold,
			versionID:    *cpVersionID,
			storageClass: *cpStorageClass,
			overwrite: overwritePolicy{noClobber: *cpOverwrite.noClobber, ifSizeDiffer: *cpOverwrite.ifSizeDiffer,
				ifSourceNewer: *cpOverwrite.ifSourceNewer},
		}); err != nil {
			return err
		}
		for _, flag := range []string{"tar", "tar-manifest"} {
			if v, given := rawFlagValue(cpRawArgs(), flag); given && v == "" {
				return fmt.Errorf("--%s needs a file name (- for stdout with --tar): it was given empty", flag)
			}
		}
		tarUpload := isS3URI(*cpTar)
		if o := cpOverwrite; tarUpload && (*o.ifSizeDiffer || *o.ifSourceNewer) {
			return errors.New("--if-size-differ and --if-source-newer have no use with --tar, whose archive has no one " +
				"source to compare: --no-clobber works")
		} else if !tarUpload && *cpTar != "" && (*o.noClobber || *o.ifSizeDiffer || *o.ifSourceNewer) {
			return errors.New("--tar writes one new archive, so --no-clobber, --if-size-differ and --if-source-newer have no use with it")
		}
		if tarUpload && (*cpPartSize != 0 || *cpThreshold != 0) {
			return errors.New("--tar sizes its upload's parts from the listing: --part-size and --multipart-threshold " +
				"don't apply to it")
		}
		if *cpTar != "" && (*cpPartSize != 0 || *cpThreshold != 0) {
			return errors.New("--tar keeps its own 5 MiB parts: --part-size and --multipart-threshold don't apply to it")
		}
		if *cpTarSplit != 0 && !tarUpload {
			return errors.New("--tar-split needs an archive in S3: --tar s3://bucket/key")
		}
		return validateCpArgs(*cpSource, *cpDestination, *cpTar, *cpTarManifest, *cpRecursive, *cpDestProfile)
	})
}

// runCp copies the objects or files (copy.go), or with --tar archives them (tar.go).
func runCp(sess *awsSession, rep reporter) error {
	sess.limitBandwidth(*cpMaxBandwidth)
	if cpKeyList.given() && *cpDestination == stdio {
		return asSetupError(errManyToStream)
	}
	list, err := cpKeyList.open(*cpSource, *cpRecursive, *cpFollowSymlinks, cpSelect, ruledOut{"tar", *cpTar != ""},
		ruledOut{"version-id", *cpVersionID != ""})
	defer list.close()
	if err != nil {
		return asSetupError(err)
	}
	if *cpDestination == stdio {
		if err = refuseTerminal(false, "use s3kor cat --force"); err != nil {
			return err
		}
	}
	inputTemplate := flagsUploadTemplate(*cpACL, *cpStorageClass, *cpSSE, *cpSSEKMSKeyID)
	var copier *BucketCopier
	// Not for a stream (-): NewBucketCopier refuses filters on it outright, so this check's advice would only lead
	// there.
	if *cpVersionID == "" && *cpTar == "" && *cpDestination != stdio {
		if err = cpFiltersNeedFolder(*cpSource, cpSelect, *cpRecursive); err != nil {
			return asSetupError(err) // before any request
		}
	}
	if err = pinVersion(sess, *cpSource, *cpVersionID, *cpRecursive || *cpTar != "", cpSelect); err == nil && isS3URI(*cpTar) {
		copier, err = NewTarUploader(*pDetectRegion, *cpSource, *cpTar, *cpTarManifest, *cpConcurrent, rep, sess,
			inputTemplate, *cpDestProfile, *cpAccelerate, withSelection(cpSelect), withObjectProps(cpProps), withUploadFlagsGiven(&cpGiven),
			withOverwrite(cpOverwrite), withSkipArchived(*cpSkipArchived), withParallelListing(*cpParallelListing),
			withTarSplit(*cpTarSplit))
	} else if err == nil && *cpTar != "" {
		copier, err = NewTarCopier(*pDetectRegion, *cpSource, *cpTar, *cpTarManifest, *cpConcurrent, rep, sess, withSelection(cpSelect),
			withSkipArchived(*cpSkipArchived), withParallelListing(*cpParallelListing))
	} else if err == nil {
		copier, err = NewBucketCopier(*pDetectRegion, *cpSource, *cpDestination, *cpConcurrent, rep, sess, inputTemplate, *cpDestProfile, *cpRecursive || list != nil, *cpAccelerate,
			withTransferSizes(transferSizes{part: *cpPartSize, threshold: *cpThreshold}),
			withObjectProps(cpProps),
			withUploadFlagsGiven(&cpGiven),
			withOverwrite(cpOverwrite),
			withSkipArchived(*cpSkipArchived),
			withFollowSymlinks(*cpFollowSymlinks),
			withParallelListing(*cpParallelListing),
			withStreams(),
			withExpectedSize(*cpExpectedSize),
			withSelection(cpSelect),
			withKeyList(list))
		if err == nil && copier.srcLister != nil {
			copier.srcLister.versionID = *cpVersionID // pinVersion has checked the source is one S3 object
		}
		if err == nil && *cpVersionID != "" {
			copier.rep = versionReporter{reporter: copier.rep, versionID: *cpVersionID}
		}
	}
	err = asSetupError(err)
	if err == nil {
		copier.dryRun = *pDryRun
		err = copier.copy()
	}
	if err == nil && copier.toName {
		err = missingKey(copier, "copied")
	}
	return err
}

// cpFiltersNeedFolder refuses --include/--exclude on cp without -r from an S3 source that is a prefix not ending in /,
// as resolveSelection refuses them with -r: such a cp lists every key the prefix starts (s3://b/logs takes logs/... and
// logs.txt alike) and matches the filters from the bucket's folder above it, so an --exclude 'secret/*' written for
// the folder logs/ would protect nothing. A wildcard, a source ending in /, a whole bucket and a local source are
// fine; runCp leaves out --version-id (one exact key), --tar (always -r) and a stream destination (-, which takes no
// filters at all). A destination naming the copy lists only that key, but is refused the same way, so the rule
// doesn't depend on the destination. Checked before any request.
func cpFiltersNeedFolder(source string, sf *selectFlags, recursive bool) error {
	u, err := parseLocation(source)
	if err != nil || recursive || u.Scheme != "s3" || sf == nil || len(sf.rules) == 0 {
		return nil // a bad source is NewBucketCopier's to refuse
	}
	sel, err := resolveSelection(u, sf, false)
	key := strings.TrimPrefix(u.Path, "/")
	if err != nil || sel.hasPattern() || key == "" || strings.HasSuffix(key, "/") {
		return nil
	}
	return fmt.Errorf("%s: cp without -r takes --include and --exclude only with a source ending in / (s3://%s/%s/) "+
		"or a wildcard, so it's clear which folder their patterns start from (into a folder, cp copies every key this "+
		"prefix starts); for one object, drop the filters or name its version with --version-id",
		s3URI(u.Host, key), u.Host, key)
}
