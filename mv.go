package main

import (
	"errors"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// mvGiven is whether mv's --storage-class was given. It's declared before the flags that set it: Go initialises
// package variables in order, and a flag waiting for this one would move to the end of --help.
var mvGiven uploadFlagsGiven

// mv's flags and arguments (https://github.com/sethkor/s3kor/issues/119); mv itself is made in the command table
// (commands.go).
var (
	mvSource          = mvCmd.Arg("source", "file or s3 location").Required().String()
	mvDestination     = mvCmd.Arg("destination", "file or s3 location. "+destinationHelp).Required().String()
	mvQuiet           = mvCmd.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	mvRecursive       = mvCmd.Flag("recursive", "Recursively move").Short('r').Default("false").Bool()
	mvConcurrent      = concurrentFlag(mvCmd, DefaultTransferConcurrent, transferConcurrentHelp)
	mvParallelListing = parallelListingFlag(mvCmd)
	mvSSE             = mvCmd.Flag("sse", "Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms. Without it, the bucket's default encryption applies.").
				PlaceHolder("AES256|aws:kms").Enum("AES256", "aws:kms")
	mvSSEKMSKeyID = mvCmd.Flag("sse-kms-key-id", "The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.").String()
	mvACL         = mvCmd.Flag("acl", "Object ACL. Without it, none is sent.").Enum(
		string(types.ObjectCannedACLAuthenticatedRead),
		string(types.ObjectCannedACLAwsExecRead),
		string(types.ObjectCannedACLBucketOwnerFullControl),
		string(types.ObjectCannedACLBucketOwnerRead),
		string(types.ObjectCannedACLPrivate),
		string(types.ObjectCannedACLPublicRead),
		string(types.ObjectCannedACLPublicReadWrite))
	mvStorageClass = mvCmd.Flag("storage-class", "Storage Class").Default(string(types.StorageClassStandard)).IsSetByUser(&mvGiven.storageClass).Enum(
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
	mvPartSize, mvThreshold = transferSizeFlagsFor(mvCmd)
	mvProps                 = objectPropsFlagsFor(mvCmd)
	mvSelect                = selectFlagsFor(mvCmd)
	mvOverwrite             = overwriteFlagsFor(mvCmd)
	mvSkipArchived          = skipArchivedFlag(mvCmd)
	mvFollowSymlinks        = followSymlinksFlag(mvCmd)
	_                       = mvCmd.Flag("version-id", "Refused (exit 2): a move of one version would delete it for "+
		"good. Run cp --version-id, then rm --version-id.").PlaceHolder("VERSION-ID").Action(refuseMvVersionID).String()
	mvMaxBandwidth = maxBandwidthFlag(mvCmd)
	mvKeyList      = keyListFlagsFor(mvCmd, listedMissingHelp)
)

// errMvVersionID is mv --version-id's refusal (https://github.com/sethkor/s3kor/issues/142): a move of one version
// would copy it and then delete that version for good, with no delete marker to undo it, so the two steps are left
// to the user.
var errMvVersionID = errors.New("mv has no --version-id: a move of one version would delete it for good. " +
	"Copy it with cp --version-id, check the copy, then delete it with rm --version-id")

// refuseMvVersionID is --version-id's action on mv: given at all, it fails the parse, so mv exits 2 before it reads
// any credentials or sends anything.
func refuseMvVersionID(*kingpin.ParseContext) error {
	return errMvVersionID
}

func init() {
	addCommand(mvCmd, command{run: runMv, quiet: mvQuiet})
}

// runMv copies, then deletes each source once its copy is checked (move.go).
func runMv(sess *awsSession, rep reporter) error {
	sess.limitBandwidth(*mvMaxBandwidth)
	list, err := mvKeyList.open(*mvSource, *mvRecursive, *mvFollowSymlinks, mvSelect)
	defer list.close()
	if err != nil {
		return asSetupError(err)
	}
	var mover *BucketCopier
	mover, err = newMover(*pDetectRegion, *mvSource, *mvDestination, *mvConcurrent, *mvRecursive || list != nil, rep, sess,
		flagsUploadTemplate(*mvACL, *mvStorageClass, *mvSSE, *mvSSEKMSKeyID),
		withTransferSizes(transferSizes{part: *mvPartSize, threshold: *mvThreshold}),
		withObjectProps(mvProps),
		withUploadFlagsGiven(&mvGiven),
		withOverwrite(mvOverwrite),
		withSkipArchived(*mvSkipArchived),
		withFollowSymlinks(*mvFollowSymlinks),
		withParallelListing(*mvParallelListing),
		withSelection(mvSelect),
		withKeyList(list))
	err = asSetupError(err)
	if err == nil {
		followMove(mover)
		err = mover.copy()
	}
	if err == nil {
		err = missingKey(mover, "moved")
	}
	return err
}
