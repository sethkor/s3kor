package main

import (
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// mv's flags and arguments (https://github.com/sethkor/s3kor/issues/119); mv itself is made in the command table
// (commands.go).
var (
	mvSource      = mvCmd.Arg("source", "file or s3 location").Required().String()
	mvDestination = mvCmd.Arg("destination", "file or s3 location. "+destinationHelp).Required().String()
	mvQuiet       = mvCmd.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	mvRecursive   = mvCmd.Flag("recursive", "Recursively move").Short('r').Default("false").Bool()
	mvConcurrent  = concurrentFlag(mvCmd, DefaultTransferConcurrent, transferConcurrentHelp)
	mvSSE         = mvCmd.Flag("sse", "Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms.").
			Default("AES256").Enum("AES256", "aws:kms")
	mvSSEKMSKeyID = mvCmd.Flag("sse-kms-key-id", "The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.").String()
	mvACL         = mvCmd.Flag("acl", "Object ACL").Default(string(types.ObjectCannedACLPrivate)).Enum(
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
	mvPartSize, mvThreshold = transferSizeFlagsFor(mvCmd)
	mvProps                 = objectPropsFlagsFor(mvCmd)
	mvSelect                = selectFlagsFor(mvCmd)
)

func init() {
	addCommand(mvCmd, command{run: runMv, quiet: mvQuiet})
}

// runMv copies, then deletes each source once its copy is checked (move.go).
func runMv(sess *awsSession, rep reporter) error {
	var err error
	var mover *BucketCopier
	mover, err = newMover(*pDetectRegion, *mvSource, *mvDestination, *mvConcurrent, *mvRecursive, rep, sess,
		flagsUploadTemplate(*mvACL, *mvStorageClass, *mvSSE, *mvSSEKMSKeyID),
		withTransferSizes(transferSizes{part: *mvPartSize, threshold: *mvThreshold}),
		withObjectProps(mvProps),
		withSelection(mvSelect))
	err = asSetupError(err)
	if err == nil {
		err = mover.copy()
	}
	if err == nil {
		err = missingKey(mover, "moved")
	}
	return err
}
