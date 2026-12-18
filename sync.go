package main

import (
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// sync's flags and arguments; sync itself is made in the command table (commands.go).
var (
	syncSource      = syncOp.Arg("source", "file or s3 location").Required().String()
	syncDestination = syncOp.Arg("destination", "file or s3 location").Required().String()
	syncQuiet       = syncOp.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	syncConcurrent  = concurrentFlag(syncOp, DefaultTransferConcurrent, transferConcurrentHelp)
	syncSSE         = syncOp.Flag("sse", "Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms.").Default("AES256").Enum("AES256", "aws:kms")
	syncSSEKMSKeyID = syncOp.Flag("sse-kms-key-id", "The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.").String()
	syncACL         = syncOp.Flag("acl", "Object ACL").Default(string(types.ObjectCannedACLPrivate)).Enum(string(types.ObjectCannedACLAuthenticatedRead),
		string(types.ObjectCannedACLAwsExecRead),
		string(types.ObjectCannedACLBucketOwnerFullControl),
		string(types.ObjectCannedACLBucketOwnerRead),
		string(types.ObjectCannedACLPrivate),
		string(types.ObjectCannedACLPublicRead),
		string(types.ObjectCannedACLPublicReadWrite))
	syncStorageClass = syncOp.Flag("storage-class", "Storage Class").Default(string(types.StorageClassStandard)).Enum(string(types.StorageClassStandard),
		string(types.StorageClassStandardIa),
		string(types.StorageClassDeepArchive),
		string(types.StorageClassGlacier),
		string(types.StorageClassOnezoneIa),
		string(types.StorageClassReducedRedundancy),
		string(types.StorageClassIntelligentTiering))
	syncDestProfile             = syncOp.Flag("dest-profile", "Destination bucket AWS credentials/config file profile to use if different from --profile").String()
	syncAccelerate              = syncOp.Flag("accelerate", "Upload to the destination bucket through S3 Transfer Acceleration, which the bucket must have enabled").Default("false").Bool()
	syncPartSize, syncThreshold = transferSizeFlagsFor(syncOp)
	syncProps                   = objectPropsFlagsFor(syncOp)
)

func init() {
	addCommand(syncOp, command{run: runSync, quiet: syncQuiet})
}

// runSync copies what differs (s3sync.go).
func runSync(sess *awsSession, rep reporter) error {
	var err error
	inputTemplate := flagsUploadTemplate(*syncACL, *syncStorageClass, *syncSSE, *syncSSEKMSKeyID)
	var syncer *BucketSyncer

	syncer, err = NewSync(*pDetectRegion, *syncSource, *syncDestination, *syncConcurrent, rep, sess, inputTemplate, *syncDestProfile, *syncAccelerate,
		withTransferSizes(transferSizes{part: *syncPartSize, threshold: *syncThreshold}),
		withObjectProps(syncProps))
	err = asSetupError(err)
	if err == nil {
		err = syncer.sync()
	}
	return err
}
