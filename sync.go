package main

import (
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// syncGiven is whether sync's --storage-class was given. It's declared before the flags that set it: Go initialises
// package variables in order, and a flag waiting for this one would move to the end of --help.
var syncGiven uploadFlagsGiven

// sync's flags and arguments; sync itself is made in the command table (commands.go).
var (
	syncSource          = syncOp.Arg("source", "file or s3 location").Required().String()
	syncDestination     = syncOp.Arg("destination", "file or s3 location").Required().String()
	syncQuiet           = syncOp.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	syncConcurrent      = concurrentFlag(syncOp, DefaultTransferConcurrent, transferConcurrentHelp)
	syncParallelListing = parallelListingFlag(syncOp)
	syncSSE             = syncOp.Flag("sse", "Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms. Without it, the bucket's default encryption applies.").PlaceHolder("AES256|aws:kms").Enum("AES256", "aws:kms")
	syncSSEKMSKeyID     = syncOp.Flag("sse-kms-key-id", "The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.").String()
	syncACL             = syncOp.Flag("acl", "Object ACL. Without it, none is sent.").Enum(string(types.ObjectCannedACLAuthenticatedRead),
		string(types.ObjectCannedACLAwsExecRead),
		string(types.ObjectCannedACLBucketOwnerFullControl),
		string(types.ObjectCannedACLBucketOwnerRead),
		string(types.ObjectCannedACLPrivate),
		string(types.ObjectCannedACLPublicRead),
		string(types.ObjectCannedACLPublicReadWrite))
	syncStorageClass = syncOp.Flag("storage-class", "Storage Class").Default(string(types.StorageClassStandard)).IsSetByUser(&syncGiven.storageClass).Enum(string(types.StorageClassStandard),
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
	syncDelete                  = syncOp.Flag("delete", "Once every copy has succeeded, delete what the destination has and the source doesn't, within the part of the destination the source maps onto (docs/commands/sync.md, Deleting with --delete). Nothing is deleted if anything failed.").Default("false").Bool()
	syncMaxDelete               = syncOp.Flag("max-delete", "With --delete, delete nothing (and exit 1) if there are more than N to delete").PlaceHolder("N").IsSetByUser(&syncMaxDeleteSet).Int()
	syncSizeOnly                = syncOp.Flag("size-only", "Copy only what differs in size from its destination, whatever the modification times").Default("false").Bool()
	syncChecksum                = syncOp.Flag("checksum", "Compare same-sized pairs by content (an S3 checksum or ETag, reading local files), not modification times (docs/commands/sync.md, Comparing with --checksum)").Default("false").Bool()
	syncSkipArchived            = skipArchivedFlag(syncOp)
	syncFollowSymlinks          = followSymlinksFlag(syncOp)
	syncSelect                  = selectFlagsFor(syncOp)
	syncMergeJoin               = syncOp.Flag("merge-join", "Compare the two sides as they are listed, in key order; --no-merge-join holds the destination's whole listing in memory instead, for a store that doesn't list keys in order (docs/commands/sync.md, Memory and key order)").Default("true").Bool()
	syncMaxBandwidth            = maxBandwidthFlag(syncOp)
)

// syncMaxDeleteSet is whether --max-delete was given: 0 is a limit too.
var syncMaxDeleteSet bool

func init() {
	addCommand(syncOp, command{run: runSync, quiet: syncQuiet})
}

// runSync copies what differs (s3sync.go).
func runSync(sess *awsSession, rep reporter) error {
	sess.limitBandwidth(*syncMaxBandwidth)
	var err error
	inputTemplate := flagsUploadTemplate(*syncACL, *syncStorageClass, *syncSSE, *syncSSEKMSKeyID)
	var syncer *BucketSyncer
	maxDelete, limitErr := syncDeleteLimit(*syncDelete, *syncMaxDelete, syncMaxDeleteSet)
	if limitErr != nil {
		return asSetupError(limitErr)
	}
	mode, modeErr := syncCompareMode(*syncSizeOnly, *syncChecksum)
	if modeErr != nil {
		return asSetupError(modeErr)
	}

	syncer, err = NewSync(*pDetectRegion, *syncSource, *syncDestination, *syncConcurrent, rep, sess, inputTemplate, *syncDestProfile, *syncAccelerate,
		withTransferSizes(transferSizes{part: *syncPartSize, threshold: *syncThreshold}),
		withObjectProps(syncProps),
		withUploadFlagsGiven(&syncGiven),
		withSkipArchived(*syncSkipArchived),
		withFollowSymlinks(*syncFollowSymlinks),
		withParallelListing(*syncParallelListing),
		withSelection(syncSelect))
	err = asSetupError(err)
	if err == nil {
		syncer.dryRun = *pDryRun
		syncer.noJoin = !*syncMergeJoin
		syncer.withCompare(mode)
		if *syncDelete {
			syncer.withDelete(maxDelete)
		}
		err = syncer.sync()
	}
	return err
}
