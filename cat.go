package main

import (
	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
)

// cat's flags and arguments, in the order --help lists them; cat itself is made in the command table (commands.go).
// cat is cp s3://bucket/key - (stdio.go) with its own defaults: nothing printed but errors, and 20 ranges at once.
var (
	catPath       = catCmd.Arg("S3Uri", "s3://bucket/key").Required().String()
	catConcurrent = concurrentFlag(catCmd, tarStreamParts, "Ranges of the object fetched at once: at most "+
		"100 MiB of them (20 at the default --part-size), at least 2, so over a 50MiB --part-size 2 ranges hold twice "+
		"the part size.")
	catPartSize = sizeFlag(catCmd, "part-size", "Size of the ranges the object is fetched in: 5MiB (the default) "+
		"to 5GiB, e.g. 64MiB.")
	catVersionID = versionIDFlag(catCmd.Flag("version-id", "Write this version of the object rather than its current one").
			PlaceHolder("ID"))
	catForce        = catCmd.Flag("force", "Write to stdout even when it's a terminal.").Bool()
	catMaxBandwidth = maxBandwidthFlag(catCmd)
)

func init() {
	addCommand(catCmd, command{run: runCat, noJSON: true, silent: true})
	catCmd.Validate(func(*kingpin.CmdClause) error {
		if err := (transferSizes{part: *catPartSize}).validate(); err != nil {
			return err
		}
		return streamObjectURI(*catPath)
	})
}

// runCat writes the object to stdout (copyS3ToStdout).
func runCat(sess *awsSession, rep reporter) error {
	sess.limitBandwidth(*catMaxBandwidth)
	if err := refuseTerminal(*catForce, "give --force"); err != nil {
		return err
	}
	// cat names one object, so its key is taken as typed, * and ? included, as head's and presign's are.
	literal := &selectFlags{raw: true}
	err := pinVersion(sess, *catPath, *catVersionID, false, literal)
	var copier *BucketCopier
	if err == nil {
		copier, err = NewBucketCopier(*pDetectRegion, *catPath, stdio, *catConcurrent, rep, sess,
			transfermanager.UploadObjectInput{}, "", false, false, withTransferSizes(transferSizes{part: *catPartSize}),
			withStreams(), withSelection(literal))
	}
	if err != nil {
		return asSetupError(err)
	}
	return copier.copy()
}
