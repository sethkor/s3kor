package main

// rm's flags and arguments; rm itself is made in the command table (commands.go).
var (
	rmQuiet           = rm.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	rmRecursive       = rm.Flag("recursive", "Recurisvley delete").Short('r').Default("false").Bool()
	rmAllVersions     = rm.Flag("all-versions", "Delete all versions and delete markers").Default("false").Bool()
	rmMultiParts      = rm.Flag("multi-part", "Also abort the in-progress multipart uploads of the keys rm selects").Default("false").Bool()
	rmConcurrent      = concurrentFlag(rm, DefaultConcurrent, "Maximum number of objects to work on at once.")
	rmParallelListing = parallelListingFlag(rm)
	rmPath            = rm.Arg("S3Uri", "S3 URL").Required().String()
	rmVersionID       = versionIDFlag(rm.Flag("version-id", "Delete this version of the object for good (or this delete "+
		"marker: if it's the current version, the version before it becomes current), rather than adding a delete "+
		"marker; without -r or --all-versions").PlaceHolder("ID"))
	rmSelect = selectFlagsFor(rm)
)

func init() {
	addCommand(rm, command{run: runRm, quiet: rmQuiet})
}

// runRm deletes the objects (delete.go).
func runRm(sess *awsSession, rep reporter) error {
	var err error
	var deleter *BucketDeleter
	if *rmVersionID != "" {
		_, _, err = versionedObject(*rmPath, *rmRecursive || *rmAllVersions, rmSelect)
	}
	if err == nil {
		deleter, err = NewBucketDeleter(*pDetectRegion, *rmPath, rep, *rmConcurrent, *rmAllVersions, *rmRecursive, *rmMultiParts, sess, rmSelect)
	}
	err = asSetupError(err)
	if err == nil {
		deleter.dryRun = *pDryRun
		deleter.versionID = *rmVersionID
		deleter.lister.serial = !*rmParallelListing
		err = deleter.delete()
	}
	return err
}
