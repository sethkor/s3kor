package main

// ls's flags and arguments; ls itself is made in the command table (commands.go).
var (
	lsAllVersions = ls.Flag("all-versions", "List all versions").Default("false").Bool()
	lsMultiPart   = ls.Flag("multi-part", "List the multipart uploads in progress under the key or prefix, "+
		"not the objects: when each started, its storage class, parts, "+
		"size so far, upload ID and key").Default("false").Bool()
	lsConcurrent = concurrentFlag(ls, DefaultConcurrent, "Maximum number of objects to work on at once.")
	lsPath       = optionalArg(ls.Arg("S3Uri", "S3 URL. Without one, ls lists your buckets."))
	lsSelect     = selectFlagsFor(ls)
)

func init() {
	addCommand(ls, command{run: runLs})
}

// runLs lists the objects (list.go), with --multi-part the uploads in progress (uploads.go), or without an argument the
// buckets (lsbuckets.go).
func runLs(sess *awsSession, rep reporter) error {
	jsonRep, _ := rep.(*jsonReporter)
	if *lsMultiPart {
		return runLsUploads(sess, jsonRep)
	}
	if !lsPath.given {
		return runLsBuckets(sess, jsonRep)
	}
	var err error
	var lister *BucketLister
	lister, err = NewBucketLister(*pDetectRegion, lsPath.value, *lsAllVersions, *lsConcurrent, sess, lsSelect)
	err = asSetupError(err)
	if err == nil {
		if jsonRep != nil {
			lister.json = jsonRep
			jsonRep.start(layoutCount)
		}
		err = lister.List(*lsAllVersions)
	}
	return err
}
