package main

// ls's flags and arguments; ls itself is made in the command table (commands.go).
var (
	lsAllVersions = ls.Flag("all-versions", "List all versions").Default("false").Bool()
	lsConcurrent  = concurrentFlag(ls, DefaultConcurrent, "Maximum number of objects to work on at once.")
	lsPath        = ls.Arg("S3Uri", "S3 URL").Required().String()
	lsSelect      = selectFlagsFor(ls)
)

func init() {
	addCommand(ls, command{run: runLs})
}

// runLs lists the objects (list.go).
func runLs(sess *awsSession, rep reporter) error {
	var err error
	var lister *BucketLister
	lister, err = NewBucketLister(*pDetectRegion, *lsPath, *lsAllVersions, *lsConcurrent, sess, lsSelect)
	err = asSetupError(err)
	if err == nil {
		if jsonRep, _ := rep.(*jsonReporter); jsonRep != nil {
			lister.json = jsonRep
			jsonRep.start(layoutCount)
		}
		err = lister.List(*lsAllVersions)
	}
	return err
}
