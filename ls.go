package main

// ls's flags and arguments; ls itself is made in the command table (commands.go).
var (
	lsAllVersions = ls.Flag("all-versions", "List all versions").Default("false").Bool()
	lsMultiPart   = ls.Flag("multi-part", "List the multipart uploads in progress under the key or prefix, "+
		"not the objects: when each started, its storage class, parts, "+
		"size so far, upload ID and key").Default("false").Bool()
	lsLong = ls.Flag("long", "Before each key, its modification time (UTC), size in bytes and storage class, with tabs between "+
		"(docs/commands/ls.md); without an S3 URL, each bucket's creation date and Region").Short('l').Default("false").Bool()
	lsHumanize = ls.Flag("humanize", "With --long, sizes in binary units (KiB, MiB, GiB), rather than bytes").Default("false").Bool()
	lsFolders  = ls.Flag("folders", "List one level only: the folders directly under the prefix, each ending in /, and the "+
		"objects beside them").Default("false").Bool()
	lsConcurrent = concurrentFlag(ls, DefaultConcurrent, "Maximum number of key ranges of a large prefix to list at once, "+
		"beside the first (never more than 16).")
	lsParallelListing = ls.Flag("parallel-listing", "List a large prefix by several key ranges at once, still printed in key "+
		"order; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order "+
		"(docs/concurrency.md)").Default("true").Bool()
	lsPath   = optionalArg(ls.Arg("S3Uri", "S3 URL. Without one, ls lists your buckets."))
	lsSelect = selectFlagsFor(ls)
)

func init() {
	addCommand(ls, command{run: runLs})
}

// runLs lists the objects (list.go), with --folders one level of them (lsview.go), with --multi-part the uploads in
// progress (uploads.go), or without an argument the buckets (lsbuckets.go).
func runLs(sess *awsSession, rep reporter) error {
	jsonRep, _ := rep.(*jsonReporter)
	view := lsView{long: *lsLong, humanize: *lsHumanize, folders: *lsFolders}
	if err := checkLsView(view, lsPath.given, *lsAllVersions, *lsMultiPart, jsonRep != nil, lsSelect); err != nil {
		return asSetupError(err)
	}
	if *lsMultiPart {
		return runLsUploads(sess, jsonRep)
	}
	if !lsPath.given {
		return runLsBuckets(sess, view.long, jsonRep)
	}
	if view.folders {
		if err := checkLevelPattern(lsPath.value, lsSelect); err != nil {
			return asSetupError(err)
		}
	}
	var err error
	var lister *BucketLister
	lister, err = NewBucketLister(*pDetectRegion, lsPath.value, *lsAllVersions, *lsConcurrent, sess, lsSelect)
	err = asSetupError(err)
	if err == nil {
		lister.view, lister.serial = view, !*lsParallelListing
		if jsonRep != nil {
			lister.json = jsonRep
			jsonRep.start(layoutCount)
		}
		if view.folders {
			return lister.listLevel()
		}
		err = lister.List(*lsAllVersions)
	}
	return err
}
