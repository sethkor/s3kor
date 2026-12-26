package main

import "slices"

func init() {
	wantFlags["sync"] = slices.Concat([]string{"delete  false", "max-delete  ", "size-only  false", "checksum  false", "skip-archived  ", "follow-symlinks  false", "merge-join  true", "parallel-listing  true",
		"max-bandwidth  "}, uploadFlags, transferSizeFlagNames,
		objectPropsFlagNames, selectFlagNames)
}
