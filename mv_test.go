package main

import "slices"

func init() {
	wantFlags["mv"] = slices.Concat([]string{"quiet q false", "recursive r false", "concurrent c 256", "sse  AES256",
		"sse-kms-key-id  ", "acl  private", "storage-class  STANDARD"}, transferSizeFlagNames, objectPropsFlagNames,
		selectFlagNames, overwriteFlagNames, []string{"skip-archived  ", "follow-symlinks  false", "version-id  ", "parallel-listing  true"})
}
