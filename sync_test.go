package main

import "slices"

func init() {
	wantFlags["sync"] = slices.Concat(uploadFlags, transferSizeFlagNames, objectPropsFlagNames)
}
