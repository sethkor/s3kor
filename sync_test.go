package main

import "slices"

func init() {
	wantFlags["sync"] = slices.Concat([]string{"delete  false", "max-delete  "}, uploadFlags, transferSizeFlagNames,
		objectPropsFlagNames, selectFlagNames)
}
