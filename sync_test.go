package main

import "slices"

func init() {
	wantFlags["sync"] = slices.Concat([]string{"delete  false", "max-delete  ", "size-only  false", "checksum  false"}, uploadFlags, transferSizeFlagNames,
		objectPropsFlagNames, selectFlagNames)
}
