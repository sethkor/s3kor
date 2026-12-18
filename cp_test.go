package main

import "slices"

func init() {
	wantFlags["cp"] = slices.Concat([]string{"recursive r False", "tar  ", "tar-manifest  ", "version-id  ", "expected-size  "}, uploadFlags,
		transferSizeFlagNames, objectPropsFlagNames, overwriteFlagNames, selectFlagNames)
}
