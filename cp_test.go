package main

import "slices"

func init() {
	wantFlags["cp"] = slices.Concat([]string{"recursive r False", "tar  ", "tar-manifest  ", "version-id  ", "force  "}, uploadFlags,
		transferSizeFlagNames, objectPropsFlagNames, overwriteFlagNames)
}
