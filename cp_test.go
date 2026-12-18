package main

import (
	"slices"
	"strings"
	"testing"
)

func init() {
	wantFlags["cp"] = slices.Concat([]string{"recursive r False", "tar  ", "tar-manifest  ", "version-id  ", "expected-size  "}, uploadFlags,
		transferSizeFlagNames, objectPropsFlagNames, overwriteFlagNames, selectFlagNames)
}

// https://github.com/sethkor/s3kor/issues/159: cp without -r lists every key its source prefixes, so filters on a
// source that is a bare prefix are refused, as with -r; a folder, a wildcard, the whole bucket or a local source are
// fine.
func TestFiltersNeedFolder(t *testing.T) {
	sf := &selectFlags{rules: []filterRule{{pattern: "secret/*", glob: mustGlob(t, "secret/*", true)}}}
	for _, tc := range []struct {
		source    string
		sf        *selectFlags
		recursive bool
		refused   bool
	}{
		{"s3://b/logs", sf, false, true},
		{"s3://b/a/logs", sf, false, true},
		{"s3://b/logs", nil, false, false},
		{"s3://b/logs/", sf, false, false},
		{"s3://b/logs/*.gz", sf, false, false},
		{"s3://b", sf, false, false},
		{"s3://b/", sf, false, false},
		{"/tmp/logs", sf, false, false},
		{"s3://b/logs/", sf, true, false}, // -r: resolveSelection's own check
	} {
		u, err := parseLocation(tc.source)
		if err != nil {
			t.Fatal(err)
		}
		sel, err := resolveSelection(u, tc.sf, tc.recursive)
		if err != nil {
			t.Fatalf("%s: %v", tc.source, err)
		}
		err = filtersNeedFolder(*u, sel, tc.recursive)
		if refused := err != nil; refused != tc.refused || (refused && !strings.Contains(err.Error(), "ending in /")) {
			t.Errorf("cp %s (filters %v, -r %v): %v, want refused: %v", tc.source, tc.sf != nil, tc.recursive, err, tc.refused)
		}
	}
}
