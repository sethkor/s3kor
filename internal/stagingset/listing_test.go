package stagingset

import (
	"slices"
	"strings"
	"testing"
)

// The layouts are the ones the benchmark's expectations are written for (issue 199): a change to one means reseeding.
func TestListingLayouts(t *testing.T) {
	want := map[string]int{"big": 100000, "flat": 20000, "mixed": 5000, "tiny": 10000, "smallfirst": 26012,
		"medium": 32000, "loosefirst": 41500, "twohuge": 40000}
	all := map[string]bool{}
	for _, l := range Layouts() {
		keys := l.Keys()
		if len(keys) != want[l.Name] {
			t.Errorf("%s: %d keys, want %d", l.Name, len(keys), want[l.Name])
		}
		// S3 lists in key order: the layout must be in that order as made, so its folders come where the
		// benchmark expects them (mixed's big folder first).
		if !slices.IsSorted(keys) {
			t.Errorf("%s: keys not made in S3's key order", l.Name)
		}
		for _, k := range keys {
			if !strings.HasPrefix(k, l.Prefix()) {
				t.Errorf("%s: key %s outside %s", l.Name, k, l.Prefix())
			}
			if all[k] {
				t.Errorf("%s: %s twice", l.Name, k)
			}
			all[k] = true
		}
	}
	if len(all) != ListingSummary(ListingKeys()).Keys {
		t.Errorf("ListingKeys has %d keys, the layouts %d", ListingSummary(ListingKeys()).Keys, len(all))
	}
	for _, o := range Objects() {
		if strings.HasPrefix(o.Key, ListingPrefix) {
			t.Errorf("%s: a golden set object under %s", o.Key, ListingPrefix)
		}
	}
}

// What the parallel listing decides from the first page (1,000 keys): the folders it falls in.
func TestListingFirstPage(t *testing.T) {
	want := map[string]int{"big": 1, "flat": 0, "mixed": 1, "tiny": 500, "smallfirst": 1, "medium": 1,
		"loosefirst": 0, "twohuge": 1}
	for _, l := range Layouts() {
		folders := map[string]bool{}
		for _, k := range l.Keys()[:1000] {
			if f, _, ok := strings.Cut(strings.TrimPrefix(k, l.Prefix()), "/"); ok {
				folders[f] = true
			}
		}
		if len(folders) != want[l.Name] {
			t.Errorf("%s: first page in %d folders, want %d", l.Name, len(folders), want[l.Name])
		}
	}
}
