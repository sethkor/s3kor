package stagingset

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
)

// ListingPrefix holds the listing key set: many 1-byte objects in layouts that time the parallel listing on real S3
// (.github/workflows/bench-listing.yml; https://github.com/sethkor/s3kor/issues/199). Its keys are made by a rule
// (Layouts), not listed one by one, and the manifest holds only their count and a checksum (ListingSummary).
const ListingPrefix = "listing/"

// ListingContent is every listing object's one byte.
const ListingContent = "x"

// Layout is one listing layout: a prefix under ListingPrefix, its loose keys, then its folders in order, then its flat
// keys. Loose and flat keys are both outside any folder.
type Layout struct {
	Name   string // the prefix under ListingPrefix, without its /
	Expect string // what the parallel listing should do with it, for the benchmark's summary
	// Faster, when set, is the most ls, du or compare on the benchmark's ref may take as a fraction of the time that
	// one page at a time (ls --no-parallel-listing) takes on the same build, once the ref traces its listing (--debug logs "list request"):
	// a layout the parallel listing must speed up, so that a level judged mostly small too early, and listed
	// serially, fails the run instead of passing as no slower than master.
	Faster float64
	// Above, when set, is what listing the layout by its prefix without the / should do: the benchmark times that too,
	// over the same objects, and holds it to Faster.
	Above   string
	Loose   int // keys directly under the layout's prefix, before its folders
	Folders []Folder
	Flat    int // keys directly under the layout's prefix, after its folders
}

// Folder is Count keys in one folder of a layout.
type Folder struct {
	Name  string
	Count int
}

// Layouts is the listing key set, as the table in CONTRIBUTING.md ("Listing benchmark") gives it.
// Folder and key names are zero-padded, so S3's key order is the order they're made in.
func Layouts() []Layout {
	folders := func(prefix string, n, keys int) []Folder {
		out := make([]Folder, n)
		for i := range out {
			out[i] = Folder{Name: fmt.Sprintf("%s%04d", prefix, i), Count: keys}
		}
		return out
	}
	return []Layout{
		// The first page is all in one folder, so du lists the 16 folders at once.
		{Name: "big", Expect: "several times faster", Faster: 0.5, Folders: folders("f", 16, 6250)},
		// No folders to fan out to, so du lists it by several key ranges at once. compare joins its two sides by key range
		// too (joinranges.go). From above, both find the one folder first, then do the same.
		{Name: "flat", Expect: "faster: key ranges at once", Faster: 0.7,
			Above: "faster: key ranges at once, once the one folder is found", Flat: 20000},
		// The first page is all in the big folder, so du lists folders alongside its serial listing, until they
		// turn out small.
		{Name: "mixed", Expect: "about the same: serial, folders alongside it until they turn out small",
			Folders: append([]Folder{{Name: "0big", Count: 2000}}, folders("f", 3000, 1)...)},
		// The first page spreads over 500 folders (more than 4), so du lists serially. ls, which doesn't go by folder, splits
		// this one by key range too (listordered.go).
		{Name: "tiny", Expect: "about the same: serial", Folders: folders("f", 5000, 2)},
		// The first page is all in the big folder; then a few one-key folders before folders of 1,000. The folders
		// listed first are mostly small, but the level isn't: a judgement made on too few folders lists the big ones
		// serially.
		{Name: "smallfirst", Expect: "faster: the folders of 1,000 still listed alongside", Faster: 0.6,
			Folders: append(append([]Folder{{Name: "0big", Count: 2000}}, folders("f", 12, 1)...),
				folders("g", 24, 1000)...)},
		// The first page is all in the big folder; then 200 folders of 150 keys, each one page but over
		// smallFolderKeys: not small, so they are listed alongside, 16 at a time.
		{Name: "medium", Expect: "faster: folders of 150 listed alongside", Faster: 0.6,
			Folders: append([]Folder{{Name: "0big", Count: 2000}}, folders("f", 200, 150)...)},
		// Over a page of keys in no folder, then 16 folders of 2,500 (named to sort after the keys). The first page has no
		// folder, so du and compare go by key range, from above too, where the one folder is gone down into first (list.go,
		// feedLevel), and split the ranges where the folders begin once they run into one (folderpoints.go).
		// Faster catches only a return to nearly serial: compare has taken up to 0.45 of one page at a time, which varies by a
		// quarter between runs, and without those splits 0.31 to 0.51. For less than that, compare with the base's time.
		{Name: "loosefirst", Expect: "faster: key ranges at once, split at the folders",
			Above:  "faster: key ranges at once, split at the folders, once the one folder is found",
			Faster: 0.6, Loose: 1500, Folders: folders("m", 16, 2500)},
		// Two huge folders: far fewer than there are workers, so each is shared out among them by key range (hugefolders.go
		// for du, folderjoin.go for compare). With one worker to a folder, du takes about half as long as one
		// page at a time.
		{Name: "twohuge", Expect: "faster: each folder's key ranges at once", Faster: 0.45, Folders: folders("f", 2, 20000)},
	}
}

// Prefix is the layout's prefix in the bucket, with its /.
func (l Layout) Prefix() string { return ListingPrefix + l.Name + "/" }

// Keys is the layout's keys, in S3's key order.
func (l Layout) Keys() []string {
	var out []string
	for i := range l.Loose {
		out = append(out, fmt.Sprintf("%sk%05d", l.Prefix(), i))
	}
	for _, f := range l.Folders {
		digits := 4
		if f.Count > 10000 { // so that key order is still the order they're made in
			digits = 5
		}
		for i := range f.Count {
			out = append(out, fmt.Sprintf("%s%s/k%0*d", l.Prefix(), f.Name, digits, i))
		}
	}
	for i := range l.Flat {
		out = append(out, fmt.Sprintf("%sk%05d", l.Prefix(), i))
	}
	return out
}

// ListingKeys is every key of the listing set, sorted.
func ListingKeys() []string {
	var out []string
	for _, l := range Layouts() {
		out = append(out, l.Keys()...)
	}
	slices.Sort(out)
	return out
}

// Listing is the listing set as the manifest records it: how many keys, and the SHA-256 of their sorted keys, each
// followed by a newline. Every object holds ListingContent.
type Listing struct {
	Keys   int    `json:"keys"`
	SHA256 string `json:"sha256"`
}

// ListingSummary is the listing set's manifest entry for these keys.
func ListingSummary(keys []string) Listing {
	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k + "\n"))
	}
	return Listing{Keys: len(keys), SHA256: hex.EncodeToString(h.Sum(nil))}
}
