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

// Layout is one listing layout: a prefix under ListingPrefix, its folders in order, then its keys outside any folder.
type Layout struct {
	Name   string // the prefix under ListingPrefix, without its /
	Expect string // what the parallel listing should do with it, for the benchmark's summary
	// Faster, when set, is the most du on the ref may take as a fraction of ls's time on the same build (ls lists
	// serially in every build), once the ref traces its listing (du --debug logs "list request"): a layout the
	// parallel listing must speed up, so that a level judged mostly small too early, listed serially, fails the run
	// instead of passing as "no slower than master".
	Faster  float64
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
		{Name: "big", Expect: "du several times faster than ls", Faster: 0.5, Folders: folders("f", 16, 6250)},
		// No folders to fan out to, so du lists serially.
		{Name: "flat", Expect: "the same: serial", Flat: 20000},
		// The first page is all in the big folder, so du fans out; after 32 small folders it lists the rest serially.
		{Name: "mixed", Expect: "about the same: fans out, then serial after 32 small folders",
			Folders: append([]Folder{{Name: "0big", Count: 2000}}, folders("f", 3000, 1)...)},
		// The first page spreads over 500 folders (more than 4), so du lists serially.
		{Name: "tiny", Expect: "about the same: serial", Folders: folders("f", 5000, 2)},
		// A few one-key folders after the big one, then folders of 1,000: the folders listed first are mostly small,
		// but the level isn't. A listing that judges it on too few folders lists the big ones serially.
		{Name: "smallfirst", Expect: "faster: the folders of 1,000 still fan out", Faster: 0.6,
			Folders: append(append([]Folder{{Name: "0big", Count: 2000}}, folders("f", 12, 1)...),
				folders("g", 24, 1000)...)},
		// 200 folders of 150 keys, each one page but over 100 keys: not small, so they fan out, 16 at a time, and a
		// level of more folders than a short delimited page holds.
		{Name: "medium", Expect: "faster: folders of 150 fan out", Faster: 0.6,
			Folders: append([]Folder{{Name: "0big", Count: 2000}}, folders("f", 200, 150)...)},
	}
}

// Prefix is the layout's prefix in the bucket, with its /.
func (l Layout) Prefix() string { return ListingPrefix + l.Name + "/" }

// Keys is the layout's keys, in S3's key order.
func (l Layout) Keys() []string {
	var out []string
	for _, f := range l.Folders {
		for i := range f.Count {
			out = append(out, fmt.Sprintf("%s%s/k%04d", l.Prefix(), f.Name, i))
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
