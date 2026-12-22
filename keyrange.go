package main

import (
	"fmt"
	"strings"

	"github.com/alecthomas/kingpin/v2"
)

// Key-range bounds (https://github.com/sethkor/s3kor/issues/190): --start-after and --stop-at limit a command to the
// keys after one key and up to another, to resume a large job where it stopped, or to split one across several
// machines (--stop-at m on one, --start-after m on the next: every key is in exactly one).
//
// A bound is compared with a whole S3 key (bucket-relative, the source's folder included), or for a local source with
// the file's path relative to the source folder, with /. Keys compare byte by byte, UTF-8's binary order, which is the
// order a general purpose S3 bucket lists them in.

// keyRange is a command's --start-after and --stop-at; the zero value keeps every key.
type keyRange struct {
	startAfter, stopAt string // "" when not given
}

// set reports whether either bound was given.
func (r keyRange) set() bool {
	return r.startAfter != "" || r.stopAt != ""
}

// in reports whether key is after --start-after (exclusive) and up to --stop-at (inclusive).
func (r keyRange) in(key string) bool {
	return (r.startAfter == "" || key > r.startAfter) && (r.stopAt == "" || key <= r.stopAt)
}

// past reports whether key, and so every key a sorted listing gives after it, is beyond --stop-at.
func (r keyRange) past(key string) bool {
	return r.stopAt != "" && key > r.stopAt
}

// misses reports whether no key starting with prefix is in the range.
func (r keyRange) misses(prefix string) bool {
	return r.past(prefix) || (r.startAfter > prefix && !strings.HasPrefix(r.startAfter, prefix))
}

// rebase is the range of the keys to+name whose from+name is in r: a sync's range is of the source's keys, and its
// destination has the same names below another root. A bound outside from's keys leaves out all of them or none.
func (r keyRange) rebase(from, to string) keyRange {
	none := keyRange{startAfter: to + "\U0010FFFF"} // after every name: U+10FFFF is the greatest character
	var out keyRange
	if r.startAfter != "" {
		if name, ok := strings.CutPrefix(r.startAfter, from); ok {
			out.startAfter = to + name
		} else if r.startAfter > from {
			return none
		}
	}
	if r.stopAt != "" {
		if name, ok := strings.CutPrefix(r.stopAt, from); ok && to+name != "" {
			out.stopAt = to + name
		} else if ok || r.stopAt < from {
			return none
		}
	}
	return out
}

// check refuses a range that can select nothing.
func (r keyRange) check() error {
	if r.startAfter != "" && r.stopAt != "" && r.stopAt <= r.startAfter {
		return fmt.Errorf("--stop-at %q isn't after --start-after %q: nothing would be selected", r.stopAt, r.startAfter)
	}
	return nil
}

// keyRangeFlagsFor adds --start-after and --stop-at to cmd.
func keyRangeFlagsFor(cmd *kingpin.CmdClause, r *keyRange) {
	cmd.Flag("start-after", "Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local "+
		"source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.").
		PlaceHolder("KEY").StringVar(&r.startAfter)
	cmd.Flag("stop-at", "Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: "+
		"--stop-at KEY on one run, --start-after KEY on the next.").
		PlaceHolder("KEY").StringVar(&r.stopAt)
}

// pastRange reports whether a listing, which gives keys in order, has gone beyond --stop-at at key, so it can stop.
func (s *selection) pastRange(key string) bool {
	return s != nil && s.keys.past(key)
}

// isDirectoryBucket reports whether bucket is an S3 directory bucket (S3 Express One Zone), whose name ends in
// --x-s3, or an access point alias for one, ending in --xa-s3. A directory bucket doesn't list its keys in order, and
// its ListObjectsV2 takes no StartAfter.
func isDirectoryBucket(bucket string) bool {
	return strings.HasSuffix(bucket, "--x-s3") || strings.HasSuffix(bucket, "--xa-s3")
}

// rangeListing applies --start-after and --stop-at to one S3 listing of bucket. Stopping early at --stop-at trusts
// the listing to give keys in order, as a general purpose bucket does. A directory bucket doesn't, and an S3-compatible
// store might not, so there it lists every key and matchKey alone keeps the range
// (https://github.com/sethkor/s3kor/issues/217): it never stops early for a directory bucket, nor for the rest of a
// listing once a key has come out of order. The check sees only the pages listed so far: a store that doesn't sort
// can still stop at a page that ends past --stop-at before any key out of order has shown.
type rangeListing struct {
	sel       *selection
	directory bool   // a directory bucket: no StartAfter
	unsorted  bool   // a directory bucket, or keys seen out of order: never stop early
	floor     string // the greatest key of the pages before: no later key may sort before it
	pageMax   string // the greatest key of this page so far
}

// rangeListing starts a listing of bucket under s's key range (s may be nil).
func (s *selection) rangeListing(bucket string) *rangeListing {
	dir := isDirectoryBucket(bucket)
	return &rangeListing{sel: s, directory: dir, unsorted: dir}
}

// startAfter is the key to start the listing after ("" for none): none for a directory bucket, which takes none.
func (r *rangeListing) startAfter() string {
	if r.directory {
		return ""
	}
	return r.sel.startAfter()
}

// mayStop reports whether the listing can still stop early: --stop-at was given and the keys have been in order.
func (r *rangeListing) mayStop() bool {
	return !r.unsorted && r.sel != nil && r.sel.keys.stopAt != ""
}

// keys checks one list of a page's n keys, in the order the listing gave them: each must sort at or after the one
// before it and the pages before. A versions listing's page has two lists, versions and delete markers, each in order.
func (r *rangeListing) keys(n int, key func(i int) string) {
	if !r.mayStop() {
		return
	}
	prev := r.floor
	for i := range n {
		k := key(i)
		if k < prev {
			r.unsorted = true
			return
		}
		prev = k
		r.pageMax = max(r.pageMax, k)
	}
}

// stop ends a page whose keys have gone through keys, and reports whether the listing can stop after it: its keys
// have been in order so far and end (the page's last key, or a versions listing's NextKeyMarker) is past --stop-at.
func (r *rangeListing) stop(end string) bool {
	if !r.mayStop() {
		return false
	}
	r.floor = max(r.floor, r.pageMax)
	return r.sel.pastRange(end)
}

// startAfter is the key to start an S3 listing after ("" for none).
func (s *selection) startAfter() string {
	if s == nil {
		return ""
	}
	return s.keys.startAfter
}

// keyFilterNames names the flags that select by key, for a note on a key they leave out.
func (s *selection) keyFilterNames() string {
	if s != nil && s.keys.set() {
		return "--include/--exclude, --start-after or --stop-at"
	}
	return "--include/--exclude"
}
