package main

import (
	"fmt"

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
	return key > r.startAfter && (r.stopAt == "" || key <= r.stopAt)
}

// past reports whether key, and so every key a sorted listing gives after it, is beyond --stop-at.
func (r keyRange) past(key string) bool {
	return r.stopAt != "" && key > r.stopAt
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

// inRange reports whether a key (or local path relative to the source folder, with /) is inside the selection's
// --start-after and --stop-at. A nil selection keeps everything.
func (s *selection) inRange(key string) bool {
	return s == nil || s.keys.in(key)
}

// pastRange reports whether a listing, which gives keys in order, has gone beyond --stop-at at key, so it can stop.
func (s *selection) pastRange(key string) bool {
	return s != nil && s.keys.past(key)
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
