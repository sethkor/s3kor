package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// linkSpellings are the ways to write the path of a link to a folder. The system takes the last two as the folder: an
// Lstat follows the link.
func linkSpellings(link string) []string {
	sep := string(filepath.Separator)
	return []string{link, link + sep, link + sep + "."}
}

// https://github.com/sethkor/s3kor/issues/387: a source folder that is itself a link isn't followed without
// --follow-symlinks, however its path is written: sync skips it with the note, and sync --delete and compare refuse it,
// rather than taking it as an empty folder.
func TestLinkedSyncSource(t *testing.T) {
	outside, dir := t.TempDir(), t.TempDir()
	writeTree(t, outside, []string{"d/x"})
	makeLinks(t, dir, map[string]string{"link": outside})
	for _, source := range linkSpellings(filepath.Join(dir, "link")) {
		for _, run := range linkRuns {
			keys, rec, err := dryRunUpload(t, run, source)
			if err != nil || len(keys) != 0 || !noteWith(rec, "1 symbolic link in the source skipped") {
				t.Errorf("%s %s: uploads %q, notes %q, %v; want the note alone", run, source, keys, rec.notes, err)
			}
			keys, rec, err = dryRunUpload(t, run, source, withFollowSymlinks(true))
			if err != nil || !slices.Equal(keys, []string{"d/x"}) || len(rec.notes) != 0 {
				t.Errorf("%s --follow-symlinks %s: uploads %q, notes %q, %v; want d/x", run, source, keys, rec.notes, err)
			}
		}
		for _, follow := range []bool{false, true} {
			for _, compare := range []bool{false, true} {
				stub := &deleteStub{keys: []string{"p/d/x", "p/gone"}}
				rec := &recordingReporter{}
				sy, err := NewSync(false, source, "s3://bucket/p", 4, rec, offlineSessionWith(t, stub.client()),
					uploadTemplate(), "", false, withFollowSymlinks(follow))
				if err != nil {
					t.Fatal(err)
				}
				name := "sync --delete"
				if compare {
					name = "compare"
					sy.withCompare(compareSizeOnly)
					waitOrFail(t, func() { err = sy.compare() })
				} else {
					sy.withDelete(-1)
					waitOrFail(t, func() { err = sy.sync() })
				}
				if !follow {
					if err == nil || !strings.Contains(err.Error(), "is a symbolic link") || len(rec.events) != 0 {
						t.Errorf("%s %s: %v, events %+v; want it refused as a symbolic link", name, source, err, rec.events)
					}
					continue
				}
				if gone := opsOf(rec, opDelete, opOnlyDest); err != nil || len(gone) != 1 || !strings.HasSuffix(gone[0], "p/gone") {
					t.Errorf("%s --follow-symlinks %s: %v, only at the destination %q; want p/gone", name, source, err, gone)
				}
			}
		}
	}
}

// opsOf is the destinations, or else the sources, of rec's events of ops, sorted.
func opsOf(rec *recordingReporter, ops ...op) []string {
	var names []string
	for _, ev := range rec.events {
		if slices.Contains(ops, ev.op) {
			names = append(names, ev.dst+ev.src)
		}
	}
	slices.Sort(names)
	return names
}

// https://github.com/sethkor/s3kor/issues/387: a destination folder that is itself a link is the folder it leads to:
// what is in it is found, so it isn't downloaded again, --delete deletes from it, and compare sees it.
func TestLinkedSyncDestination(t *testing.T) {
	sizes := map[string]int64{"a": 1, "b": 1}
	for _, noJoin := range []bool{false, true} {
		for i := range linkSpellings("") {
			for _, compare := range []bool{false, true} {
				outside, dir := t.TempDir(), t.TempDir()
				writeTree(t, outside, []string{"a", "extra", "sub/extra"})
				makeLinks(t, dir, map[string]string{"mid": outside, "link": "mid"})
				link := filepath.Join(dir, "link")
				dest := linkSpellings(link)[i]
				var rec *recordingReporter
				var err error
				if compare {
					rec = &recordingReporter{}
					var sy *BucketSyncer
					if sy, err = NewSync(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, sizedObjectsStub(sizes)),
						uploadTemplate(), "", false); err != nil {
						t.Fatal(err)
					}
					sy.noJoin = noJoin
					sy.withCompare(compareSizeOnly)
					waitOrFail(t, func() { err = sy.compare() })
				} else {
					rec, err = syncInto(t, sizedObjectsStub(sizes), dest, func(sy *BucketSyncer) {
						sy.noJoin = noJoin
						sy.withDelete(-1)
					})
				}
				name := fmt.Sprintf("%s, no join %v, compare %v", dest, noJoin, compare)
				if err != nil {
					t.Errorf("%s: %v", name, err)
				}
				extra := []string{filepath.Join(link, "extra"), filepath.Join(link, "sub", "extra")}
				if got := opsOf(rec, opDelete, opOnlyDest); !slices.Equal(got, extra) {
					t.Errorf("%s: only at the destination %q, want %q", name, got, extra)
				}
				if got := opsOf(rec, opSkip, opSame); len(got) != 1 || !strings.HasSuffix(got[0], "s3://bucket/a") {
					t.Errorf("%s: up to date %q, want a", name, got)
				}
				if got := opsOf(rec, opDownload, opOnlySource); len(got) != 1 || !strings.HasSuffix(got[0], "s3://bucket/b") {
					t.Errorf("%s: downloaded %q, want b", name, got)
				}
				if !compare && (exists(filepath.Join(outside, "extra")) || !exists(filepath.Join(outside, "b"))) {
					t.Errorf("%s: want extra deleted from the folder the link leads to, and b downloaded into it", name)
				}
			}
		}
	}
}

// A destination that is a link to nothing is a failure of the run, not an empty folder: a download couldn't be written.
func TestDanglingSyncDestination(t *testing.T) {
	dir := t.TempDir()
	makeLinks(t, dir, map[string]string{"link": "nowhere"})
	for _, noJoin := range []bool{false, true} {
		for _, dryRun := range []bool{false, true} {
			rec, err := syncInto(t, sizedObjectsStub(map[string]int64{"a": 1}), filepath.Join(dir, "link"), func(sy *BucketSyncer) {
				sy.noJoin, sy.dryRun = noJoin, dryRun
			})
			if err == nil || len(rec.events) != 0 || exists(filepath.Join(dir, "nowhere")) {
				t.Errorf("no join %v, dry run %v: %v, events %+v; want a failure alone", noJoin, dryRun, err, rec.events)
			}
		}
	}
	if info, err := os.Lstat(filepath.Join(dir, "link")); err != nil || !isLink(info) {
		t.Errorf("the link is now %v (%v)", info, err)
	}
}
