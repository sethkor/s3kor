package main

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// makeLinks makes symbolic links below root, each name's to its target, and skips the test where there are none.
func makeLinks(t *testing.T, root string, links map[string]string) {
	t.Helper()
	for name, target := range links {
		if err := os.Symlink(target, filepath.Join(root, filepath.FromSlash(name))); err != nil {
			t.Skipf("no symbolic links here: %v", err) // not every Windows account can make one
		}
	}
}

// linkRuns are the three walks of a local source: cp -r's (sync's with --no-merge-join is the same), and the
// merge-join's.
var linkRuns = []string{"cp -r", "sync", "sync --no-merge-join"}

// dryRunUpload runs one of linkRuns from src to s3://bucket/p, which has no objects, as a dry run, and gives the keys
// it would upload, below p/.
func dryRunUpload(t *testing.T, run, src string, opts ...copierOption) ([]string, *recordingReporter, error) {
	t.Helper()
	rec := &recordingReporter{}
	sess := offlineSessionWith(t, (&deleteStub{}).client())
	var err error
	if run == "cp -r" {
		var cp *BucketCopier
		if cp, err = NewBucketCopier(false, src, "s3://bucket/p", 4, rec, sess, uploadTemplate(), "", true, false, opts...); err != nil {
			t.Fatal(err)
		}
		cp.dryRun = true
		waitOrFail(t, func() { err = cp.copy() })
	} else {
		var sy *BucketSyncer
		if sy, err = NewSync(false, src, "s3://bucket/p", 4, rec, sess, uploadTemplate(), "", false, opts...); err != nil {
			t.Fatal(err)
		}
		sy.dryRun, sy.noJoin = true, run != "sync"
		waitOrFail(t, func() { err = sy.sync() })
	}
	rec.check(t)
	var keys []string
	for _, ev := range rec.events {
		if ev.op != opUpload {
			t.Errorf("%s: event %+v, want uploads only", run, ev)
		}
		keys = append(keys, strings.TrimPrefix(ev.dst, "s3://bucket/p/"))
	}
	if int64(len(keys)) != rec.objects {
		t.Errorf("%s: %d files counted as found, %d uploaded", run, rec.objects, len(keys))
	}
	slices.Sort(keys)
	return keys, rec, err
}

// noteWith reports whether one of the notes has each of parts.
func noteWith(rec *recordingReporter, parts ...string) bool {
	return slices.ContainsFunc(rec.notes, func(n string) bool {
		return !slices.ContainsFunc(parts, func(p string) bool { return !strings.Contains(n, p) })
	})
}

// https://github.com/sethkor/s3kor/issues/365: links are skipped by default, with one note that counts them: not those
// a filter leaves out.
func TestLinksSkippedNote(t *testing.T) {
	src, outside := t.TempDir(), t.TempDir()
	writeTree(t, src, []string{"f", "d/g"})
	writeTree(t, outside, []string{"x"})
	makeLinks(t, src, map[string]string{"lf": filepath.Join(outside, "x"), "d/ld": outside, "gone": "nowhere"})
	exclude := func(p string) filterRule { return filterRule{pattern: p, glob: mustGlob(t, p, true)} }
	include := func(p string) filterRule {
		return filterRule{include: true, pattern: p, glob: mustGlob(t, p, true)}
	}
	for _, run := range linkRuns {
		for _, tc := range []struct {
			name  string
			rules []filterRule
			keys  []string
			note  string // "": none
		}{
			{"no filters", nil, []string{"d/g", "f"}, "3 symbolic links in the source skipped"},
			{"a link excluded", []filterRule{exclude("lf")}, []string{"d/g", "f"}, "2 symbolic links in the source skipped"},
			{"a linked folder excluded", []filterRule{exclude("d/ld/*"), exclude("lf")}, []string{"d/g", "f"},
				"1 symbolic link in the source skipped"},
			{"all excluded", []filterRule{exclude("*")}, nil, ""},
			{"an include a linked folder may hold", []filterRule{exclude("*"), include("*g"), exclude("gone")},
				[]string{"d/g"}, "2 symbolic links in the source skipped"},
		} {
			keys, rec, err := dryRunUpload(t, run, src, withSelection(&selectFlags{rules: tc.rules}))
			if err != nil {
				t.Errorf("%s, %s: %v", run, tc.name, err)
			}
			if !slices.Equal(keys, tc.keys) {
				t.Errorf("%s, %s: uploads %q, want %q", run, tc.name, keys, tc.keys)
			}
			if (tc.note == "" && len(rec.notes) != 0) || (tc.note != "" && (len(rec.notes) != 1 || !noteWith(rec, tc.note))) {
				t.Errorf("%s, %s: notes %q, want one with %q", run, tc.name, rec.notes, tc.note)
			}
		}
	}
}

// followTree is a source with links to a file and to folders in and out of it, one folder linked twice, and links back
// to a folder they are in: directly, through another link, and to the source itself. Followed, it has the files want,
// and loops links that aren't followed.
func followTree(t *testing.T) (src string, want []string, loops int) {
	t.Helper()
	src, outside := t.TempDir(), t.TempDir()
	writeTree(t, src, []string{"f", "d/g", "d/e/h", "z/i"})
	writeTree(t, outside, []string{"x", "sub/y"})
	makeLinks(t, outside, map[string]string{"sub/back": outside})
	makeLinks(t, src, map[string]string{
		"lf":     filepath.Join(outside, "x"),
		"lo":     outside,
		"z/lo":   outside,
		"ld":     "d", // relative
		"d/up":   filepath.Join(src, "d"),
		"d/e/up": src,
	})
	return src, []string{"d/e/h", "d/g", "f", "ld/e/h", "ld/g", "lf", "lo/sub/y", "lo/x", "z/i", "z/lo/sub/y", "z/lo/x"},
		6 // d/up, d/e/up, ld/up, ld/e/up, lo/sub/back, z/lo/sub/back
}

// --follow-symlinks uploads what each link points to under the link's name, on every walk, and never loops.
func TestFollowSymlinks(t *testing.T) {
	src, want, loops := followTree(t)
	for _, run := range linkRuns {
		keys, rec, err := dryRunUpload(t, run, src, withFollowSymlinks(true))
		if err != nil {
			t.Errorf("%s: %v", run, err)
		}
		if !slices.Equal(keys, want) {
			t.Errorf("%s: uploads %q, want %q", run, keys, want)
		}
		if len(rec.notes) != 1 || !noteWith(rec, plural(int64(loops), "symbolic link")+" in the source not followed") {
			t.Errorf("%s: notes %q, want one of %d links not followed", run, rec.notes, loops)
		}
	}
}

// The merge-join's other ways to read a local side, by level, by folder and by tail, follow links too, in the order of
// their paths, and take a folder only the other side has as missing where the link to it isn't followed.
func TestFollowSymlinksLocalSide(t *testing.T) {
	src, want, _ := followTree(t)
	cp := &BucketCopier{errors: make(chan copyError, 10), rep: &recordingReporter{}}
	side := localSide{sy: &BucketSyncer{BucketCopier: cp}, root: src, source: true, follow: true, ahead: 4}
	if got := names(t, side.span(nil)); !slices.Equal(got, want) {
		t.Errorf("walked %q, want %q", got, want)
	}
	if got := names(t, side.tail("ld/")); !slices.Equal(got, want[slices.Index(want, "ld/e/h"):]) {
		t.Errorf("tail walked %q, want ld/ on", got)
	}
	if got, want := names(t, side.level("")), []string{"d/", "f", "ld/", "lf", "lo/", "z/"}; !slices.Equal(got, want) {
		t.Errorf("first level %q, want %q", got, want)
	}
	if got, want := names(t, side.level("ld/")), []string{"ld/e/", "ld/g"}; !slices.Equal(got, want) {
		t.Errorf("level ld/ %q, want %q", got, want)
	}
	folders := []string{"d/up/", "lo/sub/", "lo/sub/back/", "no/"}
	if got, want := names(t, side.span(folders)), []string{"lo/sub/y"}; !slices.Equal(got, want) {
		t.Errorf("folders walked %q, want %q", got, want)
	}
	if len(cp.errors) != 0 {
		t.Errorf("walk error: %v", (<-cp.errors).error)
	}
}

// A link that can't be followed is a failure, as an unreadable file is, once whatever reads its folder; the rest is
// uploaded, and sync --delete deletes nothing. An --exclude that names it settles it.
func TestFollowSymlinksDangling(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src, []string{"f", "d/g"})
	makeLinks(t, src, map[string]string{"d/gone": "nowhere"})
	for _, run := range linkRuns {
		keys, rec, err := dryRunUpload(t, run, src, withFollowSymlinks(true))
		if want := []string{"d/g", "f"}; !slices.Equal(keys, want) {
			t.Errorf("%s: uploads %q, want %q", run, keys, want)
		}
		if err == nil || exitCode(err) != exitFailed || len(rec.failures) != 1 || !errors.Is(rec.failures[0], os.ErrNotExist) ||
			!strings.Contains(err.Error(), filepath.Join(src, "d", "gone")+": a symbolic link to nowhere, which can't be followed") {
			t.Errorf("%s: %v (failures %v), want one naming the link and where it points, exit 1", run, err, rec.failures)
		}
		excluded := withSelection(&selectFlags{rules: []filterRule{{pattern: "*/gone", glob: mustGlob(t, "*/gone", true)}}})
		if _, rec, err := dryRunUpload(t, run, src, withFollowSymlinks(true), excluded); err != nil || len(rec.notes) != 0 {
			t.Errorf("%s: %v, notes %q with the link excluded, want neither", run, err, rec.notes)
		}
	}
	for _, noJoin := range []bool{false, true} {
		deleted, _, err := syncDeleteFollowing(t, src, noJoin, "p/d/g", "p/extra", "p/f")
		if err == nil || len(deleted) != 0 {
			t.Errorf("noJoin %v: %v, deleted %q; want the failure, and nothing deleted", noJoin, err, deleted)
		}
	}
}

// syncDeleteFollowing runs sync --delete --follow-symlinks from src to s3://bucket/p, which holds keys, all of 1 byte and
// newer than the source's files.
func syncDeleteFollowing(t *testing.T, src string, noJoin bool, keys ...string) ([]string, *recordingReporter, error) {
	t.Helper()
	stub, rec := &deleteStub{keys: keys}, &recordingReporter{}
	sy, err := NewSync(false, src, "s3://bucket/p", 4, rec, offlineSessionWith(t, stub.client()), uploadTemplate(), "",
		false, withFollowSymlinks(true))
	if err != nil {
		t.Fatal(err)
	}
	sy.noJoin = noJoin
	sy.withDelete(-1)
	waitOrFail(t, func() { err = sy.sync() })
	rec.check(t)
	deleted := slices.Concat(stub.batches...)
	slices.Sort(deleted)
	return deleted, rec, err
}

// sync --delete --follow-symlinks knows what a followed link holds, so it deletes a key under its name that isn't there,
// but still keeps every key under a link it didn't follow. The source itself may then be a link.
func TestFollowSymlinksDelete(t *testing.T) {
	src, outside := t.TempDir(), t.TempDir()
	writeTree(t, src, []string{"f"})
	writeTree(t, outside, []string{"x"})
	makeLinks(t, src, map[string]string{"ld": outside, "up": src})
	link := filepath.Join(t.TempDir(), "link")
	makeLinks(t, filepath.Dir(link), map[string]string{"link": src})
	for _, source := range []string{src, link} {
		for _, noJoin := range []bool{false, true} {
			deleted, rec, err := syncDeleteFollowing(t, source, noJoin, "p/f", "p/ld/gone", "p/ld/x", "p/up", "p/up/f", "p/upx")
			if err != nil {
				t.Fatalf("%s, noJoin %v: %v", source, noJoin, err)
			}
			if want := []string{"p/ld/gone", "p/upx"}; !slices.Equal(deleted, want) {
				t.Errorf("%s, noJoin %v: deleted %q, want %q", source, noJoin, deleted, want)
			}
			if !noteWith(rec, filepath.Join(source, "up"), "wasn't followed", "2 keys") {
				t.Errorf("%s, noJoin %v: notes %q, want one that 2 keys of up are kept", source, noJoin, rec.notes)
			}
		}
	}
}

// A source folder that is itself a link is skipped, with the note, and followed with --follow-symlinks; so is one to a
// single file.
func TestFollowSymlinksSource(t *testing.T) {
	outside, dir := t.TempDir(), t.TempDir()
	writeTree(t, outside, []string{"d/x"})
	makeLinks(t, dir, map[string]string{"folder": outside, "file": filepath.Join(outside, "d", "x"), "gone": "nowhere"})
	for _, run := range linkRuns {
		for name, want := range map[string]string{"folder": "d/x", "file": "file"} {
			keys, rec, err := dryRunUpload(t, run, filepath.Join(dir, name))
			if err != nil || len(keys) != 0 || !noteWith(rec, "1 symbolic link in the source skipped") {
				t.Errorf("%s of a link to a %s: uploads %q, notes %q, %v; want the note alone", run, name, keys, rec.notes, err)
			}
			keys, rec, err = dryRunUpload(t, run, filepath.Join(dir, name), withFollowSymlinks(true))
			if err != nil || !slices.Equal(keys, []string{want}) || len(rec.notes) != 0 {
				t.Errorf("%s --follow-symlinks of a link to a %s: uploads %q, notes %q, %v; want %s", run, name, keys,
					rec.notes, err, want)
			}
		}
		if keys, _, err := dryRunUpload(t, run, filepath.Join(dir, "gone"), withFollowSymlinks(true)); err == nil || len(keys) != 0 {
			t.Errorf("%s --follow-symlinks of a dangling link: uploads %q, %v; want a failure", run, keys, err)
		}
	}
}

// An S3 source has no links to follow: a note says the flag does nothing.
func TestFollowSymlinksS3Source(t *testing.T) {
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, "s3://bucket/p/", t.TempDir(), 4, rec, offlineSessionWith(t, sizedObjectsStub(nil)),
		uploadTemplate(), "", true, false, withFollowSymlinks(true))
	if err != nil {
		t.Fatal(err)
	}
	if cp.links.follow || !noteWith(rec, "--follow-symlinks has no effect here") {
		t.Errorf("follow %v, notes %q; want the flag off, and a note", cp.links.follow, rec.notes)
	}
}

// compare --follow-symlinks compares what a link points to with the key of the link's name.
func TestCompareFollowSymlinks(t *testing.T) {
	src, outside := t.TempDir(), t.TempDir()
	writeTree(t, outside, []string{"d/x", "f"})
	makeLinks(t, src, map[string]string{"lf": filepath.Join(outside, "f"), "ld": filepath.Join(outside, "d")})
	stub := sizedObjectsStub(map[string]int64{"ld/x": 1, "lf": 1})
	for _, follow := range []bool{false, true} {
		rec := &recordingReporter{}
		sy, err := NewSync(false, src, "s3://bucket/", 4, rec, offlineSessionWith(t, stub), uploadTemplate(), "", false,
			withFollowSymlinks(follow))
		if err != nil {
			t.Fatal(err)
		}
		sy.withCompare(compareSizeOnly)
		waitOrFail(t, func() { err = sy.compare() })
		if err != nil {
			t.Fatal(err)
		}
		got := map[op]int{}
		for _, ev := range rec.events {
			got[ev.op]++
		}
		want := map[op]int{opOnlyDest: 2}
		if follow {
			want = map[op]int{opSame: 2}
		}
		if !maps.Equal(got, want) || noteWith(rec, "2 symbolic links") == follow {
			t.Errorf("follow %v: %v, notes %q; want %v", follow, got, rec.notes, want)
		}
	}
}

// moveLinks runs mv -r --follow-symlinks from src to s3://bucket/p, where a write of the key refuse fails, and gives the
// keys uploaded, below p/.
func moveLinks(t *testing.T, src, refuse string, opts ...copierOption) ([]string, *recordingReporter, error) {
	t.Helper()
	put, puts := stubS3(t)
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch {
		case r.Method == http.MethodPut && key == refuse:
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: okResponse(s3Error("AccessDenied")).Body}, nil
		case r.Method == http.MethodHead:
			resp := okResponse("")
			resp.ContentLength = int64(len(puts()[key]))
			resp.Header.Set("Content-Length", strconv.Itoa(len(puts()[key])))
			return resp, nil
		}
		return put.Do(r)
	})
	rec := &recordingReporter{}
	mover, err := newMover(false, src, "s3://bucket/p", 4, true, rec, offlineSessionWith(t, client), uploadTemplate(),
		append(opts, withFollowSymlinks(true))...)
	if err != nil {
		t.Fatal(err)
	}
	followMove(mover)
	waitOrFail(t, func() { err = mover.copy() })
	rec.check(t)
	var keys []string
	for key := range puts() {
		keys = append(keys, strings.TrimPrefix(key, "p/"))
	}
	slices.Sort(keys)
	return keys, rec, err
}

// mv --follow-symlinks uploads what links point to and removes the links alone, never what is behind them; links to
// other files and folders of the source are uploaded whichever is moved first.
func TestFollowSymlinksMove(t *testing.T) {
	src, outside := t.TempDir(), t.TempDir()
	writeTree(t, src, []string{"a", "d/g", "z"})
	writeTree(t, outside, []string{"x", "sub/y"})
	makeLinks(t, src, map[string]string{
		"lf":   filepath.Join(outside, "x"),
		"lo":   outside,
		"b":    "a", // files and a folder of the source, moved before and after the links
		"y":    "z",
		"c":    "d",
		"none": t.TempDir(),
	})
	keys, rec, err := moveLinks(t, src, "")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"a", "b", "c/g", "d/g", "lf", "lo/sub/y", "lo/x", "y", "z"}; !slices.Equal(keys, want) {
		t.Errorf("uploaded %q, want %q", keys, want)
	}
	if len(rec.events) != len(keys) || slices.ContainsFunc(rec.events, func(ev objectEvent) bool { return ev.op != opMove }) {
		t.Errorf("events %+v, want %d moves", rec.events, len(keys))
	}
	for _, f := range []string{"x", "sub/y"} {
		if !exists(filepath.Join(outside, filepath.FromSlash(f))) {
			t.Errorf("%s, which a link points to, was removed", f)
		}
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	var left []string
	for _, e := range entries {
		left = append(left, e.Name())
	}
	if want := []string{"d", "none"}; !slices.Equal(left, want) { // folders stay, and a link to an empty one
		t.Errorf("left in the source: %q, want %q", left, want)
	}
}

// A link to a folder of which anything wasn't moved stays, with a note: an upload that failed, a filter, a link in it
// that wasn't followed.
func TestFollowSymlinksMoveKeepsLink(t *testing.T) {
	for _, tc := range []struct {
		name, refuse string
		link         string // made in the folder, to it
		opts         []copierOption
		wantErr      bool
	}{
		{name: "a failed upload", refuse: "p/ld/y", wantErr: true},
		{name: "a filter", opts: []copierOption{withSelection(&selectFlags{rules: []filterRule{{pattern: "ld/y",
			glob: mustGlob(t, "ld/y", true)}}})}},
		{name: "a link not followed", link: "back"},
	} {
		src, outside := t.TempDir(), t.TempDir()
		writeTree(t, src, []string{"f"})
		writeTree(t, outside, []string{"x", "y"})
		makeLinks(t, src, map[string]string{"ld": outside})
		if tc.link != "" {
			makeLinks(t, outside, map[string]string{tc.link: outside})
		}
		_, rec, err := moveLinks(t, src, tc.refuse, tc.opts...)
		if (err != nil) != tc.wantErr {
			t.Errorf("%s: %v, want an error %v", tc.name, err, tc.wantErr)
		}
		if !exists(filepath.Join(src, "ld")) || !exists(filepath.Join(outside, "x")) || exists(filepath.Join(src, "f")) {
			t.Errorf("%s: want ld and what it links to kept, and f moved", tc.name)
		}
		if !noteWith(rec, filepath.Join(src, "ld"), "not removed") {
			t.Errorf("%s: notes %q, want one that the link stays", tc.name, rec.notes)
		}
	}
}

// mv of a source folder that is itself a link removes that link, and nothing in the folder, with a slash after the name
// too, which the system takes as the folder. One that is a link to a file removes the link.
func TestFollowSymlinksMoveSource(t *testing.T) {
	for _, tc := range []struct {
		target, source string
		want           []string
	}{
		{"", "link", []string{"d/x", "f"}},
		{"", "link" + string(filepath.Separator), []string{"d/x", "f"}},
		{"f", "link", []string{"link"}},
	} {
		outside, dir := t.TempDir(), t.TempDir()
		writeTree(t, outside, []string{"d/x", "f"})
		makeLinks(t, dir, map[string]string{"link": filepath.Join(outside, tc.target)})
		keys, rec, err := moveLinks(t, dir+string(filepath.Separator)+tc.source, "")
		if err != nil || !slices.Equal(keys, tc.want) || len(rec.notes) != 0 {
			t.Errorf("%s to %q: uploaded %q, notes %q, %v; want %q alone", tc.source, tc.target, keys, rec.notes, err, tc.want)
		}
		if exists(filepath.Join(dir, "link")) || !exists(filepath.Join(outside, "d", "x")) || !exists(filepath.Join(outside, "f")) {
			t.Errorf("%s to %q: want the link removed, and what it points to kept", tc.source, tc.target)
		}
	}
}

// A file changed between its upload and its removal, which waits for every upload, stays.
func TestFollowSymlinksMoveChanged(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src, []string{"f"})
	file := filepath.Join(src, "f")
	cp, mover, _ := newTestMover(t, &moveFake{size: "1"})
	cp.source.Path, cp.recursive, cp.threads = src, true, make(semaphore, 2)
	cp.links.follow = true
	followMove(cp)
	m, ok := cp.rep.(*linkMoves)
	if !ok || mover.keepSource == nil {
		t.Fatalf("reporter %T, want mv's for links", cp.rep)
	}
	m.done(objectEvent{op: opUpload, src: file, dst: "s3://b/f", bytes: 1, modTime: time.Now().Add(-time.Hour)})
	cp.uploadsDone()
	if len(cp.errors) != 1 || !exists(file) {
		t.Errorf("%d failures, file there %v; want the changed file kept, as a failure", len(cp.errors), exists(file))
	}
}

// A followed folder that has gone since its link was read isn't an empty one, as what it links to may be a disk no longer
// mounted: the walk reports it, so that sync --delete deletes nothing.
func TestFollowSymlinksGone(t *testing.T) {
	src := t.TempDir()
	for _, follow := range []bool{false, true} {
		cp := &BucketCopier{errors: make(chan copyError, 10)}
		side := localSide{sy: &BucketSyncer{BucketCopier: cp}, root: src, source: true, follow: follow}
		if got := side.read("ld/"); len(got) != 0 || (len(cp.errors) == 1) != follow {
			t.Errorf("follow %v: read %v and %d failures, want a failure with it alone", follow, got, len(cp.errors))
		}
	}
}

// The same where the merge-join asks for the folder by name, having read its link in the level above: each way it asks
// reports the link, or a folder gone from below one, rather than take the source to have nothing there.
func TestFollowSymlinksGoneByName(t *testing.T) {
	src, outside := t.TempDir(), t.TempDir()
	makeLinks(t, src, map[string]string{"gone": "nowhere", "ld": outside})
	for name, ask := range map[string]func(side localSide, folder string){
		"level":    func(side localSide, folder string) { names(t, side.level(folder)) },
		"span":     func(side localSide, folder string) { names(t, side.span([]string{folder})) },
		"tail":     func(side localSide, folder string) { names(t, side.tail(folder+"x/")) },
		"inFolder": func(side localSide, folder string) { side.inFolder(folder, nil) },
	} {
		cp := &BucketCopier{errors: make(chan copyError, 10), rep: &recordingReporter{}}
		cp.source.Path, cp.links.follow = src, true
		side := localSide{sy: &BucketSyncer{BucketCopier: cp}, root: src, source: true, follow: true,
			onLink: cp.linkNotFollowed, first: &topLevel{levels: map[string][]localEntry{}},
			names: &folderNames{byDir: map[string]map[string]bool{}}}
		writeTree(t, outside, []string{"was/x"})
		if got := names(t, side.level("ld/")); !slices.Equal(got, []string{"ld/was/"}) {
			t.Fatalf("level ld/ %q, want ld/was/", got)
		}
		if err := os.RemoveAll(filepath.Join(outside, "was")); err != nil { // as when a disk is unmounted
			t.Fatal(err)
		}
		ask(side, "gone/")
		if len(cp.errors) != 1 {
			t.Errorf("%s of a link to a folder that has gone: %d failures, want 1", name, len(cp.errors))
		}
		ask(side, "gone/")
		ask(side, "no/")
		ask(side, "ld/no/")
		if len(cp.errors) != 1 {
			t.Errorf("%s: %d failures once asked for it again, and for folders never there, want 1", name, len(cp.errors))
		}
		ask(side, "ld/was/")
		if len(cp.errors) != 2 {
			t.Errorf("%s of a folder that has gone below a link: %d failures, want 1 more", name, len(cp.errors)-1)
		}
	}
}

// sync --delete --follow-symlinks where the join goes by folder, or by key range, from a source of links: it deletes what
// the links don't hold, and nothing once one can't be followed.
func TestFollowSymlinksJoins(t *testing.T) {
	outside := t.TempDir()
	writeTree(t, outside, []string{"x", "sub/y"})
	file := filepath.Join(outside, "x")
	for _, tc := range []struct {
		name  string
		links map[string]string
		keys  []string
		want  []string
	}{
		{"by folder", map[string]string{"la": outside, "lb": outside, "lc": outside},
			[]string{"la/gone", "la/sub/y", "la/x", "lb/sub/gone", "lb/sub/y", "lb/x", "lc/sub/y", "lc/x", "ld/z"},
			[]string{"la/gone", "lb/sub/gone", "ld/z"}},
		{"by key range", map[string]string{"a": file, "b": file, "c": file, "d": file, "e": file},
			[]string{"a", "b", "bb", "c", "d", "dd", "e", "ee"}, []string{"bb", "dd", "ee"}},
	} {
		for _, dangling := range []bool{false, true} {
			src := t.TempDir()
			makeLinks(t, src, tc.links)
			want := tc.want
			if dangling {
				makeLinks(t, src, map[string]string{"zz": "nowhere"})
				want = nil
			}
			stub, rec := &bucketsStub{pageSize: 2, buckets: map[string][]stubObject{}}, &recordingReporter{}
			for _, key := range tc.keys {
				stub.buckets["dst"] = append(stub.buckets["dst"], stubObject{"p/" + key, "2099-01-01T00:00:00.000Z"})
			}
			sy, err := NewSync(false, src, "s3://dst/p", 4, rec, offlineSessionWith(t, stub.client()), uploadTemplate(), "",
				false, withFollowSymlinks(true))
			if err != nil {
				t.Fatal(err)
			}
			sy.withDelete(-1)
			waitOrFail(t, func() { err = sy.sync() })
			if (err != nil) != dangling {
				t.Errorf("%s, dangling %v: %v", tc.name, dangling, err)
			}
			var deleted []string
			for _, key := range stub.deleted {
				deleted = append(deleted, strings.TrimPrefix(key, "dst/p/"))
			}
			slices.Sort(deleted)
			if !slices.Equal(deleted, want) {
				t.Errorf("%s, dangling %v: deleted %q, want %q", tc.name, dangling, deleted, want)
			}
		}
	}
}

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
	for i, source := range linkSpellings(filepath.Join(dir, "link")) {
		runs := linkRuns
		if i != 1 {
			// cwalk, in the others, leaves a goroutine that holds the files' channel (tens of MB) for a root that isn't a
			// folder, which would add up for the memory tests.
			runs = []string{"sync"}
		}
		for _, run := range runs {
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
				makeLinks(t, dir, map[string]string{"mid": outside})
				makeLinks(t, dir, map[string]string{"link": "mid"}) // after mid: Windows makes a link by what it leads to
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
