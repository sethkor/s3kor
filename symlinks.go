package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/alecthomas/kingpin/v2"
)

// Symbolic links in a local source folder (https://github.com/sethkor/s3kor/issues/365), and Windows directory
// junctions, which are treated as links throughout. By default the walk neither uploads nor follows one, and a note
// says how many it skipped. With --follow-symlinks a link is what it points to, under the link's own name: a file, or
// a folder the walk goes into. Then
//   - a link to a folder it is itself in (the source folder included) isn't followed, or the walk would never end: it
//     is counted in a note. Only the folders above it count, so two links to one folder are both followed.
//   - a link that can't be followed (dangling, most often) is a failure, as a file that can't be read is: what it
//     names isn't copied, so sync --delete deletes nothing.
//   - a link to anything else (a device, a socket) is skipped, as such a file itself is, and counted in a note.
//   - where a link points doesn't matter: outside the source folder too.

// followSymlinksFlag adds --follow-symlinks to cmd.
func followSymlinksFlag(cmd *kingpin.CmdClause) *bool {
	return cmd.Flag("follow-symlinks", "Follow the symbolic links in a local source folder: each is taken as the file "+
		"or folder it points to, under its own name. Without it they are skipped, with a note (docs/commands/sync.md, Symbolic links).").
		Default("false").Bool()
}

// withFollowSymlinks is the copierOption for --follow-symlinks.
func withFollowSymlinks(follow bool) copierOption {
	return func(cp *BucketCopier) error {
		if follow && cp.source.Scheme == "s3" {
			cp.rep.note("--follow-symlinks has no effect here: it is for the links in a local source folder")
			return nil
		}
		cp.links.follow = follow
		return nil
	}
}

// sourceLinks is what the walk of a local source does with its symbolic links, and how many it didn't follow.
type sourceLinks struct {
	follow bool // --follow-symlinks

	mu   sync.Mutex
	told map[string]struct{} // the links linkNotFollowed has heard of: a join may read a folder twice
	// skipped is links not followed without --follow-symlinks; with it, loops is those to a folder above them, and
	// others those to neither a file nor a folder.
	skipped, loops, others int64

	// moves is mv's, with --follow-symlinks (movelinks.go); nil otherwise.
	moves *linkMoves
}

// errLinkLoop and errLinkOther are followLink's refusals of a link that works.
var (
	errLinkLoop  = errors.New("it leads back to a folder it is in")
	errLinkOther = errors.New("it points to neither a file nor a folder")
)

// isLink reports whether info, from an Lstat, is a symbolic link's, or a Windows directory junction's, which Go reports
// as ModeIrregular.
func isLink(info os.FileInfo) bool { return info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 }

// followLink is what the link at rel, a path below the source folder root, points to: a regular file, or a folder that
// isn't root or one of the folders rel is in. Those are compared as the system identifies files, not by name, so that
// it doesn't matter through which links the walk came. A walk that loops goes through some link's folder twice, and the
// second time finds it above, so checking links alone ends every walk.
func followLink(root, rel string) (os.FileInfo, error) {
	info, err := os.Stat(filepath.Join(root, rel))
	if err != nil {
		return nil, err
	}
	if info.Mode().IsRegular() {
		return info, nil
	}
	if !info.IsDir() {
		return nil, errLinkOther
	}
	dir := root
	for _, part := range strings.Split(filepath.ToSlash(rel), "/") {
		above, err := os.Stat(dir) // the last is the folder the link is in
		if err != nil {
			return nil, err
		}
		if os.SameFile(above, info) {
			return nil, errLinkLoop
		}
		dir = filepath.Join(dir, part)
	}
	return info, nil
}

// linkBlocks reports whether a folder from root down to root/rel is a link that --follow-symlinks doesn't go into:
// refused is that link's path below root, "" if it is one to a file, which has nothing below it.
func linkBlocks(root, rel string) (blocked bool, refused string) {
	at := ""
	for part := range strings.SplitSeq(strings.TrimSuffix(rel, "/"), "/") {
		at = filepath.Join(at, part)
		info, err := os.Lstat(filepath.Join(root, at))
		if err != nil {
			return false, "" // reached finds out why
		}
		if isLink(info) {
			target, err := followLink(root, at)
			if err != nil {
				return true, at
			}
			if !target.IsDir() {
				return true, ""
			}
		}
	}
	return false, ""
}

// linkSelected reports whether a link that isn't followed is worth a word: false if the key range, or an --exclude with
// no --include after it, leaves it out, as a file or as a folder (--exclude 'link/*'). Where it leads isn't known here,
// so an --include could always select a file in a folder it leads to.
func (s *selection) linkSelected(rel string) bool {
	if s == nil || rel == "" {
		return true
	}
	if s.keys.misses(rel+"/") && !s.keys.in(rel) {
		return false
	}
	keep := true
	for _, r := range s.rules {
		if r.include || r.glob.match(rel) || r.glob.match(rel+"/") {
			keep = r.include
		}
	}
	return keep
}

// linkNotFollowed hears of each link the walk of the local source didn't follow, by its path below the source folder
// ("": the source itself): it counts it for the note, or with --follow-symlinks reports one that can't be followed as a
// failure. The walk calls it, from its own goroutines, before cp.errors is closed.
func (cp *BucketCopier) linkNotFollowed(path string) {
	l := &cp.links
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, told := l.told[path]; told || !cp.sel.linkSelected(filepath.ToSlash(path)) {
		return
	}
	if l.told == nil {
		l.told = make(map[string]struct{})
	}
	l.told[path] = struct{}{}
	if !l.follow {
		l.skipped++
		return
	}
	_, err := followLink(cp.source.Path, path)
	switch {
	case errors.Is(err, errLinkLoop):
		l.loops++
	case errors.Is(err, errLinkOther):
		l.others++
	default:
		cp.errors <- copyError{error: linkError(filepath.Join(cp.source.Path, path), err)}
	}
}

// linkError is the failure of the link at path, which can't be followed: err is why, nil if it can be by now.
func linkError(path string, err error) error {
	if err == nil {
		return fmt.Errorf("%s: a symbolic link that changed while its folder was read, so it wasn't followed", path)
	}
	if pe := (*fs.PathError)(nil); errors.As(err, &pe) {
		err = pe.Err // without the path again
	}
	if target, linkErr := os.Readlink(path); linkErr == nil {
		return fmt.Errorf("%s: a symbolic link to %s, which can't be followed: %w", path, target, err)
	}
	return fmt.Errorf("%s: a symbolic link that can't be followed: %w", path, err)
}

// linkNotes says how many links the walk didn't follow, and why.
func (cp *BucketCopier) linkNotes() {
	l := &cp.links
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.skipped > 0 {
		cp.rep.note(plural(l.skipped, "symbolic link") + " in the source skipped, with anything only a link leads to: " +
			"--follow-symlinks follows them")
	}
	if l.loops > 0 {
		cp.rep.note(plural(l.loops, "symbolic link") + " in the source not followed: each leads back to a folder it is in")
	}
	if l.others > 0 {
		cp.rep.note(plural(l.others, "symbolic link") + " in the source skipped: each points to neither a file nor a folder")
	}
}

// walkSource walks the local source, sending the files its selection keeps to cp.files, which it closes when done, and
// each walk error to cp.errors, and telling onLink of each link it doesn't follow, by its path below the source.
func (cp *BucketCopier) walkSource(onLink func(path string)) {
	if !cp.links.follow {
		walkFilesLinks(cp.source.Path, cp.sel, cp.files, cp.fileCounter, cp.errors, onLink)
		return
	}
	defer close(cp.files)
	defer close(cp.fileCounter) // unused: each file is counted as found as it is sent
	info, err := os.Stat(cp.source.Path)
	switch {
	case err != nil:
		cp.errors <- copyError{error: err}
	case info.IsDir():
		cp.walkFollowing(onLink)
	case info.Mode().IsRegular() && fileSelected(cp.sel, cp.source.Path, "", info):
		cp.rep.found(1, info.Size())
		cp.files <- fileJob{info: info}
	}
}

// walkFollowing is walkSource's walk of a folder with --follow-symlinks: the merge-join's (syncjoin.go), which reads
// its next folders ahead.
func (cp *BucketCopier) walkFollowing(onLink func(path string)) {
	side := localSide{sy: &BucketSyncer{BucketCopier: cp}, root: cp.source.Path, source: true, follow: true,
		onLink: onLink, ahead: min(aheadWorkers, cap(cp.threads))}
	if cp.links.moves != nil {
		side.onLeftOut = cp.links.moves.leftOut
	}
	err := side.span(nil)(context.Background(), func(batch []joinEntry) bool {
		for _, e := range batch {
			if cp.links.moves != nil {
				cp.links.moves.foundFile(e.file.path)
			}
			cp.files <- e.file
		}
		return true
	})
	if err != nil {
		cp.errors <- copyError{error: err}
	}
}
