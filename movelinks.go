package main

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
)

// linkMoves is mv --follow-symlinks' reporter, with -r or --files-from (https://github.com/sethkor/s3kor/issues/365). mv removes what it has
// moved, and through a link that would be something outside the source folder, which mv wasn't given, or a file the
// source also has under its own name. So mv removes links, never what they point to:
//   - a link to a file is removed once the file is uploaded, as mv of one link does.
//   - a file reached through a link to a folder stays. The link, the first on the file's path, is removed once every
//     file the walk found below it has been moved and none was left out: by a filter, a failure, or a link in there not
//     followed. One with no files stays too, as an empty folder does. With --files-from the link always stays: the
//     list needn't name all that is below it.
//
// And every removal waits until all the uploads have ended: a link may point to another file or folder of the source,
// which it would no longer find once that has been moved. The wait keeps an objectEvent for each file in memory.
type linkMoves struct {
	*moveReporter
	root string

	mu      sync.Mutex
	waiting []objectEvent        // uploaded, the source not yet removed
	links   map[string]*linkMove // by the path of the link

	lastDir, lastLink string // linkAbove's last answer, for foundFile and leftOut: only the walk's, or list's, goroutine calls them
}

// linkMove is a link to a folder: how many files the walk (or list) found below it, how many of those have been moved, and
// whether anything there was left out.
type linkMove struct {
	found, moved int
	leftOut      bool
}

// followMove makes a mv with -r or --files-from from a local folder with --follow-symlinks remove links, not what they point to.
func followMove(cp *BucketCopier) {
	mover, ok := cp.rep.(*moveReporter)
	if !ok || !cp.links.follow || !cp.recursive {
		return
	}
	// Cleaned, as the system follows a link named with a slash after it: link/ is the folder, link is the link.
	m := &linkMoves{moveReporter: mover, root: filepath.Clean(cp.source.Path), links: make(map[string]*linkMove)}
	mover.keepSource = m.keepSource
	cp.rep = m
	cp.links.moves = m
	cp.uploadsDone = m.removeSources
}

// done keeps an upload for removeSources; anything else isn't removed.
func (m *linkMoves) done(ev objectEvent) {
	if ev.op != opUpload {
		m.moveReporter.done(ev)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waiting = append(m.waiting, ev)
}

// linkAbove is the first link from the source folder root down to its folder rel ("." or "": root itself), root
// included; "" if there is none.
func linkAbove(root, rel string) string {
	at := root
	if info, err := os.Lstat(at); err == nil && isLink(info) {
		return at
	}
	for part := range strings.SplitSeq(filepath.ToSlash(rel), "/") {
		at = filepath.Join(at, part)
		if info, err := os.Lstat(at); err == nil && isLink(info) {
			return at
		}
	}
	return ""
}

// walked is the link the walk (or listed path) went through to reach the file or link at path, below the source folder; nil: none.
func (m *linkMoves) walked(path string) *linkMove {
	if dir := filepath.Dir(path); dir != m.lastDir {
		m.lastDir, m.lastLink = dir, linkAbove(m.root, dir)
	}
	return m.link(m.lastLink)
}

// link is the count for the link at path; nil for "".
func (m *linkMoves) link(path string) *linkMove {
	if path == "" {
		return nil
	}
	l, ok := m.links[path]
	if !ok {
		l = &linkMove{}
		m.links[path] = l
	}
	return l
}

// foundFile hears of each file the walk or list sends to be moved, by its path below the source folder.
func (m *linkMoves) foundFile(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l := m.walked(path); l != nil {
		l.found++
	}
}

// leftOut hears of each file or link the walk leaves out, and each folder it can't read all of.
func (m *linkMoves) leftOut(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l := m.walked(path); l != nil {
		l.leftOut = true
	}
}

// keepSource reports whether the source file at path, uploaded and checked, is to stay because it was reached through a
// link, and counts it as moved. The links are looked for again: a folder may have been replaced by one since the walk.
// A source that is one file isn't kept: if it is a link, that is what is removed.
func (m *linkMoves) keepSource(path string) bool {
	rel, err := filepath.Rel(m.root, path)
	if err != nil {
		return true
	}
	if rel == "." {
		return false
	}
	link := linkAbove(m.root, filepath.Dir(rel))
	if link == "" {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.link(link).moved++
	return true
}

// removeSources checks each upload and removes its source, as moveReporter does, once all of them have ended, then the
// links to folders. It is cp.uploadsDone, so its failures still have cp.errors to go to.
func (m *linkMoves) removeSources() {
	slots := make(semaphore, cap(m.cp.threads))
	var wg sync.WaitGroup
	for _, ev := range m.waiting {
		slots.acquire(1)
		wg.Go(func() {
			defer slots.release(1)
			m.moveReporter.done(ev)
		})
	}
	wg.Wait()
	for _, link := range slices.Sorted(maps.Keys(m.links)) {
		l := m.links[link]
		if l.found == 0 {
			continue
		}
		if m.cp.list != nil {
			m.note(fmt.Sprintf("%s: a link to a folder, not removed, nor the listed files in the folder: the list may not "+
				"name all that is there", link))
			continue
		}
		if l.leftOut || l.moved != l.found {
			m.note(fmt.Sprintf("%s: a link to a folder, not removed, as not everything in the folder was moved", link))
			continue
		}
		info, err := os.Lstat(link)
		if err == nil && isLink(info) { // nothing but a link: os.Remove would remove an empty folder too
			err = os.Remove(link)
		}
		if err != nil && !os.IsNotExist(err) {
			m.cp.errors <- copyError{error: fmt.Errorf("%s: what is in the folder it links to was moved, but the link "+
				"wasn't removed: %w", link, err)}
		}
	}
}
