package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// destClaims is who has each destination of a run from S3 (BucketCopier.claims): the second source to go to one fails, so
// neither is lost without a word (https://github.com/sethkor/s3kor/issues/385). Two keys can name one destination:
//   - those a local path cleans to one file (a//b and a/b, x/../a), and those joinKey makes one key (/a and a);
//   - in a folder that ignores case (macOS's and Windows's by default), those that differ only in case, and on Windows in
//     trailing dots or spaces (a. and a). Keys that differ only in Unicode normalisation (é as one code point or two),
//     which macOS stores as one file too, aren't seen as one (docs/commands/cp.md says so).
//
// mv holds every destination for the whole run (every), and compares local ones as localClaim folds them everywhere,
// which on Linux refuses a few moves that were safe. That is about 100 bytes and both names for each object, more than cp
// and sync, whose memory doesn't grow with the listing, should hold for a rare case. They hold them all only in a folder
// that ignores case (foldsCase), or with --files-from. Elsewhere one of two such keys is always unclean: not what its own
// destination's name spells. The clean one, if the source has it, is asked for (inSource) and keeps the destination,
// whichever is listed first, so every run of a sync decides the same; only unclean keys are held, against each other.
//
// Of two that differ only in case, no key's name says which is to have the file, but the name of a file that is there
// does: the key spelled so keeps it, if the source has it (keptByName). With no such file, or key, it is the first to be
// reached.
type destClaims struct {
	cp   *BucketCopier
	move bool

	detect      sync.Once // cp and sync: sets every and fold
	every, fold bool

	mu         sync.Mutex
	taken      map[string]string // destination to the source key that has it
	markers    map[string]bool   // the keys in taken that are folder markers
	folders    map[string]bool   // whether the source has anything under a prefix (inSource)
	unreadable map[string]bool   // clean keys that can't be read (inSource), which so take no destination

	disk diskNames // of a destination folder that ignores case
}

func newDestClaims(cp *BucketCopier) *destClaims {
	return &destClaims{cp: cp, taken: map[string]string{}, markers: map[string]bool{},
		folders: map[string]bool{}, unreadable: map[string]bool{}}
}

// moveClaims is mv's.
func moveClaims(cp *BucketCopier) *destClaims {
	c := newDestClaims(cp)
	c.move, c.every, c.fold = true, true, true
	return c
}

// claim takes dst, an S3 URI or a local path, for the source object key, or says which other source has it. Claimed again
// for the same key, it is still that key's: sync claims before it compares, and the copy again.
func (c *destClaims) claim(key, dst string) error { return c.take(key, dst, false, false) }

// errMarkerThere is a claim's answer for a folder marker whose destination another marker has.
var errMarkerThere = errors.New("another folder marker of this run goes there")

// claimObject is claim for an object to copy from S3 to S3. A folder marker whose destination another marker has isn't
// refused but for mv, which would delete it: both are empty, so nothing is lost, and it is left out (errMarkerThere).
func (c *destClaims) claimObject(object types.Object, dst string) error {
	return c.take(aws.ToString(object.Key), dst, false, isFolderMarker(object))
}

// take is claim, told whether the file at dst is known to have just that name, case and all (named: sync's walk), and
// whether key is a folder marker.
func (c *destClaims) take(key, dst string, named, marker bool) error {
	if c == nil {
		return nil
	}
	clean := key
	if !c.move {
		c.detect.Do(func() {
			c.disk.root = c.cp.dest.Path
			c.fold = c.cp.dest.Scheme != "s3" && !c.cp.toName && foldsCase(c.cp.dest.Path, c.cp.dryRun)
			c.every = c.fold || c.cp.list != nil
		})
		clean = c.cp.cleanKey(key)
		if clean == key && !c.every {
			return nil
		}
	}
	at := dst
	if !strings.HasPrefix(dst, "s3://") && c.fold {
		at = strings.ToLower(dst)
		if c.move || runtime.GOOS == "windows" {
			at = localClaim(dst)
		}
	}
	holder, taken := c.holder(at)
	if taken && holder == key {
		return nil
	}
	if !c.move && c.cp.list == nil {
		if clean != key && clean != "" { // a key of slashes alone has none
			if err := c.keptFor(clean, key, dst, marker); err != nil {
				return err
			}
		}
		if c.fold && !named && !taken {
			if other := c.keptByName(clean); other != clean {
				if err := c.keptFor(other, key, dst, false); err != nil {
					return err
				}
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unreadable[key] {
		return nil // its copy fails by itself, or is skipped
	}
	if other, taken := c.taken[at]; taken && other != key && !c.unreadable[other] {
		if marker && c.markers[other] && !c.move {
			return errMarkerThere
		}
		return c.refused(key, other, dst)
	}
	c.taken[at] = key
	if marker && !c.move {
		c.markers[key] = true
	}
	return nil
}

// keptFor refuses key its destination dst if the source has other, which is to keep it.
func (c *destClaims) keptFor(other, key, dst string, marker bool) error {
	has, size, err := c.inSource(other)
	if err != nil {
		return fmt.Errorf("%s: not copied: whether another source goes to %s too couldn't be checked: %w", c.uri(key), dst, err)
	}
	switch {
	case !has:
		return nil
	case marker && size == 0 && strings.HasSuffix(other, "/"):
		return errMarkerThere
	}
	return c.refused(key, other, dst)
}

// holder is the source key that has the destination at, in the form that take keeps it, if one does.
func (c *destClaims) holder(at string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key, taken := c.taken[at]
	return key, taken
}

// keptByName is the source key spelled as the file at the destination of clean, a clean key, is named, folders and all:
// clean itself where there is no file, or its name can't be told.
func (c *destClaims) keptByName(clean string) string {
	drop := c.cp.leftOff()
	if name := c.disk.of(clean[drop:]); name != "" {
		return clean[:drop] + name
	}
	return clean
}

func (c *destClaims) uri(key string) string { return s3URI(c.cp.source.Host, key) }

// refused is the failure of key, whose destination dst another source has.
func (c *destClaims) refused(key, other, dst string) error {
	if c.move {
		return fmt.Errorf("%s: not moved: another source of this move, %s, is going to %s, so it is kept", c.uri(key),
			c.uri(other), dst)
	}
	return fmt.Errorf("%s: not copied: another source, %s, goes to %s too", c.uri(key), c.uri(other), dst)
}

// cleanKey is the source key that is spelled as key's destination is, below what the copy leaves off (s3DestKey,
// localDest): key itself for nearly every key.
func (cp *BucketCopier) cleanKey(key string) string {
	if cp.toName {
		return key
	}
	drop := cp.leftOff()
	rest := key[drop:]
	if cp.dest.Scheme == "s3" {
		return key[:drop] + strings.TrimLeft(rest, "/")
	}
	path, err := localPath(cp.dest.Path, rest)
	if err != nil {
		return key // the download refuses it
	}
	rel, err := filepath.Rel(filepath.Clean(cp.dest.Path), path)
	if err != nil {
		return key
	}
	return key[:drop] + filepath.ToSlash(rel)
}

// inSource reports whether the source has the object key, selects it, and can read it (not archived), and its size. It
// is asked only for the key that is to keep another's destination (keptFor), and first looks from the top for a folder
// of it that has nothing under it, each once, so that a bucket all of whose keys start with / costs a listing or so,
// not a HeadObject for each key.
func (c *destClaims) inSource(key string) (has bool, size int64, err error) {
	cp := c.cp
	prefix := cp.sel.listPrefix(cp.source)
	if !strings.HasPrefix(key, prefix) || !cp.sel.matchKey(key) {
		return false, 0, nil
	}
	for i := range len(key) {
		if key[i] == '/' && i >= len(prefix) && !c.hasFolder(key[:i+1]) {
			return false, 0, nil
		}
	}
	head, err := cp.svc.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(cp.source.Host),
		Key: aws.String(key)})
	if isNotFound(err) {
		return false, 0, nil
	}
	if isForbidden(err) { // one that can't be read won't be copied either
		c.cantRead(key)
		return false, 0, nil
	}
	if err != nil {
		return false, 0, err
	}
	switch state, _ := restoreState(string(head.StorageClass), string(head.ArchiveStatus), aws.ToString(head.Restore)); state {
	case "", reasonInProgress: // archived, so S3 refuses to read it
		c.cantRead(key)
		return false, 0, nil
	}
	size = aws.ToInt64(head.ContentLength)
	return !cp.sel.hasAttrs() || cp.sel.attrs.keep(size, aws.ToTime(head.LastModified)), size, nil
}

func (c *destClaims) cantRead(key string) {
	c.mu.Lock()
	c.unreadable[key] = true
	c.mu.Unlock()
}

// hasFolder reports whether the source has a key under prefix; true if it can't be listed, as the HeadObject then tells.
func (c *destClaims) hasFolder(prefix string) bool {
	c.mu.Lock()
	has, known := c.folders[prefix]
	c.mu.Unlock()
	if known {
		return has
	}
	out, err := c.cp.svc.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: aws.String(c.cp.source.Host),
		Prefix: aws.String(prefix), MaxKeys: aws.Int32(1)})
	has = err != nil || len(out.Contents) > 0 || aws.ToBool(out.IsTruncated)
	c.mu.Lock()
	c.folders[prefix] = has
	c.mu.Unlock()
	return has
}

// diskNames tells how the files below root, a folder that ignores case, are named there. It reads a folder's names once,
// when it is first asked for a file that is in it, and holds them: the files a run writes since are its claims' own.
type diskNames struct {
	root    string
	mu      sync.Mutex
	folders map[string]map[string]string // by folder as it is named, its names by themselves and by foldName
}

// of is the name, folders and all, of the file that the path rel (both with /) leads to; "" if nothing is there, or its
// name can't be told.
func (d *diskNames) of(rel string) string {
	if _, err := os.Lstat(filepath.Join(d.root, filepath.FromSlash(rel))); err != nil {
		return ""
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	var at string
	for _, elem := range strings.Split(rel, "/") {
		names := d.folder(at)
		name, ok := names[elem]
		if !ok {
			name, ok = names[foldName(elem)]
		}
		if !ok {
			return ""
		}
		at = path.Join(at, name)
	}
	return at
}

// folder gives the names in the folder rel, read once; d.mu is held.
func (d *diskNames) folder(rel string) map[string]string {
	if names, ok := d.folders[rel]; ok {
		return names
	}
	var found []string
	if f, err := os.Open(filepath.Join(d.root, filepath.FromSlash(rel))); err == nil {
		found, _ = f.Readdirnames(-1)
		_ = f.Close()
	}
	names := make(map[string]string, len(found))
	for _, name := range found {
		names[foldName(name)] = name
	}
	for _, name := range found { // last, for a folder that doesn't ignore case, below one that does
		names[name] = name
	}
	if d.folders == nil {
		d.folders = map[string]map[string]string{}
	}
	d.folders[rel] = names
	return names
}

// foldName is name in the form that destClaims compares.
func foldName(name string) string {
	if runtime.GOOS == "windows" {
		return localClaim(name)
	}
	return strings.ToLower(name)
}

// foldsCase reports whether names that differ only in case are one file in the folder dir. A name that is there is looked
// up in the other case; in an empty folder that is a file made for it, or for a dry run, which writes nothing, the names of
// the folder and those above it (wrong only for an empty disk mounted in another kind). One that isn't made yet will be
// as the nearest folder above it that is there. Only this folder is looked at: one under it that differs from it, such as
// another disk, isn't seen. Where it can't be told it is true, which costs memory (destClaims) and, on a file system that keeps both, refuses one of two such keys. So it is on
// Windows, which also ignores trailing dots and spaces.
func foldsCase(dir string, dryRun bool) bool {
	if runtime.GOOS == "windows" {
		return true
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return true
	}
	f, err := os.Open(dir) //nolint:gosec // the user's own destination
	for errors.Is(err, os.ErrNotExist) && filepath.Dir(dir) != dir {
		dir = filepath.Dir(dir)
		f, err = os.Open(dir) //nolint:gosec // as above
	}
	if err != nil {
		return true
	}
	names, _ := f.Readdirnames(100)
	_ = f.Close()
	for _, name := range names {
		if isTempName(name) { // a run is writing it, and may rename it meanwhile
			continue
		}
		if folds, ok := sameInOtherCase(filepath.Join(dir, name)); ok {
			return folds
		}
	}
	if dryRun {
		for ; filepath.Dir(dir) != dir; dir = filepath.Dir(dir) {
			if folds, ok := sameInOtherCase(dir); ok {
				return folds
			}
		}
		return true
	}
	probe := &destFile{target: filepath.Join(dir, "probe")}
	if err := probe.create(0o600); err != nil {
		return true
	}
	defer probe.discard()
	folds, ok := sameInOtherCase(probe.temp)
	return folds || !ok
}

// sameInOtherCase reports whether the name of the file at path, with the case of its letters swapped, is the same file.
// ok is false if that can't be told: a name with no letters (a to z), or a file that has gone.
func sameInOtherCase(path string) (same, ok bool) {
	dir, name := filepath.Split(path)
	other := strings.Map(func(r rune) rune {
		if 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' {
			return r ^ ' '
		}
		return r
	}, name)
	if other == name {
		return false, false
	}
	there, err := os.Lstat(dir + other)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, false
	}
	info, infoErr := os.Lstat(path) // after the other: still there, so a missing other isn't this one gone
	if infoErr != nil {
		return false, false
	}
	return err == nil && os.SameFile(info, there), true
}
