package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// destClaims is who has each destination of a run from S3 (BucketCopier.claims): the second source to go to one fails, so
// neither is lost without a word (https://github.com/sethkor/s3kor/issues/385). Two keys can name one destination:
//   - those a local path cleans to one file (a//b and a/b, x/../a), and those joinKey makes one key (/a and a);
//   - in a folder that ignores case (macOS's and Windows's by default), those that differ only in case, and on Windows in
//     trailing dots or spaces (a. and a). Keys that differ only in Unicode normalisation (é as one code point or two),
//     which macOS stores as one file too, aren't seen as one (the README says so).
//
// mv holds every destination for the whole run (every), and compares local ones as localClaim folds them everywhere,
// which on Linux refuses a few moves that were safe. That is about 100 bytes and both names for each object, more than cp
// and sync, whose memory doesn't grow with the listing, should hold for a rare case. They hold them all only in a folder
// that ignores case (foldsCase), or with --files-from. Elsewhere one of two such keys is always unclean: not what its own
// destination's name spells. The clean one, if the source has it, is asked for (inSource) and keeps the destination,
// whichever is listed first, so every run of a sync decides the same; only unclean keys are held, against each other.
type destClaims struct {
	cp   *BucketCopier
	move bool

	detect      sync.Once // cp and sync: sets every and fold
	every, fold bool

	mu         sync.Mutex
	taken      map[string]string // destination to the source key that has it
	folders    map[string]bool   // whether the source has anything under a prefix (inSource)
	unreadable map[string]bool   // clean keys that can't be read (inSource), which so take no destination
}

func newDestClaims(cp *BucketCopier) *destClaims {
	return &destClaims{cp: cp, taken: map[string]string{}, folders: map[string]bool{}, unreadable: map[string]bool{}}
}

// moveClaims is mv's.
func moveClaims(cp *BucketCopier) *destClaims {
	c := newDestClaims(cp)
	c.move, c.every, c.fold = true, true, true
	return c
}

// claim takes dst, an S3 URI or a local path, for the source object key, or says which other source has it. Claimed again
// for the same key, it is still that key's: sync claims before it compares, and the copy again.
func (c *destClaims) claim(key, dst string) error {
	if c == nil {
		return nil
	}
	if !c.move {
		c.detect.Do(func() {
			c.fold = c.cp.dest.Scheme != "s3" && !c.cp.toName && foldsCase(c.cp.dest.Path, c.cp.dryRun)
			c.every = c.fold || c.cp.list != nil
		})
		clean := c.cp.cleanKey(key)
		if clean == key && !c.every {
			return nil
		}
		if clean != key && c.cp.list == nil {
			has, err := c.inSource(clean)
			if err != nil {
				return fmt.Errorf("%s: not copied: whether another source goes to %s too couldn't be checked: %w",
					c.uri(key), dst, err)
			}
			if has {
				return c.refused(key, clean, dst)
			}
		}
	}
	at := dst
	if !strings.HasPrefix(dst, "s3://") && c.fold {
		at = strings.ToLower(dst)
		if c.move || runtime.GOOS == "windows" {
			at = localClaim(dst)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unreadable[key] {
		return nil // its copy fails by itself, or is skipped
	}
	if other, taken := c.taken[at]; taken && other != key && !c.unreadable[other] {
		return c.refused(key, other, dst)
	}
	c.taken[at] = key
	return nil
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
	drop := 0
	switch {
	case cp.single:
		drop = len(sourceFolder(cp.source.Path))
	case cp.dest.Scheme == "s3" && strings.HasSuffix(cp.source.Path, "/"):
		drop = len(cp.source.Path) - 1
	}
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

// inSource reports whether the source has the object key, selects it, and can read it (not archived). It is asked only
// for an unclean key's clean one, and first looks from the top for a folder of it that has nothing under it, each once,
// so that a bucket all of whose keys start with / costs a listing or so, not a HeadObject for each key.
func (c *destClaims) inSource(key string) (bool, error) {
	cp := c.cp
	prefix := cp.sel.listPrefix(cp.source)
	if !strings.HasPrefix(key, prefix) || !cp.sel.matchKey(key) {
		return false, nil
	}
	for i := range len(key) {
		if key[i] == '/' && i >= len(prefix) && !c.hasFolder(key[:i+1]) {
			return false, nil
		}
	}
	head, err := cp.svc.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(cp.source.Host),
		Key: aws.String(key)})
	if isNotFound(err) {
		return false, nil
	}
	if isForbidden(err) { // one that can't be read won't be copied either
		c.cantRead(key)
		return false, nil
	}
	if err != nil {
		return false, err
	}
	switch state, _ := restoreState(string(head.StorageClass), string(head.ArchiveStatus), aws.ToString(head.Restore)); state {
	case "", reasonInProgress: // archived, so S3 refuses to read it
		c.cantRead(key)
		return false, nil
	}
	return !cp.sel.hasAttrs() || cp.sel.attrs.keep(aws.ToInt64(head.ContentLength), aws.ToTime(head.LastModified)), nil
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
