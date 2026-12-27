package main

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ls --long and ls --folders (https://github.com/sethkor/s3kor/issues/369). Plain ls stays as it was, a key per line
// all the way down, since scripts read it.

// lsView is how ls shows its listing; the zero value is plain ls.
type lsView struct {
	long     bool // --long: a line's date, size and storage class before its key
	humanize bool // --humanize: --long's sizes in binary units
	folders  bool // --folders: one level, its folders and the objects beside them (listLevel)
}

// What --long gives as the storage class of a line that isn't an object: none of S3's classes has these names.
const (
	longFolder       = "FOLDER"
	longDeleteMarker = "DELETE_MARKER"
)

// checkLsView refuses the combinations of v's flags with ls's others that mean nothing. json is --output=json, and
// given whether ls was given an S3 URL.
func checkLsView(v lsView, given, versions, multiPart, json bool, sf *selectFlags) error {
	switch {
	case v == lsView{}:
		return nil
	case multiPart:
		return errors.New("--multi-part lists uploads, each with its date and size, so it can't take --long, " +
			"--humanize or --folders")
	case json && (v.long || v.humanize):
		return errors.New("--output=json already gives what --long does, with sizes in bytes, so it can't take --long " +
			"or --humanize")
	case v.humanize && !v.long:
		return errors.New("--humanize is for the sizes --long prints, so it needs --long")
	case !given && v.folders:
		return errors.New("--folders needs an S3 URL: ls without one lists your buckets")
	case !given && v.humanize:
		return errors.New("--humanize needs an S3 URL: ls without one lists your buckets, without their sizes")
	case !v.folders:
		return nil
	case versions:
		return errors.New("--folders lists the current objects and the folders of one level, and a folder has no " +
			"versions, so it can't take --all-versions")
	case sf.attrs.set():
		return errors.New("--folders: a folder has no size or date of its own, so --min-size, --max-size, --newer-than " +
			"and --older-than can't select one")
	}
	return nil
}

// checkLevelPattern refuses --folders for a source whose wildcards look below the one level it lists.
func checkLevelPattern(uri string, sf *selectFlags) error {
	u, err := parseLocation(uri)
	if err != nil {
		return err
	}
	sel, err := resolveSelection(u, sf, false)
	if err != nil {
		return err
	}
	if sel.hasPattern() && !sel.pattern.oneLevel() {
		return fmt.Errorf("%s: --folders lists one level, so its wildcards can't have ** or a / after them (but one / "+
			"at the end, for folders only)", uri)
	}
	return nil
}

// oneLevel reports whether g can only match names of one level: no part of it crosses a /, but it may end in one.
func (g *glob) oneLevel() bool {
	for i, p := range g.parts {
		text := p.text
		if i == len(g.parts)-1 {
			text = strings.TrimSuffix(text, "/")
		}
		if p.slash || strings.Contains(text, "/") {
			return false
		}
	}
	return true
}

// longTime is a line's date as --long gives it: RFC 3339 in UTC, or - where there is none.
func longTime(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

// longLine is a line of --long, with tabs between, so a script can cut it: the date, the size, the storage class
// (STANDARD where the server gives none, as du counts it) and rest, which ends with the key, as it may hold anything.
func (v lsView) longLine(mtime *time.Time, size *int64, class string, rest ...string) string {
	n := "-"
	if size != nil {
		n = duSize(*size, v.humanize)
	}
	if class == "" {
		class = string(types.StorageClassStandard)
	}
	return strings.Join(append([]string{longTime(mtime), n, class}, rest...), "\t")
}

// objectLine is an object's line: its key, after its details with --long.
func (v lsView) objectLine(o types.Object) string {
	key := aws.ToString(o.Key)
	if !v.long {
		return key
	}
	size := aws.ToInt64(o.Size) // S3 always gives one; a server that leaves it out for an empty object means 0
	return v.longLine(o.LastModified, &size, string(o.StorageClass), key)
}

// folderLine is a folder's line, for --folders.
func (v lsView) folderLine(name string) string {
	if !v.long {
		return name
	}
	return v.longLine(nil, nil, longFolder, name)
}

// printLongVersions prints --all-versions --long's lines for a page: the versions, then the delete markers, as without
// --long, each with its version ID before the key.
func (bl *BucketLister) printLongVersions(versions []types.ObjectVersion, markers []types.DeleteMarkerEntry) {
	for _, o := range versions {
		size := aws.ToInt64(o.Size)
		bl.printLine(bl.view.longLine(o.LastModified, &size, string(o.StorageClass), aws.ToString(o.VersionId),
			aws.ToString(o.Key)))
	}
	for _, m := range markers {
		bl.printLine(bl.view.longLine(m.LastModified, nil, longDeleteMarker, aws.ToString(m.VersionId),
			aws.ToString(m.Key)))
	}
}

// matchFolder reports whether folder, a common prefix ending in / of a level listing of s's prefix, is listed: the
// pattern matches its name, with the / or without, the filters keep it as they would a key of its name, and the key
// range could hold a key in it. s may be nil.
func (s *selection) matchFolder(folder string) bool {
	if s == nil {
		return true
	}
	rel, ok := strings.CutPrefix(folder, s.base)
	if !ok || s.keys.misses(folder) {
		return false
	}
	if s.pattern != nil && !s.pattern.match(rel) && !s.pattern.match(strings.TrimSuffix(rel, "/")) {
		return false
	}
	return s.keepRel(rel)
}

// levelStartAfter is the StartAfter of a level listing of prefix for --start-after after. A bound inside a folder of the
// level (at its name too) starts just before the folder, which holds keys after it: a server may leave a folder at or
// before StartAfter out. matchKey and matchFolder keep the range exact.
func levelStartAfter(after, prefix string) string {
	name, ok := strings.CutPrefix(after, prefix)
	if !ok {
		return after
	}
	if i := strings.IndexByte(name, '/'); i >= 0 {
		return prefix + name[:i]
	}
	return after
}

// listLevel is ls --folders: the folders one level below the source's prefix (S3's common prefixes) and the objects
// beside them, in key order, one page at a time with a delimiter. The parallel listing (listAllObjects) plays no part:
// it is for listing what is in the folders.
func (bl *BucketLister) listLevel() error {
	prefix := bl.sel.listPrefix(bl.source)
	input := s3.ListObjectsV2Input{Bucket: aws.String(bl.source.Host), Delimiter: aws.String("/"), Prefix: nonEmpty(prefix)}
	rl := bl.sel.rangeListing(bl.source.Host)
	input.StartAfter = nonEmpty(levelStartAfter(rl.startAfter(), prefix))
	var listed int64 // folders
	err := bl.eachLevelPage(input, rl, func(objects []types.Object, folders []types.CommonPrefix) error {
		// Each list is in key order, so merged the output is too. (On a server that sorts folders by their names without
		// the /, lines can come in its order instead.)
		for len(objects)+len(folders) > 0 {
			if len(folders) == 0 || len(objects) > 0 && aws.ToString(objects[0].Key) < aws.ToString(folders[0].Prefix) {
				o := objects[0]
				objects = objects[1:]
				if !bl.sel.matchKey(aws.ToString(o.Key)) {
					continue
				}
				if bl.json != nil {
					if err := bl.json.listed(bl.listRecord(o.Key, o.Size, o.LastModified, o.ETag, string(o.StorageClass),
						nil)); err != nil {
						return err
					}
				} else if _, err := fmt.Fprintln(bl.stdout(), bl.view.objectLine(o)); err != nil {
					return err
				}
				continue
			}
			name := aws.ToString(folders[0].Prefix)
			folders = folders[1:]
			if !bl.sel.matchFolder(name) {
				continue
			}
			listed++
			if bl.json != nil {
				if err := bl.json.write(jsonRecord{Op: "folder", Src: s3URI(bl.source.Host, name), Key: name}); err != nil {
					return err
				}
			} else if _, err := fmt.Fprintln(bl.stdout(), bl.view.folderLine(name)); err != nil {
				return err
			}
		}
		return nil
	})
	if bl.json != nil {
		bl.json.finishFolders(listed, err)
	}
	return err
}

// eachLevelPage gives do the objects and folders of each page of input, a listing with a delimiter, until its end or
// --stop-at (rl).
func (bl *BucketLister) eachLevelPage(input s3.ListObjectsV2Input, rl *rangeListing,
	do func([]types.Object, []types.CommonPrefix) error) error {
	pages := newPager(bl.svc, input)
	for pages.more() {
		page, err := pages.next(bl.ctx)
		if err != nil {
			return fmt.Errorf("listing s3://%s: %w", bl.source.Host, err)
		}
		objects, folders := page.Contents, page.CommonPrefixes
		// Two lists, each in order. The page ends at the later of their ends: past --stop-at, no later page has anything
		// to keep.
		rl.keys(len(objects), func(i int) string { return aws.ToString(objects[i].Key) })
		rl.keys(len(folders), func(i int) string { return aws.ToString(folders[i].Prefix) })
		end := ""
		if n := len(objects); n > 0 {
			end = aws.ToString(objects[n-1].Key)
		}
		if n := len(folders); n > 0 {
			end = max(end, aws.ToString(folders[n-1].Prefix))
		}
		past := rl.stop(end)
		if err := do(objects, folders); err != nil {
			return err
		}
		if past {
			return nil
		}
	}
	return nil
}

// finishFolders writes the error, if any, then --folders' summary: the folders listed, and the objects beside them with
// their bytes.
func (j *jsonReporter) finishFolders(listed int64, err error) {
	if err != nil {
		j.failed(err)
	}
	var zero int64
	objects, bytes, failed := j.t.objects.Load(), j.t.bytes.Load(), j.t.failures.Load()
	j.finishWith(jsonRecord{Folders: &listed, Objects: &objects, Bytes: &bytes, Skipped: &zero, Kept: &zero,
		Deleted: &zero, Failed: &failed})
}
