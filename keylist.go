package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// --files-from: cp, mv, rm and restore work on a list of keys rather than on a listing
// (https://github.com/sethkor/s3kor/issues/371). The list is read as it is worked on, never held whole, though
// restore (planKeys) and mv (listedRepeats) keep the keys they have read. An empty one does nothing: no code here falls
// back to the source's prefix, which would be everything under it.

const (
	// maxListedItem is the longest line (or NUL-separated item) of a list: over any S3 key (maxKeyLength) or local path,
	// so anything longer isn't a list of keys.
	maxListedItem = 64 << 10
	// maxKeyLength is S3's limit on a key, in bytes of UTF-8.
	maxKeyLength = 1024
)

// listStdin is the list of --files-from -; a variable so that tests can set it.
var listStdin io.Reader = os.Stdin

// keyListFlags are a command's --files-from and --from0.
type keyListFlags struct {
	file string // "" when not given (keyListFile refuses an empty one), - for stdin
	nul  bool
}

// keyListFile is --files-from's value. kingpin hands a bare - over as "", as it does an empty argument, so the command
// line itself says which it was (rawFlagValue). An empty one (an unset variable, say) is refused: taken as no flag, it
// would make rm delete the source instead of the list.
type keyListFile struct{ s *string }

func (v keyListFile) Set(s string) error {
	if s == "" {
		if raw, _ := rawFlagValue(cpRawArgs(), "files-from"); raw != stdio {
			return errors.New("--files-from needs a file name (- for stdin): it was given empty")
		}
		s = stdio
	}
	*v.s = s
	return nil
}

func (v keyListFile) String() string { return *v.s }

// listedMissingHelp is what --files-from's help says of a key that isn't there, but for rm.
const listedMissingHelp = "A listed key that isn't there fails on its own, and the others go ahead. "

// keyListFlagsFor adds --files-from and --from0 to cmd; more is what the help of --files-from adds for cmd.
func keyListFlagsFor(cmd *kingpin.CmdClause, more string) *keyListFlags {
	f := &keyListFlags{}
	cmd.Flag("files-from", "Work on the keys that FILE lists (- for stdin), and on nothing else: one per line, each "+
		"relative to the source, * and ? part of the key. An empty list does nothing. "+more+
		"(README: Working from a list of keys)").PlaceHolder("FILE").SetValue(keyListFile{&f.file})
	cmd.Flag("from0", "The --files-from list has a NUL after each key rather than a newline, so a key can have "+
		"newlines in it.").BoolVar(&f.nul)
	return f
}

// given reports whether --files-from was given.
func (f *keyListFlags) given() bool { return f.file != "" }

// ruledOut is another flag of the command line that --files-from has no meaning with.
type ruledOut struct {
	name  string
	given bool
}

// open checks the rest of the command line against the list, and opens it: nil without --files-from. It comes before
// any request. follow is --follow-symlinks.
func (f *keyListFlags) open(source string, recursive, follow bool, sf *selectFlags, others ...ruledOut) (*keyList, error) {
	if !f.given() {
		if f.nul {
			return nil, errors.New("--from0 says how the --files-from list is written: it needs --files-from")
		}
		return nil, nil
	}
	for _, o := range others {
		if o.given {
			return nil, fmt.Errorf("--files-from can't be used with --%s", o.name)
		}
	}
	if recursive {
		return nil, errors.New("--files-from names every key to work on, so it can't be used with -r, which takes " +
			"everything under the source")
	}
	if len(sf.rules) > 0 || sf.attrs.set() || sf.keys.set() {
		return nil, errors.New("--files-from names every key to work on, so it can't be used with --include, --exclude, " +
			"the size and date filters, --start-after or --stop-at: leave the others out of the list")
	}
	if err := listSource(source, sf.raw, follow); err != nil {
		return nil, err
	}
	if f.file == stdio {
		return newKeyList(stdio, listStdin, f.nul), nil
	}
	file, err := os.Open(f.file)
	if err != nil {
		return nil, fmt.Errorf("--files-from: %w", err)
	}
	if info, err := file.Stat(); err == nil && info.IsDir() {
		_ = file.Close()
		return nil, fmt.Errorf("--files-from %s: it is a folder, not a list of keys", f.file)
	}
	l := newKeyList(f.file, file, f.nul)
	l.file = file
	return l, nil
}

// errManyToStream refuses a list with stdin or stdout as the other side of a copy.
var errManyToStream = errors.New("--files-from names many keys, and - is one stream, of one object")

// listSource refuses a source that doesn't say which folder the listed keys are in: an S3 one must be a bucket or end
// in / (s3://b/logs would otherwise read as the keys starting logs, as everywhere else), without wildcards; a local one
// must be a folder, not a symbolic link to one without --follow-symlinks (follow), as sync --delete refuses it.
func listSource(source string, raw, follow bool) error {
	if source == stdio {
		return errManyToStream
	}
	u, err := parseLocation(source)
	if err != nil {
		return err
	}
	if u.Scheme != "s3" {
		info, err := os.Lstat(u.Path)
		if err == nil && isLink(info) {
			if !follow {
				return fmt.Errorf("%s is a symbolic link: with --files-from, give the folder it points to, or "+
					"--follow-symlinks", source)
			}
			info, err = os.Stat(u.Path)
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%s: with --files-from, the source is the folder that the listed files are in", source)
		}
		return nil
	}
	key := strings.TrimPrefix(u.Path, "/")
	if !raw && strings.ContainsAny(key, wildcards) {
		return fmt.Errorf("%s: with --files-from, the source is the folder that the listed keys are in, so it can't have "+
			"wildcards (give --raw if * or ? are part of its name)", source)
	}
	if key != "" && !strings.HasSuffix(key, "/") {
		return fmt.Errorf("%s: with --files-from, the source is the folder that the listed keys are in: end it in / "+
			"(%s/)", source, source)
	}
	return nil
}

// keyList reads a --files-from list, one item at a time.
type keyList struct {
	name string // as --files-from gave it, for errors
	r    *bufio.Reader
	file *os.File // to close; nil for stdin
	nul  bool     // --from0
	read int64    // the lines, or NUL-separated items, read so far
	end  bool     // the list has ended: it isn't read again, as a terminal would wait for more
}

func newKeyList(name string, r io.Reader, nul bool) *keyList {
	return &keyList{name: name, r: bufio.NewReaderSize(r, maxListedItem), nul: nul}
}

// close closes the list's file. l may be nil.
func (l *keyList) close() {
	if l != nil && l.file != nil {
		_ = l.file.Close()
	}
}

// each calls do with each key of the list, in order, until the list ends or can't be read. An item cut short by a read
// error isn't given: part of a key can be another key.
func (l *keyList) each(do func(item string)) error {
	for {
		item, ok, err := l.next()
		if err != nil {
			return fmt.Errorf("--files-from %s: %w", l.name, err)
		}
		if !ok {
			return nil
		}
		do(item)
	}
}

// next is the list's next key; ok is false once there are no more. Blank lines are left out. A line's CR before its
// newline goes, as Windows writes one, and so does a byte order mark at the start of the list; with --from0, every byte
// between two NULs is the key's.
func (l *keyList) next() (item string, ok bool, err error) {
	sep, what := byte('\n'), "line"
	if l.nul {
		sep, what = 0, "item"
	}
	for !l.end {
		b, err := l.r.ReadSlice(sep)
		l.end = err != nil
		l.read++
		switch {
		case errors.Is(err, bufio.ErrBufferFull):
			hint := ""
			if l.nul {
				hint = " (--from0 is for a list with a NUL after each key)"
			}
			return "", false, fmt.Errorf("%s %d is longer than any key%s", what, l.read, hint)
		case err != nil && !errors.Is(err, io.EOF):
			return "", false, fmt.Errorf("reading the list failed after %d keys or blank lines: %w", l.read-1, err)
		}
		item := strings.TrimSuffix(string(b), string(sep))
		if !l.nul {
			if l.read == 1 {
				item = strings.TrimPrefix(item, "\uFEFF")
			}
			item = strings.TrimSuffix(item, "\r")
			if strings.Contains(item, "\x00") {
				return "", false, fmt.Errorf("line %d has a NUL in it, which no key has: give --from0 if the list has a NUL "+
					"after each key, or save it as UTF-8", l.read)
			}
			if strings.Trim(item, " \t") == "" {
				continue
			}
		}
		if item != "" {
			return item, true, nil
		}
	}
	return "", false, nil
}

// listedKey is the key an item of the list names under prefix, the source's folder. The error is for one S3 can't have.
func listedKey(prefix, item string) (string, error) {
	key := prefix + item
	switch {
	case len(key) > maxKeyLength:
		return key, fmt.Errorf("the key is %d bytes long, over S3's limit of %d", len(key), maxKeyLength)
	case !utf8.ValidString(key):
		return key, errors.New("the key isn't valid UTF-8, as every S3 key is")
	}
	return key, nil
}

// listedKeyError is the failure of one listed S3 key, which a JSON error record names as its src.
func listedKeyError(uri string, err error) error {
	return objectError{err: fmt.Errorf("%s: %w", uri, err), src: uri}
}

// errNoSuchObject is a listed key that isn't there. A HeadObject has no body, so its 404 doesn't say whether the bucket is.
var errNoSuchObject = errors.New("no such object (or bucket)")

// withKeyList makes the copier copy list's keys, or a local source's files, rather than what a listing or walk finds
// (nil: no list).
func withKeyList(list *keyList) copierOption {
	return func(cp *BucketCopier) error {
		cp.list = list
		if list != nil {
			cp.repeats = &listedRepeats{taken: map[string]bool{}}
		}
		return nil
	}
}

// listedRepeats skips a key (or a local source's path) that the list has again while it is still being copied: two
// downloads would write one file at once, and one that failed could remove or empty the file the other had finished
// (https://github.com/sethkor/s3kor/issues/381). Only the keys read and not yet ended are kept, so cp's memory doesn't
// grow with the list; one listed again after its copy ended is copied again, over the first. mv sets once, and keeps
// them all: the source has gone by then, so the second would only fail. A nil one, without a list, does nothing.
type listedRepeats struct {
	once bool // set before the copy starts

	mu      sync.Mutex
	taken   map[string]bool
	skipped int64
}

// take reports whether key is to be copied, and if not counts it as skipped. Every key taken needs an ended.
func (r *listedRepeats) take(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.taken[key] {
		r.skipped++
		return false
	}
	r.taken[key] = true
	return true
}

// ended says that the copy of key has ended, or failed before it started, so that cp can take it again.
func (r *listedRepeats) ended(key string) {
	if r == nil || r.once {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.taken, key)
}

// note says how many repeats were skipped; "" for none.
func (r *listedRepeats) note() string {
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.skipped == 0:
		return ""
	case r.once:
		return plural(r.skipped, "repeat") + " in the --files-from list skipped: mv takes each key once"
	}
	return plural(r.skipped, "repeat") + " in the --files-from list skipped, as the same key was still being copied"
}

// findObjects gives the S3 source's objects to the copy: the listing's, or --files-from's.
func (cp *BucketCopier) findObjects() {
	if cp.list == nil {
		listObjectsReported(cp.srcLister, true, "source")
		return
	}
	cp.headListed()
}

// headListed gives each object of the list to cp.srcObjects as a listing's page of one: a copy needs its size and
// ETag, so each is read with a HeadObject, --concurrent of them at once. A key that isn't there, or can't be read, is a
// failure of its own. One listed again is left out before its HeadObject (listedRepeats).
func (cp *BucketCopier) headListed() {
	defer close(cp.srcObjects) // after every failure is sent: the copy closes cp.errors once this is read to its end
	defer close(cp.sizeChan)
	prefix := strings.TrimPrefix(cp.source.Path, "/")
	heads := make(semaphore, cp.srcLister.threads)
	var wg sync.WaitGroup
	err := cp.list.each(func(item string) {
		if !cp.repeats.take(prefix + item) {
			return
		}
		heads.acquire(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer heads.release(1)
			object, err := headListedKey(cp.svc, cp.source.Host, prefix, item)
			if err != nil {
				cp.repeats.ended(prefix + item)
				cp.errors <- copyError{error: err}
				return
			}
			cp.srcObjects <- []types.Object{object}
			cp.sizeChan <- objectCounter{count: 1, size: aws.ToInt64(object.Size)}
		}()
	})
	wg.Wait()
	if err != nil {
		cp.srcLister.setListError(err) // finish reports it, as a listing's
	}
}

// headListedKey reads the object that item names under prefix, as a listing would give it.
func headListedKey(svc *s3.Client, bucket, prefix, item string) (types.Object, error) {
	key, err := listedKey(prefix, item)
	uri := s3URI(bucket, key)
	if err != nil {
		return types.Object{}, listedKeyError(uri, err)
	}
	h, err := svc.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if isNotFound(err) {
		return types.Object{}, listedKeyError(uri, errNoSuchObject)
	}
	if err != nil {
		return types.Object{}, listedKeyError(uri, err)
	}
	return types.Object{Key: aws.String(key), Size: h.ContentLength, ETag: h.ETag, LastModified: h.LastModified,
		StorageClass: types.ObjectStorageClass(h.StorageClass)}, nil
}

// findFiles gives the local source's files to the upload: the walk's, or --files-from's.
func (cp *BucketCopier) findFiles() {
	if cp.list == nil {
		cp.walkSource(cp.linkNotFollowed)
		return
	}
	defer close(cp.files) // after every failure is sent, as walkFiles
	defer close(cp.fileCounter)
	err := cp.list.each(func(item string) {
		// Taken before listedFile looks: mv may have removed the file by the time a repeat is read.
		path := listedPath(item)
		if !cp.repeats.take(path) {
			return
		}
		file, err := listedFile(cp.source.Path, item, cp.links.follow)
		if err != nil {
			cp.repeats.ended(path)
			cp.errors <- copyError{error: err}
			return
		}
		if m := cp.links.moves; m != nil {
			m.foundFile(file.path)
		}
		cp.fileCounter <- file.info.Size()
		cp.files <- file
	})
	if err != nil {
		cp.errors <- copyError{error: err}
	}
}

// listedPath is item as listedFile cleans it (fileJob.path), so ./a and a are one file's. One ending in a separator,
// which listedFile refuses as a folder's, keeps it: it must not stand for the file.
func listedPath(item string) string {
	path := filepath.FromSlash(item)
	clean := filepath.Clean(path)
	if os.IsPathSeparator(path[len(path)-1]) && !os.IsPathSeparator(clean[len(clean)-1]) {
		clean += string(filepath.Separator)
	}
	return clean
}

// listedFile is the file that item names under the local folder dir, as the walk would give it: its path relative to
// dir, cleaned (./a//b is a/b). A path that would leave dir (absolute, or through ..) is refused, by its text. So is one
// that is a symbolic link, or goes through one, without --follow-symlinks (follow): the walk skips those with a note,
// but a path that the list names must not go uncopied and exit 0.
func listedFile(dir, item string, follow bool) (fileJob, error) {
	path := filepath.FromSlash(item)
	if !filepath.IsLocal(path) {
		return fileJob{}, fmt.Errorf("%s: not copied: a listed file's path must be relative to %s, and stay inside it", item, dir)
	}
	folder := os.IsPathSeparator(path[len(path)-1])
	path = filepath.Clean(path)
	link := linkOnPath(dir, path)
	if link != "" && !follow {
		return fileJob{}, fmt.Errorf("%s: not copied: %s is a symbolic link: give --follow-symlinks to follow it", item,
			filepath.Join(dir, link))
	}
	info, err := os.Stat(filepath.Join(dir, path))
	switch {
	case err != nil && link == path:
		return fileJob{}, linkError(filepath.Join(dir, path), err)
	case err != nil:
		return fileJob{}, err
	case info.IsDir() || folder:
		return fileJob{}, fmt.Errorf("%s: not copied: it names a folder: list the files in it", item)
	case !info.Mode().IsRegular():
		return fileJob{}, fmt.Errorf("%s: not copied: it isn't a regular file", item)
	}
	return fileJob{path: path, info: info}, nil
}

// linkOnPath is the first symbolic link (isLink) on path, itself included, below the folder dir, by its path below dir;
// "" if there is none, or path ends before one.
func linkOnPath(dir, path string) string {
	at := ""
	for part := range strings.SplitSeq(path, string(filepath.Separator)) {
		at = filepath.Join(at, part)
		info, err := os.Lstat(filepath.Join(dir, at))
		if err != nil {
			return ""
		}
		if isLink(info) {
			return at
		}
	}
	return ""
}

// newListDeleter makes rm --files-from's deleter: like NewBucketDeleter's, but for deleteListed alone. It is never
// recursive, so nothing it could do is about the source's prefix.
func newListDeleter(detectRegion bool, source string, rep reporter, threads int, sess *awsSession) (*BucketDeleter, error) {
	u, err := parseLocation(source)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "s3" {
		return nil, fmt.Errorf("%s: rm deletes S3 objects: give the bucket or folder the listed keys are in, "+
			"s3://bucket/folder/", source)
	}
	svc, err := checkBucket(sess, detectRegion, u.Host)
	if err != nil {
		return nil, err
	}
	return newBucketDeleterWithSvc(*u, nil, rep, threads, false, false, false, svc), nil
}

// deleteListed deletes list's keys, in batches of up to deleteBatchSize. S3 answers a delete of a key that isn't there
// as any other (and in a versioned bucket gives it a delete marker), and asking first would cost a request, and read
// access, for each key; so such a key counts as deleted, as with rm of one key, and a note says so. A key that the list
// has again is sent once (recentKeys). When the list can't be read to its end, the batch not yet sent isn't deleted.
func (bd *BucketDeleter) deleteListed(list *keyList) error {
	bd.rep.start(layoutCount)
	bd.ewg.Add(1)
	go bd.collectErrors()
	go bd.deleteAllObjects(false) // closes bd.errors, once bd.objects is closed and every delete has ended

	prefix := strings.TrimPrefix(bd.source.Path, "/")
	var batch []types.Object
	recent := &recentKeys{most: maxRecentKeys}
	sent := false
	send := func() {
		if len(batch) > 0 {
			bd.objects <- batch
			batch, sent = nil, true
		}
	}
	err := list.each(func(item string) {
		key, err := listedKey(prefix, item)
		if err == nil {
			err = deletableKey(key)
		}
		if err != nil {
			bd.errors <- deleteError{error: listedKeyError(s3URI(bd.source.Host, key), err)}
			return
		}
		if !recent.add(key) {
			return
		}
		batch = append(batch, types.Object{Key: aws.String(key)})
		if len(batch) == deleteBatchSize {
			send()
		}
	})
	if err == nil {
		send()
	}
	close(bd.objects)
	bd.ewg.Wait()
	if sent {
		counts := "deleted"
		if bd.dryRun {
			counts = "to delete"
		}
		bd.rep.note("S3 doesn't say whether a key was there to delete, so a listed key that isn't there counts as " +
			counts + " too")
	}
	if err != nil {
		// First, as deleteAll's listing failure is.
		bd.errorList.errorList = append([]deleteError{{error: err}}, bd.errorList.errorList...)
		bd.rep.failed(err)
	}
	bd.rep.finish()
	if len(bd.errorList.errorList) > 0 {
		return bd.errorList
	}
	return nil
}

// maxRecentKeys is how many keys rm --files-from remembers. At about 60 bytes each that is some 60 MB at most, and only
// for a list that long.
const maxRecentKeys = 1_000_000

// recentKeys is the last most keys of a list, so that a repeat among them is left out while the memory stays bounded. It
// keeps a hash of each, long enough that two keys never share one: a key taken for another wouldn't be deleted.
type recentKeys struct {
	most   int
	seen   map[keyHash]struct{}
	order  []keyHash // as added; once there are most, a ring
	oldest int       // in order, then
}

type keyHash [16]byte

// add remembers key, in place of the oldest once there are most, and reports whether it is a new one.
func (r *recentKeys) add(key string) bool {
	sum := sha256.Sum256([]byte(key))
	h := keyHash(sum[:len(keyHash{})])
	if _, ok := r.seen[h]; ok {
		return false
	}
	if r.seen == nil {
		r.seen = map[keyHash]struct{}{}
	}
	r.seen[h] = struct{}{}
	if len(r.order) < r.most {
		r.order = append(r.order, h)
		return true
	}
	delete(r.seen, r.order[r.oldest])
	r.order[r.oldest] = h
	r.oldest = (r.oldest + 1) % r.most
	return true
}

// deletableKey refuses a key with a character that XML 1.0, and so a DeleteObjects request, can't carry: the SDK sends
// U+FFFD in its place, which names another key.
func deletableKey(key string) error {
	for _, r := range key {
		if r < 0x20 && r != '\t' && r != '\n' && r != '\r' || r == 0xFFFE || r == 0xFFFF {
			return fmt.Errorf("the key has the character %U, which a DeleteObjects request can't carry: delete it on its "+
				"own (rm without --files-from)", r)
		}
	}
	return nil
}

// planKeys is planListed for --files-from: it reads each listed key with a HeadObject, --concurrent at once, whatever
// its class, which only that says. A key listed twice is read once, so the plan, and what is reported of it, has it
// once, whether it is archived, isn't, or can't be read.
func (r *restorer) planKeys(add func(restoreItem, error)) error {
	prefix := strings.TrimPrefix(r.source.Path, "/")
	threads := make(semaphore, r.threads)
	var wg sync.WaitGroup
	seen := map[string]bool{}
	err := r.list.each(func(item string) {
		key, err := listedKey(prefix, item)
		if seen[key] {
			return
		}
		seen[key] = true
		if err != nil {
			add(restoreItem{}, listedKeyError(s3URI(r.source.Host, key), err))
			return
		}
		threads.acquire(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer threads.release(1)
			h, err := r.head(key, "", "")
			if isNotFound(err) {
				err = listedKeyError(s3URI(r.source.Host, key), errNoSuchObject)
			}
			add(h.restoreItem, err)
		}()
	})
	wg.Wait()
	return err
}
