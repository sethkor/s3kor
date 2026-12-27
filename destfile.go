package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// destFile is a local file being written: a download's, or --tar FILE's archive. It is written under a temporary name in
// the destination's own folder, so on its file system, and takes the destination's place only once it is whole (commit).
// Until then a file that was there stays as it was, so a run that fails, or is killed, leaves the old file or none, never
// part of the object: a killed download in ranges could otherwise leave a file of the full length with gaps, which the
// next sync takes as up to date (https://github.com/sethkor/s3kor/issues/384).
//
// Some destinations are written where they are instead (temp is then ""): anything but a regular file (/dev/null, a named
// pipe), stdout's own file, and a file in a folder that takes no new one. A regular one is emptied at its first write, so
// a download refused before that leaves it as it was, and emptied again if the download fails later.
//
// It has no ReadFrom, so io.Copy writes through Write.
type destFile struct {
	f       *os.File
	path    string // the destination, as given
	target  string // the path the finished file takes: the destination, or what it links to
	temp    string // the file's name until then, "" for one written in place
	regular bool   // can be truncated and given a time
	// noClobber keeps a file that is there by the time this one is whole (commit's fs.ErrExist).
	noClobber bool

	once     sync.Once
	emptyErr error
	changed  atomic.Bool // whether anything has been written, or a file in place emptied
}

// openDestFile opens the file to write for the destination path. What can be refused is, before anything is written: a
// folder, a name the system doesn't take, a file this user may not write to (which a rename would replace all the same),
// and under --no-clobber any file that is there, a link that leads nowhere included (fs.ErrExist).
//
// The file has the old one's permissions, or a new file's as the umask leaves them. It is a new file all the same, so
// what else the old one had, such as another owner or hard links, doesn't carry over.
func openDestFile(path string, noClobber bool) (*destFile, error) {
	d := &destFile{path: path, target: path, regular: true, noClobber: noClobber}
	perm := fs.FileMode(0o666)
	var old *os.File
	if noClobber {
		if _, err := os.Lstat(path); err == nil {
			return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrExist}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	} else {
		var err error
		if old, err = os.OpenFile(path, os.O_RDWR, 0); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		d.target = linkTarget(path) // a link stays, and the file it names is replaced, or made if it isn't there
	}
	if old != nil {
		info, err := old.Stat()
		if err != nil {
			_ = old.Close()
			return nil, err
		}
		d.regular = info.Mode().IsRegular()
		if !d.regular || isStdout(info) || !namesFileOf(d.target, info) {
			d.f = old
			return d, nil
		}
		perm = info.Mode().Perm()
	}
	err := d.create(perm)
	if err != nil && old != nil && (errors.Is(err, fs.ErrPermission) || errors.Is(err, syscall.EROFS)) {
		d.f = old
		return d, nil
	}
	if old != nil {
		_ = old.Close()
		if err == nil {
			d.keepPermissions(perm)
		}
	}
	if err != nil {
		return nil, d.named(err)
	}
	return d, nil
}

// named is err naming the destination, not the temporary file, whose name means nothing to the user.
func (d *destFile) named(err error) error {
	if pe := (*fs.PathError)(nil); errors.As(err, &pe) {
		return &fs.PathError{Op: pe.Op, Path: d.path, Err: pe.Err}
	}
	if le := (*os.LinkError)(nil); errors.As(err, &le) {
		return &fs.PathError{Op: le.Op, Path: d.path, Err: le.Err}
	}
	return err
}

// keepPermissions gives the temporary file the old file's permissions, perm, where the umask took some of them. A file
// system that can't (FAT) leaves it the ones it has.
func (d *destFile) keepPermissions(perm fs.FileMode) {
	if info, err := d.f.Stat(); err == nil && info.Mode().Perm() != perm {
		_ = d.f.Chmod(perm)
	}
}

// isStdout reports whether info is the file stdout is: a rename would leave what else goes to stdout in the old one.
func isStdout(info fs.FileInfo) bool {
	out, err := os.Stdout.Stat()
	return err == nil && os.SameFile(info, out)
}

// namesFileOf reports whether path names the file info is of: linkTarget can't follow every link as the system does
// (linkedPath), and a rename to the wrong path would miss the file.
func namesFileOf(path string, info fs.FileInfo) bool {
	at, err := os.Lstat(path)
	return err == nil && os.SameFile(at, info)
}

// create makes the temporary file, with permissions perm.
func (d *destFile) create(perm fs.FileMode) error {
	for {
		temp := linkedPath(d.target, tempName()) // in the target's folder, its path taken as it is
		f, err := unfinished.create(temp, os.O_RDWR, perm)
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		if err != nil {
			return err
		}
		d.f, d.temp = f, temp
		return nil
	}
}

// change empties a file written in place before the first change to it, once.
func (d *destFile) change() error {
	d.once.Do(func() {
		d.changed.Store(true)
		if d.temp == "" && d.regular {
			d.emptyErr = d.f.Truncate(0)
		}
	})
	return d.emptyErr
}

func (d *destFile) Write(p []byte) (int, error) {
	if err := d.change(); err != nil {
		return 0, err
	}
	n, err := d.f.Write(p)
	return n, d.named(err)
}

// WriteAt is called from the transfer manager's part goroutines; change's once makes the others wait for the first.
func (d *destFile) WriteAt(p []byte, off int64) (int, error) {
	if err := d.change(); err != nil {
		return 0, err
	}
	n, err := d.f.WriteAt(p, off)
	return n, d.named(err)
}

func (d *destFile) Seek(offset int64, whence int) (int64, error) {
	n, err := d.f.Seek(offset, whence)
	return n, d.named(err)
}

// Truncate is downloadWhole's reset before a retry: before the first write there is nothing to undo, so a file written
// in place is left as it was in case the retry is refused too.
func (d *destFile) Truncate(size int64) error {
	if !d.changed.Load() || !d.regular {
		return nil
	}
	return d.named(d.f.Truncate(size))
}

// commit closes the file, whole now, and puts it in its place. closed, if not nil, is called in between for a regular
// file, with the path it has then: its time is set before it has its name, so the file is never there without it. A file
// that can't be put in its place is removed. fs.ErrExist under noClobber: one made at the destination meanwhile is kept.
func (d *destFile) commit(closed func(path string)) error {
	err := d.change() // an empty object writes nothing, so its old file is emptied here
	if closeErr := d.f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		d.removeTemp()
		return d.named(err)
	}
	if d.regular && closed != nil {
		if d.temp != "" {
			closed(d.temp)
		} else {
			closed(d.path) // not target, which may not name it (namesFileOf)
		}
	}
	if d.temp == "" {
		return nil
	}
	if d.noClobber {
		err = renameNew(d.temp, d.target)
	} else {
		err = renameOver(d.temp, d.target)
	}
	if err != nil {
		d.removeTemp()
		return d.named(err)
	}
	unfinished.done(d.temp)
	return nil
}

// discard gives the file up: the temporary one is removed, and the old one is as it was. One written in place that has
// been changed is emptied, so a later sync or --if-size-differ doesn't take a part for the object.
func (d *destFile) discard() {
	if d.temp == "" && d.regular && d.changed.Load() {
		_ = d.f.Truncate(0)
	}
	_ = d.f.Close() // or every failed download holds a file descriptor until s3kor exits
	d.removeTemp()
}

func (d *destFile) removeTemp() {
	if d.temp != "" {
		_ = whenFree(func() error { return os.Remove(d.temp) })
		unfinished.done(d.temp)
	}
}

// renameOver renames temp to target, replacing a file that is there.
func renameOver(temp, target string) error {
	return whenFree(func() error { return os.Rename(temp, target) })
}

// whenFree does change, a rename or a removal. Windows refuses one while another program has the file open, as a virus
// scanner does for a moment with a file just written, so there it is tried again for about a second.
func whenFree(change func() error) error {
	err := change()
	for wait := 10 * time.Millisecond; err != nil && !errors.Is(err, fs.ErrNotExist) && runtime.GOOS == "windows" &&
		wait < time.Second; wait *= 2 {
		time.Sleep(wait)
		err = change()
	}
	return err
}

// renameNew renames temp to target unless a file is there (fs.ErrExist), which a rename alone would replace. A hard link
// does it in one step, or where the file system has none (FAT), the system's own rename that replaces nothing. Without
// either, an empty file takes the name first, if it is free: it is left there if s3kor is killed before the rename.
func renameNew(temp, target string) error {
	err := os.Link(temp, target)
	if err == nil {
		_ = whenFree(func() error { return os.Remove(temp) })
		return nil
	}
	if errors.Is(err, fs.ErrExist) {
		return err
	}
	if err = renameExclusive(temp, target); err == nil || errors.Is(err, fs.ErrExist) {
		return err
	}
	f, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return err
	}
	_ = f.Close()
	if err = renameOver(temp, target); err != nil {
		_ = os.Remove(target)
	}
	return err
}

// A temporary file's name: .s3kor-, 16 hexadecimal digits at random, .tmp. It is made with O_EXCL, so no two runs share
// one, and is short, whatever the length of the destination's.
const (
	tempPrefix = ".s3kor-"
	tempSuffix = ".tmp"
	tempDigits = 16
)

func tempName() string {
	b := make([]byte, tempDigits/2)
	_, _ = rand.Read(b) // never fails
	return tempPrefix + hex.EncodeToString(b) + tempSuffix
}

// isTempName reports whether name is a temporary file's: one that a run is writing, or that a killed one left. No walk of
// a local folder takes it for a file of the folder's: it is neither uploaded nor compared, and --delete leaves it.
func isTempName(name string) bool {
	digits, ok := strings.CutPrefix(name, tempPrefix)
	if !ok {
		return false
	}
	digits, ok = strings.CutSuffix(digits, tempSuffix)
	return ok && len(digits) == tempDigits && strings.Trim(digits, "0123456789abcdef") == ""
}

// unfinished is the files this process is writing that an interrupt removes (interrupts): temporary files, and a
// --tar-manifest file that the run made.
var unfinished = tempFiles{open: map[string]*os.File{}}

type tempFiles struct {
	making sync.RWMutex // held to read while a file is made, so that an interrupt comes before it or after it is recorded
	mu     sync.Mutex
	open   map[string]*os.File // by path
}

// create makes the file path, which mustn't be there, and records it.
func (t *tempFiles) create(path string, flag int, perm fs.FileMode) (*os.File, error) {
	interrupts.catch()
	t.making.RLock()
	defer t.making.RUnlock()
	f, err := os.OpenFile(path, flag|os.O_CREATE|os.O_EXCL, perm)
	if err == nil {
		t.mu.Lock()
		t.open[path] = f
		t.mu.Unlock()
	}
	return f, err
}

// done records that the file has its place, or is gone.
func (t *tempFiles) done(path string) {
	t.mu.Lock()
	delete(t.open, path)
	t.mu.Unlock()
}

// remove removes the files, for an interrupt. A kill -9 or a power cut leaves them: isTempName knows the temporary ones.
func (t *tempFiles) remove() {
	t.making.Lock() // neither is ever unlocked: nothing is made or finished after this
	t.mu.Lock()
	for path, f := range t.open {
		_ = f.Close() // Windows can't remove an open file
		_ = os.Remove(path)
	}
}
