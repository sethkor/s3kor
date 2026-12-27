package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// leftover is the name a killed download's temporary file has.
const leftover = ".s3kor-0123456789abcdef.tmp"

// folderNamesIn gives the names in dir, sorted.
func folderNamesIn(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// syncInto syncs s3://bucket/ through client into dest.
func syncInto(t *testing.T, client httpClientFunc, dest string, set func(*BucketSyncer)) (*recordingReporter, error) {
	t.Helper()
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, client), uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	if set != nil {
		set(sy)
	}
	waitOrFail(t, func() { err = sy.sync() })
	return rec, err
}

// cpInto runs cp of source, without -r, through client to dest.
func cpInto(t *testing.T, client httpClientFunc, source, dest string, opts ...copierOption) (*recordingReporter, error) {
	t.Helper()
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, source, dest, 2, rec, offlineSessionWith(t, client), uploadTemplate(), "", false,
		false, opts...)
	if err != nil {
		return rec, err
	}
	waitOrFail(t, func() { err = cp.copy() })
	return rec, err
}

// stoppedEnv names the destination folder for the process that TestSyncStoppedMidDownload starts.
const stoppedEnv = "S3KOR_TEST_STOPPED_DOWNLOAD"

// https://github.com/sethkor/s3kor/issues/384: a sync that is killed, or interrupted, while the ranges of a large object
// are still downloading leaves the file that was there, or none, and the next sync downloads the object. The process is a
// real one: its middle range never comes, so once the last, short one is written, some file has the object's full length
// and a gap, and it is stopped then. Interrupted, it leaves no temporary file either.
func TestSyncStoppedMidDownload(t *testing.T) {
	big := pattern(2*transferPartSize + 1000) // three parts, the last a short one
	stub := tarStub(map[string]tarObject{"big": {body: big}}, 0)
	if dest := os.Getenv(stoppedEnv); dest != "" {
		middle := fmt.Sprintf("bytes=%d-", transferPartSize)
		_, err := syncInto(t, func(r *http.Request) (*http.Response, error) {
			if strings.HasPrefix(r.Header.Get("Range"), middle) {
				time.Sleep(time.Minute)
				return nil, errors.New("the middle range never came")
			}
			return stub(r)
		}, dest, nil)
		t.Fatalf("the sync ended (%v): it should have been stopped", err)
	}
	for _, tt := range []struct {
		name string
		stop os.Signal
		old  bool
	}{
		{"killed", os.Kill, false},
		{"killed, over an older file", os.Kill, true},
		{"interrupted", syscall.SIGTERM, false},
		{"interrupted, over an older file", syscall.SIGTERM, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.stop != os.Kill && runtime.GOOS == "windows" {
				t.Skip("Windows has no way to send another process a signal but Kill")
			}
			dest := t.TempDir()
			path := filepath.Join(dest, "big")
			if tt.old {
				if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
					t.Fatal(err)
				}
				long := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC) // before the object's
				if err := os.Chtimes(path, long, long); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSyncStoppedMidDownload$")
			cmd.Env = append(os.Environ(), stoppedEnv+"="+dest)
			var out bytes.Buffer
			cmd.Stdout, cmd.Stderr = &out, &out
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			full := waitForSize(dest, int64(len(big)))
			if err := cmd.Process.Signal(tt.stop); err != nil {
				t.Error(err)
			}
			if err := cmd.Wait(); err == nil || full == "" {
				t.Fatalf("no file reached the object's %d bytes before the sync was stopped (%v):\n%s", len(big), err, &out)
			}

			b, err := os.ReadFile(path)
			switch {
			case tt.old && (err != nil || string(b) != "old"):
				t.Errorf("the stopped sync left big with %d bytes (%v), %d of them wrong; want the old file", len(b), err,
					differing(b, big))
			case !tt.old && !errors.Is(err, fs.ErrNotExist):
				t.Errorf("the stopped sync left big with %d bytes (%v), %d of them wrong; want no file", len(b), err,
					differing(b, big))
			}
			names := slices.DeleteFunc(folderNamesIn(t, dest), func(n string) bool { return n == "big" })
			if tt.stop != os.Kill && len(names) > 0 {
				t.Errorf("the interrupted sync left %q", names)
			}

			rec, err := syncInto(t, stub, dest, nil)
			if err != nil {
				t.Fatal(err)
			}
			if b, err := os.ReadFile(path); err != nil || !bytes.Equal(b, big) {
				t.Errorf("after the next sync (events %+v), big has %d bytes (%v), %d of them wrong", rec.events, len(b), err,
					differing(b, big))
			}
		})
	}
}

// waitForSize waits, up to 30 s, until a file in dir has size bytes, and gives its name, "" if none does.
func waitForSize(dir string, size int64) string {
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if info, err := os.Stat(filepath.Join(dir, e.Name())); err == nil && info.Size() == size {
				return e.Name()
			}
		}
	}
	return ""
}

// differing is how many of got's bytes aren't want's.
func differing(got, want []byte) int {
	n := 0
	for i, b := range got {
		if i >= len(want) || want[i] != b {
			n++
		}
	}
	return n
}

// A temporary file that a killed download left is no one's data: it isn't uploaded, whichever walk finds it, and
// sync --delete doesn't count it as a file the source doesn't have (another run may be writing it).
func TestLeftoverDownloadIgnored(t *testing.T) {
	for _, run := range linkRuns {
		t.Run(run, func(t *testing.T) {
			src := t.TempDir()
			writeTree(t, src, []string{"a", leftover, "sub/b", "sub/" + leftover})
			client, puts := stubS3(t)
			rec := &recordingReporter{}
			var err error
			if run == "cp -r" {
				var cp *BucketCopier
				if cp, err = NewBucketCopier(false, src, "s3://bucket/", 2, rec, offlineSessionWith(t, client),
					uploadTemplate(), "", true, false); err == nil {
					waitOrFail(t, func() { err = cp.copy() })
				}
			} else {
				var sy *BucketSyncer
				if sy, err = NewSync(false, src, "s3://bucket/", 2, rec, offlineSessionWith(t, client), uploadTemplate(),
					"", false); err == nil {
					sy.noJoin = run != "sync"
					waitOrFail(t, func() { err = sy.sync() })
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := puts(); len(got) != 2 || got["a"] != "x" || got["sub/b"] != "x" {
				t.Errorf("uploaded %q, want a and sub/b alone", got)
			}
			if rec.objects != 2 {
				t.Errorf("%d files found, want 2", rec.objects)
			}
		})
	}
	for _, noJoin := range []bool{false, true} {
		t.Run(fmt.Sprintf("sync --delete, no join %v", noJoin), func(t *testing.T) {
			dest := t.TempDir()
			writeTree(t, dest, []string{"extra", leftover})
			_, err := syncInto(t, sizedObjectsStub(map[string]int64{"a": 10}), dest, func(sy *BucketSyncer) {
				sy.noJoin = noJoin
				sy.withDelete(-1)
			})
			if err != nil {
				t.Fatal(err)
			}
			if got := folderNamesIn(t, dest); !slices.Equal(got, []string{leftover, "a"}) {
				t.Errorf("in the folder %q, want a, and the other run's temporary file", got)
			}
		})
	}
}

// --no-clobber keeps a file that another program makes while the object downloads, as S3's If-None-Match does.
func TestNoClobberFileMadeMeanwhile(t *testing.T) {
	for _, size := range []int64{10, transferPartSize + 1} {
		dest := t.TempDir()
		path := filepath.Join(dest, "f")
		stub := sizedObjectsStub(map[string]int64{"f": size})
		var once atomic.Bool
		rec, err := cpInto(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/f") && once.CompareAndSwap(false, true) {
				if err := os.WriteFile(path, []byte("theirs"), 0o600); err != nil {
					return nil, err
				}
			}
			return stub(r)
		}, "s3://bucket/f", path, withOverwrite(noClobberFlags()))
		if err != nil {
			t.Fatal(err)
		}
		if b, err := os.ReadFile(path); err != nil || string(b) != "theirs" {
			t.Errorf("%d bytes: the file has %d bytes (%v), want the other program's", size, len(b), err)
		}
		if len(rec.events) != 1 || rec.events[0].op != opKept {
			t.Errorf("%d bytes: events %+v, want one kept", size, rec.events)
		}
		if got := folderNamesIn(t, dest); len(got) != 1 {
			t.Errorf("%d bytes: in the folder %q, want f alone", size, got)
		}
	}
}

// sync gives a file its object's time before the file has its name: killed between the two, it would leave a whole
// file that looks newer than its object, which --if-source-newer and a sync back up go by.
func TestSyncSetsTimeBeforeName(t *testing.T) {
	dest := t.TempDir()
	path := filepath.Join(dest, "f")
	set := 0
	_, err := syncInto(t, datedStub(map[string]int64{"f": 10}, "2020-01-02T03:04:05.000Z"), dest, func(sy *BucketSyncer) {
		sy.times.chtimes = func(name string, atime, mtime time.Time) error {
			set++
			if exists(path) {
				t.Errorf("the time was set on %s with f there already", filepath.Base(name))
			}
			return os.Chtimes(name, atime, mtime)
		}
	})
	if err != nil || set == 0 {
		t.Fatalf("sync: %v, %d times set", err, set)
	}
	if info, err := os.Stat(path); err != nil || info.ModTime().Year() != 2020 {
		t.Errorf("f: %v, %v; want the object's time", info, err)
	}
}

// A download over a file keeps its permissions, and a new file's are what the umask leaves of 0666, as before.
func TestDownloadPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no permission bits")
	}
	dest := t.TempDir()
	stub := sizedObjectsStub(map[string]int64{"old": 10, "new": 10})
	want := map[string]fs.FileMode{"old": 0o606} // not what any usual umask gives
	if err := os.WriteFile(filepath.Join(dest, "old"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(dest, "old"), want["old"]); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(t.TempDir(), "plain"))
	if err != nil {
		t.Fatal(err)
	}
	info, err := f.Stat()
	_ = f.Close()
	if err != nil {
		t.Fatal(err)
	}
	want["new"] = info.Mode().Perm()
	for name, mode := range want {
		if _, err := cpInto(t, stub, "s3://bucket/"+name, filepath.Join(dest, name)); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(filepath.Join(dest, name))
		if err != nil || info.Mode().Perm() != mode || info.Size() != 10 {
			t.Errorf("%s: %v (%v), want mode %o and 10 bytes", name, info, err, mode)
		}
	}
}

// What a download is refused, or writes through, hasn't changed: a read-only file is refused and stays, a file that can
// be written in a folder that can't is written, a link stays a link to the file it names, and a name as long as a file
// system takes is taken.
func TestDownloadDestinations(t *testing.T) {
	stub := sizedObjectsStub(map[string]int64{"f": 10})
	cp := func(dest string) error {
		_, err := cpInto(t, stub, "s3://bucket/f", dest)
		return err
	}
	size := func(path string) int64 {
		info, err := os.Lstat(path)
		if err != nil {
			return -1
		}
		return info.Size()
	}
	t.Run("read-only file", func(t *testing.T) {
		if os.Getuid() == 0 {
			t.Skip("root writes to any file")
		}
		path := filepath.Join(t.TempDir(), "f")
		if err := os.WriteFile(path, []byte("old"), 0o400); err != nil {
			t.Fatal(err)
		}
		err := cp(path)
		if b, readErr := os.ReadFile(path); !errors.Is(err, fs.ErrPermission) || string(b) != "old" {
			t.Errorf("cp: %v, the file %q (%v); want it refused, and the old file", err, b, readErr)
		}
		_ = os.Chmod(path, 0o600) // or Windows can't remove it
	})
	t.Run("read-only folder", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Getuid() == 0 {
			t.Skip("no folder is read-only here")
		}
		dir := t.TempDir()
		path := filepath.Join(dir, "f")
		if err := os.WriteFile(path, []byte("longer than the object"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.Chmod(dir, 0o700) }()
		if err := cp(path); err != nil || size(path) != 10 {
			t.Errorf("cp: %v, the file has %d bytes; want 10", err, size(path))
		}
	})
	t.Run("link", func(t *testing.T) {
		dir := t.TempDir()
		writeTree(t, dir, []string{"there/target"})
		makeLinks(t, dir, map[string]string{"link": filepath.Join("there", "target")})
		if err := cp(filepath.Join(dir, "link")); err != nil {
			t.Fatal(err)
		}
		if info, err := os.Lstat(filepath.Join(dir, "link")); err != nil || !isLink(info) {
			t.Errorf("the link is now %v (%v)", info, err)
		}
		if n := size(filepath.Join(dir, "there", "target")); n != 10 {
			t.Errorf("the link's target has %d bytes, want 10", n)
		}
		if got := folderNamesIn(t, filepath.Join(dir, "there")); len(got) != 1 {
			t.Errorf("in the target's folder %q, want target alone", got)
		}
	})
	t.Run("long name", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), strings.Repeat("n", 255))
		for range 2 { // new, then over it
			if err := cp(path); err != nil || size(path) != 10 {
				t.Errorf("cp: %v, the file has %d bytes; want 10", err, size(path))
			}
		}
	})
	t.Run("folder", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "f", "in"), 0o700); err != nil {
			t.Fatal(err)
		}
		_, err := syncInto(t, stub, dir, nil)
		if err == nil || !exists(filepath.Join(dir, "f", "in")) || len(folderNamesIn(t, dir)) != 1 {
			t.Errorf("sync: %v, the folder %q; want a failure, and f as it was", err, folderNamesIn(t, dir))
		}
	})
	// Windows may refuse to replace a file another program has open; then the old one stays, whole.
	t.Run("open file", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "f")
		if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		err = cp(path)
		_ = f.Close()
		if n := size(path); (err == nil) != (n == 10) || (err != nil && n != 3) {
			t.Errorf("cp: %v, the file has %d bytes; want 10, or the old 3 and an error", err, n)
		}
		if err != nil && runtime.GOOS != "windows" {
			t.Error(err)
		}
		if got := folderNamesIn(t, dir); len(got) != 1 {
			t.Errorf("in the folder %q, want f alone", got)
		}
	})
}

// https://github.com/sethkor/s3kor/issues/386: a --tar FILE run that archives nothing, or is cut off, fails and leaves the
// archive that was at FILE, and its --tar-manifest, as they were.
func TestCopyS3ToTarKeepsOldArchive(t *testing.T) {
	refused := func(*http.Request) (*http.Response, error) {
		resp := okResponse(s3Error("AccessDenied"))
		resp.StatusCode = http.StatusForbidden
		return resp, nil
	}
	one := map[string]tarObject{"a": {body: []byte("hello")}}
	for _, tt := range []struct {
		name string
		stub httpClientFunc
		opts []copierOption
		cut  bool
		code int
		want string // in the error
	}{
		{name: "nothing under the source", stub: tarStub(nil, 0), code: exitUsage, want: "no object to archive"},
		{name: "a listing refused", stub: refused, code: exitFailed, want: "AccessDenied"},
		{name: "every object refused", stub: tarStub(map[string]tarObject{"a": {body: []byte("x"), denyGet: true}}, 0),
			code: exitFailed, want: "AccessDenied"},
		{name: "every object skipped", stub: archivedStub(map[string]int64{"cold": 10}, nil, nil),
			opts: []copierOption{withSkipArchived(true)}, code: exitFailed, want: "no object was left to archive"},
		{name: "cut off", stub: tarStub(one, 0), cut: true, code: exitFailed, want: "the archive is incomplete"},
	} {
		for _, old := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, an old archive %v", tt.name, old), func(t *testing.T) {
				dir := t.TempDir()
				archive, manifest := filepath.Join(dir, "a.tar"), filepath.Join(t.TempDir(), "m.jsonl")
				if old {
					for _, path := range []string{archive, manifest} {
						if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
							t.Fatal(err)
						}
					}
				}
				cp, err := NewTarCopier(false, "s3://bucket/", archive, manifest, 2, nil, offlineSessionWith(t, tt.stub),
					tt.opts...)
				if err != nil {
					t.Fatal(err)
				}
				if tt.cut {
					cp.tar.archive.out.Reset(&failingWriter{})
				}
				waitOrFail(t, func() { err = cp.copy() })
				if err == nil || exitCode(err) != tt.code || !strings.Contains(err.Error(), tt.want) {
					t.Errorf("error %v, exit %d; want %q and exit %d", err, exitCode(err), tt.want, tt.code)
				}
				if old {
					if b, err := os.ReadFile(archive); err != nil || string(b) != "old" {
						t.Errorf("the old archive now has %d bytes (%v)", len(b), err)
					}
					if b, err := os.ReadFile(manifest); err != nil || string(b) != "old" {
						t.Errorf("the old archive's manifest is now %q (%v)", b, err)
					}
				} else if exists(manifest) {
					t.Error("left a manifest, of no archive")
				}
				if got := folderNamesIn(t, dir); old && len(got) != 1 || !old && len(got) != 0 {
					t.Errorf("in the archive's folder %q; want the old archive, if there was one, and nothing else", got)
				}
			})
		}
	}
}

// The old archive is there until the new one is whole.
func TestCopyS3ToTarReplacesArchiveLast(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "a.tar")
	if err := os.WriteFile(archive, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	stub := tarStub(map[string]tarObject{"a": {body: []byte("hello")}}, 0)
	var during []byte
	cp, err := NewTarCopier(false, "s3://bucket/", archive, "", 2, nil, offlineSessionWith(t,
		httpClientFunc(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/a") {
				during, _ = os.ReadFile(archive)
			}
			return stub(r)
		})))
	if err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, func() { err = cp.copy() })
	if err != nil {
		t.Fatal(err)
	}
	if string(during) != "old" {
		t.Errorf("during the run the archive was %q, want the old one", during)
	}
	f, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if entries := readTar(t, f); len(entries) != 2 {
		t.Errorf("%d entries, want the object and the manifest", len(entries))
	}
	if got := folderNamesIn(t, dir); len(got) != 1 {
		t.Errorf("in the folder %q, want the archive alone", got)
	}
}

// A file written in place is emptied at the first change, once, so a part written at an offset (the transfer manager's
// WriteAt) leaves none of the old bytes; given up, it is left empty, or as it was if nothing was written.
func TestDestFileInPlace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	open := func() *destFile {
		if err := os.WriteFile(path, []byte("old contents"), 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		return &destFile{f: f, target: path, regular: true}
	}
	check := func(want string) {
		t.Helper()
		if b, err := os.ReadFile(path); err != nil || string(b) != want {
			t.Errorf("%q (%v), want %q", b, err, want)
		}
	}
	d := open()
	if err := d.Truncate(0); err != nil || d.changed.Load() { // a retry's reset before any write
		t.Fatalf("Truncate before a write: %v, changed %v; want nothing done", err, d.changed.Load())
	}
	check("old contents")
	if _, err := d.WriteAt([]byte("ab"), 4); err != nil {
		t.Fatal(err)
	}
	if _, err := d.WriteAt([]byte("cd"), 0); err != nil { // a second change doesn't empty it again
		t.Fatal(err)
	}
	if err := d.commit(nil); err != nil {
		t.Fatal(err)
	}
	check("cd\x00\x00ab")
	d = open()
	d.discard()
	check("old contents")
	d = open()
	if _, err := d.Write([]byte("ab")); err != nil {
		t.Fatal(err)
	}
	d.discard()
	check("")
}

// openDestFile leaves a file that is there as it was until commit; under --no-clobber it is refused (fs.ErrExist), as is
// a link that leads nowhere.
func TestOpenDestFileExisting(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "f")
	if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openDestFile(path, true); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("err %v, want fs.ErrExist", err)
	}
	d, err := openDestFile(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(path); string(b) != "keep" {
		t.Errorf("before commit the file is %q, want it as it was", b)
	}
	if err := d.commit(nil); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(path); string(b) != "new" {
		t.Errorf("after commit the file is %q", b)
	}
	makeLinks(t, dir, map[string]string{"nowhere": "missing"})
	if _, err := openDestFile(filepath.Join(dir, "nowhere"), true); !errors.Is(err, fs.ErrExist) {
		t.Errorf("a link that leads nowhere: err %v, want fs.ErrExist", err)
	}
	if got := folderNamesIn(t, dir); len(got) != 2 {
		t.Errorf("in the folder %q, want f and nowhere", got)
	}
}

// A dangling link isn't an existing file: the target is made, through any links between, and the link stays
// (https://github.com/sethkor/s3kor/issues/225). The next download replaces the target.
func TestDestFileDanglingLink(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	makeLinks(t, dir, map[string]string{
		"link":    filepath.Join(dir, "sub", "mid"),
		"sub/mid": filepath.Join("..", "target"), // relative, through a second link
	})
	for _, content := range []string{"one", "two"} {
		writeDest(t, filepath.Join(dir, "link"), content)
		if b, err := os.ReadFile(filepath.Join(dir, "target")); err != nil || string(b) != content {
			t.Errorf("target: %q (%v), want %q", b, err, content)
		}
		if info, err := os.Lstat(filepath.Join(dir, "link")); err != nil || !isLink(info) {
			t.Errorf("link now %v, %v; want it left a link", info, err)
		}
	}
	if got := folderNamesIn(t, dir); !slices.Equal(got, []string{"link", "sub", "target"}) {
		t.Errorf("in the folder %q", got)
	}
}

// writeDest writes content to path as a download does.
func writeDest(t *testing.T, path, content string) {
	t.Helper()
	d, err := openDestFile(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.Write([]byte(content)); err == nil {
		err = d.commit(nil)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// A relative link that isn't the chain's last, through a linked folder: link -> s/../l2, where s -> other/deep, so
// s/.. is other, and other/l2 -> target makes other/target, not target beside link
// (https://github.com/sethkor/s3kor/issues/225).
func TestDestFileLinkChainThroughLinkedFolder(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows takes .. off a path before it follows a link in it")
	}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "other", "deep"), 0o700); err != nil {
		t.Fatal(err)
	}
	makeLinks(t, dir, map[string]string{"link": "s/../l2", "s": "other/deep", "other/l2": "target"})
	for _, content := range []string{"one", "two"} {
		writeDest(t, filepath.Join(dir, "link"), content)
		if b, err := os.ReadFile(filepath.Join(dir, "other", "target")); err != nil || string(b) != content {
			t.Errorf("other/target: %q (%v), want %q", b, err, content)
		}
	}
	if exists(filepath.Join(dir, "target")) {
		t.Error("made target beside the link, which the link doesn't name")
	}
}

// Where a file system has no hard links, --no-clobber takes the name with an empty file first, which doesn't stay if the
// rename then fails.
func TestRenameNewLeavesNoEmptyFile(t *testing.T) {
	dir := t.TempDir()
	if err := renameNew(filepath.Join(dir, "missing"), filepath.Join(dir, "f")); err == nil {
		t.Error("no error for a file that isn't there")
	}
	if got := folderNamesIn(t, dir); len(got) != 0 {
		t.Errorf("left %q", got)
	}
}

func TestIsTempName(t *testing.T) {
	for name, want := range map[string]bool{
		tempName():                      true,
		leftover:                        true,
		".s3kor-0123456789ABCDEF.tmp":   false,
		".s3kor-0123456789abcde.tmp":    false,
		".s3kor-0123456789abcdeg.tmp":   false,
		".s3kor-0123456789abcdef.tmp.x": false,
		"s3kor-0123456789abcdef.tmp":    false,
		".s3kor-manifest-123.jsonl":     false,
		"a":                             false,
	} {
		if got := isTempName(name); got != want {
			t.Errorf("isTempName(%q) = %v, want %v", name, got, want)
		}
	}
}
