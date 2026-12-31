package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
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

// Tests for the copy and tar items of https://github.com/sethkor/s3kor/issues/391.

// interruptEnv and interruptDirEnv tell the process that interruptedRun starts what to run, and in which folder.
const (
	interruptEnv    = "S3KOR_TEST_INTERRUPT"
	interruptDirEnv = "S3KOR_TEST_INTERRUPT_DIR"
)

// interruptedRun runs this test again in a process of its own, with what in interruptEnv, sends it SIGTERM once it has
// made the file named ready in dir, and gives what it printed and how it ended.
func interruptedRun(t *testing.T, what, dir string) (string, *os.ProcessState) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	name, _, _ := strings.Cut(t.Name(), "/")
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+name+"$")
	cmd.Env = append(os.Environ(), interruptEnv+"="+what, interruptDirEnv+"="+dir)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); !exists(filepath.Join(dir, "ready")); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("the run never got to where it is interrupted:\n%s", &out)
		}
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Error(err)
	}
	_ = cmd.Wait()
	return out.String(), cmd.ProcessState
}

// mark makes the empty file named name in dir.
func mark(dir, name string) {
	_ = os.WriteFile(filepath.Join(dir, name), nil, 0o600)
}

// interruptedCopy is the copy that TestInterruptedCopyAborts interrupts: of one object that goes in parts, none of which
// ends. An abort makes the file "aborted", or is refused.
func interruptedCopy(t *testing.T, run, dir string) {
	run, refused := strings.CutSuffix(run, ", abort refused")
	size := int64(2*transferPartSize + 1)
	if run == "S3 to S3" {
		size = MaxCopyPartSize + 1
	}
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		switch {
		case q.Get("list-type") == "2":
			return okResponse(fmt.Sprintf(`<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>big</Key>`+
				`<ETag>"e"</ETag><Size>%d</Size></Contents></ListBucketResult>`, size)), nil
		case r.Method == http.MethodHead:
			return objectResponse(int(size), strings.NewReader("")), nil
		case r.Method == http.MethodGet:
			resp := objectResponse(transferPartSize, io.LimitReader(zeros{}, transferPartSize))
			resp.Header.Set("Content-Range", strings.Replace(r.Header.Get("Range"), "=", " ", 1)+fmt.Sprintf("/%d", size))
			return resp, nil
		case r.Method == http.MethodPost && q.Has("uploads"):
			return okResponse(`<InitiateMultipartUploadResult><Bucket>dest</Bucket><Key>big</Key><UploadId>up</UploadId>` +
				`</InitiateMultipartUploadResult>`), nil
		case r.Method == http.MethodPut && q.Has("partNumber"):
			mark(dir, "ready")
			select {
			case <-r.Context().Done():
				return nil, r.Context().Err()
			case <-time.After(time.Minute):
				return nil, errors.New("the part never ended")
			}
		case r.Method == http.MethodDelete && q.Get("uploadId") == "up":
			if refused {
				resp := okResponse(s3Error("AccessDenied"))
				resp.StatusCode = http.StatusForbidden
				return resp, nil
			}
			time.Sleep(200 * time.Millisecond) // S3 is given time to answer
			mark(dir, "aborted")
			resp := okResponse("")
			resp.StatusCode = http.StatusNoContent
			return resp, nil
		}
		return nil, fmt.Errorf("unexpected %s %s", r.Method, r.URL)
	})
	source, recursive := "s3://bucket/", true
	if run == "upload" {
		source, recursive = filepath.Join(dir, "big"), false
	}
	cp, err := NewBucketCopier(false, source, "s3://dest/", 2, nil, offlineSessionWith(t, client), uploadTemplate(), "",
		recursive, false)
	if err != nil {
		t.Fatal(err)
	}
	if run == "--dest-profile" {
		cp.serverSide = false
	}
	t.Fatalf("the copy ended (%v): it should have been interrupted", cp.copy())
}

// An interrupted upload or copy aborts its multipart upload, whose parts S3 would keep and bill for, or says how to where
// S3 refuses that. It then ends as an interrupted run does without one: by the signal.
func TestInterruptedCopyAborts(t *testing.T) {
	if run := os.Getenv(interruptEnv); run != "" {
		interruptedCopy(t, run, os.Getenv(interruptDirEnv))
		return
	}
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no way to send another process a signal but Kill")
	}
	for _, run := range []string{"upload", "S3 to S3", "--dest-profile"} {
		t.Run(run, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "big"), make([]byte, 2*transferPartSize+1), 0o600); err != nil {
				t.Fatal(err)
			}
			out, state := interruptedRun(t, run, dir)
			if !exists(filepath.Join(dir, "aborted")) {
				t.Errorf("the upload wasn't aborted:\n%s", out)
			}
			if state.Exited() {
				t.Errorf("exit %d, want the run ended by the signal:\n%s", state.ExitCode(), out)
			}
			if strings.Contains(out, "s3kor") {
				t.Errorf("printed, though nothing is left behind:\n%s", out)
			}
		})
		t.Run(run+", abort refused", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "big"), make([]byte, 2*transferPartSize+1), 0o600); err != nil {
				t.Fatal(err)
			}
			out, state := interruptedRun(t, run+", abort refused", dir)
			if want := "s3kor rm --multi-part-only --upload-id up"; !strings.Contains(out, want) ||
				!strings.Contains(out, "s3://dest/big") {
				t.Errorf("want %q for s3://dest/big, got:\n%s", want, out)
			}
			if state.Exited() {
				t.Errorf("exit %d, want the run ended by the signal:\n%s", state.ExitCode(), out)
			}
		})
	}
}

// An interrupted --tar FILE leaves no --tar-manifest file that it made itself.
func TestInterruptedTarLeavesNoManifest(t *testing.T) {
	if dir := os.Getenv(interruptDirEnv); dir != "" {
		stub := tarStub(map[string]tarObject{"a": {body: []byte("x")}}, 0)
		cp, err := NewTarCopier(false, "s3://bucket/", filepath.Join(dir, "a.tar"), filepath.Join(dir, "m.jsonl"), 2, nil,
			offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
				if strings.HasSuffix(r.URL.Path, "/a") {
					mark(dir, "ready")
					time.Sleep(time.Minute)
				}
				return stub(r)
			})))
		if err != nil {
			t.Fatal(err)
		}
		t.Fatalf("the run ended (%v): it should have been interrupted", cp.copy())
	}
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no way to send another process a signal but Kill")
	}
	dir := t.TempDir()
	out, _ := interruptedRun(t, "tar", dir)
	if got := folderNamesIn(t, dir); !slices.Equal(got, []string{"ready"}) {
		t.Errorf("left %q; want nothing of the run's:\n%s", got, out)
	}
}

// A part of a --dest-profile copy whose body fails part way is read again, as a whole object is. One that can't be read
// ends the copy: no more parts are fetched, the upload is aborted, and the object is one failure.
func TestDestProfilePartRetries(t *testing.T) {
	const parts = 20
	size := int64(parts * transferPartSize)
	for _, broken := range []bool{false, true} { // whether the second part fails every time
		var gets, second, aborts atomic.Int32
		stub := newMultipartStub(0)
		serve := remoteCopyStub(map[string]int64{"big": size}, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodDelete {
				aborts.Add(1)
				resp := okResponse("")
				resp.StatusCode = http.StatusNoContent
				return resp, nil
			}
			return stub.Do(r)
		})
		rec := &recordingReporter{}
		failed := newGate() // opened once the second part has failed for the last time
		// One thread: transferConcurrency parts at once, far fewer than the object has (objectParts).
		cp := remoteCopierFor(t, 1, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && r.Header.Get("Range") != "" {
				gets.Add(1)
				isSecond := strings.HasPrefix(r.Header.Get("Range"), fmt.Sprintf("bytes=%d-", transferPartSize))
				if broken && !isSecond {
					failed.wait() // however slow the machine, no other part makes room for more before that
				}
				if isSecond && (second.Add(1) == 1 || broken) {
					if second.Load() == downloadWholeAttempts {
						failed.open()
					}
					resp := objectResponse(transferPartSize, failingBody{strings.NewReader("part of it")})
					resp.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", transferPartSize, 2*transferPartSize-1, size))
					return resp, nil
				}
			}
			return serve(r)
		})
		cp.rep = rec
		var err error
		waitOrFail(t, func() { err = cp.copy() })
		if !broken {
			if err != nil || second.Load() != 2 {
				t.Errorf("a part that failed once: %v, read %d times; want it read again and copied", err, second.Load())
			} else {
				checkUploaded(t, stub.uploaded(), "", map[string]int64{"big": size})
			}
			continue
		}
		if err == nil || len(rec.failures) != 1 || !strings.Contains(err.Error(), "s3://bucket/big") {
			t.Errorf("a part that can't be read: %v, failures %v; want one, naming s3://bucket/big", err, rec.failures)
		}
		if failed.timedOut.Load() {
			t.Errorf("the second part was read %d times in 10 s, want %d", second.Load(), downloadWholeAttempts)
		}
		if n := gets.Load(); n > parts/2+downloadWholeAttempts {
			t.Errorf("%d parts read, of %d, after one had failed", n, parts)
		}
		if aborts.Load() != 1 {
			t.Errorf("%d aborts, want one", aborts.Load())
		}
	}
}

// cp of one key copies that key alone, wherever it goes, not the others it prefixes. A source ending in /, a wildcard and
// -r still take what they name.
func TestCpOneKey(t *testing.T) {
	for _, tc := range []struct {
		source    string
		recursive bool
		want      []string // the keys copied
	}{
		{"s3://bucket/d/data.csv", false, []string{"d/data.csv"}},
		{"s3://bucket/d/data", false, nil}, // no such key
		{"s3://bucket/d", false, nil},
		{"s3://bucket/d/", false, []string{"d/data.csv", "d/data.csv.bak", "d/data.csv/x"}},
		{"s3://bucket/d/data.csv*", false, []string{"d/data.csv", "d/data.csv.bak"}},
		{"s3://bucket/d/data.csv", true, []string{"d/data.csv", "d/data.csv.bak", "d/data.csv/x"}},
	} {
		for _, profile := range []bool{false, true} {
			stub := newClaimStub("d/data.csv", "d/data.csv.bak", "d/data.csv/x", "other")
			rec := &recordingReporter{}
			cp, err := NewBucketCopier(false, tc.source, "s3://dest/to/", 2, rec, offlineSessionWith(t, stub.client()),
				uploadTemplate(), "", tc.recursive, false, withSelection(&selectFlags{}))
			if err != nil {
				t.Fatal(err)
			}
			cp.serverSide = !profile
			waitOrFail(t, func() { err = cp.copy() })
			var got []string
			for _, ev := range rec.events {
				got = append(got, strings.TrimPrefix(ev.src, "s3://bucket/"))
			}
			slices.Sort(got)
			if err != nil || !slices.Equal(got, tc.want) {
				t.Errorf("cp %s (-r %v): %v, copied %q; want %q", tc.source, tc.recursive, err, got, tc.want)
			}
			if missing := missingKey(cp, "copied"); (missing != nil) != (tc.want == nil) {
				t.Errorf("cp %s (-r %v): missingKey %v", tc.source, tc.recursive, missing)
			}
		}
	}
	dir := t.TempDir()
	if _, err := cpInto(t, newClaimStub("data.csv", "data.csv.bak").client(), "s3://bucket/data.csv", dir); err != nil {
		t.Fatal(err)
	}
	if got := folderNamesIn(t, dir); !slices.Equal(got, []string{"data.csv"}) {
		t.Errorf("cp s3://bucket/data.csv into a folder wrote %q", got)
	}
}

// The files that a walk finds ahead of the uploads are bounded: at about 400 bytes each, a million would be 400 MB.
func TestWalkQueueBounded(t *testing.T) {
	client, _ := stubS3(t)
	cp, err := NewBucketCopier(false, t.TempDir(), "s3://bucket/", 4, nil, offlineSessionWith(t, client), uploadTemplate(),
		"", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if n := cap(cp.files) * 400; n > 64<<20 {
		t.Errorf("room for %d files, about %d MB, want 64 MB at most", cap(cp.files), n/1e6)
	}
}

// A key whose cleaner one is archived, so that this run can't copy it, isn't kept from the destination by it.
func TestClaimsArchivedKey(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headers map[string]string
		refused bool // a//b, as a/b can be read
	}{
		{"archived", map[string]string{"x-amz-storage-class": "DEEP_ARCHIVE"}, false},
		{"being restored", map[string]string{"x-amz-storage-class": "GLACIER", "x-amz-restore": `ongoing-request="true"`}, false},
		{"an Intelligent-Tiering archive tier", map[string]string{"x-amz-storage-class": "INTELLIGENT_TIERING",
			"x-amz-archive-status": "ARCHIVE_ACCESS"}, false},
		{"restored", map[string]string{"x-amz-storage-class": "GLACIER",
			"x-amz-restore": `ongoing-request="false", expiry-date="Fri, 21 Dec 2040 00:00:00 GMT"`}, true},
		{"never archived", map[string]string{"x-amz-storage-class": "GLACIER_IR"}, true},
	} {
		stub := newClaimStub("a//b", "a/b")
		serve := stub.client()
		client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path != "/a/b" {
				return serve(r)
			}
			if r.Method == http.MethodGet && !tc.refused {
				resp := okResponse(s3Error("InvalidObjectState"))
				resp.StatusCode = http.StatusForbidden
				return resp, nil
			}
			resp, err := serve(r)
			if err == nil {
				for k, v := range tc.headers {
					resp.Header.Set(k, v)
				}
			}
			return resp, err
		})
		dest := t.TempDir()
		rec := &recordingReporter{}
		cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, client), uploadTemplate(), "",
			true, false, withSkipArchived(true))
		if err != nil {
			t.Fatal(err)
		}
		waitOrFail(t, func() { err = cp.copy() })
		want := stub.keyByte("a//b")
		if tc.refused {
			oneRefused(t, tc.name, rec, err, "a/b", "a//b")
			want = stub.keyByte("a/b")
		} else if err != nil {
			t.Errorf("%s: %v, want a//b copied and a/b skipped", tc.name, err)
		}
		if b, err := os.ReadFile(filepath.Join(dest, "a", "b")); err != nil || string(b) != want {
			t.Errorf("%s: the file has %q (%v), want %q", tc.name, b, err, want)
		}
	}
}

// foldsCase can be told for a folder that isn't made yet, and for an empty one without writing to it, from the folders
// they are in: --files-from and --dry-run mustn't refuse keys that differ only in case where both can be written.
func TestFoldsCaseFromAbove(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "Empty")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	want := exists(filepath.Join(filepath.Dir(dir), "eMPTY"))
	for _, tc := range []struct {
		name, dir string
		dryRun    bool
	}{
		{"empty, --dry-run", dir, true},
		{"not made yet", filepath.Join(dir, "new", "er"), false},
		{"not made yet, --dry-run", filepath.Join(dir, "new", "er"), true},
	} {
		if got := foldsCase(tc.dir, tc.dryRun); got != want {
			t.Errorf("%s: %v, want %v", tc.name, got, want)
		}
	}
	if got := folderNamesIn(t, dir); len(got) != 0 {
		t.Errorf("left %q", got)
	}
}

// A file written in place, as its link can't be followed by name, has its time set by the path given.
func TestDestFileInPlaceTimePath(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("needs /proc/self/fd")
	}
	f, err := os.CreateTemp(t.TempDir(), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if err := os.Remove(f.Name()); err != nil { // so that the link names no file, but still opens this one
		t.Fatal(err)
	}
	path := fmt.Sprintf("/proc/self/fd/%d", f.Fd())
	d, err := openDestFile(path, false)
	if err != nil {
		t.Fatal(err)
	}
	var closed string
	if err := d.commit(func(p string) { closed = p }); err != nil {
		t.Fatal(err)
	}
	if closed != path {
		t.Errorf("the time was set on %s, want %s", closed, path)
	}
}

// An error while a file is written names the destination, not the temporary file, which means nothing to the user.
func TestDestFileErrorsNameDestination(t *testing.T) {
	path := filepath.Join(t.TempDir(), "report.csv")
	check := func(what string, err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "report.csv") || strings.Contains(err.Error(), tempPrefix) {
			t.Errorf("%s: %v; want an error that names report.csv alone", what, err)
		}
	}
	open := func() *destFile {
		d, err := openDestFile(path, false)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	d := open()
	_ = d.f.Close() // so that every use of it fails
	_, err := d.Write([]byte("x"))
	check("Write", err)
	_, err = d.WriteAt([]byte("x"), 0)
	check("WriteAt", err)
	_, err = d.Seek(0, io.SeekStart)
	check("Seek", err)
	check("Truncate", d.Truncate(0))
	check("commit", d.commit(nil))

	d = open()
	if err := os.MkdirAll(filepath.Join(path, "in"), 0o700); err != nil { // a folder made meanwhile
		t.Fatal(err)
	}
	check("the rename", d.commit(nil))
}

// An archive written where it is, in a folder that takes no new file, leaves an older --tar-manifest file as it was if
// nothing is archived, as one that is renamed into place does.
func TestTarInPlaceKeepsManifest(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("no folder is read-only here")
	}
	for _, objects := range []map[string]tarObject{nil, {"a": {body: []byte("x")}}} {
		dir := t.TempDir()
		archive, manifest := filepath.Join(dir, "a.tar"), filepath.Join(t.TempDir(), "m.jsonl")
		for _, path := range []string{archive, manifest} {
			if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		cp, err := NewTarCopier(false, "s3://bucket/", archive, manifest, 2, nil, offlineSessionWith(t, tarStub(objects, 0)))
		if err == nil {
			waitOrFail(t, func() { err = cp.copy() })
		}
		_ = os.Chmod(dir, 0o700)
		b, readErr := os.ReadFile(manifest)
		if readErr != nil {
			t.Fatal(readErr)
		}
		a, readErr := os.ReadFile(archive)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if objects == nil && (err == nil || string(b) != "old" || string(a) != "old") {
			t.Errorf("nothing archived: %v, the manifest is %q and the archive %q; want both as they were", err, b, a)
		}
		if objects != nil && (err != nil || !strings.HasPrefix(string(b), `{"name":"a"`) || strings.Count(string(b), "\n") != 1) {
			t.Errorf("one object archived: %v, the manifest is %q", err, b)
		}
	}
}

// A --tar-manifest that is a link leading nowhere stays when nothing is archived: the run didn't make it.
func TestTarManifestDanglingLink(t *testing.T) {
	dir, to := t.TempDir(), filepath.Join(t.TempDir(), "m.jsonl")
	makeLinks(t, dir, map[string]string{"link": to})
	cp, err := NewTarCopier(false, "s3://bucket/", filepath.Join(dir, "a.tar"), filepath.Join(dir, "link"), 2, nil,
		offlineSessionWith(t, tarStub(nil, 0)))
	if err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, func() { err = cp.copy() })
	if err == nil || !slices.Equal(folderNamesIn(t, dir), []string{"link"}) {
		t.Errorf("%v, left %q; want a failure and the link", err, folderNamesIn(t, dir))
	}
}

// A whole archive that can't take its place isn't reported as cut off part way.
func TestTarRenameFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.tar")
	a, err := openTarOutputs(path, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(path, "in"), 0o700); err != nil { // a folder made meanwhile
		t.Fatal(err)
	}
	err = a.finish()
	if err == nil || strings.Contains(err.Error(), "cut off") || !strings.Contains(err.Error(), "a.tar") {
		t.Errorf("%v; want an error that names a.tar, and doesn't say the archive is cut off", err)
	}
	if got := folderNamesIn(t, filepath.Dir(path)); len(got) != 1 {
		t.Errorf("left %q, want the folder alone", got)
	}
}

// A source with nothing but its own top folder's marker has nothing under it: exit 2, as docs/archiving.md says.
func TestTarOnlyTopMarker(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.tar")
	cp, err := NewTarCopier(false, "s3://bucket/", path, "", 2, nil,
		offlineSessionWith(t, tarStub(map[string]tarObject{"/": {body: []byte{}}}, 0)))
	if err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, func() { err = cp.copy() })
	if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "no object to archive") {
		t.Errorf("%v, exit %d; want exit %d", err, exitCode(err), exitUsage)
	}
	if exists(path) {
		t.Error("wrote an archive")
	}
}

// renameExclusive takes the place of nothing that is there. A file system without it says so with another error, and
// renameNew then goes on.
func TestRenameExclusive(t *testing.T) {
	dir := t.TempDir()
	temp, target := filepath.Join(dir, "temp"), filepath.Join(dir, "target")
	writeTree(t, dir, []string{"temp", "target"})
	if err := os.WriteFile(target, []byte("there"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := renameExclusive(temp, target); !errors.Is(err, fs.ErrExist) {
		t.Errorf("over a file: %v, want fs.ErrExist", err)
	}
	if b, err := os.ReadFile(target); err != nil || string(b) != "there" {
		t.Errorf("the file there has %q (%v), want it as it was", b, err)
	}
	if err := renameExclusive(temp, filepath.Join(dir, "new")); err != nil {
		t.Errorf("to a free name: %v", err)
	}
	if got, want := folderNamesIn(t, dir), []string{"new", "target"}; !slices.Equal(got, want) {
		t.Errorf("left %q, want %q", got, want)
	}
}

// A second interrupt ends the run at once, though the first's removal of the temporary files hangs, as on a network share
// that has gone.
func TestSecondInterruptDuringRemoval(t *testing.T) {
	if dir := os.Getenv(interruptDirEnv); dir != "" {
		interrupts.catch()
		unfinished.making.RLock() // the removal waits for this for ever
		mark(dir, "ready")
		p, err := os.FindProcess(os.Getpid())
		if err != nil {
			t.Fatal(err)
		}
		for range 50 {
			time.Sleep(100 * time.Millisecond)
			if err := p.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
		}
		t.Fatal("still running after 50 interrupts")
	}
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no way to send another process a signal but Kill")
	}
	out, state := interruptedRun(t, "removal", t.TempDir())
	if state.Exited() {
		t.Errorf("exit %d, want the run ended by the second signal:\n%s", state.ExitCode(), out)
	}
}
