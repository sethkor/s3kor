package main

import (
	"bytes"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Without --skip-archived, a download S3 refuses before anything is written (an archived object) fails, and leaves
// the file it would have replaced as it was, or none where there was none, rather than an empty file: the file is
// emptied only at the download's first write (https://github.com/sethkor/s3kor/issues/225). The object beside it
// downloaded over a longer file ends at the object's size. Whole (one GetObject) and in parts (the transfer manager).
func TestCopyArchivedLeavesFileAsItWas(t *testing.T) {
	for _, tt := range []struct {
		name string
		size int64
	}{
		{"whole", 100},
		{"in parts", transferPartSize + 1},
	} {
		for _, existing := range []bool{true, false} {
			name := tt.name + ", new file"
			if existing {
				name = tt.name + ", existing file"
			}
			t.Run(name, func(t *testing.T) {
				dest := t.TempDir()
				if err := os.WriteFile(filepath.Join(dest, "a"), bytes.Repeat([]byte("x"), int(tt.size)+1000),
					0o600); err != nil {
					t.Fatal(err)
				}
				if existing {
					if err := os.WriteFile(filepath.Join(dest, "cold"), []byte("old"), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				var mu sync.Mutex
				var deleted []string
				cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, &recordingReporter{},
					offlineSessionWith(t, archivedStub(map[string]int64{"a": tt.size, "cold": tt.size}, &deleted, &mu)),
					uploadTemplate(), "", true, false)
				if err != nil {
					t.Fatal(err)
				}
				if err = cp.copy(); archivedCount(err) != 1 {
					t.Fatalf("cp: %v, want the archived object's failure", err)
				}
				b, err := os.ReadFile(filepath.Join(dest, "cold"))
				switch {
				case existing && (err != nil || string(b) != "old"):
					t.Errorf("cold: %q, %v; want the old file as it was", b, err)
				case !existing && !os.IsNotExist(err):
					t.Errorf("cold: %q, %v; want no file", b, err)
				}
				if b, err := os.ReadFile(filepath.Join(dest, "a")); err != nil || !bytes.Equal(b, make([]byte, tt.size)) {
					t.Errorf("a: %d bytes, %v; want the object's %d zero bytes and nothing of the old file", len(b),
						err, tt.size)
				}
			})
		}
	}
}

// Any other download that fails before writing anything leaves the old file as it was too: a key deleted since the
// listing (gone, 404), or one whose first body broke before its first byte and whose retry was refused (reset: the
// retry's reset mustn't empty it). So does one that fails after writing part of the object
// (https://github.com/sethkor/s3kor/issues/384): a body cut short on every read (short), or a transfer manager download
// whose second part is refused after its first was written (parts). None leaves a file where there was none, nor a
// temporary one.
func TestCopyFailedDownloadOldFile(t *testing.T) {
	const partsSize = transferPartSize + 1
	stub := sizedObjectsStub(map[string]int64{"gone": 10, "reset": 10, "short": 10, "parts": partsSize})
	var dest string // each run's, read by the stub while that run's copy is going
	notFound := func() *http.Response {
		resp := okResponse(`<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>`)
		resp.StatusCode = http.StatusNotFound
		return resp
	}
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet {
			return stub(r)
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/gone"):
			return notFound(), nil
		case strings.HasSuffix(r.URL.Path, "/reset"):
			if r.Header.Get("If-Match") == "" { // the first read; getWhole pins its retry to the ETag it gave
				return objectResponse(10, failingBody{strings.NewReader("")}), nil
			}
			return notFound(), nil
		case strings.HasSuffix(r.URL.Path, "/short"):
			return objectResponse(10, strings.NewReader("01234")), nil
		case strings.HasSuffix(r.URL.Path, "/parts") && !strings.HasPrefix(r.Header.Get("Range"), "bytes=0-"):
			// Refused only once the first part is written: a file then starts with its zeros.
			waitForZeros(dest)
			resp := okResponse(`<Error><Code>AccessDenied</Code><Message>no</Message></Error>`)
			resp.StatusCode = http.StatusForbidden
			return resp, nil
		}
		return stub(r)
	})
	for _, existing := range []bool{true, false} {
		dest = t.TempDir()
		if existing {
			for _, name := range []string{"gone", "reset", "short", "parts"} {
				if err := os.WriteFile(filepath.Join(dest, name), []byte("old contents"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}
		cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, &recordingReporter{},
			offlineSessionWith(t, client), uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		if err = cp.copy(); err == nil {
			t.Fatal("cp: want the downloads' failures, got nil")
		}
		if got := folderNamesIn(t, dest); existing && len(got) != 4 || !existing && len(got) != 0 {
			t.Errorf("in the folder %q; want the old files, if there were any, and nothing else", got)
		}
		for _, name := range []string{"gone", "reset", "short", "parts"} {
			b, err := os.ReadFile(filepath.Join(dest, name))
			switch {
			case !existing && !os.IsNotExist(err):
				t.Errorf("%s: %d bytes, %v; want no file", name, len(b), err)
			case existing && (err != nil || string(b) != "old contents"):
				t.Errorf("%s: %q, %v; want the old file as it was", name, b, err)
			}
		}
	}
}

// downloadFile empties the old file at the first change, once, so a part written at an offset (the transfer manager's
// WriteAt) leaves none of the old bytes, and a download interrupted then leaves no mix of old and new.
func TestDownloadFileEmptiesAtFirstWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(path, []byte("old contents"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, _, err := (&BucketCopier{}).createFile(path)
	if err != nil {
		t.Fatal(err)
	}
	d := newDownloadFile(f)
	if err := d.Truncate(0); err != nil || d.changed.Load() { // a retry's reset before any write
		t.Fatalf("Truncate before a write: %v, changed %v; want nothing done", err, d.changed.Load())
	}
	if d.changed.Load() {
		t.Fatal("changed before any write")
	}
	if b, _ := os.ReadFile(path); string(b) != "old contents" {
		t.Fatalf("opened: %q, want the old file as it was", b)
	}
	if _, err := d.WriteAt([]byte("ab"), 4); err != nil {
		t.Fatal(err)
	}
	if _, err := d.WriteAt([]byte("cd"), 0); err != nil { // a second change doesn't empty it again
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(path); string(b) != "cd\x00\x00ab" || !d.changed.Load() {
		t.Errorf("%q, changed %v; want \"cd\\x00\\x00ab\", true", b, d.changed.Load())
	}
}

// An empty object downloaded over a file that exists, which writes nothing, still ends with an empty file.
func TestCopyEmptyObjectOverFile(t *testing.T) {
	dest := t.TempDir()
	if err := os.WriteFile(filepath.Join(dest, "empty"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, &recordingReporter{},
		offlineSessionWith(t, sizedObjectsStub(map[string]int64{"empty": 0})), uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = cp.copy(); err != nil {
		t.Fatalf("cp: %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(dest, "empty")); err != nil || len(b) != 0 {
		t.Errorf("empty: %q, %v; want an empty file", b, err)
	}
}

// waitForZeros waits, up to 10 s, until a file in dir starts with a zero byte: the transfer manager has written its
// first part there.
func waitForZeros(dir string) {
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if b, err := os.ReadFile(filepath.Join(dir, e.Name())); err == nil && len(b) > 0 && b[0] == 0 {
				return
			}
		}
	}
}

// A download to a destination that isn't a regular file, such as /dev/null, which can't be truncated, works as it
// did with os.Create: nothing truncates it.
func TestCopyToDevNull(t *testing.T) {
	for _, size := range []int64{0, 10} {
		cp, err := NewBucketCopier(false, "s3://bucket/obj", os.DevNull, 2, &recordingReporter{},
			offlineSessionWith(t, sizedObjectsStub(map[string]int64{"obj": size})), uploadTemplate(), "", false, false)
		if err != nil {
			t.Fatal(err)
		}
		if err = cp.copy(); err != nil {
			t.Errorf("cp of %d bytes to %s: %v, want no error", size, os.DevNull, err)
		}
	}
}
