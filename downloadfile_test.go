package main

import (
	"bytes"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// Without --skip-archived, a download S3 refuses before anything is written (an archived object) fails, and leaves
// the file it would have replaced as it was, or none where there was none, rather than an empty file: the file is
// truncated only once its download has succeeded (https://github.com/sethkor/s3kor/issues/225). The object beside it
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

// Any other download that fails before writing anything (here a key deleted since the listing, 404) leaves the old
// file as it was too; one that fails after writing part of it (a body cut short on every read) empties it, as
// os.Create did, so a later sync or --if-size-differ doesn't take a mix of old and new bytes for the object. Neither
// leaves a file where there was none.
func TestCopyFailedDownloadOldFile(t *testing.T) {
	stub := sizedObjectsStub(map[string]int64{"gone": 10, "short": 10})
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/gone") {
			resp := okResponse(`<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>`)
			resp.StatusCode = http.StatusNotFound
			return resp, nil
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/short") {
			return objectResponse(10, strings.NewReader("01234")), nil
		}
		return stub(r)
	})
	for _, existing := range []bool{true, false} {
		dest := t.TempDir()
		if existing {
			for _, name := range []string{"gone", "short"} {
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
			t.Fatal("cp: want both downloads' failures, got nil")
		}
		gone, goneErr := os.ReadFile(filepath.Join(dest, "gone"))
		short, shortErr := os.ReadFile(filepath.Join(dest, "short"))
		if existing {
			if goneErr != nil || string(gone) != "old contents" {
				t.Errorf("gone: %q, %v; want the old file as it was", gone, goneErr)
			}
			if shortErr != nil || len(short) != 0 {
				t.Errorf("short: %q, %v; want it emptied", short, shortErr)
			}
			continue
		}
		if !os.IsNotExist(goneErr) || !os.IsNotExist(shortErr) {
			t.Errorf("gone: %v, short: %v; want no file of either", goneErr, shortErr)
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
	f, err := (&BucketCopier{}).createFile(path)
	if err != nil {
		t.Fatal(err)
	}
	d := &downloadFile{f: f}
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
