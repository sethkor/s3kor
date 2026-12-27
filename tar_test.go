package main

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

func TestValidateCpArgs(t *testing.T) {
	tests := []struct {
		name                            string
		source, dest, tarPath, manifest string
		recursive                       bool
		destProfile                     string
		wantErr                         string // "" for none
	}{
		{name: "plain cp", source: "s3://b/k", dest: "dir"},
		{name: "no destination", source: "s3://b/k", wantErr: "required argument 'destination'"},
		{name: "manifest without tar", source: "s3://b", dest: "d", manifest: "m", recursive: true,
			wantErr: "--tar-manifest needs --tar"},
		{name: "tar to stdout", source: "s3://b", tarPath: "-", recursive: true},
		{name: "tar with manifest", source: "S3://b/p/", tarPath: "a.tar", manifest: "a.jsonl", recursive: true},
		{name: "tar and a destination", source: "s3://b", dest: "d", tarPath: "a.tar", recursive: true,
			wantErr: "give no destination"},
		{name: "tar from a local folder", source: "dir", tarPath: "a.tar", recursive: true, wantErr: "s3:// URI"},
		{name: "tar without -r", source: "s3://b", tarPath: "a.tar", wantErr: "needs -r"},
		{name: "tar with --dest-profile", source: "s3://b", tarPath: "a.tar", recursive: true, destProfile: "p",
			wantErr: "--dest-profile"},
		{name: "manifest to stdout", source: "s3://b", tarPath: "a.tar", manifest: "-", recursive: true,
			wantErr: "needs a file"},
		{name: "manifest over the archive", source: "s3://b", tarPath: "a.tar", manifest: "a.tar", recursive: true,
			wantErr: "different file"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCpArgs(tt.source, tt.dest, tt.tarPath, tt.manifest, tt.recursive, tt.destProfile)
			if tt.wantErr == "" && err != nil {
				t.Errorf("error %v, want none", err)
			}
			if tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Errorf("error %v, want one containing %q", err, tt.wantErr)
			}
		})
	}
}

// kingpin hands a bare - to a flag as "": --tar - is still stdout.
func TestTarFlagBareDash(t *testing.T) {
	tarPath, manifest, source, recursive := *cpTar, *cpTarManifest, *cpSource, *cpRecursive
	defer func() { *cpTar, *cpTarManifest, *cpSource, *cpRecursive = tarPath, manifest, source, recursive }()
	for _, args := range [][]string{{"--tar", "-"}, {"--tar=-"}} {
		*cpTar = ""
		if _, err := app.Parse(append([]string{"cp", "-r", "s3://b"}, args...)); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		if *cpTar != "-" {
			t.Errorf("%v: --tar is %q, want -", args, *cpTar)
		}
	}
	// --tar-manifest - is refused, not dropped as unset.
	*cpTar, *cpTarManifest = "", ""
	if _, err := app.Parse([]string{"cp", "-r", "s3://b", "--tar", "a.tar", "--tar-manifest", "-"}); err == nil ||
		!strings.Contains(err.Error(), "--tar-manifest needs a file") {
		t.Errorf("--tar-manifest -: error %v, want refused", err)
	}
}

func TestTarName(t *testing.T) {
	tests := []struct {
		key  string
		dir  bool
		want string // "" for refused
	}{
		{key: "a/b.txt", want: "a/b.txt"},
		{key: "/lead/x", want: "lead/x"},
		{key: "a//b/./c", want: "a/b/c"},
		{key: "a/", dir: true, want: "a/"},
		{key: "a/b//", dir: true, want: "a/b/"},
		{key: "../x"},
		{key: "a/../../x"},
		{key: "a/../b"}, // inside the top folder, but refused as downloads refuse it on Windows
		{key: `a\..\x`},
		{key: "a/."},
		{key: "a/b/"},
		{key: `a\`},
		{key: `a\.`},
		{key: tarManifestName},
		{key: "sub/" + tarManifestName, want: "sub/" + tarManifestName},
		{key: tarManifestName + "/x"},
		{key: "/" + tarManifestName + "/", dir: true},
		{key: tarManifestName + ".bak", want: tarManifestName + ".bak"},
	}
	// A folder marker for the top folder itself has no entry, and isn't a failure.
	if got, err := tarName("/", true); got != "" || err != nil {
		t.Errorf(`tarName("/", dir) = %q, %v; want no entry and no error`, got, err)
	}
	for _, tt := range tests {
		got, err := tarName(tt.key, tt.dir)
		if tt.want == "" {
			if err == nil {
				t.Errorf("tarName(%q): %q, want refused", tt.key, got)
			}
			continue
		}
		if err != nil || got != tt.want {
			t.Errorf("tarName(%q) = %q, %v; want %q", tt.key, got, err, tt.want)
		}
	}
	// https://github.com/sethkor/s3kor/issues/113: a refused key is named once in its error, by reportObject.
	_, err := tarName("data/../evil", false)
	cp := &BucketCopier{source: url.URL{Scheme: "s3", Host: "b"}, errors: make(chan copyError, 1)}
	cp.reportObject(types.Object{Key: aws.String("data/../evil"), Size: aws.Int64(7)}, err)
	ce := <-cp.errors
	if got := ce.Error(); strings.Count(got, "data/../evil") != 1 {
		t.Errorf("refused key's error %q, want the key named once", got)
	}
	if ce.size != 7 { // for an archived skip's part of the size bar
		t.Errorf("the error's size is %d, want the object's 7", ce.size)
	}
}

// tarObject is an object of tarStub's bucket.
type tarObject struct {
	body     []byte
	headers  map[string]string
	failOnce *atomic.Bool // set: the first whole GetObject's body fails part way
	denyGet  bool         // every GetObject is refused (403), as for GLACIER or SSE-KMS without kms:Decrypt; HEAD works
}

// tarStub serves a listing of objects, and their HeadObject, GetObject and ranged GetObject, so no request leaves the
// process. failFrom > 0 makes every read of a range starting at or past it fail part way.
func tarStub(objects map[string]tarObject, failFrom int64) httpClientFunc {
	keys := slices.Sorted(maps.Keys(objects))
	return func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("list-type") == "2" {
			var b strings.Builder
			b.WriteString(`<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>`)
			for _, k := range keys {
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>"etag-%d"</ETag><Size>%d</Size>`+
					`<LastModified>2026-12-01T10:00:00.000Z</LastModified><StorageClass>STANDARD</StorageClass></Contents>`,
					k, len(objects[k].body), len(objects[k].body))
			}
			fmt.Fprintf(&b, "<KeyCount>%d</KeyCount></ListBucketResult>", len(keys))
			return okResponse(b.String()), nil
		}
		key := strings.TrimPrefix(r.URL.Path, "/")
		obj, ok := objects[key]
		if !ok {
			return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{},
				Body: io.NopCloser(strings.NewReader("<Error><Code>NoSuchKey</Code></Error>"))}, nil
		}
		if obj.denyGet && r.Method == http.MethodGet {
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{},
				Body: io.NopCloser(strings.NewReader("<Error><Code>AccessDenied</Code></Error>"))}, nil
		}
		size := int64(len(obj.body))
		first, last := int64(0), size-1
		rng := r.Header.Get("Range")
		if rng != "" {
			_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &first, &last)
			last = min(last, size-1)
		}
		var body io.Reader = bytes.NewReader(obj.body[first : last+1])
		if obj.failOnce != nil && rng == "" && r.Method == http.MethodGet && obj.failOnce.CompareAndSwap(true, false) {
			body = failingBody{data: strings.NewReader(string(obj.body[:len(obj.body)/2]))}
		}
		if failFrom > 0 && rng != "" && first >= failFrom {
			body = failingBody{data: strings.NewReader(string(obj.body[first : first+1000]))}
		}
		if r.Method == http.MethodHead {
			body = strings.NewReader("")
		}
		resp := objectResponse(int(last-first+1), body)
		resp.Header.Set("ETag", fmt.Sprintf(`"etag-%d"`, size))
		resp.Header.Set("Last-Modified", "Tue, 01 Dec 2026 10:00:00 GMT")
		for k, v := range obj.headers {
			resp.Header.Set(k, v)
		}
		if rng != "" {
			resp.StatusCode = http.StatusPartialContent
			resp.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, size))
		}
		return resp, nil
	}
}

// tarEntry is an entry read back from an archive.
type tarEntry struct {
	hdr  *tar.Header
	data []byte
}

// readTar reads an archive and returns its entries in order.
func readTar(t *testing.T, r io.Reader) []tarEntry {
	t.Helper()
	tr := tar.NewReader(r)
	var entries []tarEntry
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return entries
		}
		if err != nil {
			t.Fatalf("reading the archive: %v", err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("reading %s: %v", hdr.Name, err)
		}
		entries = append(entries, tarEntry{hdr, data})
	}
}

// readManifest parses the manifest's JSON Lines.
func readManifest(t *testing.T, data []byte) []manifestRecord {
	t.Helper()
	var recs []manifestRecord
	for line := range strings.Lines(string(data)) {
		var rec manifestRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("manifest line %q: %v", line, err)
		}
		recs = append(recs, rec)
	}
	return recs
}

func pattern(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i * 7 % 251)
	}
	return b
}

func sha(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// copyToTar runs cp -r s3://bucket/ --tar into a temporary file through stub and returns the archive's entries and
// the copy's error.
func copyToTar(t *testing.T, stub httpClientFunc, concurrent int, manifest string) ([]tarEntry, error) {
	t.Helper()
	archive := filepath.Join(t.TempDir(), "out.tar")
	cp, err := NewTarCopier(false, "s3://bucket/", archive, manifest, concurrent, nil, offlineSessionWith(t, stub))
	if err != nil {
		t.Fatal(err)
	}
	var copyErr error
	waitOrFail(t, func() { copyErr = cp.copy() })
	f, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	return readTar(t, f), copyErr
}

// cp -r --tar archives small and large objects, folder markers and metadata; a key that would leave the archive's
// folder fails on its own; the manifest, last, lists every entry with its SHA-256, and the sidecar is the same.
func TestCopyS3ToTar(t *testing.T) {
	big := pattern(2*transferPartSize + 1000) // three parts, streamed
	flaky := &atomic.Bool{}
	flaky.Store(true)
	objects := map[string]tarObject{
		"data/a.txt": {body: []byte("hello"), headers: map[string]string{
			"x-amz-meta-owner": "me", "Content-Type": "text/plain", "Cache-Control": "max-age=60"}},
		"data/empty":       {body: []byte{}},
		"data/dir/":        {body: []byte{}},
		"data/big.bin":     {body: big, headers: map[string]string{"x-amz-meta-kind": "big"}},
		"data/../evil":     {body: []byte("no")},
		"data/sub/c.json":  {body: []byte(`{"c":1}`), headers: map[string]string{"x-amz-storage-class": "STANDARD_IA"}},
		"data/sub/d/e.txt": {body: pattern(transferPartSize), failOnce: flaky}, // one part: the small path, read twice
	}
	sidecar := filepath.Join(t.TempDir(), "manifest.jsonl")
	entries, err := copyToTar(t, tarStub(objects, 0), 3, sidecar)
	if err == nil || !strings.Contains(err.Error(), "data/../evil") || strings.Count(err.Error(), "\n") != 0 {
		t.Errorf("copy error %v, want one, for data/../evil", err)
	}

	if len(entries) == 0 || entries[len(entries)-1].hdr.Name != tarManifestName {
		t.Fatalf("the last entry isn't %s: %d entries", tarManifestName, len(entries))
	}
	manifestData := entries[len(entries)-1].data
	entries = entries[:len(entries)-1]
	byName := map[string]tarEntry{}
	for _, e := range entries {
		if _, dup := byName[e.hdr.Name]; dup {
			t.Errorf("%s archived twice", e.hdr.Name)
		}
		byName[e.hdr.Name] = e
	}
	want := map[string][]byte{"data/a.txt": []byte("hello"), "data/empty": {}, "data/big.bin": big,
		"data/sub/c.json": []byte(`{"c":1}`), "data/sub/d/e.txt": objects["data/sub/d/e.txt"].body}
	if len(byName) != len(want)+1 {
		t.Errorf("entries %v, want %d files and data/dir/", slices.Sorted(maps.Keys(byName)), len(want))
	}
	for name, body := range want {
		e, ok := byName[name]
		if !ok {
			t.Errorf("%s: not archived", name)
			continue
		}
		if e.hdr.Typeflag != tar.TypeReg || !bytes.Equal(e.data, body) {
			t.Errorf("%s: type %c, %d bytes, want a file of %d bytes", name, e.hdr.Typeflag, len(e.data), len(body))
		}
		if got := e.hdr.PAXRecords[tarXattr+"etag"]; got != fmt.Sprintf("etag-%d", len(body)) {
			t.Errorf("%s: etag %q", name, got)
		}
		if got := e.hdr.ModTime.UTC().Format("2006-01-02T15:04:05"); got != "2026-12-01T10:00:00" {
			t.Errorf("%s: mtime %s, want the object's Last-Modified", name, got)
		}
	}
	if d, ok := byName["data/dir/"]; !ok || d.hdr.Typeflag != tar.TypeDir {
		t.Errorf("data/dir/: want a directory entry, got %+v", d.hdr)
	}
	pax := byName["data/a.txt"].hdr.PAXRecords
	for k, v := range map[string]string{"meta.owner": "me", "content-type": "text/plain",
		"cache-control": "max-age=60", "storage-class": "STANDARD", "last-modified": "2026-12-01T10:00:00Z"} {
		if pax[tarXattr+k] != v {
			t.Errorf("data/a.txt: %s%s = %q, want %q (all: %v)", tarXattr, k, pax[tarXattr+k], v, pax)
		}
	}
	if got := byName["data/sub/c.json"].hdr.PAXRecords[tarXattr+"storage-class"]; got != "STANDARD_IA" {
		t.Errorf("data/sub/c.json: storage class %q, want the object's STANDARD_IA", got)
	}
	if got := byName["data/big.bin"].hdr.PAXRecords[tarXattr+"meta.kind"]; got != "big" {
		t.Errorf("data/big.bin (streamed): meta.kind %q, want big", got)
	}

	recs := readManifest(t, manifestData)
	if len(recs) != len(entries) {
		t.Errorf("manifest has %d lines, want one per entry (%d)", len(recs), len(entries))
	}
	for i, rec := range recs {
		if i < len(entries) && rec.Name != entries[i].hdr.Name {
			t.Errorf("manifest line %d is %s, entry %d is %s: want archive order", i, rec.Name, i, entries[i].hdr.Name)
		}
		if body, ok := want[rec.Name]; ok {
			if rec.SHA256 != sha(body) || rec.Size != int64(len(body)) || rec.Key != rec.Name || rec.Error != "" ||
				rec.LastModified != "2026-12-01T10:00:00Z" {
				t.Errorf("manifest %+v, want size %d and sha256 %s", rec, len(body), sha(body))
			}
		}
	}
	if flaky.Load() {
		t.Error("data/sub/d/e.txt: its first read didn't fail, so the retry from the start wasn't tested")
	}
	side, err := os.ReadFile(sidecar)
	if err != nil || !bytes.Equal(side, manifestData) {
		t.Errorf("--tar-manifest: %d bytes (%v), want the archive's manifest (%d bytes)", len(side), err, len(manifestData))
	}
}

// A large object whose read fails part way, after fetchPart's retries, keeps its entry's size with zeros,
// so the archive stays readable; the manifest and the copy's error say so, and the other objects are archived.
func TestCopyS3ToTarStreamFailsPartWay(t *testing.T) {
	big := pattern(3 * transferPartSize)
	objects := map[string]tarObject{"big.bin": {body: big}, "small.txt": {body: []byte("ok")}}
	entries, err := copyToTar(t, tarStub(objects, transferPartSize), 2, "")
	if err == nil || !strings.Contains(err.Error(), "big.bin") || !strings.Contains(err.Error(), "archived as zeros") {
		t.Errorf("copy error %v, want big.bin archived as zeros", err)
	}
	var names []string
	var recs []manifestRecord
	for _, e := range entries {
		names = append(names, e.hdr.Name)
		switch e.hdr.Name {
		case "big.bin":
			if len(e.data) != len(big) || !bytes.Equal(e.data[:transferPartSize], big[:transferPartSize]) ||
				bytes.Count(e.data[2*transferPartSize:], []byte{0}) != transferPartSize {
				t.Errorf("big.bin: %d bytes, want the first part, then zeros to %d bytes", len(e.data), len(big))
			}
		case "small.txt":
			if string(e.data) != "ok" {
				t.Errorf("small.txt: %q", e.data)
			}
		case tarManifestName:
			recs = readManifest(t, e.data)
		}
	}
	if !slices.Contains(names, "small.txt") || !slices.Contains(names, "big.bin") {
		t.Errorf("entries %v, want big.bin and small.txt", names)
	}
	for _, rec := range recs {
		if rec.Name == "big.bin" && (rec.Error == "" || rec.SHA256 != "") {
			t.Errorf("manifest %+v, want an error and no sha256", rec)
		}
	}
}

// failingWriter fails every write after the first n bytes, as a full disk or a closed pipe would.
type failingWriter struct{ n atomic.Int64 }

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.n.Add(-int64(len(p))) < 0 {
		return 0, errors.New("no space left on device")
	}
	return len(p), nil
}

// Once the archive can't be written, the copy stops downloading and listing, ends, and reports that once.
func TestCopyS3ToTarWriteFails(t *testing.T) {
	var requests, listings atomic.Int64
	stub := listingStub(20000)
	counting := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		requests.Add(1)
		if r.URL.Query().Get("list-type") == "2" {
			listings.Add(1)
			time.Sleep(50 * time.Millisecond) // a page takes a while, so the listing is still going when the archive fails
		}
		return stub(r)
	})
	cp, err := NewTarCopier(false, "s3://bucket/", filepath.Join(t.TempDir(), "out.tar"), "", 20, nil,
		offlineSessionWith(t, counting))
	if err != nil {
		t.Fatal(err)
	}
	w := &failingWriter{}
	w.n.Store(2 << 20) // two of the archive's 1 MiB writes
	replaceArchive(t, cp, w)
	var copyErr error
	waitOrFail(t, func() { copyErr = cp.copy() })
	var list copyErrorList
	if !errors.As(copyErr, &list) || len(list.errorList) != 1 || !strings.Contains(copyErr.Error(), "no space left") {
		t.Errorf("copy error %v, want the write failure once", copyErr)
	}
	if n := requests.Load(); n > 15000 {
		t.Errorf("%d requests: the downloads went on after the archive failed", n)
	}
	if n := listings.Load(); n >= 15 {
		t.Errorf("listed %d of the 20 pages: the listing went on after the archive failed", n)
	}
}

func TestRawFlagValue(t *testing.T) {
	tests := []struct {
		args  []string
		value string
		given bool
	}{
		{args: []string{"cp", "-r", "s3://b"}},
		{args: []string{"cp", "-r", "s3://b", "--tar", "-"}, value: "-", given: true},
		{args: []string{"cp", "--tar", "", "-r", "s3://b"}, value: "", given: true},
		{args: []string{"cp", "--tar=", "s3://b"}, value: "", given: true},
		{args: []string{"cp", "--tar=a.tar", "--tar", "b.tar"}, value: "b.tar", given: true},
		{args: []string{"cp", "--tar-manifest", "m", "s3://b"}}, // another flag, not --tar
		{args: []string{"cp", "--", "--tar", ""}},               // after --, arguments
		{args: []string{"cp", "s3://b", "--tar"}},               // no value: kingpin refuses it
	}
	for _, tt := range tests {
		v, given := rawFlagValue(tt.args, "tar")
		if v != tt.value || given != tt.given {
			t.Errorf("rawFlagValue(%q) = %q, %v; want %q, %v", tt.args, v, given, tt.value, tt.given)
		}
	}
}

// --tar "" (an unset variable, say) is refused, not taken as stdout.
func TestTarFlagEmptyRefused(t *testing.T) {
	tarPath, manifest, source, recursive, raw := *cpTar, *cpTarManifest, *cpSource, *cpRecursive, cpRawArgs
	defer func() {
		*cpTar, *cpTarManifest, *cpSource, *cpRecursive, cpRawArgs = tarPath, manifest, source, recursive, raw
	}()
	for _, args := range [][]string{{"cp", "-r", "s3://b", "--tar", ""}, {"cp", "-r", "s3://b", "--tar", "a.tar", "--tar-manifest="}} {
		*cpTar, *cpTarManifest = "", ""
		cpRawArgs = func() []string { return args }
		if _, err := app.Parse(args); err == nil || !strings.Contains(err.Error(), "given empty") {
			t.Errorf("%q: error %v, want an empty value refused", args, err)
		}
	}
}

// The manifest is spooled where the output goes, not in a temporary folder that may be memory; each folder that
// can't take it falls through to the next, and TMPDIR ("") is always last.
func TestSpoolDirs(t *testing.T) {
	sep := string(filepath.Separator)
	for _, tt := range []struct {
		tarPath   string
		tarIsFile bool
		manifest  string
		want      []string
	}{
		{"out" + sep + "a.tar", true, "", []string{"out", ""}},
		{"a.tar", true, "m" + sep + "a.jsonl", []string{".", "m", ""}},
		{"out" + sep + "a.tar", true, "out" + sep + "a.jsonl", []string{"out", ""}}, // one shared folder, listed once
		{"-", false, "m" + sep + "a.jsonl", []string{"m", ""}},
		{"-", false, "", []string{""}},
		{sep + "dev" + sep + "nst0", false, "", []string{""}}, // a tape: not beside it
	} {
		if got := spoolDirs(tt.tarPath, tt.tarIsFile, tt.manifest); !slices.Equal(got, tt.want) {
			t.Errorf("spoolDirs(%q, %v, %q) = %q, want %q", tt.tarPath, tt.tarIsFile, tt.manifest, got, tt.want)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/113: a folder the spool can't be made in (missing here; read-only in the
// issue's case) falls through to the next, and only when none takes it does the archive fail to start.
func TestSpoolFallsThrough(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	next := t.TempDir()
	a, err := newTarArchive(io.Discard, nil, []string{missing, next})
	if err != nil {
		t.Fatalf("with a folder to fall back to: %v", err)
	}
	if got := filepath.Dir(a.spool.Name()); got != next {
		t.Errorf("spooled in %s, want %s", got, next)
	}
	_ = a.spool.Close()
	if runtime.GOOS == "windows" {
		_ = os.Remove(a.spool.Name())
	}
	if _, err := newTarArchive(io.Discard, nil, []string{missing}); err == nil ||
		!strings.Contains(err.Error(), "the manifest's temporary file") {
		t.Errorf("with no folder that takes it: %v, want the temporary file's error", err)
	}
	// Each folder's error stays wrapped, on one line.
	_, err = newTarArchive(io.Discard, nil, []string{missing, filepath.Join(missing, "too")})
	if !errors.Is(err, fs.ErrNotExist) || strings.Count(err.Error(), "; ") != 1 || strings.Contains(err.Error(), "\n") {
		t.Errorf("with two folders that don't take it: %v, want both errors wrapped (fs.ErrNotExist), on one line", err)
	}
}

// https://github.com/sethkor/s3kor/issues/225: a read that fails with S3's InvalidObjectState after the entry has
// started leaves a zero-filled entry, so its error mustn't count as archived: --skip-archived would call it skipped.
func TestTarEntryStartedNotArchived(t *testing.T) {
	a, err := newTarArchive(io.Discard, nil, []string{t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = a.spool.Close()
		if runtime.GOOS == "windows" {
			_ = os.Remove(a.spool.Name())
		}
	}()
	archived := &smithy.GenericAPIError{Code: "InvalidObjectState", Message: "not valid for the object's storage class"}
	body := io.MultiReader(strings.NewReader("abcd"), iotest.ErrReader(archived))
	err = a.add(&tar.Header{Name: "k", Typeflag: tar.TypeReg, Size: 10, Mode: 0o644}, body, "k", objectMeta{})
	if err == nil || !strings.Contains(err.Error(), "archived as zeros after 4 of 10 bytes") ||
		!errors.Is(err, archived) {
		t.Fatalf("add: %v, want the read's error, archived as zeros after 4 of 10 bytes", err)
	}
	if n := archivedCount(err); n != 0 {
		t.Errorf("archivedCount %d, want 0: the entry is in the archive", n)
	}
}

// https://github.com/sethkor/s3kor/issues/74: many small objects at once archive each exactly once, and the live heap
// stays far below the memory cap.
func TestCopyS3ToTarMemoryBounded(t *testing.T) {
	const objects, concurrent = 10000, 50
	const maxHeap = 64 << 20

	archive := filepath.Join(t.TempDir(), "out.tar")
	cp, err := NewTarCopier(false, "s3://bucket/", archive, "", concurrent, nil,
		offlineSessionWith(t, listingStub(objects)))
	if err != nil {
		t.Fatal(err)
	}
	heap, err := peakHeap(cp.copy)
	if err != nil {
		t.Fatal(err)
	}
	if heap > maxHeap {
		t.Errorf("live heap peaked at %d MiB, want at most %d MiB", heap>>20, maxHeap>>20)
	}
	f, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	seen := map[string]bool{}
	for _, e := range readTar(t, f) {
		if seen[e.hdr.Name] {
			t.Errorf("%s archived twice", e.hdr.Name)
		}
		seen[e.hdr.Name] = true
		if e.hdr.Name != tarManifestName && string(e.data) != "0123456789" {
			t.Errorf("%s: %q", e.hdr.Name, e.data)
		}
	}
	if len(seen) != objects+1 {
		t.Errorf("%d entries, want %d objects and the manifest", len(seen), objects)
	}
}

// Large objects stream one at a time, so their memory doesn't grow with --concurrent: partReader's parts fetched
// ahead (tarStreamParts), not 40 objects' worth.
func TestCopyS3ToTarLargeObjectsMemoryBounded(t *testing.T) {
	const objects, concurrent = 40, 40
	const size = 2*transferPartSize + 1<<20
	const maxHeap = 96 << 20 // the 40 objects are 440 MiB

	cp, err := NewTarCopier(false, "s3://bucket/", filepath.Join(t.TempDir(), "out.tar"), "", concurrent, nil,
		offlineSessionWith(t, headWithoutBody(largeListingStub(objects, size))))
	if err != nil {
		t.Fatal(err)
	}
	counter := &countingWriter{}
	replaceArchive(t, cp, counter)
	type result struct {
		heap uint64
		err  error
	}
	results := make(chan result, 1)
	go func() {
		heap, err := peakHeap(cp.copy)
		results <- result{heap, err}
	}()
	var r result
	select {
	case r = <-results:
	case <-time.After(time.Minute):
		_ = pprof.Lookup("goroutine").WriteTo(os.Stderr, 1)
		t.Fatalf("still running after a minute, %d bytes archived: deadlocked?", counter.n.Load())
	}
	if r.err != nil {
		t.Fatal(r.err)
	}
	t.Logf("live heap peaked at %d MiB", r.heap>>20)
	if r.heap > maxHeap {
		t.Errorf("live heap peaked at %d MiB, want at most %d MiB", r.heap>>20, maxHeap>>20)
	}
	if n := counter.n.Load(); n < objects*size {
		t.Errorf("archive of %d bytes, want over %d", n, objects*size)
	}
}

// countingWriter counts what is written to it and keeps none of it.
type countingWriter struct{ n atomic.Int64 }

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n.Add(int64(len(p)))
	return len(p), nil
}

// With --tar -, the reporter writes to stderr: stdout is the archive.
func TestReportStdout(t *testing.T) {
	saved := *cpTar
	defer func() { *cpTar = saved }()
	*cpTar = "-"
	if reportStdout(cp.FullCommand()) != os.Stderr || reportStdout(syncOp.FullCommand()) != os.Stdout {
		t.Error("--tar -: want cp's reports on stderr, sync's on stdout")
	}
	*cpTar = filepath.Join(t.TempDir(), "a.tar")
	if reportStdout(cp.FullCommand()) != os.Stdout {
		t.Error("--tar FILE: want reports on stdout")
	}
}

// Another name for stdout's file (/dev/stdout, or the file it is redirected to) is stdout too.
func TestNamesStdout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	saved := os.Stdout
	defer func() { os.Stdout = saved }()
	os.Stdout = f
	if !namesStdout(path) || !namesStdout("-") {
		t.Errorf("stdout's own file: not stdout")
	}
	if namesStdout(filepath.Join(t.TempDir(), "other")) || namesStdout("") {
		t.Errorf("another file: stdout")
	}
}

// Each archived object is reported as a download to the archive, so --output=chatty lists them.
func TestTarDoneEvents(t *testing.T) {
	var out bytes.Buffer
	cp := &BucketCopier{source: url.URL{Host: "bucket"}, rep: &chattyReporter{out: &out, errOut: io.Discard}}
	(&tarCopier{path: "-"}).done(cp, "k/a", "k/a", 3, 0)
	(&tarCopier{path: "x.tar"}).done(cp, "/", "", 0, 0)
	if got, want := out.String(), "download: s3://bucket/k/a to stdout:k/a\ndownload: s3://bucket// to x.tar\n"; got != want {
		t.Errorf("chatty output %q, want %q", got, want)
	}
}

func TestBufferUnits(t *testing.T) {
	for size, want := range map[int64]int{0: 1, 1: 1, tarBufferUnit: 1, tarBufferUnit + 1: 2,
		transferPartSize: transferPartSize / tarBufferUnit} {
		if got := bufferUnits(size); got != want {
			t.Errorf("bufferUnits(%d) = %d, want %d", size, got, want)
		}
	}
}

// checkCutOff checks the --tar-manifest of an archive cut off part way: lines for the objects archived, fewer than all,
// then one that says it is incomplete and why.
func checkCutOff(t *testing.T, manifest string, all int, why string) {
	t.Helper()
	b, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
	var end manifestEnd
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &end); err != nil || !end.Incomplete || !strings.Contains(end.Error, why) {
		t.Errorf("the manifest's last line is %q (%v), want one saying it is incomplete: %s", lines[len(lines)-1], err, why)
	}
	listed := lines[:len(lines)-1]
	if len(listed) == 0 || len(listed) >= all {
		t.Errorf("the manifest lists %d objects, want some of the %d", len(listed), all)
	}
	for _, rec := range readManifest(t, []byte(strings.Join(listed, "\n"))) {
		if rec.Key == "" || rec.SHA256 == "" {
			t.Errorf("manifest %+v, want a key and a sha256", rec)
		}
	}
	if want := fmt.Sprintf("after %d objects", len(listed)); !strings.Contains(end.Error, want) {
		t.Errorf("the reason %q, want %q, as listed", end.Error, want)
	}
}

// An archive that can't be written to its end is reported as incomplete, and --tar-manifest's file lists what was in it
// (https://github.com/sethkor/s3kor/issues/310).
func TestCopyS3ToTarCutOffManifest(t *testing.T) {
	const objects = 5000
	dir := t.TempDir()
	manifest := filepath.Join(dir, "m.jsonl")
	cp, err := NewTarCopier(false, "s3://bucket/", filepath.Join(dir, "out.tar"), manifest, 4, nil,
		offlineSessionWith(t, listingStub(objects)))
	if err != nil {
		t.Fatal(err)
	}
	w := &failingWriter{}
	w.n.Store(2 << 20)
	cp.tar.archive.file.discard()
	cp.tar.archive.file = nil // a stream: a file's archive, and its manifest, would stay as they were
	cp.tar.archive.out.Reset(w)
	var copyErr error
	waitOrFail(t, func() { copyErr = cp.copy() })
	if copyErr == nil || exitCode(copyErr) != exitFailed || !strings.Contains(copyErr.Error(), "the archive is incomplete") {
		t.Errorf("error %v, want one saying the archive is incomplete", copyErr)
	}
	checkCutOff(t, manifest, objects, "no space left")
}

// Where the manifest so far can't be copied, --tar-manifest's file has only the line that says it is incomplete.
func TestEndSidecarSpoolFails(t *testing.T) {
	dir := t.TempDir()
	sidecar, err := os.Create(filepath.Join(dir, "m.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sidecar.WriteString(`{"name":"part of a li`); err != nil { // as a copy cut short leaves it
		t.Fatal(err)
	}
	a, err := newTarArchive(io.Discard, sidecar, []string{dir})
	if err != nil {
		t.Fatal(err)
	}
	_ = a.spool.Close()
	if err := a.endSidecar(errors.New("disk full")); err != nil {
		t.Fatal(err)
	}
	_ = sidecar.Close()
	_ = os.Remove(a.spool.Name())
	b, err := os.ReadFile(sidecar.Name())
	if want := `{"incomplete":true,"error":"disk full"}` + "\n"; err != nil || string(b) != want {
		t.Errorf("manifest %q (%v), want %q", b, err, want)
	}
}

// fullFile is a file on a disk with room for room bytes in it: a write past that is cut short. It wraps the interface,
// not the *os.File, whose ReadFrom io.Copy would use in place of Write.
type fullFile struct {
	sidecarFile
	room int64
}

func (f *fullFile) Write(p []byte) (int, error) {
	at, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, err
	}
	if fits := max(f.room-at, 0); int64(len(p)) > fits {
		n, _ := f.sidecarFile.Write(p[:fits])
		return n, errors.New("no space left on device")
	}
	return f.sidecarFile.Write(p)
}

// closeFails is a file whose last writes the server refuses, which shows only as it is closed (NFS).
type closeFails struct{ sidecarFile }

func (f closeFails) Close() error {
	_ = f.sidecarFile.Close()
	return errors.New("quota exceeded")
}

// A --tar-manifest file that fails as it is closed is reported, and emptied: it may lack its end.
func TestTarSidecarCloseFails(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "m.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	a, err := newTarArchive(io.Discard, f, []string{dir})
	if err != nil {
		t.Fatal(err)
	}
	a.sidecar = closeFails{f}
	if _, err := a.manifest.WriteString(`{"name":"a"}` + "\n"); err != nil {
		t.Fatal(err)
	}
	if err := a.finish(); err == nil || !strings.Contains(err.Error(), "quota exceeded") {
		t.Errorf("finish: %v, want the close's error", err)
	}
	if b, err := os.ReadFile(f.Name()); err != nil || len(b) != 0 {
		t.Errorf("manifest %q (%v), want it empty", b, err)
	}
}

// A disk that fills while --tar-manifest's file is written never leaves one that could pass for complete: where the
// archive was cut off it has the line that says so, alone, and where the archive is whole it is empty.
func TestTarSidecarDiskFull(t *testing.T) {
	const end = `{"incomplete":true,"error":"disk full"}` + "\n"
	listed := strings.Repeat(`{"name":"a"}`+"\n", 20)
	for name, c := range map[string]struct {
		room  int
		whole bool // the archive could be ended
		want  string
	}{
		"room for all of it":                 {room: len(listed + end), want: listed + end},
		"none for the last line":             {room: len(listed), want: end},
		"none for all of the last line":      {room: len(listed+end) - 1, want: end},
		"none for all of the list":           {room: len(listed) / 2, want: end},
		"a whole archive, room for half":     {room: len(listed) / 2, whole: true},
		"a whole archive, room for the list": {room: len(listed), whole: true, want: listed},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			f, err := os.Create(filepath.Join(dir, "m.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			a, err := newTarArchive(io.Discard, f, []string{dir})
			if err != nil {
				t.Fatal(err)
			}
			a.sidecar = &fullFile{sidecarFile: f, room: int64(c.room)}
			if _, err := a.manifest.WriteString(listed); err != nil {
				t.Fatal(err)
			}
			if c.whole {
				if err := a.finish(); (err == nil) != (c.want != "") {
					t.Errorf("finish: %v", err)
				}
			} else {
				if err := a.endSidecar(errors.New("disk full")); err != nil {
					t.Error(err)
				}
				a.discard()
			}
			if b, err := os.ReadFile(f.Name()); err != nil || string(b) != c.want {
				t.Errorf("manifest %q (%v), want %q", b, err, c.want)
			}
		})
	}
}

// tarPipeEnv names the manifest for the process that TestTarStdoutClosed starts.
const tarPipeEnv = "S3KOR_TEST_TAR_PIPE"

// With --tar -, a reader that closes the pipe doesn't end s3kor silently: it reports it, exits 1, and ends the
// manifest. In a process of its own, since only a write to the process's own stdout raises SIGPIPE.
func TestTarStdoutClosed(t *testing.T) {
	const objects = 5000
	if manifest := os.Getenv(tarPipeEnv); manifest != "" {
		cp, err := NewTarCopier(false, "s3://bucket/", "-", manifest, 4, nil, offlineSessionWith(t, listingStub(objects)))
		if err == nil {
			err = cp.copy()
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(exitCode(err))
	}
	manifest := filepath.Join(t.TempDir(), "m.jsonl")
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestTarStdoutClosed$")
	cmd.Env = append(os.Environ(), tarPipeEnv+"="+manifest)
	var stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = w, &stderr
	_ = r.Close()
	err = cmd.Run()
	_ = w.Close()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != exitFailed {
		t.Errorf("ended with %v, want exit %d", err, exitFailed)
	}
	if !strings.Contains(stderr.String(), "the archive is incomplete") {
		t.Errorf("stderr %q, want it to say the archive is incomplete", stderr.String())
	}
	b, err := os.ReadFile(manifest)
	if err != nil || !strings.Contains(string(b), `{"incomplete":true,`) {
		t.Errorf("manifest %q (%v), want a last line saying it is incomplete", b, err)
	}
}

// replaceArchive points cp's archive at w, closing the one NewTarCopier opened.
func replaceArchive(t *testing.T, cp *BucketCopier, w io.Writer) {
	t.Helper()
	cp.tar.archive.discard()
	var err error
	if cp.tar.archive, err = newTarArchive(w, nil, []string{""}); err != nil {
		t.Fatal(err)
	}
}

// slowWriter keeps what is written to it from nobody, but takes its time, as a slow disk or pipe would: downloads
// then outpace the archive and wait in memory.
type slowWriter struct{ countingWriter }

func (w *slowWriter) Write(p []byte) (int, error) {
	time.Sleep(10 * time.Millisecond)
	return w.countingWriter.Write(p)
}

// The memory cap binds: 100 objects of 4 MiB at -c 100, faster to download than to write, would hold about 400 MiB
// without it. With a 16 MiB cap the live heap stays near the cap (each buffer is the object plus bytes.MinRead).
func TestCopyS3ToTarMemoryCap(t *testing.T) {
	const objects, concurrent, size = 100, 100, 4 << 20
	const capBytes = 16 << 20
	const maxHeap = 64 << 20

	cp, err := NewTarCopier(false, "s3://bucket/", filepath.Join(t.TempDir(), "out.tar"), "", concurrent, nil,
		offlineSessionWith(t, headWithoutBody(largeListingStub(objects, size))))
	if err != nil {
		t.Fatal(err)
	}
	cp.tar.buffer = newPartSemaphore(capBytes / tarBufferUnit)
	w := &slowWriter{}
	replaceArchive(t, cp, w)
	type result struct {
		heap uint64
		err  error
	}
	results := make(chan result, 1)
	waitOrFail(t, func() {
		heap, err := peakHeap(cp.copy)
		results <- result{heap, err}
	})
	r := <-results
	if r.err != nil {
		t.Fatal(r.err)
	}
	t.Logf("live heap peaked at %d MiB", r.heap>>20)
	if r.heap > maxHeap {
		t.Errorf("live heap peaked at %d MiB, want at most %d MiB", r.heap>>20, maxHeap>>20)
	}
	if n := w.n.Load(); n < objects*size {
		t.Errorf("archive of %d bytes, want over %d", n, objects*size)
	}
}

// headWithoutBody answers a HeadObject as S3 does, with no body. largeListingStub gives it the object's body, which the
// SDK's check for an error in a 200 response decodes as XML, byte by byte: 40 objects of 11 MiB took minutes.
func headWithoutBody(stub httpClientFunc) httpClientFunc {
	return func(r *http.Request) (*http.Response, error) {
		resp, err := stub(r)
		if err == nil && r.Method == http.MethodHead {
			_ = resp.Body.Close()
			resp.Body = io.NopCloser(strings.NewReader(""))
		}
		return resp, err
	}
}

// A --tar-manifest that is the archive by another name is refused before anything is written.
func TestNewTarCopierManifestIsArchive(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "a.tar")
	sep := string(filepath.Separator) // not filepath.Join, which would clean ./ away and leave only the string check
	_, err := NewTarCopier(false, "s3://bucket/", archive, dir+sep+"."+sep+"a.tar", 2, nil,
		offlineSessionWith(t, listingStub(1)))
	if err == nil || !strings.Contains(err.Error(), "different file") {
		t.Errorf("error %v, want the manifest refused as the archive", err)
	}
}

// A server that ignores Range (200 and the whole object for each part) fails the object instead of archiving the
// object's start over and over.
func TestCopyS3ToTarRangeIgnored(t *testing.T) {
	big := pattern(2*transferPartSize + 1000)
	stub := tarStub(map[string]tarObject{"big.bin": {body: big}, "small.txt": {body: []byte("ok")}}, 0)
	ignoring := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		r.Header.Del("Range")
		return stub(r)
	})
	entries, err := copyToTar(t, ignoring, 2, "")
	if err == nil || !strings.Contains(err.Error(), "ignored the range") {
		t.Errorf("copy error %v, want the ignored range reported", err)
	}
	for _, e := range entries {
		if e.hdr.Name == "big.bin" && bytes.Equal(e.data, big) {
			t.Error("big.bin archived whole: the test didn't exercise the check")
		}
	}
}

// A large object that can be headed but not read (GLACIER, SSE-KMS without kms:Decrypt) is left out and reported, not
// archived as zeros.
func TestCopyS3ToTarLargeUnreadable(t *testing.T) {
	objects := map[string]tarObject{
		"cold.bin":  {body: pattern(2 * transferPartSize), denyGet: true},
		"small.txt": {body: []byte("ok")},
	}
	entries, err := copyToTar(t, tarStub(objects, 0), 2, "")
	if err == nil || !strings.Contains(err.Error(), "cold.bin") {
		t.Errorf("copy error %v, want cold.bin reported", err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.hdr.Name)
		if e.hdr.Name == tarManifestName && strings.Contains(string(e.data), "cold.bin") {
			t.Errorf("the manifest lists cold.bin: %s", e.data)
		}
	}
	if slices.Contains(names, "cold.bin") || !slices.Contains(names, "small.txt") {
		t.Errorf("entries %v, want small.txt and not cold.bin", names)
	}
}

// A header tar can't encode fails that object only: the archive goes on.
func TestTarArchiveBadHeader(t *testing.T) {
	var buf bytes.Buffer
	a, err := newTarArchive(&buf, nil, []string{t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	bad := tarHeader("a\x00b", tar.TypeReg, 1, "a\x00b", objectMeta{})
	if err := a.add(bad, strings.NewReader("x"), "a\x00b", objectMeta{}); err == nil || errors.Is(err, errArchiveFailed) {
		t.Errorf("bad header: error %v, want that object's own", err)
	}
	if a.broken() {
		t.Fatal("the archive failed for one bad header")
	}
	if err := a.add(tarHeader("ok.txt", tar.TypeReg, 2, "ok.txt", objectMeta{}), strings.NewReader("ok"), "ok.txt",
		objectMeta{}); err != nil {
		t.Fatal(err)
	}
	if err := a.finish(); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range readTar(t, &buf) {
		names = append(names, e.hdr.Name)
	}
	if !slices.Equal(names, []string{"ok.txt", tarManifestName}) {
		t.Errorf("entries %v, want ok.txt and the manifest", names)
	}
}

// Neither a file nor the null device is a console, on any OS: redirecting --tar - to either is allowed.
func TestIsConsoleNotFiles(t *testing.T) {
	for _, path := range []string{os.DevNull, filepath.Join(t.TempDir(), "f")} {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if isConsole(f) {
			t.Errorf("%s: a console, want not", path)
		}
		_ = f.Close()
	}
}

// A start that fails (the manifest's folder is missing, or the manifest is the archive by another name) leaves an
// archive already at FILE as it was.
func TestNewTarCopierFailedStartKeepsArchive(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "a.tar")
	sep := string(filepath.Separator)
	for _, manifest := range []string{filepath.Join(dir, "missing", "m.jsonl"), dir + sep + "." + sep + "a.tar"} {
		if err := os.WriteFile(archive, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewTarCopier(false, "s3://bucket/", archive, manifest, 2, nil,
			offlineSessionWith(t, listingStub(1))); err == nil {
			t.Errorf("--tar-manifest %s: no error", manifest)
		}
		if data, err := os.ReadFile(archive); err != nil || string(data) != "keep" {
			t.Errorf("--tar-manifest %s: the archive is %q (%v), want it kept", manifest, data, err)
		}
	}
}

// A failed start removes a --tar-manifest file it made: here the archive's folder is missing.
func TestNewTarCopierFailedStartRemovesNewManifest(t *testing.T) {
	dir := t.TempDir()
	manifest := filepath.Join(dir, "m.jsonl")
	if _, err := NewTarCopier(false, "s3://bucket/", filepath.Join(dir, "missing", "a.tar"), manifest, 2, nil,
		offlineSessionWith(t, listingStub(1))); err == nil {
		t.Fatal("an archive in a missing folder: no error")
	}
	if _, err := os.Stat(manifest); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the manifest file made for a failed start is still there (%v)", err)
	}
}

// --tar - with stdout redirected to the --tar-manifest file is refused: the sidecar would overwrite the archive.
func TestNewTarCopierManifestIsStdout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.tar")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	saved := os.Stdout
	os.Stdout = f
	_, err = NewTarCopier(false, "s3://bucket/", "-", path, 2, nil, offlineSessionWith(t, listingStub(1)))
	os.Stdout = saved
	if err == nil || !strings.Contains(err.Error(), "different file") {
		t.Errorf("error %v, want the manifest refused as stdout's file", err)
	}
}

// --tar-manifest may be a pipe or a device such as /dev/null, which can't be truncated.
func TestNewTarCopierManifestToDevice(t *testing.T) {
	archive := filepath.Join(t.TempDir(), "a.tar")
	cp, err := NewTarCopier(false, "s3://bucket/", archive, os.DevNull, 2, nil, offlineSessionWith(t, listingStub(3)))
	if err != nil {
		t.Fatalf("--tar-manifest %s: %v", os.DevNull, err)
	}
	waitOrFail(t, func() { err = cp.copy() })
	if err != nil {
		t.Fatal(err)
	}
}

// A streamed object's bytes reach the reporter part by part, and done doesn't count them again.
func TestCopyS3ToTarStreamProgress(t *testing.T) {
	big := pattern(2*transferPartSize + 1000)
	rec := &recordingReporter{}
	cp, err := NewTarCopier(false, "s3://bucket/", filepath.Join(t.TempDir(), "a.tar"), "", 2, rec,
		offlineSessionWith(t, tarStub(map[string]tarObject{"big.bin": {body: big}}, 0)))
	if err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, func() { err = cp.copy() })
	if err != nil {
		t.Fatal(err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.progressed != int64(len(big)) {
		t.Errorf("progress reported %d bytes, want %d", rec.progressed, len(big))
	}
	if len(rec.events) != 1 || rec.events[0].reported != int64(len(big)) {
		t.Errorf("done events %+v: want one with reported %d, so the size isn't counted twice", rec.events, len(big))
	}
}
