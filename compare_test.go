package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func init() {
	wantFlags["compare"] = append([]string{"quiet q false", "concurrent c 30", "dest-profile  ", "checksum  false",
		"strict  false", "follow-symlinks  false", "merge-join  true", "parallel-listing  true"},
		selectFlagNames...)
}

// runCompareTest compares source with dest through stub, as compare does, with a text reporter (verbose: -v), and
// returns what it printed on stdout and stderr, and its error.
func runCompareTest(t *testing.T, source, dest string, stub httpClientFunc, verbose bool) (string, string, error) {
	t.Helper()
	return runCompareWith(t, source, dest, stub, verbose, compareSizeOnly, nil)
}

// runCompareWith is runCompareTest in mode (compareSizeOnly, or compareChecksum: --checksum), with the selection sf
// (nil for none).
func runCompareWith(t *testing.T, source, dest string, stub httpClientFunc, verbose bool, mode compareMode,
	sf *selectFlags) (string, string, error) {
	t.Helper()
	return runCompareStrict(t, source, dest, stub, verbose, mode, sf, false)
}

// runCompareStrict is runCompareWith, with --strict if strict.
func runCompareStrict(t *testing.T, source, dest string, stub httpClientFunc, verbose bool, mode compareMode,
	sf *selectFlags, strict bool) (string, string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	rep := newCompareReporter(&chattyReporter{}, &out, &errOut, verbose)
	var opts []copierOption
	if sf != nil {
		opts = append(opts, withSelection(sf))
	}
	sy, err := NewSync(false, source, dest, 4, rep, offlineSessionWith(t, stub), uploadTemplate(), "", false, opts...)
	if err != nil {
		t.Fatal(err)
	}
	sy.withCompare(mode)
	sy.strict = strict
	waitOrFail(t, func() { err = sy.compare() })
	return out.String(), errOut.String(), err
}

// wantLines fails the test unless out's lines, but the summary (the last), are want, in any order.
func wantLines(t *testing.T, out string, want ...string) {
	t.Helper()
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	got := lines[:len(lines)-1]
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("lines %q, want %q", got, want)
	}
}

// https://github.com/sethkor/s3kor/issues/189: S3 to S3, each key is the same or only on one side, nothing is copied
// or deleted, and the result is exit 1 (differencesFound) for the two differences.
func TestCompareS3ToS3(t *testing.T) {
	const when = "2020-01-01T00:00:00.000Z"
	stub := &bucketsStub{buckets: map[string][]stubObject{
		"src": {{"p/a", when}, {"p/b", when}},
		"dst": {{"m/a", when}, {"m/c", when}, {"other/d", when}},
	}}
	out, _, err := runCompareTest(t, "s3://src/p/", "s3://dst/m/", stub.client(), true)
	var df differencesFound
	if !errors.As(err, &df) || df.n != 2 || exitCode(err) != exitFailed {
		t.Fatalf("error %v, want 2 differences (exit 1)", err)
	}
	wantLines(t, out, "same: s3://src/p/a", "only in source: s3://src/p/b", "only in destination: s3://dst/m/c")
	if !strings.HasPrefix(lastLine(out), "Compared 3 keys in ") ||
		!strings.Contains(lastLine(out), ": 1 the same, 1 only in source (1 B), 1 only in destination (1 B)") {
		t.Errorf("summary %q", lastLine(out))
	}
	if len(stub.copied) != 0 || len(stub.deleted) != 0 {
		t.Errorf("copied %q, deleted %q; want nothing", stub.copied, stub.deleted)
	}
}

// Without -v a key that is the same is counted, not printed; two locations that match give no error (exit 0).
func TestCompareMatch(t *testing.T) {
	const when = "2020-01-01T00:00:00.000Z"
	stub := &bucketsStub{buckets: map[string][]stubObject{
		"src": {{"a", when}}, "dst": {{"a", "2000-01-01T00:00:00.000Z"}}, // older: sync would copy it, compare doesn't care
	}}
	out, _, err := runCompareTest(t, "s3://src/", "s3://dst/", stub.client(), false)
	if err != nil {
		t.Fatalf("error %v, want none: they match", err)
	}
	if strings.Count(out, "\n") != 1 || !strings.Contains(out, ": 1 the same") {
		t.Errorf("output %q, want only the summary, with 1 the same", out)
	}
}

// A local folder against a bucket: a file of another size differs, and each side's extra is reported.
func TestCompareUpload(t *testing.T) {
	src := t.TempDir()
	for name, size := range map[string]int{"same": 3, "resized": 4, filepath.Join("sub", "local-only"): 1} {
		path := filepath.Join(src, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	stub := sizedObjectsStub(map[string]int64{"same": 3, "resized": 5, "remote-only": 2})
	out, _, err := runCompareTest(t, src, "s3://bucket/", stub, false)
	if exitCode(err) != exitFailed {
		t.Fatalf("error %v, want exit 1", err)
	}
	wantLines(t, out,
		"differs: "+filepath.Join(src, "resized")+" and s3://bucket/resized (size 4, 5)",
		"only in source: "+filepath.Join(src, "sub", "local-only"),
		"only in destination: s3://bucket/remote-only")
}

// https://github.com/sethkor/s3kor/issues/146: what sync --delete keeps for a symbolic link in the local source,
// compare still reports as only in the destination, never as the same.
func TestCompareUploadLinkOnlyInDest(t *testing.T) {
	src, outside := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "f"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "f"), filepath.Join(src, "l")); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	out, _, err := runCompareTest(t, src, "s3://bucket/", sizedObjectsStub(map[string]int64{"l": 1}), false)
	if exitCode(err) != exitFailed {
		t.Fatalf("error %v, want exit 1", err)
	}
	wantLines(t, out, "only in destination: s3://bucket/l")
}

// A bucket against a local folder that isn't there: everything is only in the source, and the folder isn't made.
func TestCompareDownloadNoFolder(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "missing")
	out, _, err := runCompareTest(t, "s3://bucket/", dest,
		sizedObjectsStub(map[string]int64{"a": 1, "b/c": 2, "dir/": 0}), false)
	if exitCode(err) != exitFailed {
		t.Fatalf("error %v, want exit 1", err)
	}
	wantLines(t, out, "only in source: s3://bucket/a", "only in source: s3://bucket/b/c",
		"only in source: s3://bucket/dir/") // a folder marker whose folder isn't there
	if exists(dest) {
		t.Error("compare made the destination folder")
	}
}

// A bucket against a local folder: a file of another size differs and one the bucket hasn't is only there.
func TestCompareDownload(t *testing.T) {
	dest := t.TempDir()
	for name, size := range map[string]int{"a": 1, "b": 5, "extra": 1} {
		if err := os.WriteFile(filepath.Join(dest, name), make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dest, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	out, _, err := runCompareTest(t, "s3://bucket/", dest,
		sizedObjectsStub(map[string]int64{"a": 1, "b": 2, "dir/": 0, "gone/": 0}), true)
	if exitCode(err) != exitFailed {
		t.Fatalf("error %v, want exit 1", err)
	}
	wantLines(t, out, "same: s3://bucket/a", "same: s3://bucket/dir/", "only in source: s3://bucket/gone/",
		"differs: s3://bucket/b and "+filepath.Join(dest, "b")+" (size 2, 5)",
		"only in destination: "+filepath.Join(dest, "extra"))
}

// A listing that fails part way is a failure (exit 2), and nothing is reported as only in the destination, since the
// source wasn't all listed.
func TestCompareListingFails(t *testing.T) {
	const when = "2020-01-01T00:00:00.000Z"
	stub := &bucketsStub{failPage2: "src", buckets: map[string][]stubObject{
		"src": {{"a", when}, {"b", when}}, "dst": {{"a", when}, {"b", when}},
	}}
	out, errOut, err := runCompareTest(t, "s3://src/", "s3://dst/", stub.client(), false)
	if exitCode(err) != exitUsage {
		t.Fatalf("error %v, want exit 2", err)
	}
	if strings.Contains(out, "only in destination") || !strings.Contains(errOut, "isn't reported") {
		t.Errorf("stdout %q, stderr %q; want no destination-only lines, and a note saying so", out, errOut)
	}
}

// A local source must be a folder: a file is refused (exit 2) before anything is listed.
func TestCompareLocalSourceNotFolder(t *testing.T) {
	file := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err := runCompareTest(t, file, "s3://bucket/", sizedObjectsStub(nil), false)
	if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "not a folder") {
		t.Errorf("error %v, want a setup error: not a folder", err)
	}
}

// --exclude leaves keys out on both sides: an excluded source key isn't reported, nor is the destination key it
// would be copied to, so they match.
func TestCompareExclude(t *testing.T) {
	const when = "2020-01-01T00:00:00.000Z"
	stub := &bucketsStub{buckets: map[string][]stubObject{
		"src": {{"p/a", when}, {"p/x.tmp", when}},
		"dst": {{"m/a", when}, {"m/y.tmp", when}},
	}}
	sf := &selectFlags{rules: []filterRule{{pattern: "*.tmp", glob: mustGlob(t, "*.tmp", true)}}}
	out, _, err := runCompareWith(t, "s3://src/p/", "s3://dst/m/", stub.client(), true, compareSizeOnly, sf)
	if err != nil {
		t.Fatalf("error %v, want none: the .tmp keys are excluded\n%s", err, out)
	}
	wantLines(t, out, "same: s3://src/p/a")
}

// checksumStub serves the buckets src and dst (virtual-hosted), each with the 3-byte keys a and b, and a HeadObject
// of each with an MD5 ETag: a's differ between the buckets, b's are the same.
func checksumStub() httpClientFunc {
	etags := map[string]string{
		"src/a": "11111111111111111111111111111111", "dst/a": "22222222222222222222222222222222",
		"src/b": "33333333333333333333333333333333", "dst/b": "33333333333333333333333333333333",
	}
	return func(r *http.Request) (*http.Response, error) {
		bucket, _, _ := strings.Cut(r.URL.Host, ".")
		if r.URL.Query().Get("list-type") == "2" {
			return okResponse(`<ListBucketResult><Name>` + bucket + `</Name><IsTruncated>false</IsTruncated>` +
				`<Contents><Key>a</Key><Size>3</Size></Contents><Contents><Key>b</Key><Size>3</Size></Contents>` +
				`<KeyCount>2</KeyCount></ListBucketResult>`), nil
		}
		etag, ok := etags[bucket+r.URL.Path]
		if r.Method != http.MethodHead || !ok {
			return nil, fmt.Errorf("unexpected %s %s", r.Method, r.URL)
		}
		h := http.Header{}
		h.Set("ETag", `"`+etag+`"`)
		h.Set("Content-Length", "3")
		return &http.Response{StatusCode: http.StatusOK, Header: h, Body: http.NoBody, ContentLength: 3, Request: r}, nil
	}
}

// --checksum: of two same-sized pairs, the one whose content differs is reported as differing (content), the other
// as the same; without it both are the same.
func TestCompareChecksum(t *testing.T) {
	out, errOut, err := runCompareWith(t, "s3://src/", "s3://dst/", checksumStub(), true, compareChecksum, nil)
	if exitCode(err) != exitFailed {
		t.Fatalf("error %v, want exit 1\nstderr: %s", err, errOut)
	}
	if strings.Contains(errOut, "--checksum:") {
		t.Errorf("fell back: %s", errOut)
	}
	wantLines(t, out, "differs: s3://src/a and s3://dst/a (content)", "same: s3://src/b")

	out, _, err = runCompareWith(t, "s3://src/", "s3://dst/", checksumStub(), true, compareSizeOnly, nil)
	if err != nil {
		t.Fatalf("without --checksum: error %v, want none", err)
	}
	wantLines(t, out, "same: s3://src/a", "same: s3://src/b")
}

// --checksum: a HeadObject that fails is a failure (exit 2), not a pair counted as the same.
func TestCompareChecksumHeadFails(t *testing.T) {
	stub := checksumStub()
	failing := func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodHead && strings.HasPrefix(r.URL.Host, "dst.") && r.URL.Path == "/a" {
			body := s3Error("AccessDenied")
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{},
				Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)), Request: r}, nil
		}
		return stub(r)
	}
	out, _, err := runCompareWith(t, "s3://src/", "s3://dst/", failing, true, compareChecksum, nil)
	if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "s3://src/a can't be compared") {
		t.Fatalf("error %v, want exit 2 naming s3://src/a", err)
	}
	if strings.Contains(out, "src/a") {
		t.Errorf("a reported %q, want it only as a failure", out)
	}
}

// kmsStub is checksumStub with the key c only in dst, and dst's b an SSE-KMS object, whose ETag isn't an MD5: the
// pair b can't be compared by content.
func kmsStub() httpClientFunc {
	stub := checksumStub()
	return func(r *http.Request) (*http.Response, error) {
		bucket, _, _ := strings.Cut(r.URL.Host, ".")
		if bucket == "dst" && r.URL.Query().Get("list-type") == "2" {
			return okResponse(`<ListBucketResult><Name>dst</Name><IsTruncated>false</IsTruncated>` +
				`<Contents><Key>a</Key><Size>3</Size></Contents><Contents><Key>b</Key><Size>3</Size></Contents>` +
				`<Contents><Key>c</Key><Size>3</Size></Contents><KeyCount>3</KeyCount></ListBucketResult>`), nil
		}
		resp, err := stub(r)
		if err == nil && bucket == "dst" && r.URL.Path == "/b" {
			resp.Header.Set("X-Amz-Server-Side-Encryption", "aws:kms")
		}
		return resp, err
	}
}

// https://github.com/sethkor/s3kor/issues/219: --checksum calls a same-sized pair it can't compare by content (b,
// SSE-KMS) the same, with a warning; with --strict it is a failure naming it (exit 2), not reported as the same, and
// the rest is still reported, what only the destination has included.
func TestCompareChecksumStrict(t *testing.T) {
	out, errOut, err := runCompareWith(t, "s3://src/", "s3://dst/", kmsStub(), true, compareChecksum, nil)
	if exitCode(err) != exitFailed {
		t.Fatalf("without --strict: error %v, want exit 1", err)
	}
	if !strings.Contains(errOut, "s3://src/b can't be compared by content") {
		t.Errorf("without --strict: stderr %q, want the fallback warning naming s3://src/b", errOut)
	}
	wantLines(t, out, "differs: s3://src/a and s3://dst/a (content)", "same: s3://src/b",
		"only in destination: s3://dst/c")

	out, errOut, err = runCompareStrict(t, "s3://src/", "s3://dst/", kmsStub(), true, compareChecksum, nil, true)
	if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "--strict: s3://src/b can't be compared by content") {
		t.Fatalf("--strict: error %v, want exit 2 naming s3://src/b", err)
	}
	if strings.Contains(errOut, "instead") || strings.Contains(errOut, "isn't reported") {
		t.Errorf("--strict: stderr %q, want no fallback warning and no note on the destination", errOut)
	}
	wantLines(t, out, "differs: s3://src/a and s3://dst/a (content)", "only in destination: s3://dst/c")
}

// --strict without --checksum is refused: pairs are compared by size alone, so it would have nothing to do.
func TestCheckStrict(t *testing.T) {
	if err := checkStrict(true, false); err == nil || !strings.Contains(err.Error(), "--strict needs --checksum") {
		t.Errorf("--strict alone: %v, want it refused", err)
	}
	for _, checksum := range []bool{true, false} {
		if err := checkStrict(false, checksum); err != nil {
			t.Errorf("no --strict, --checksum %v: %v, want nil", checksum, err)
		}
	}
	if err := checkStrict(true, true); err != nil {
		t.Errorf("--strict --checksum: %v, want nil", err)
	}
}

// https://github.com/sethkor/s3kor/issues/219: S3 to a local folder, a key a download refuses (localPath: it would
// land outside the folder; namesFile: it doesn't end in a file name) is a failure, exit 2, as sync reports it, not a
// key only in the source.
func TestCompareDownloadRefusedKey(t *testing.T) {
	dest := t.TempDir()
	if err := os.WriteFile(filepath.Join(dest, "a"), make([]byte, 1), 0o600); err != nil {
		t.Fatal(err)
	}
	out, _, err := runCompareTest(t, "s3://bucket/", dest,
		sizedObjectsStub(map[string]int64{"a": 1, "../x": 2, "../": 0, "b/..": 3}), true)
	if exitCode(err) != exitUsage ||
		!strings.Contains(err.Error(), "s3://bucket/../x: can't be compared, its key would put it outside") ||
		!strings.Contains(err.Error(), "s3://bucket/b/..: can't be compared, its key doesn't end in a file name") {
		t.Fatalf("error %v, want exit 2: keys outside the folder, and b/.. not ending in a file name, each by its URI",
			err)
	}
	if strings.Contains(out, "only in source") {
		t.Errorf("stdout %q, want the refused keys only as failures", out)
	}
	wantLines(t, out, "same: s3://bucket/a")
}

// differencesFound exits 1 and prints nothing more: compare has listed the differences.
func TestDifferencesFoundExit(t *testing.T) {
	var buf bytes.Buffer
	if code := reportError(&buf, differencesFound{3}, true); code != exitFailed || buf.Len() != 0 {
		t.Errorf("exit %d, stderr %q; want 1 and nothing", code, buf.String())
	}
}

// --output=json: a record per difference (and with -v per key that is the same), then compare's summary.
func TestCompareReporterJSON(t *testing.T) {
	for _, verbose := range []bool{false, true} {
		var out bytes.Buffer
		base := newReporter(outputJSON, &out, &bytes.Buffer{}, false)
		c := newCompareReporter(base, nil, nil, verbose)
		c.start(layoutCount)
		c.done(objectEvent{op: opSame, src: "s3://a/x", dst: "s3://b/x", bytes: 4})
		c.done(objectEvent{op: opDiffers, src: "s3://a/y", dst: "s3://b/y", bytes: 2, dstBytes: 3})
		c.done(objectEvent{op: opOnlyDest, dst: "s3://b/z", bytes: 5})
		c.finish()

		var recs []jsonRecord
		dec := json.NewDecoder(&out)
		for dec.More() {
			var r jsonRecord
			if err := dec.Decode(&r); err != nil {
				t.Fatal(err)
			}
			recs = append(recs, r)
		}
		wantOps := []string{"differs", "only_dest", "summary"}
		if verbose {
			wantOps = append([]string{"same"}, wantOps...)
		}
		var ops []string
		for _, r := range recs {
			ops = append(ops, r.Op)
		}
		if !slices.Equal(ops, wantOps) {
			t.Fatalf("verbose %v: ops %q, want %q", verbose, ops, wantOps)
		}
		d := recs[len(recs)-3]
		if *d.Size != 2 || d.DstSize == nil || *d.DstSize != 3 {
			t.Errorf("differs record %+v, want size 2, dst_size 3", d)
		}
		s := recs[len(recs)-1]
		if *s.Objects != 3 || s.Bytes == nil || *s.Bytes != 11 || s.Skipped == nil || *s.Skipped != 0 || *s.Same != 1 || *s.Differs != 1 || *s.OnlySource != 0 || *s.OnlyDest != 1 ||
			*s.OnlyDestBytes != 5 || *s.Failed != 0 || s.Seconds == nil {
			t.Errorf("summary %+v", s)
		}
	}
}

// -q: nothing printed, the counts still kept for the exit code.
func TestCompareReporterSilent(t *testing.T) {
	c := newCompareReporter(silentReporter{}, os.Stdout, io.Discard, true)
	if c.out != nil || c.errOut == nil {
		t.Fatal("silent compare prints on stdout, or has no stderr for its notes")
	}
	c.start(layoutCount)
	c.done(objectEvent{op: opOnlySource, src: "s3://a/x"})
	c.note("a note")
	c.finish()
	if c.differences() != 1 {
		t.Errorf("%d differences, want 1", c.differences())
	}
}

// lastLine is out's last line.
func lastLine(out string) string {
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	return lines[len(lines)-1]
}

// Output that can't be written is a failure (exit 2), whether the two sides match or differ: exit 1 would say they differ,
// and hide that the list is short.
func TestCompareWriteFails(t *testing.T) {
	const when = "2020-01-01T00:00:00.000Z"
	for _, tc := range []struct {
		name string
		dest []stubObject
	}{
		{"the same", []stubObject{{"a", when}}},
		{"different", []stubObject{{"b", when}}},
	} {
		for _, asJSON := range []bool{false, true} {
			stub := &bucketsStub{buckets: map[string][]stubObject{"src": {{"a", when}}, "dst": tc.dest}}
			var base reporter = &chattyReporter{}
			if asJSON {
				base = newReporter(outputJSON, &fullDisk{}, io.Discard, false)
			}
			rep := newCompareReporter(base, &fullDisk{}, io.Discard, false)
			sy, err := NewSync(false, "s3://src/", "s3://dst/", 4, rep, offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
			if err != nil {
				t.Fatal(err)
			}
			sy.withCompare(compareSizeOnly)
			waitOrFail(t, func() { err = sy.compare() })
			if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "disk full") {
				t.Errorf("%s, json %v: error %v, exit %d; want the write's, exit 2", tc.name, asJSON, err, exitCode(err))
			}
		}
	}
}
