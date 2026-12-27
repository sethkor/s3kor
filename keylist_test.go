package main

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
)

// keyListFlagNames are the flags of keyListFlagsFor, for TestFlagsUnchanged.
var keyListFlagNames = []string{"files-from  ", "from0  "}

// listedS3 is an S3 for the --files-from tests: objects by "bucket/key" (bucket names of one letter, so the SDK
// addresses them path-style), that HEAD, GET, PUT, CopyObject, DeleteObject and DeleteObjects act on. It fails a
// listing, which --files-from never asks for.
type listedS3 struct {
	mu      sync.Mutex
	objects map[string]string
	refused map[string]bool // keys that DeleteObjects refuses (AccessDenied)
	batches [][]string      // each DeleteObjects' keys
	pinned  []string        // each CopyObject's x-amz-copy-source-if-match
	listed  bool            // a listing was asked for
	fake    *fakeS3
}

func newListedS3(objects ...string) *listedS3 {
	s := &listedS3{objects: map[string]string{}, refused: map[string]bool{}}
	for _, o := range objects {
		s.objects[o] = "body of " + o
	}
	s.fake = &fakeS3{answer: s.answer}
	return s
}

func (s *listedS3) answer(r *http.Request) (int, http.Header, string) {
	name, _ := url.PathUnescape(strings.TrimPrefix(r.URL.EscapedPath(), "/"))
	q := r.URL.Query()
	var sent []byte
	if r.Body != nil {
		sent, _ = io.ReadAll(r.Body)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	body, there := s.objects[name]
	h := http.Header{"Content-Length": {strconv.Itoa(len(body))}, "Etag": {`"e"`},
		"Last-Modified": {"Mon, 01 Dec 2025 00:00:00 GMT"}}
	switch {
	case q.Get("list-type") == "2" || q.Has("versions"):
		s.listed = true
		return 403, nil, s3Error("AccessDenied")
	case r.Method == http.MethodPost && q.Has("delete"):
		bucket := strings.TrimSuffix(name, "/")
		var in struct {
			Object []struct{ Key string }
		}
		if err := xml.Unmarshal(sent, &in); err != nil {
			return 400, nil, s3Error("MalformedXML")
		}
		var batch []string
		out := "<DeleteResult>"
		for _, o := range in.Object {
			batch = append(batch, o.Key)
			if s.refused[o.Key] {
				out += "<Error><Key>" + o.Key + "</Key><Code>AccessDenied</Code><Message>no</Message></Error>"
				continue
			}
			delete(s.objects, bucket+"/"+o.Key)
		}
		s.batches = append(s.batches, batch)
		return 200, nil, out + "</DeleteResult>"
	case r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "":
		from, _ := url.QueryUnescape(r.Header.Get("X-Amz-Copy-Source"))
		s.objects[name] = s.objects[from]
		s.pinned = append(s.pinned, r.Header.Get("X-Amz-Copy-Source-If-Match"))
		return 200, nil, `<CopyObjectResult><ETag>"e"</ETag></CopyObjectResult>`
	case r.Method == http.MethodPut:
		size := len(sent)
		if n, err := strconv.Atoi(r.Header.Get("X-Amz-Decoded-Content-Length")); err == nil {
			size = n // the body is in chunks, with a checksum after them
		}
		s.objects[name] = strings.Repeat("x", size)
		return 200, http.Header{"Etag": {`"e"`}}, ""
	case r.Method == http.MethodDelete:
		delete(s.objects, name)
		return 204, nil, ""
	case !there:
		return 404, nil, ""
	case r.Method == http.MethodHead:
		return 200, h, ""
	}
	return 200, h, body
}

// names are the objects there now, sorted.
func (s *listedS3) names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.objects))
	for n := range s.objects {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// deleted are the keys DeleteObjects was sent, sorted.
func (s *listedS3) deleted() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	all := slices.Concat(s.batches...)
	slices.Sort(all)
	return all
}

// runListed parses args as main does and runs the command against stub, reporting to rep, with list as its stdin.
func runListed(t *testing.T, stub *fakeS3, rep reporter, list io.Reader, args ...string) error {
	t.Helper()
	raw, stdin := cpRawArgs, listStdin
	strs := map[*string]string{}
	for _, p := range []*string{cpSource, cpDestination, cpTar, mvSource, mvDestination, rmPath, rmVersionID,
		cpVersionID, restorePath, restoreVersionID, restoreTier} {
		strs[p] = *p
	}
	bools := map[*bool]bool{}
	for _, p := range []*bool{cpRecursive, mvRecursive, cpFollowSymlinks, mvFollowSymlinks, rmRecursive, rmAllVersions,
		rmMultiParts, rmMultiPartOnly, restoreRecursive, restoreYes, restoreStatus, pDryRun} {
		bools[p] = *p
	}
	clearLists := func() {
		for _, f := range []*keyListFlags{cpKeyList, mvKeyList, rmKeyList, restoreKeyList} {
			*f = keyListFlags{} // kingpin doesn't reset a flag without a default
		}
	}
	defer func() {
		cpRawArgs, listStdin = raw, stdin
		for p, v := range strs {
			*p = v
		}
		for p, v := range bools {
			*p = v
		}
		clearLists()
	}()
	clearLists()
	*rmVersionID, *cpVersionID, *restoreVersionID, *cpTar = "", "", "", ""
	cpRawArgs, listStdin = func() []string { return args }, list
	command, err := app.Parse(args)
	if err != nil {
		return asSetupError(err)
	}
	waitOrFail(t, func() { err = commands[command].run(offlineSessionWith(t, stub), rep) })
	return err
}

// writeList writes a list to a file and returns its name.
func writeList(t *testing.T, list string) string {
	t.Helper()
	name := filepath.Join(t.TempDir(), "keys")
	if err := os.WriteFile(name, []byte(list), 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}

// What a list's bytes name: a key per line, or between NULs with --from0.
func TestKeyListNext(t *testing.T) {
	long := strings.Repeat("k", maxListedItem+1)
	for _, tc := range []struct {
		name, list string
		nul        bool
		want       []string
		wantErr    string
	}{
		{name: "lines", list: "a\ndir/b c\n", want: []string{"a", "dir/b c"}},
		{name: "no newline at the end", list: "a\nb", want: []string{"a", "b"}},
		{name: "empty"},
		{name: "blank lines only", list: "\n\n  \n\t\r\n\r\n"},
		{name: "blank lines between", list: "\na\n\nb\n\n", want: []string{"a", "b"}},
		{name: "CRLF", list: "a\r\nb\r\nc\r", want: []string{"a", "b", "c"}},
		{name: "one CR is the line end's, another the key's", list: "a\r\r\n", want: []string{"a\r"}},
		{name: "spaces kept", list: " a \n\u3000\n", want: []string{" a ", "\u3000"}},
		{name: "a byte order mark", list: "\uFEFFa\n\uFEFFb\n", want: []string{"a", "\uFEFFb"}},
		{name: "not a pattern, a comment or a quote", list: "a*?\n#b\n\"c\"\n", want: []string{"a*?", "#b", `"c"`}},
		{name: "twice", list: "a\na\n", want: []string{"a", "a"}},
		{name: "NULs", list: "a\nb\x00c\r\x00\x00 \x00d", nul: true, want: []string{"a\nb", "c\r", " ", "d"}},
		{name: "only NULs", list: "\x00\x00", nul: true},
		{name: "NULs without --from0", list: "a\x00b\x00", wantErr: "line 1 has a NUL in it"},
		{name: "UTF-16", list: "\xff\xfea\x00\n\x00", wantErr: "save it as UTF-8"},
		{name: "too long", list: "a\n" + long, want: []string{"a"}, wantErr: "line 2 is longer than any key"},
		{name: "lines with --from0", list: strings.Repeat("key\n", maxListedItem), nul: true,
			wantErr: "item 1 is longer than any key (--from0 is for"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []string
			err := newKeyList("keys", strings.NewReader(tc.list), tc.nul).each(func(item string) { got = append(got, item) })
			if !slices.Equal(got, tc.want) {
				t.Errorf("items %q, want %q", got, tc.want)
			}
			if tc.wantErr == "" && err != nil || tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Errorf("error %v, want %q", err, tc.wantErr)
			}
		})
	}
}

// readsOnce fails the test if it's read again after its end, where a terminal would wait for another line.
type readsOnce struct {
	t     *testing.T
	r     io.Reader
	ended bool
}

func (r *readsOnce) Read(p []byte) (int, error) {
	if r.ended {
		r.t.Error("the list was read again after its end")
	}
	n, err := r.r.Read(p)
	r.ended = err == io.EOF
	return n, err
}

// A list isn't read past its end, and an item that a read error cuts short isn't given: it could be another key.
func TestKeyListEnds(t *testing.T) {
	l := newKeyList(stdio, &readsOnce{t: t, r: strings.NewReader("a\nb")}, false)
	for _, want := range []string{"a", "b", "", ""} {
		if got, ok, err := l.next(); got != want || ok != (want != "") || err != nil {
			t.Errorf("next: %q, %v, %v; want %q", got, ok, err, want)
		}
	}
	var got []string
	err := newKeyList("keys", &errReader{bytes.NewReader([]byte("a\nlogs/20")), errors.New("disk gone")}, false).
		each(func(item string) { got = append(got, item) })
	if !slices.Equal(got, []string{"a"}) || err == nil || !strings.Contains(err.Error(), "disk gone") {
		t.Errorf("a failed read: %q, %v; want a, and the error", got, err)
	}
}

// Every command's --files-from: - is stdin, and an empty name (an unset variable) is refused rather than read as no
// flag, which would make rm delete the source.
func TestFilesFromValue(t *testing.T) {
	for _, tc := range []struct {
		cmd  []string
		list *keyListFlags
	}{
		{[]string{"cp", "s3://b/", "s3://c/"}, cpKeyList},
		{[]string{"mv", "s3://b/", "s3://c/"}, mvKeyList},
		{[]string{"rm", "s3://b/k"}, rmKeyList},
		{[]string{"restore", "--yes", "--days", "1", "s3://b/k"}, restoreKeyList},
	} {
		for _, empty := range [][]string{{"--files-from", ""}, {"--files-from="}} {
			stub := newListedS3("b/k")
			err := runListed(t, stub.fake, nil, strings.NewReader("k\n"), append(slices.Clone(tc.cmd), empty...)...)
			if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "it was given empty") || len(stub.fake.calls) != 0 {
				t.Errorf("%s %q: %v, requests %q; want refused before any", tc.cmd[0], empty, err, stub.fake.calls)
			}
		}
		raw := cpRawArgs
		for _, dash := range [][]string{{"--files-from", "-"}, {"--files-from=-"}} {
			args := append(slices.Clone(tc.cmd), dash...)
			cpRawArgs = func() []string { return args }
			*tc.list = keyListFlags{}
			v := keyListFile{&tc.list.file}
			if err := v.Set(strings.TrimPrefix(dash[len(dash)-1], "--files-from=")); err != nil || tc.list.file != stdio {
				t.Errorf("%s %q: %q, %v; want -", tc.cmd[0], dash, tc.list.file, err)
			}
			*tc.list = keyListFlags{}
			if err := v.Set(""); len(dash) == 2 && (err != nil || tc.list.file != stdio) { // as kingpin gives a bare -
				t.Errorf("%s %q as an empty value: %q, %v; want -", tc.cmd[0], dash, tc.list.file, err)
			}
		}
		cpRawArgs = raw
		*tc.list = keyListFlags{}
	}
}

// What a list can't be combined with is refused (exit 2) before any request.
func TestFilesFromRefusals(t *testing.T) {
	dir := t.TempDir()
	keys := writeList(t, "k\n")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"rm", "--from0", "s3://b/k"}, "it needs --files-from"},
		{[]string{"rm", "-r", "--files-from", keys, "s3://b/"}, "can't be used with -r"},
		{[]string{"cp", "-r", "--files-from", keys, "s3://b/", dir}, "can't be used with -r"},
		{[]string{"mv", "-r", "--files-from", keys, "s3://b/", dir}, "can't be used with -r"},
		{[]string{"restore", "-r", "--yes", "--files-from", keys, "s3://b/"}, "can't be used with -r"},
		{[]string{"rm", "--files-from", keys, "s3://b/p"}, "end it in / (s3://b/p/)"},
		{[]string{"cp", "--files-from", keys, "s3://b/p", dir}, "end it in /"},
		{[]string{"rm", "--files-from", keys, "s3://b/*/"}, "can't have wildcards"},
		{[]string{"rm", "--files-from", keys, "--all-versions", "s3://b/"}, "with --all-versions"},
		{[]string{"rm", "--files-from", keys, "--version-id", "v", "s3://b/"}, "with --version-id"},
		{[]string{"rm", "--files-from", keys, "--multi-part", "s3://b/"}, "with --multi-part"},
		{[]string{"rm", "--files-from", keys, "--multi-part-only", "s3://b/"}, "with --multi-part-only"},
		{[]string{"cp", "--files-from", keys, "--version-id", "v", "s3://b/", dir}, "with --version-id"},
		{[]string{"cp", "-r", "--files-from", keys, "--tar", "x.tar", "s3://b/"}, "with --tar"},
		{[]string{"cp", "--files-from", "-", "-", "s3://b/k"}, "one stream"},
		{[]string{"cp", "--files-from", keys, "s3://b/k", "-"}, "one stream"},
		{[]string{"restore", "--files-from", "-", "s3://b/"}, "give --yes"},
		{[]string{"restore", "--yes", "--files-from", keys, "--version-id", "v", "s3://b/"}, "with --version-id"},
		{[]string{"rm", "--files-from", keys, dir}, "rm deletes S3 objects"},
		{[]string{"cp", "--files-from", keys, keys, "s3://b/"}, "the source is the folder"},
		{[]string{"rm", "--files-from", dir, "s3://b/"}, "it is a folder, not a list"},
		{[]string{"rm", "--files-from", filepath.Join(dir, "none"), "s3://b/"}, "--files-from: open"},
	} {
		stub := newListedS3("b/k")
		err := runListed(t, stub.fake, nil, strings.NewReader("k\n"), tc.args...)
		if exitCode(err) != exitUsage || !strings.Contains(err.Error(), tc.want) || len(stub.fake.calls) != 0 {
			t.Errorf("%q: %v (exit %d), requests %q; want %q, exit 2, and none", tc.args, err, exitCode(err),
				stub.fake.calls, tc.want)
		}
	}
	// The filters, which are flags' own values.
	f := &keyListFlags{file: keys}
	for name, sf := range map[string]*selectFlags{
		"--exclude":     {rules: []filterRule{{pattern: "x", glob: mustGlob(t, "x", true)}}},
		"--start-after": {keys: keyRange{startAfter: "a"}},
		"--min-size":    {attrs: attrFilter{hasMin: true, minSize: 1}},
	} {
		if _, err := f.open("s3://b/", false, false, sf); err == nil || !strings.Contains(err.Error(), "leave the others out of the list") {
			t.Errorf("%s: %v, want refused", name, err)
		}
	}
	// --raw is for a source whose name has a * in it.
	if l, err := f.open("s3://b/a*/", false, false, &selectFlags{raw: true}); err != nil || l == nil {
		t.Errorf("--raw: %v, %v", l, err)
	} else {
		l.close()
	}
}

// An empty list, or one of blank lines, does nothing, whatever the command: no request, no folder made, exit 0.
func TestFilesFromEmpty(t *testing.T) {
	local := t.TempDir()
	if err := os.WriteFile(filepath.Join(local, "x"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "new")
	for _, list := range []string{"", "\n", "\r\n \n\n"} {
		for _, args := range [][]string{
			{"rm", "s3://b/"}, {"rm", "s3://b"}, {"rm", "s3://b/p/"}, {"rm", "--from0", "s3://b/p/"},
			{"cp", "s3://b/", dest}, {"cp", "s3://b/", "s3://c/"}, {"cp", local, "s3://b/up"},
			{"mv", "s3://b/", dest}, {"mv", "s3://b/", "s3://c/"}, {"mv", local, "s3://b/up"},
			{"restore", "--yes", "s3://b/"},
		} {
			if slices.Contains(args, "--from0") && list != "" {
				continue // every byte counts then
			}
			stub, rec := newListedS3("b/p/a", "b/p/", "b/a"), &recordingReporter{}
			err := runListed(t, stub.fake, rec, strings.NewReader(list), append(slices.Clone(args), "--files-from", "-")...)
			if err != nil || len(stub.fake.calls) != 0 || len(rec.events) != 0 || len(rec.failures) != 0 || rec.objects != 0 {
				t.Errorf("%q with the list %q: %v, requests %q, events %v; want nothing done", args, list, err,
					stub.fake.calls, rec.events)
			}
		}
	}
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Errorf("%s was made: %v", dest, err)
	}
	if _, err := os.Stat(filepath.Join(local, "x")); err != nil {
		t.Errorf("the local file: %v", err)
	}
}

// rm deletes exactly the listed keys, as they are written, and lists nothing.
func TestRmFilesFrom(t *testing.T) {
	stub := newListedS3("b/p/a*", "b/p/ab", "b/p/dir/", "b/p/dir/x", "b/p/one\ntwo", "b/a*", "b/p/r\r")
	rec := &recordingReporter{}
	// dir/ is the folder marker, never what is under it.
	err := runListed(t, stub.fake, rec, nil, "rm", "--files-from", writeList(t, "a*\x00dir/\x00one\ntwo\x00r\r\x00gone\x00a*\x00"),
		"--from0", "s3://b/p/")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := stub.deleted(), []string{"p/a*", "p/dir/", "p/gone", "p/one\ntwo", "p/r\r"}; !slices.Equal(got, want) {
		t.Errorf("deleted %q, want %q", got, want)
	}
	if got, want := stub.names(), []string{"b/a*", "b/p/ab", "b/p/dir/x"}; !slices.Equal(got, want) {
		t.Errorf("left %q, want %q", got, want)
	}
	if stub.listed || len(stub.fake.calls) != 1 {
		t.Errorf("requests %q, want one DeleteObjects", stub.fake.calls)
	}
	// The key that wasn't there counts as deleted, and a note says so.
	if len(rec.events) != 5 || len(rec.notes) != 1 || !strings.Contains(rec.notes[0], "isn't there counts as deleted too") {
		t.Errorf("%d events, notes %q; want 5, and the note", len(rec.events), rec.notes)
	}
}

// A long list goes in batches of 1,000.
func TestRmFilesFromBatches(t *testing.T) {
	var list strings.Builder
	for i := range 2*deleteBatchSize + 1 {
		fmt.Fprintf(&list, "k%d\n", i)
	}
	stub := newListedS3()
	if err := runListed(t, stub.fake, nil, strings.NewReader(list.String()), "rm", "--files-from", "-", "s3://b"); err != nil {
		t.Fatal(err)
	}
	var sizes []int
	for _, b := range stub.batches {
		sizes = append(sizes, len(b))
	}
	slices.Sort(sizes)
	if !slices.Equal(sizes, []int{1, deleteBatchSize, deleteBatchSize}) {
		t.Errorf("batches of %v", sizes)
	}
	if got := slices.Compact(stub.deleted()); len(got) != 2*deleteBatchSize+1 {
		t.Errorf("%d keys deleted, want each of %d", len(got), 2*deleteBatchSize+1)
	}
}

// A key that S3 refuses, or that no S3 key can be, fails on its own, and the others are deleted (bell\x07 not in the DeleteObjects).
func TestRmFilesFromFailures(t *testing.T) {
	stub := newListedS3("b/a", "b/c", "b/locked")
	stub.refused["locked"] = true
	rec := &recordingReporter{}
	err := runListed(t, stub.fake, rec, strings.NewReader("a\nlocked\nbell\x07\nlatin\xe9\n"+strings.Repeat("k", maxKeyLength+1)+"\nc\n"),
		"rm", "--files-from", "-", "s3://b/")
	if exitCode(err) != exitFailed || failureCount(err) != 3 {
		t.Errorf("exit %d, %v; want 1, with 3 failures", exitCode(err), err)
	}
	if got, want := stub.deleted(), []string{"a", "c", "locked"}; !slices.Equal(got, want) {
		t.Errorf("sent %q, want %q", got, want)
	}
	if len(rec.events) != 3 || len(rec.failures) != 3 {
		t.Errorf("events %v, failures %v; want 3 and 3", rec.events, rec.failures)
	}
	for _, f := range rec.failures {
		if src, _, _ := failedObject(f); !strings.HasPrefix(src, "s3://b/") {
			t.Errorf("%v: src %q, want the key's URI", f, src)
		}
	}
}

// When the list can't be read to its end, rm fails, and deletes nothing of the batch it was reading: not the key cut
// short, above all.
func TestRmFilesFromReadError(t *testing.T) {
	var list bytes.Buffer
	for i := range deleteBatchSize {
		fmt.Fprintf(&list, "k%04d\n", i)
	}
	list.WriteString("next\nlogs/20")
	stub, rec := newListedS3("b/next", "b/logs/20"), &recordingReporter{}
	err := runListed(t, stub.fake, rec, &errReader{bytes.NewReader(list.Bytes()), errors.New("disk gone")},
		"rm", "--files-from", "-", "s3://b/")
	if exitCode(err) != exitFailed || failureCount(err) != 1 || !strings.Contains(err.Error(), "disk gone") {
		t.Errorf("exit %d, %v; want 1 and the read error", exitCode(err), err)
	}
	if got := stub.deleted(); len(got) != deleteBatchSize || got[0] != "k0000" {
		t.Errorf("%d keys deleted, want the first batch's", len(got))
	}
	if got := stub.names(); !slices.Equal(got, []string{"b/logs/20", "b/next"}) {
		t.Errorf("left %q", got)
	}
	if len(rec.failures) != 1 || rec.finished != 1 {
		t.Errorf("failures %v, finished %d times", rec.failures, rec.finished)
	}
}

func TestRmFilesFromDryRun(t *testing.T) {
	stub, rec := newListedS3("b/a"), &recordingReporter{}
	err := runListed(t, stub.fake, rec, strings.NewReader("a\nb\n"), "--dry-run", "rm", "--files-from", "-", "s3://b/")
	if err != nil || len(stub.fake.calls) != 0 || len(rec.events) != 2 || !rec.events[0].dryRun {
		t.Errorf("%v, requests %q, events %v; want none and two dry-run events", err, stub.fake.calls, rec.events)
	}
	if len(rec.notes) != 1 || !strings.Contains(rec.notes[0], "counts as to delete too") {
		t.Errorf("notes %q", rec.notes)
	}
}

// cp from S3 copies the listed objects, named as -r names them, and fails a key that isn't there on its own. It lists
// nothing, and a server-side copy is pinned to the version its HeadObject read.
func TestCpFilesFromS3(t *testing.T) {
	const list = "a.txt\nsub/b.txt\ngone\n"
	objects := []string{"b/p/a.txt", "b/p/sub/b.txt", "b/p/c.txt", "b/a.txt"}
	checkFailure := func(t *testing.T, stub *listedS3, rec *recordingReporter, err error) {
		t.Helper()
		if exitCode(err) != exitFailed || failureCount(err) != 1 || !strings.Contains(err.Error(), "s3://b/p/gone: no such object") {
			t.Errorf("exit %d, %v; want 1 and the missing key", exitCode(err), err)
		}
		if len(rec.failures) != 1 {
			t.Errorf("failures %v, want one", rec.failures)
		} else if src, _, _ := failedObject(rec.failures[0]); src != "s3://b/p/gone" {
			t.Errorf("the failure's src is %q", src)
		}
		if len(rec.events) != 2 || rec.objects != 2 || rec.bytes != int64(len("body of b/p/a.txt")+len("body of b/p/sub/b.txt")) {
			t.Errorf("%d events, %d objects of %d bytes found; want 2 of each", len(rec.events), rec.objects, rec.bytes)
		}
		if stub.listed {
			t.Error("the bucket was listed")
		}
	}
	t.Run("download", func(t *testing.T) {
		stub, rec, dest := newListedS3(objects...), &recordingReporter{}, filepath.Join(t.TempDir(), "new")
		err := runListed(t, stub.fake, rec, strings.NewReader(list), "cp", "--files-from", "-", "s3://b/p/", dest)
		checkFailure(t, stub, rec, err)
		var got []string
		_ = filepath.WalkDir(dest, func(path string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				rel, _ := filepath.Rel(dest, path)
				b, _ := os.ReadFile(path)
				got = append(got, filepath.ToSlash(rel)+"="+string(b))
			}
			return err
		})
		if want := []string{"p/a.txt=body of b/p/a.txt", "p/sub/b.txt=body of b/p/sub/b.txt"}; !slices.Equal(got, want) {
			t.Errorf("downloaded %q, want %q", got, want)
		}
	})
	t.Run("S3 to S3", func(t *testing.T) {
		stub, rec := newListedS3(objects...), &recordingReporter{}
		err := runListed(t, stub.fake, rec, strings.NewReader(list), "cp", "--files-from", "-", "s3://b/p/", "s3://c/q")
		checkFailure(t, stub, rec, err)
		if got, want := stub.names(), []string{"b/a.txt", "b/p/a.txt", "b/p/c.txt", "b/p/sub/b.txt", "c/q/a.txt",
			"c/q/sub/b.txt"}; !slices.Equal(got, want) {
			t.Errorf("objects %q, want %q", got, want)
		}
		if !slices.Equal(stub.pinned, []string{`"e"`, `"e"`}) {
			t.Errorf("copies pinned to %q, want the ETag of each HeadObject", stub.pinned)
		}
	})
	t.Run("literal keys", func(t *testing.T) {
		stub := newListedS3("b/x*", "b/xy", "b/./z")
		if err := runListed(t, stub.fake, nil, strings.NewReader("x*\n./z\n"), "cp", "--files-from", "-", "s3://b", "s3://c/"); err != nil {
			t.Fatal(err)
		}
		if got, want := stub.names(), []string{"b/./z", "b/x*", "b/xy", "c/./z", "c/x*"}; !slices.Equal(got, want) {
			t.Errorf("objects %q, want %q", got, want)
		}
	})
	t.Run("dry run", func(t *testing.T) {
		stub, rec, dest := newListedS3(objects...), &recordingReporter{}, filepath.Join(t.TempDir(), "new")
		err := runListed(t, stub.fake, rec, strings.NewReader(list), "--dry-run", "cp", "--files-from", "-", "s3://b/p/", dest)
		checkFailure(t, stub, rec, err)
		if _, err := os.Stat(dest); !os.IsNotExist(err) {
			t.Errorf("a dry run made %s: %v", dest, err)
		}
	})
	t.Run("a read error", func(t *testing.T) {
		stub, dest := newListedS3(objects...), t.TempDir()
		err := runListed(t, stub.fake, nil, &errReader{bytes.NewReader([]byte("a.txt\nc.t")), errors.New("disk gone")},
			"cp", "--files-from", "-", "s3://b/p/", dest)
		if exitCode(err) != exitFailed || failureCount(err) != 1 || !strings.Contains(err.Error(), "disk gone") {
			t.Errorf("exit %d, %v; want 1 and the read error", exitCode(err), err)
		}
		if _, err := os.Stat(filepath.Join(dest, "p", "a.txt")); err != nil {
			t.Errorf("the key read before it: %v", err)
		}
	})
}

// cp and mv from a local folder take its listed files, by paths relative to it that stay inside it.
func TestFilesFromLocal(t *testing.T) {
	outer := t.TempDir()
	tree := func(t *testing.T) string {
		t.Helper()
		dir := filepath.Join(outer, strings.ReplaceAll(t.Name(), "/", "-"))
		for _, name := range []string{"x.txt", "sub/y.txt", "z.txt"} {
			path := filepath.Join(dir, filepath.FromSlash(name))
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(name), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	if err := os.WriteFile(filepath.Join(outer, "secret"), []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("cp", func(t *testing.T) {
		dir := tree(t)
		bad := []string{"../secret", "sub/../../secret", filepath.Join(dir, "z.txt"), "sub", "sub/", "z.txt/", ".", "none"}
		stub, rec := newListedS3(), &recordingReporter{}
		err := runListed(t, stub.fake, rec, strings.NewReader("./x.txt\nsub//y.txt\n"+strings.Join(bad, "\n")),
			"cp", "--files-from", "-", dir, "s3://b/up")
		if exitCode(err) != exitFailed || failureCount(err) != len(bad) {
			t.Errorf("exit %d, %v; want 1, with %d failures", exitCode(err), err, len(bad))
		}
		if got, want := stub.names(), []string{"b/up/sub/y.txt", "b/up/x.txt"}; !slices.Equal(got, want) {
			t.Errorf("uploaded %q, want %q", got, want)
		}
		if rec.objects != 2 || len(rec.events) != 2 {
			t.Errorf("%d files found, %d events; want 2 and 2", rec.objects, len(rec.events))
		}
	})
	t.Run("a read error", func(t *testing.T) {
		stub := newListedS3()
		err := runListed(t, stub.fake, nil, &errReader{bytes.NewReader([]byte("x.txt\nz.t")), errors.New("disk gone")},
			"cp", "--files-from", "-", tree(t), "s3://b/")
		if exitCode(err) != exitFailed || failureCount(err) != 1 || !strings.Contains(err.Error(), "disk gone") {
			t.Errorf("exit %d, %v; want 1 and the read error", exitCode(err), err)
		}
	})
	t.Run("mv", func(t *testing.T) {
		dir, stub := tree(t), newListedS3()
		if err := runListed(t, stub.fake, nil, strings.NewReader("x.txt\nsub/y.txt\n"), "mv", "--files-from", "-", dir, "s3://b/"); err != nil {
			t.Fatal(err)
		}
		if got, want := stub.names(), []string{"b/sub/y.txt", "b/x.txt"}; !slices.Equal(got, want) {
			t.Errorf("uploaded %q, want %q", got, want)
		}
		for name, want := range map[string]bool{"x.txt": false, "sub/y.txt": false, "z.txt": true} {
			if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(name))); (err == nil) != want {
				t.Errorf("%s there: %v, want %v", name, err == nil, want)
			}
		}
	})
}

// A listed path that is a symbolic link, or goes through one, fails without --follow-symlinks, by name, rather than being
// skipped with a note. With it cp uploads what is there, and mv removes the links to files alone, once every upload has
// ended: never a file behind a link to a folder, nor that link, as the list needn't name all that is there.
func TestFilesFromLinks(t *testing.T) {
	tree := func(t *testing.T) (src, outside string) {
		t.Helper()
		src, outside = t.TempDir(), t.TempDir()
		writeTree(t, src, []string{"a", "sub/y"})
		writeTree(t, outside, []string{"x", "d/g"})
		makeLinks(t, src, map[string]string{"b": "a", "lf": filepath.Join(outside, "x"), "ld": outside, "sub/up": src,
			"gone": "nowhere"})
		return src, outside
	}
	run := func(t *testing.T, list string, args ...string) ([]string, *recordingReporter, error) {
		t.Helper()
		stub, rec := newListedS3(), &recordingReporter{}
		err := runListed(t, stub.fake, rec, strings.NewReader(list), append(args, "s3://b/", "--files-from", "-")...)
		return stub.names(), rec, err
	}

	for _, cmd := range []string{"cp", "mv"} {
		t.Run(cmd+" without the flag", func(t *testing.T) {
			src, outside := tree(t)
			links := []string{"b", "ld", "ld/x", "ld/none", "sub/up/a", "gone"}
			got, rec, err := run(t, "a\n"+strings.Join(links, "\n"), cmd, src)
			if exitCode(err) != exitFailed || len(rec.failures) != len(links) || slices.ContainsFunc(rec.failures, func(err error) bool {
				return !strings.Contains(err.Error(), "is a symbolic link: give --follow-symlinks")
			}) {
				t.Errorf("exit %d, failures %v; want 1, and each of %q", exitCode(err), rec.failures, links)
			}
			if want := []string{"b/a"}; !slices.Equal(got, want) || noteWith(rec, "symbolic link") {
				t.Errorf("uploaded %q, notes %q; want %q and none on links", got, rec.notes, want)
			}
			if !exists(filepath.Join(outside, "x")) || !exists(filepath.Join(src, "ld")) || exists(filepath.Join(src, "a")) != (cmd == "cp") {
				t.Error("a link, or what it points to, was removed, or a's move wasn't finished")
			}
		})
	}

	t.Run("cp", func(t *testing.T) {
		src, _ := tree(t)
		got, rec, err := run(t, "a\nb\nlf\nld/x\nld/d/g\nsub/up/a\nld\ngone\n", "cp", "--follow-symlinks", src)
		if want := []string{"b/a", "b/b", "b/ld/d/g", "b/ld/x", "b/lf", "b/sub/up/a"}; !slices.Equal(got, want) {
			t.Errorf("uploaded %q, want %q", got, want)
		}
		if exitCode(err) != exitFailed || len(rec.failures) != 2 || !strings.Contains(err.Error(), "ld: not copied: it names a folder") ||
			!strings.Contains(err.Error(), "a symbolic link to nowhere, which can't be followed") {
			t.Errorf("exit %d, %v; want 1, for ld and gone", exitCode(err), err)
		}
	})

	t.Run("mv", func(t *testing.T) {
		src, outside := tree(t)
		got, rec, err := run(t, "a\nb\nlf\nld/x\nld/d/g\n", "mv", "--follow-symlinks", src)
		if want := []string{"b/a", "b/b", "b/ld/d/g", "b/ld/x", "b/lf"}; err != nil || !slices.Equal(got, want) {
			t.Errorf("uploaded %q, %v; want %q", got, err, want)
		}
		for path, want := range map[string]bool{
			filepath.Join(src, "a"): false, filepath.Join(src, "b"): false, filepath.Join(src, "lf"): false,
			filepath.Join(src, "ld"): true, filepath.Join(src, "sub", "y"): true,
			filepath.Join(outside, "x"): true, filepath.Join(outside, "d", "g"): true,
		} {
			if _, err := os.Lstat(path); (err == nil) != want {
				t.Errorf("%s there: %v, want %v", path, err == nil, want)
			}
		}
		if !noteWith(rec, filepath.Join(src, "ld"), "not removed, nor the listed files in the folder") {
			t.Errorf("notes %q, want one on ld", rec.notes)
		}
	})

	// The source folder itself: refused as a link, but not as the folder link/ names.
	t.Run("the source", func(t *testing.T) {
		src, _ := tree(t)
		top := t.TempDir()
		makeLinks(t, top, map[string]string{"link": src})
		link := filepath.Join(top, "link")
		if got, _, err := run(t, "a\n", "cp", link); exitCode(err) != exitUsage || len(got) != 0 ||
			!strings.Contains(err.Error(), "is a symbolic link") {
			t.Errorf("%s: uploaded %q, %v; want refused", link, got, err)
		}
		for _, args := range [][]string{{"cp", "--follow-symlinks", link}, {"cp", link + string(filepath.Separator)}} {
			if got, _, err := run(t, "a\n", args...); err != nil || !slices.Equal(got, []string{"b/a"}) {
				t.Errorf("%q: uploaded %q, %v; want a", args, got, err)
			}
		}
		// mv removes nothing behind the link, nor the link.
		for _, source := range []string{link, link + string(filepath.Separator)} {
			got, rec, err := run(t, "a\n", "mv", "--follow-symlinks", source)
			if err != nil || !slices.Equal(got, []string{"b/a"}) || !noteWith(rec, link, "not removed") {
				t.Errorf("mv %s: uploaded %q, %v, notes %q; want a, and a note", source, got, err, rec.notes)
			}
			if !exists(link) || !exists(filepath.Join(src, "a")) {
				t.Errorf("mv %s removed the link, or a file behind it", source)
			}
		}
	})
}

// A key listed again while its copy is still running is neither read nor copied a second time, and a note counts it.
func TestFilesFromRepeats(t *testing.T) {
	src := t.TempDir()
	for _, name := range []string{"twice", "later"} {
		if err := os.WriteFile(filepath.Join(src, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ name, list, source, dest, copied string }{
		{"download", "twice\ntwice\ntwice\nlater\n", "s3://b/p/", t.TempDir(), "GET /b/p/twice"},
		{"S3 to S3", "twice\ntwice\ntwice\nlater\n", "s3://b/p/", "s3://c/", "PUT /c/twice"},
		{"upload", "twice\n./twice\n.//twice\nlater\n", src, "s3://c/", "PUT /c/twice"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub, rec := newListedS3("b/p/twice", "b/p/later"), &recordingReporter{}
			// The copy of twice waits for the first request about later, which the list has after every repeat.
			later := make(chan struct{})
			var once sync.Once
			var copies, heads atomic.Int32
			stub.fake.answer = func(r *http.Request) (int, http.Header, string) {
				switch request := r.Method + " " + r.URL.Path; {
				case strings.HasSuffix(r.URL.Path, "/later"):
					once.Do(func() { close(later) })
				case request == tc.copied:
					copies.Add(1)
					<-later
				case request == "HEAD /b/p/twice":
					heads.Add(1)
				}
				return stub.answer(r)
			}
			if err := runListed(t, stub.fake, rec, strings.NewReader(tc.list), "cp", "--files-from", "-", tc.source, tc.dest); err != nil {
				t.Fatal(err)
			}
			if copies.Load() != 1 || heads.Load() > 1 {
				t.Errorf("twice was copied %d times and read %d times, want once", copies.Load(), heads.Load())
			}
			if len(rec.events) != 2 || rec.objects != 2 {
				t.Errorf("%d events, %d objects found; want 2 of each", len(rec.events), rec.objects)
			}
			if !slices.ContainsFunc(rec.notes, func(n string) bool { return strings.HasPrefix(n, "2 repeats in the --files-from list") }) {
				t.Errorf("notes %q, want one counting 2 repeats", rec.notes)
			}
		})
	}
}

// cp keeps only the keys whose copy hasn't ended, so its memory doesn't grow with the list; mv keeps them all.
func TestListedRepeats(t *testing.T) {
	r := &listedRepeats{taken: map[string]bool{}}
	if !r.take("a") || r.take("a") || !r.take("b") {
		t.Error("want a taken once, and b")
	}
	r.ended("a")
	if !r.take("a") {
		t.Error("a wasn't taken again after its copy ended")
	}
	if note := r.note(); !strings.HasPrefix(note, "1 repeat in") {
		t.Errorf("note %q, want 1 repeat", note)
	}
	r = &listedRepeats{once: true, taken: map[string]bool{}}
	r.take("a")
	r.ended("a")
	if r.take("a") {
		t.Error("mv took a again")
	}
	for item, want := range map[string]string{"./a//b": "a/b", "a/b": "a/b", "a/b/": "a/b/", "a/../b": "b", "/": "/"} {
		if got := listedPath(item); got != filepath.FromSlash(want) {
			t.Errorf("listedPath(%q) = %q, want %q", item, got, want)
		}
	}
}

// cp forgets a listed key once its copy is done or has failed, it isn't there, or a dry run has reported it, whichever
// way it is copied.
func TestListedRepeatsEnd(t *testing.T) {
	stub := newListedS3("b/p/a", "b/p/refused")
	answer := func(r *http.Request) (int, http.Header, string) {
		if strings.HasSuffix(r.URL.Path, "/refused") && r.Method != http.MethodHead {
			return 403, nil, s3Error("AccessDenied")
		}
		return stub.answer(r)
	}
	src := t.TempDir()
	for _, name := range []string{"a", "refused"} {
		if err := os.WriteFile(filepath.Join(src, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, source, dest string
		remote, dryRun     bool
	}{
		{name: "download", source: "s3://b/p/", dest: t.TempDir()},
		{name: "S3 to S3", source: "s3://b/p/", dest: "s3://c/"},
		{name: "through this machine", source: "s3://b/p/", dest: "s3://c/", remote: true},
		{name: "upload", source: src, dest: "s3://c/"},
		{name: "dry run", source: "s3://b/p/", dest: t.TempDir(), dryRun: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			list := newKeyList(stdio, strings.NewReader("a\nrefused\ngone\n"), false)
			cp, err := NewBucketCopier(false, tc.source, tc.dest, 4, nil, offlineSessionWith(t, &fakeS3{answer: answer}),
				transfermanager.UploadObjectInput{}, "", true, false, withKeyList(list))
			if err != nil {
				t.Fatal(err)
			}
			if tc.remote {
				cp.serverSide = false // as --dest-profile
			}
			cp.dryRun = tc.dryRun
			waitOrFail(t, func() { err = cp.copy() })
			if err == nil {
				t.Error("want gone failed")
			}
			if len(cp.repeats.taken) != 0 {
				t.Errorf("still kept after the copy: %v", cp.repeats.taken)
			}
		})
	}
}

// mv from S3 deletes the listed sources alone, once each is copied; one listed again is skipped with a
// note, however long after.
func TestMvFilesFromS3(t *testing.T) {
	stub, rec := newListedS3("b/p/a", "b/p/twice", "b/p/stays"), &recordingReporter{}
	err := runListed(t, stub.fake, rec, strings.NewReader("a\ntwice\ntwice\ngone\n"), "mv", "--files-from", "-", "s3://b/p/", "s3://c/")
	if exitCode(err) != exitFailed || failureCount(err) != 1 {
		t.Errorf("exit %d, %v; want 1, with gone alone failed", exitCode(err), err)
	}
	if want := "1 repeat in the --files-from list skipped: mv takes each key once"; !slices.Contains(rec.notes, want) {
		t.Errorf("notes %q, want %q", rec.notes, want)
	}
	if got, want := stub.names(), []string{"b/p/stays", "c/a", "c/twice"}; !slices.Equal(got, want) {
		t.Errorf("objects %q, want %q", got, want)
	}
	if stub.listed {
		t.Error("the bucket was listed")
	}
	// Overlapping prefixes in one bucket are refused as with -r: one listed object could be copied over another.
	err = runListed(t, newListedS3("b/a").fake, nil, strings.NewReader("a\n"), "mv", "--files-from", "-", "s3://b/", "s3://b/x/")
	if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "overlap") {
		t.Errorf("into its own prefix: %v, want refused", err)
	}
}

// restore plans the listed objects with a HeadObject each, whatever their class, and restores each once.
func TestRestoreFilesFrom(t *testing.T) {
	newStub := func() *restoreStub {
		return &restoreStub{classes: map[string]string{"g": "GLACIER", "d": "DEEP_ARCHIVE", "s": "", "other": "GLACIER"},
			listCode: "AccessDenied"}
	}
	stub, rec := newStub(), &recordingReporter{}
	err := runRestoreStub(t, stub, rec, "s3://bucket/", restoreOptions{days: 1,
		list: newKeyList(stdio, strings.NewReader("g\ng\ns\nd\ngone\n"), false)})
	if exitCode(err) != exitFailed || failureCount(err) != 1 || !strings.Contains(err.Error(), "s3://bucket/gone: no such object") {
		t.Errorf("exit %d, %v; want 1 and the missing key", exitCode(err), err)
	}
	if got := stub.restored(); !slices.Equal(got, []string{"d", "g"}) {
		t.Errorf("restored %q, want d and g", got)
	}
	if len(rec.events) != 2 || rec.notArchived != 1 {
		t.Errorf("events %v, %d not archived; want 2 and 1", rec.events, rec.notArchived)
	}

	if stub.heads != 3 {
		t.Errorf("%d HeadObjects of keys that are there, want one each for g, s and d", stub.heads)
	}

	// A key listed twice is read and counted once, whether it isn't archived, isn't there, or isn't one S3 can have, and
	// --status fails it once too.
	for _, status := range []bool{false, true} {
		stub, rec = newStub(), &recordingReporter{}
		err = runRestoreStub(t, stub, rec, "s3://bucket/", restoreOptions{days: 1, status: status,
			list: newKeyList(stdio, strings.NewReader("s\ngone\n\xff\ns\n\xff\ngone\ns\n"), false)})
		if exitCode(err) != exitFailed || failureCount(err) != 2 || len(rec.failures) != 2 {
			t.Errorf("status %v: exit %d, %v, failures %v; want 1, with gone and the invalid key failed once each", status,
				exitCode(err), err, rec.failures)
		}
		if stub.heads != 1 || len(stub.restored()) != 0 {
			t.Errorf("status %v: s read %d times, restored %q; want once and none", status, stub.heads, stub.restored())
		}
		if !status && rec.notArchived != 1 {
			t.Errorf("%d not archived, want 1", rec.notArchived)
		}
	}

	// Nothing is restored from part of a list.
	stub = newStub()
	err = runRestoreStub(t, stub, &recordingReporter{}, "s3://bucket/", restoreOptions{days: 1,
		list: newKeyList(stdio, &errReader{bytes.NewReader([]byte("g\nd")), errors.New("disk gone")}, false)})
	if exitCode(err) != exitFailed || !strings.Contains(err.Error(), "disk gone") || len(stub.restored()) != 0 {
		t.Errorf("a read error: %v, restored %q; want the error and none", err, stub.restored())
	}
}

// A listed key that a DeleteObjects can't carry is deleted on its own (https://github.com/sethkor/s3kor/issues/391).
func TestRmFilesFromControlCharacters(t *testing.T) {
	stub, rec := newListedS3("b/p/a", "b/p/b\x01c", "b/p/d"), &recordingReporter{}
	err := runListed(t, stub.fake, rec, nil, "rm", "--files-from", writeList(t, "a\nb\x01c\n"), "s3://b/p/")
	if err != nil {
		t.Error(err)
	}
	if got, want := stub.names(), []string{"b/p/d"}; !slices.Equal(got, want) {
		t.Errorf("left %q, want %q", got, want)
	}
	if got, want := stub.deleted(), []string{"p/a"}; !slices.Equal(got, want) || len(rec.events) != 2 {
		t.Errorf("in a DeleteObjects %q, want %q; %d deletes reported, want 2", got, want, len(rec.events))
	}
}
