package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// --tar-split needs a unit, and a size from 1 GiB to 5 TiB.
func TestTarSplitSize(t *testing.T) {
	for in, want := range map[string]int64{"1TiB": 1 << 40, "500gb": 500 << 30, "1G": 1 << 30, "5TiB": 5 << 40} {
		var v splitSizeValue
		if err := v.Set(in); err != nil || int64(v) != want {
			t.Errorf("%q: %d (%v), want %d", in, v, err, want)
		}
	}
	for in, want := range map[string]string{"500": "has no unit", "1.5": "has no unit", "1099511627776": "has no unit",
		"1023MiB": "out of range", "1MB": "out of range", "6TiB": "out of range", "99999999999TiB": "out of range", "0TiB": "out of range",
		"1.5TiB": "whole number", "big": "not a size", "-1TiB": "not a size", "": "not a size"} {
		var v splitSizeValue
		if err := v.Set(in); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: error %v, want %q", in, err, want)
		}
	}
}

func TestTarSplitFlags(t *testing.T) {
	split := *cpTarSplit
	defer func() { *cpTarSplit = split }()
	for _, tt := range []struct {
		args    []string
		wantErr string
	}{
		{[]string{"--tar", "s3://d/k.tar", "--tar-split", "1TiB"}, ""},
		{[]string{"--tar", "s3://d/k.tar", "--tar-split", "500"}, "500GiB or 1TiB"},
		{[]string{"--tar", "k.tar", "--tar-split", "1TiB"}, "needs an archive in S3"},
		{[]string{"d", "--tar-split", "1TiB"}, "needs an archive in S3"},
	} {
		*cpTarSplit = 0
		_, _, err := cpParse(t, append([]string{"cp", "-r", "s3://b/p/"}, tt.args...)...)
		if (tt.wantErr == "" && err != nil) || (tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr))) {
			t.Errorf("%q: error %v, want %q", tt.args, err, tt.wantErr)
		}
	}
}

func TestTarSplitNames(t *testing.T) {
	for name, want := range map[string][2]string{
		"a/x.tar":     {"a/x-00001.tar", "a/x-index.json"},
		"x.TAR":       {"x-00001.TAR", "x-index.json"},
		"backup.2026": {"backup.2026-00001", "backup.2026-index.json"},
		"a/.tar":      {"a/.tar-00001", "a/.tar-index.json"},
		".tar":        {".tar-00001", ".tar-index.json"},
	} {
		n := archiveNames(name)
		if n.piece(1) != want[0] || n.index() != want[1] {
			t.Errorf("%s: %s and %s, want %s", name, n.piece(1), n.index(), want)
		}
	}
	for name, want := range map[string]string{"x.jsonl": "x-00012.jsonl", "a.b/x": "a.b/x-00012",
		"s3://b/x.tar.manifest": "s3://b/x.tar-00012.manifest", ".manifest": ".manifest-00012"} {
		if got := manifestNames(name).piece(12); got != want {
			t.Errorf("%s: %s, want %s", name, got, want)
		}
	}
	n := archiveNames("x.tar")
	for name, want := range map[string]bool{"x-00001.tar": true, "x-99999.tar": true, "x-00000.tar": false, "x-1.tar": false,
		"x-000001.tar": false, "x-+0001.tar": false, "x-00001.tar.gz": false, "y-00001.tar": false, "x-index.json": false} {
		if n.is(name) != want {
			t.Errorf("%s: %v, want %v", name, !want, want)
		}
	}
}

// listedStub is a streamStub that lists its objects too, for what looks for an earlier run's archives.
type listedStub struct{ *streamStub }

func (s listedStub) Do(r *http.Request) (*http.Response, error) {
	q := r.URL.Query()
	switch {
	case q.Get("list-type") == "2":
		s.mu.Lock()
		defer s.mu.Unlock()
		var b strings.Builder
		b.WriteString(`<ListBucketResult><IsTruncated>false</IsTruncated>`)
		for _, k := range slices.Sorted(maps.Keys(s.objects)) {
			if strings.HasPrefix(k, q.Get("prefix")) {
				fmt.Fprintf(&b, "<Contents><Key>%s</Key><Size>1</Size></Contents>", k)
			}
		}
		b.WriteString("</ListBucketResult>")
		return okResponse(b.String()), nil
	case r.Method == http.MethodGet && r.URL.Path != "/":
		s.mu.Lock()
		defer s.mu.Unlock()
		body := s.objects[strings.TrimPrefix(r.URL.Path, "/")]
		return objectResponse(len(body), bytes.NewReader(body)), nil
	}
	return s.streamStub.Do(r)
}

func readIndex(t *testing.T, dest *streamStub) tarIndex {
	t.Helper()
	var index tarIndex
	if err := json.Unmarshal(dest.objects["arc-index.json"], &index); err != nil {
		t.Fatalf("the index %q: %v", dest.objects["arc-index.json"], err)
	}
	return index
}

const testSplit = 3 << 20

// splitObjects are eight objects of 1 MiB, k0 to k7, and one of 7 MiB, over testSplit, between k3 and k4.
func splitObjects() map[string]tarObject {
	objects := map[string]tarObject{"k3-large": {body: pattern(7 << 20)}}
	for i := range 8 {
		objects[fmt.Sprintf("k%d", i)] = tarObject{body: pattern(1<<20 + i)}
	}
	return objects
}

// --tar-split writes whole archives, each up to the size but for an object that is over it, that together hold every
// object once, in key order from one to the next, and then the index that describes them.
func TestTarSplit(t *testing.T) {
	objects := splitObjects()
	dir := t.TempDir()
	for _, manifest := range []string{"", "s3://dest/m.jsonl", filepath.Join(dir, "m.jsonl")} {
		dest := newStreamStub()
		dest.objects["arc-00001.tar"] = []byte("an earlier run's")
		dest.objects["arc-00009.tar"] = []byte("a longer one's")
		dest.objects["m-00008.jsonl"] = []byte("a longer one's")
		dest.objects["arc-00009.tar.bak"] = []byte("not one of a set")
		rec := &recordingReporter{}
		template := uploadTemplate()
		template.StorageClass = StorageClassOptimizeDeepArchive
		if err := (tarToS3{source: tarStub(objects, 0), dest: listedStub{dest}, manifest: manifest, rep: rec,
			template: template, opts: []copierOption{withTarSplit(testSplit)}}).run(t); err != nil {
			t.Fatal(err)
		}
		index := readIndex(t, dest)
		// k0 k1, k2 k3, k3-large, k4 k5, k6 k7: three of 1 MiB and their headers are over 3 MiB.
		if len(index.Archives) != 5 || !index.Complete || index.Objects != 9 || index.Source != "s3://bucket/" ||
			index.SplitSize != testSplit {
			t.Fatalf("index %+v, want a complete one of 5 archives and 9 objects", index)
		}
		if h := dest.headers["arc-index.json"]; h.Get("Content-Type") != tarIndexContentType ||
			h.Get("X-Amz-Storage-Class") != "STANDARD" {
			t.Errorf("the index's headers %v, want %s in STANDARD", h, tarIndexContentType)
		}
		var all []string
		var total int64
		for i, a := range index.Archives {
			if want := fmt.Sprintf("arc-%05d.tar", i+1); a.Name != want {
				t.Errorf("archive %d is %s, want %s", i+1, a.Name, want)
			}
			data := dest.objects[a.Name]
			if int64(len(data)) != a.Size || (a.Size > testSplit) != (a.FirstKey == "k3-large") {
				t.Errorf("%s: %d bytes, %d in the index; want at most %d but for the large object's", a.Name, len(data), a.Size,
					testSplit)
			}
			if class := dest.headers[a.Name].Get("X-Amz-Storage-Class"); class != "DEEP_ARCHIVE" {
				t.Errorf("%s is in %s, want DEEP_ARCHIVE", a.Name, class)
			}
			entries := readTar(t, bytes.NewReader(data))
			last := entries[len(entries)-1]
			var keys []string
			for _, e := range entries[:len(entries)-1] {
				keys = append(keys, e.hdr.Name)
				if !bytes.Equal(e.data, objects[e.hdr.Name].body) {
					t.Errorf("%s: %s isn't the object", a.Name, e.hdr.Name)
				}
			}
			slices.Sort(keys)
			if last.hdr.Name != tarManifestName || len(readManifest(t, last.data)) != len(keys) ||
				int64(len(keys)) != a.Objects || keys[0] != a.FirstKey || keys[len(keys)-1] != a.LastKey {
				t.Errorf("%s holds %q, last %s; its index entry is %+v", a.Name, keys, last.hdr.Name, a)
			}
			all = append(all, keys...)
			total += a.Bytes

			got := dest.objects[a.Manifest]
			switch {
			case manifest == "":
				if a.Manifest != "" {
					t.Errorf("%s: manifest %s, want none", a.Name, a.Manifest)
				}
				continue
			case !isS3URI(manifest):
				var err error
				if got, err = os.ReadFile(filepath.Join(dir, a.Manifest)); err != nil {
					t.Error(err)
				}
			}
			if a.Manifest != fmt.Sprintf("m-%05d.jsonl", i+1) || !bytes.Equal(got, last.data) {
				t.Errorf("%s: manifest %s of %d bytes isn't the archive's own", a.Name, a.Manifest, len(got))
			}
		}
		if want := slices.Sorted(maps.Keys(objects)); !slices.Equal(all, want) || total != index.Bytes {
			t.Errorf("the archives hold %q, %d bytes; want %q, %d", all, total, want, index.Bytes)
		}
		if _, whole := dest.objects["arc.tar"]; whole {
			t.Error("arc.tar was written")
		}
		rec.check(t)
		notes := strings.Join(rec.notes, "\n")
		for _, want := range []string{"into about 5 archives", "of memory", "uploaded the index",
			"warning: s3://dest/arc-00009.tar, left by an earlier run"} {
			if !strings.Contains(notes, want) {
				t.Errorf("notes %q, want %q", rec.notes, want)
			}
		}
		if older := "s3://dest/m-00008.jsonl, left by an earlier run"; strings.Contains(notes, older) != isS3URI(manifest) {
			t.Errorf("notes %q; want %q only with the manifests in S3", rec.notes, older)
		}
		if string(dest.objects["arc-00009.tar"]) != "a longer one's" {
			t.Error("the earlier run's archive was changed")
		}
		if len(rec.events) != len(objects) || !strings.HasPrefix(rec.events[0].dst, "s3://dest/arc-00001.tar:k") {
			t.Errorf("events %+v, want one per object, into its archive", rec.events)
		}
	}
}

// A failure keeps the archives before it, says so, and leaves no index that says complete, an earlier run's included.
func TestTarSplitFails(t *testing.T) {
	denied := splitObjects()
	denied["k5"] = tarObject{body: pattern(1 << 20), denyGet: true}
	for _, old := range []bool{false, true} {
		dest := newStreamStub()
		if old {
			dest.objects["arc-index.json"] = []byte(`{"complete":true}`)
		}
		err := tarToS3{source: tarStub(denied, 0), dest: listedStub{dest}, opts: []copierOption{withTarSplit(testSplit)}}.run(t)
		if err == nil || exitCode(err) != exitFailed {
			t.Fatalf("error %v, want exit %d", err, exitFailed)
		}
		for _, want := range []string{"k5", "arc-00004.tar not written", "arc-index.json not written as complete",
			"s3://dest/arc-00001.tar to s3://dest/arc-00003.tar were uploaded and stay", `--start-after k3-large `} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q, want %q", err, want)
			}
		}
		want := []string{"arc-00001.tar", "arc-00002.tar", "arc-00003.tar"}
		if old {
			want = append(want, "arc-index.json")
			if readIndex(t, dest).Complete {
				t.Error("the earlier run's index still says complete")
			}
		}
		if got := slices.Sorted(maps.Keys(dest.objects)); !slices.Equal(got, want) {
			t.Errorf("objects %q, want %q", got, want)
		}
	}
}

// A run that fails before its first archive is uploaded leaves an earlier set's index as it was.
func TestTarSplitFailsFirst(t *testing.T) {
	denied := splitObjects()
	denied["k0"] = tarObject{body: pattern(1 << 20), denyGet: true}
	dest := newStreamStub()
	const old = `{"complete":true}`
	dest.objects["arc-index.json"] = []byte(old)
	err := tarToS3{source: tarStub(denied, 0), dest: listedStub{dest}, opts: []copierOption{withTarSplit(testSplit)}}.run(t)
	if err == nil || !strings.Contains(err.Error(), "no archive was uploaded") {
		t.Errorf("error %v, want no archive uploaded", err)
	}
	if got := string(dest.objects["arc-index.json"]); got != old || len(dest.objects) != 1 {
		t.Errorf("the index is %q of %d objects, want it alone, as it was", got, len(dest.objects))
	}
}

// A listing that fails after the first archive is whole ends the set there.
func TestTarSplitListingFailsLater(t *testing.T) {
	objects := splitObjects()
	stub := tarStub(objects, 0)
	dest := newStreamStub()
	var lists atomic.Int64
	source := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		if q.Get("list-type") != "2" || (!q.Has("continuation-token") && lists.Add(1) == 1) { // the sizing listing is whole
			return stub(r)
		}
		if q.Has("continuation-token") { // the second page, once the first archive is there
			for r.Context().Err() == nil {
				dest.mu.Lock()
				_, there := dest.objects["arc-00001.tar"]
				dest.mu.Unlock()
				if there {
					break
				}
				time.Sleep(time.Millisecond)
			}
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{},
				Body: io.NopCloser(strings.NewReader("<Error><Code>AccessDenied</Code></Error>"))}, nil
		}
		var b strings.Builder
		b.WriteString(`<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>2</NextContinuationToken>`)
		for _, k := range []string{"k0", "k1", "k2"} {
			fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>"etag-%d"</ETag><Size>%d</Size></Contents>`, k,
				len(objects[k].body), len(objects[k].body))
		}
		b.WriteString("</ListBucketResult>")
		return okResponse(b.String()), nil
	})
	err := tarToS3{source: source, dest: listedStub{dest},
		opts: []copierOption{withParallelListing(false), withTarSplit(testSplit)}}.run(t)
	if err == nil || !strings.Contains(err.Error(), "AccessDenied") ||
		!strings.Contains(err.Error(), "s3://dest/arc-00001.tar was uploaded and stays") ||
		!strings.Contains(err.Error(), "--start-after k1 ") {
		t.Errorf("error %v, want the listing's, and the first archive kept", err)
	}
	if got := slices.Sorted(maps.Keys(dest.objects)); !slices.Equal(got, []string{"arc-00001.tar"}) {
		t.Errorf("objects %q, want the first archive alone", got)
	}
}

// A source that grows between the listing that sizes the archives and the one that is archived goes into more archives,
// each within what the parts sized for the smaller source can hold. A new object too large for those has parts of its own.
func TestTarSplitSourceGrows(t *testing.T) {
	saved := uploadPartLimit
	defer func() { uploadPartLimit = saved }()
	uploadPartLimit = 2 // so parts of 5 MiB, the least, hold 10 MiB
	const split, large = 64 << 20, 12 << 20
	small := map[string]tarObject{"k00": {body: pattern(1 << 20)}}
	grown := map[string]tarObject{"k00": small["k00"], "large": {body: pattern(large)}}
	for i := 1; i < 20; i++ {
		grown[fmt.Sprintf("k%02d", i)] = tarObject{body: pattern(1<<20 + i)}
	}
	before, after := tarStub(small, 0), tarStub(grown, 0)
	var lists atomic.Int64
	source := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("list-type") == "2" && lists.Add(1) == 1 {
			return before(r)
		}
		return after(r)
	})
	dest := newStreamStub()
	if err := (tarToS3{source: source, dest: listedStub{dest},
		opts: []copierOption{withParallelListing(false), withTarSplit(split)}}).run(t); err != nil {
		t.Fatal(err)
	}
	index := readIndex(t, dest)
	// k00 to k08, k09 to k17, k18 and k19, large: ten of 1 MiB are over 9.5 MiB, the 10 MiB less a twentieth.
	if len(index.Archives) != 4 || !index.Complete || index.Objects != int64(len(grown)) {
		t.Fatalf("index %+v, want a complete one of 4 archives and %d objects", index, len(grown))
	}
	var all []string
	for _, a := range index.Archives {
		if most := uploadPartLimit * minPartSize * 19 / 20; (a.Size > most) != (a.FirstKey == "large") {
			t.Errorf("%s: %d bytes, want at most %d but for the large object's", a.Name, a.Size, most)
		}
		entries := readTar(t, bytes.NewReader(dest.objects[a.Name]))
		for _, e := range entries[:len(entries)-1] {
			all = append(all, e.hdr.Name)
			if !bytes.Equal(e.data, grown[e.hdr.Name].body) {
				t.Errorf("%s: %s isn't the object", a.Name, e.hdr.Name)
			}
		}
	}
	slices.Sort(all)
	if want := slices.Sorted(maps.Keys(grown)); !slices.Equal(all, want) {
		t.Errorf("the archives hold %q, want %q", all, want)
	}
}

// From a store that doesn't list in key order, a set that stops has no key to go on from: --start-after would leave out
// the objects not archived yet whose keys are before it.
func TestTarSplitUnorderedListing(t *testing.T) {
	objects := splitObjects()
	stub := tarStub(objects, 0)
	source := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("list-type") != "2" {
			if r.Method == http.MethodGet && r.URL.Path == "/k0" {
				return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{},
					Body: io.NopCloser(strings.NewReader("<Error><Code>AccessDenied</Code></Error>"))}, nil
			}
			return stub(r)
		}
		var b strings.Builder
		b.WriteString(`<ListBucketResult><IsTruncated>false</IsTruncated>`)
		for _, k := range []string{"k5", "k6", "k0", "k1"} { // k0, in the second archive, can't be read
			fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>"etag-%d"</ETag><Size>%d</Size></Contents>`, k,
				len(objects[k].body), len(objects[k].body))
		}
		b.WriteString("</ListBucketResult>")
		return okResponse(b.String()), nil
	})
	dest := newStreamStub()
	err := tarToS3{source: source, dest: listedStub{dest}, opts: []copierOption{withTarSplit(testSplit)}}.run(t)
	if err == nil || !strings.Contains(err.Error(), "s3://dest/arc-00001.tar was uploaded and stays") ||
		strings.Contains(err.Error(), "--start-after") {
		t.Errorf("error %v, want the first archive kept, and no --start-after", err)
	}
}

// A listing that fails at once, after the sizing one, ends the run with nothing written.
func TestTarSplitListingFails(t *testing.T) {
	stub := tarStub(splitObjects(), 0)
	var lists atomic.Int64
	source := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("list-type") == "2" && lists.Add(1) > 1 {
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{},
				Body: io.NopCloser(strings.NewReader("<Error><Code>AccessDenied</Code></Error>"))}, nil
		}
		return stub(r)
	})
	dest := newStreamStub()
	err := tarToS3{source: source, dest: listedStub{dest}, opts: []copierOption{withTarSplit(testSplit)}}.run(t)
	if err == nil || !strings.Contains(err.Error(), "AccessDenied") || !strings.Contains(err.Error(), "no archive was uploaded") {
		t.Errorf("error %v, want the listing's, and no archive", err)
	}
	checkNothing(t, dest)
}

// --no-clobber keeps a complete set, and refuses to write beside part of one.
func TestTarSplitNoClobber(t *testing.T) {
	for _, tt := range []struct {
		name, key, body string
		wantErr         string // "" kept
	}{
		{"a complete set", "arc-index.json", `{"complete":true}`, ""},
		{"an incomplete set", "arc-index.json", `{"complete":false}`, "isn't a complete set's"},
		{"another file at the index's key", "arc-index.json", `x`, "isn't a complete set's"},
		{"an archive with no index", "arc-00003.tar", "x", "arc-00003.tar exists"},
		{"a manifest with no index", "m-00003.jsonl", "x", "m-00003.jsonl exists"},
	} {
		dest := newStreamStub()
		dest.objects[tt.key] = []byte(tt.body)
		rec := &recordingReporter{}
		err := tarToS3{source: tarStub(splitObjects(), 0), dest: listedStub{dest}, manifest: "s3://dest/m.jsonl", rep: rec,
			opts: []copierOption{noClobberOption(), withTarSplit(testSplit)}}.run(t)
		if tt.wantErr == "" {
			if err != nil || len(rec.events) != 1 || rec.events[0].op != opKept {
				t.Errorf("%s: error %v, events %+v; want it kept", tt.name, err, rec.events)
			}
		} else if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
			t.Errorf("%s: error %v, want %q", tt.name, err, tt.wantErr)
		}
		if len(dest.objects) != 1 || string(dest.objects[tt.key]) != tt.body {
			t.Errorf("%s: objects %q, want it alone, as it was", tt.name, slices.Sorted(maps.Keys(dest.objects)))
		}
	}
	dest := newStreamStub()
	if err := (tarToS3{source: tarStub(splitObjects(), 0), dest: listedStub{dest},
		opts: []copierOption{noClobberOption(), withTarSplit(testSplit)}}).run(t); err != nil || !readIndex(t, dest).Complete {
		t.Errorf("nothing there: %v", err)
	}
}

// countedIndex is a listedStub that counts the bytes read of the index.
type countedIndex struct {
	listedStub
	read *atomic.Int64
}

func (s countedIndex) Do(r *http.Request) (*http.Response, error) {
	resp, err := s.listedStub.Do(r)
	if err == nil && r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "-index.json") {
		resp.Body = io.NopCloser(indexReader{resp.Body, s.read})
	}
	return resp, err
}

type indexReader struct {
	io.Reader
	n *atomic.Int64
}

func (c indexReader) Read(p []byte) (int, error) {
	n, err := c.Reader.Read(p)
	c.n.Add(int64(n))
	return n, err
}

// --no-clobber reads only the start of an index, which can be over a gigabyte, to see whether it is complete (issue 391).
func TestTarSplitNoClobberLargeIndex(t *testing.T) {
	for _, complete := range []bool{true, false} {
		index := tarIndex{Version: tarIndexVersion, Complete: complete, Source: "s3://src/", Archives: make([]tarIndexEntry, 20000)}
		for i := range index.Archives {
			index.Archives[i] = tarIndexEntry{Name: fmt.Sprintf("arc-%05d.tar", i+1), FirstKey: strings.Repeat("k", 100)}
		}
		body, err := json.MarshalIndent(index, "", "  ") // as writeTarIndex writes it
		if err != nil {
			t.Fatal(err)
		}
		dest := newStreamStub()
		dest.objects["arc-index.json"] = body
		var read atomic.Int64
		rec := &recordingReporter{}
		err = tarToS3{source: tarStub(splitObjects(), 0), dest: countedIndex{listedStub{dest}, &read}, rep: rec,
			opts: []copierOption{noClobberOption(), withTarSplit(testSplit)}}.run(t)
		if complete && (err != nil || len(rec.events) != 1 || rec.events[0].op != opKept) {
			t.Errorf("a complete set: error %v, events %+v; want it kept", err, rec.events)
		}
		if !complete && (err == nil || !strings.Contains(err.Error(), "isn't a complete set's")) {
			t.Errorf("an incomplete set: error %v", err)
		}
		if n := read.Load(); n == 0 || n > 256<<10 {
			t.Errorf("complete %v: read %d of the index's %d bytes, want only its start", complete, n, len(body))
		}
	}
}

// With --skip-archived, a piece whose every object is skipped makes no archive and takes no number.
func TestTarSplitSkipArchived(t *testing.T) {
	objects := splitObjects()
	stub := tarStub(objects, 0)
	source := func(skipped ...string) httpClientFunc {
		return func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && slices.Contains(skipped, strings.TrimPrefix(r.URL.Path, "/")) {
				return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(
					"<Error><Code>InvalidObjectState</Code><StorageClass>GLACIER</StorageClass></Error>"))}, nil
			}
			return stub(r)
		}
	}
	opts := []copierOption{withSkipArchived(true), withTarSplit(testSplit)}
	dest := newStreamStub()
	if err := (tarToS3{source: source("k2", "k3"), dest: listedStub{dest}, opts: opts}).run(t); err != nil {
		t.Fatal(err)
	}
	index := readIndex(t, dest)
	if len(index.Archives) != 4 || index.Archives[1].Name != "arc-00002.tar" || index.Archives[1].FirstKey != "k3-large" ||
		index.Objects != 7 || !index.Complete {
		t.Errorf("index %+v, want 4 archives of 7 objects, k3-large's the second", index)
	}
	dest = newStreamStub()
	err := tarToS3{source: source(slices.Collect(maps.Keys(objects))...), dest: listedStub{dest}, opts: opts}.run(t)
	if err == nil || !strings.Contains(err.Error(), "no object was left to archive") {
		t.Errorf("every object skipped: error %v", err)
	}
	checkNothing(t, dest)
}

// What can't be split is refused before anything is uploaded: an object over 5 TiB, and more archives than have names.
func TestTarSplitRefused(t *testing.T) {
	for name, tt := range map[string]struct {
		source  httpClientFunc
		split   int64
		wantErr string
	}{
		"an object over 5 TiB": {largeListingStub(2, maxObjectSize), 1 << 40, "big-000 alone"},
		"too many archives":    {listingStub(tarSplitMaxPieces + 1), 1, "give a larger --tar-split"},
	} {
		dest := newStreamStub()
		err := tarToS3{source: tt.source, dest: listedStub{dest}, opts: []copierOption{withTarSplit(tt.split)}}.run(t)
		if err == nil || exitCode(err) != exitUsage || !strings.Contains(err.Error(), tt.wantErr) {
			t.Errorf("%s: error %v, exit %d; want %q, exit %d", name, err, exitCode(err), tt.wantErr, exitUsage)
		}
		checkNothing(t, dest)
	}
}

// Every name of the set is checked against the source, not only the one given.
func TestTarSplitInsideSource(t *testing.T) {
	sf := &selectFlags{}
	if err := (ruleFlag{sf: sf}).Set("*.tar"); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		source, tar, manifest string
		sel                   *selectFlags
		refused               string
	}{
		{source: "s3://b/logs/", tar: "s3://b/logs/x.tar", refused: "inside"},
		{source: "s3://b/logs-", tar: "s3://b/logs.tar", refused: "inside"}, // logs.tar isn't, logs-00001.tar is
		{source: "s3://b/logs-00077", tar: "s3://b/logs.tar", refused: "logs-00077.tar is inside"},
		{source: "s3://b/", tar: "s3://b/x.tar", sel: sf, refused: "x-index.json is inside"},
		{source: "s3://b/logs/", tar: "s3://b/x.tar", manifest: "s3://b/logs/m", refused: "--tar-manifest"},
		{source: "s3://b/logs/", tar: "s3://b/logs.tar"},
	} {
		_, err := NewTarUploader(false, tt.source, tt.tar, tt.manifest, 2, nil, offlineSession(t), uploadTemplate(), "", false,
			withSelection(tt.sel), withTarSplit(1<<40))
		if (tt.refused == "" && err != nil) || (tt.refused != "" && (err == nil || !strings.Contains(err.Error(), tt.refused))) {
			t.Errorf("%s --tar %s: error %v, want %q", tt.source, tt.tar, err, tt.refused)
		}
	}
}

// The packer never lets an archive's most pass its limit, and an object over it is alone.
func TestTarPacker(t *testing.T) {
	p := tarPacker{limit: 1 << 20}
	object := func(size int64) types.Object { return types.Object{Key: aws.String("k"), Size: aws.Int64(size)} }
	p.start(object(5 << 20))
	if p.add(object(0)) {
		t.Error("an object went in beside one over the limit")
	}
	p.start(object(100 << 10))
	n := 1
	for ; p.add(object(100 << 10)); n++ {
		if p.cur.most() > p.limit {
			t.Fatalf("%d objects make up to %d bytes, over %d", n+1, p.cur.most(), p.limit)
		}
	}
	if n != 9 {
		t.Errorf("%d objects of 100 KiB in 1 MiB, want 9", n)
	}
}

// The memory a split says it uses is what uploads in large parts do use, at most, over several archives.
func TestTarSplitMemory(t *testing.T) {
	saved := uploadPartLimit
	defer func() { uploadPartLimit = saved }()
	uploadPartLimit = 10 // parts of about 60 MiB, as a split of 550 GiB has
	const objects, size, split = 100, 2*transferPartSize + 1<<20, 550 << 20
	source := headWithoutBody(largeListingStub(objects, size))
	var archives atomic.Int64
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if strings.HasPrefix(r.URL.Host, "bucket.") {
			return source(r)
		}
		if r.Method == http.MethodHead {
			return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
		}
		if r.Method == http.MethodPost && r.URL.Query().Has("uploads") {
			archives.Add(1)
		}
		if r.Body != nil {
			if _, err := io.Copy(io.Discard, r.Body); err != nil {
				return nil, err
			}
		}
		resp := okResponse("<R><UploadId>u</UploadId></R>")
		resp.Header.Set("ETag", `"e"`)
		return resp, nil
	})
	cp, err := NewTarUploader(false, "s3://bucket/", "s3://dest/arc.tar", "", 4, nil, offlineSessionWith(t, client),
		uploadTemplate(), "", false, withTarSplit(split))
	if err != nil {
		t.Fatal(err)
	}
	var heap uint64
	waitOrFail(t, func() { heap, err = peakHeap(cp.copy) })
	if err != nil {
		t.Fatal(err)
	}
	sizes := transferSizes{part: tarPartSize(split)}
	said := tarMemory(sizes, 4)
	t.Logf("live heap peaked at %d MiB in parts of %d MiB; %d MiB said", heap>>20, sizes.part>>20, said>>20)
	if archives.Load() != 3 {
		t.Errorf("%d archives, want 3", archives.Load())
	}
	if int64(heap) > said {
		t.Errorf("live heap peaked at %d MiB, over the %d MiB said", heap>>20, said>>20)
	}
}
