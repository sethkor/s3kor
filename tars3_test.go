package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// tarToS3 is cp -r s3://bucket/ --tar s3://dest/arc.tar in a test: the source bucket is source's, and dest takes
// everything sent to any other.
type tarToS3 struct {
	source   httpClientFunc
	dest     aws.HTTPClient
	manifest string
	template transfermanager.UploadObjectInput
	rep      reporter
	opts     []copierOption
}

func (r tarToS3) run(t *testing.T) error {
	t.Helper()
	client := httpClientFunc(func(req *http.Request) (*http.Response, error) {
		if strings.HasPrefix(req.URL.Host, "bucket.") {
			return r.source(req)
		}
		return r.dest.Do(req)
	})
	if r.template.StorageClass == "" {
		r.template = uploadTemplate()
	}
	cp, err := NewTarUploader(false, "s3://bucket/", "s3://dest/arc.tar", r.manifest, 4, r.rep,
		offlineSessionWith(t, client), r.template, "", false, r.opts...)
	if err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, func() { err = cp.copy() })
	return err
}

// checkNothing fails unless dest holds no object and every multipart upload begun there was aborted.
func checkNothing(t *testing.T, dest *streamStub) {
	t.Helper()
	dest.mu.Lock()
	defer dest.mu.Unlock()
	if len(dest.objects) != 0 || dest.completed != 0 || dest.aborted != len(dest.creating) {
		t.Errorf("objects %q, %d uploads begun, %d aborted, %d completed; want no object, and every upload aborted",
			slices.Sorted(maps.Keys(dest.objects)), len(dest.creating), dest.aborted, dest.completed)
	}
}

func noClobberOption() copierOption {
	return withOverwrite(overwriteFlags{noClobber: aws.Bool(true), ifSizeDiffer: aws.Bool(false),
		ifSourceNewer: aws.Bool(false)})
}

// --tar s3://... uploads the archive in parts, whole and readable, and then the manifest: to S3, with its own Content-Type and
// in STANDARD, or to a file. The size worked out from the listing is right.
func TestTarToS3(t *testing.T) {
	big := pattern(3*transferPartSize + 1000)
	objects := map[string]tarObject{
		"data/a.txt": {body: []byte("hello"), headers: map[string]string{"x-amz-meta-owner": "me"}},
		"data/dir/":  {body: []byte{}},
		"data/big":   {body: big},
		"data/" + strings.Repeat("long-name/", 30) + "é.txt": {body: pattern(700)},
	}
	for _, manifest := range []string{"s3://dest/arc.jsonl", filepath.Join(t.TempDir(), "arc.jsonl")} {
		dest := newStreamStub()
		rec := &recordingReporter{}
		template := uploadTemplate()
		template.StorageClass = StorageClassOptimizeIA
		if err := (tarToS3{source: tarStub(objects, 0), dest: dest, manifest: manifest, template: template,
			rep: rec}).run(t); err != nil {
			t.Fatal(err)
		}
		archive := dest.objects["arc.tar"]
		entries := readTar(t, bytes.NewReader(archive))
		if len(entries) != len(objects)+1 || entries[len(entries)-1].hdr.Name != tarManifestName {
			t.Fatalf("%d entries, want the %d objects and the manifest last", len(entries), len(objects))
		}
		for _, e := range entries[:len(entries)-1] {
			if want := objects[e.hdr.Name].body; !bytes.Equal(e.data, want) {
				t.Errorf("%s: %d bytes, want the object's %d", e.hdr.Name, len(e.data), len(want))
			}
		}
		if dest.completed != 1 || dest.aborted != 0 {
			t.Errorf("%d uploads completed, %d aborted; want the archive's one, completed", dest.completed, dest.aborted)
		}
		h := dest.headers["arc.tar"]
		if h.Get("Content-Type") != tarContentType || h.Get("X-Amz-Storage-Class") != "STANDARD_IA" {
			t.Errorf("the archive's headers %v, want %s in STANDARD_IA", h, tarContentType)
		}

		got := dest.objects["arc.jsonl"]
		if isS3URI(manifest) {
			h := dest.headers["arc.jsonl"]
			if h.Get("Content-Type") != tarManifestContentType || h.Get("X-Amz-Storage-Class") != "STANDARD" {
				t.Errorf("the manifest's headers %v, want %s in STANDARD", h, tarManifestContentType)
			}
		} else if b, err := os.ReadFile(manifest); err != nil {
			t.Error(err)
		} else {
			got = b
		}
		if !bytes.Equal(got, entries[len(entries)-1].data) || len(got) == 0 {
			t.Errorf("%s: %d bytes, want the archive's own manifest", manifest, len(got))
		}

		rec.check(t)
		if len(rec.events) != len(objects) || !strings.HasPrefix(rec.events[0].dst, "s3://dest/arc.tar:data/") {
			t.Errorf("events %+v, want one per object, into the archive", rec.events)
		}

		var est tarEstimate
		for k, o := range objects {
			est.add(types.Object{Key: aws.String(k), Size: aws.Int64(int64(len(o.body))),
				ETag:         aws.String(fmt.Sprintf(`"etag-%d"`, len(o.body))),
				LastModified: aws.Time(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)), StorageClass: "STANDARD"})
		}
		// The user metadata, which the listing doesn't have, fits in its entry's padding here, so known is exact.
		if n := int64(len(archive)); est.known() != n || est.most() <= n {
			t.Errorf("estimated %d to %d bytes, the archive is %d", est.known(), est.most(), n)
		}
	}
}

// An archive that would miss an object, or part of one, isn't uploaded: the upload is aborted, there is no object and
// no manifest, and a manifest file that was there stays as it was.
func TestTarToS3FailureAborts(t *testing.T) {
	big := pattern(6 * transferPartSize)
	ok := map[string]tarObject{"big": {body: big}, "small": {body: []byte("ok")}}
	denied := map[string]tarObject{"big": {body: big}, "small": {body: []byte("ok"), denyGet: true}}
	noList := func(from int64) httpClientFunc {
		var lists atomic.Int64
		stub := tarStub(ok, 0)
		return func(r *http.Request) (*http.Response, error) {
			if r.URL.Query().Get("list-type") == "2" && lists.Add(1) >= from {
				return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{},
					Body: io.NopCloser(strings.NewReader("<Error><Code>AccessDenied</Code></Error>"))}, nil
			}
			return stub(r)
		}
	}
	for _, tt := range []struct {
		name    string
		source  httpClientFunc
		begun   bool // the multipart upload has begun by the time it fails
		wantErr []string
	}{
		{"an object can't be read", tarStub(denied, 0), false, []string{"small", "AccessDenied", "arc.tar not written"}},
		{"an object fails part way", tarStub(ok, 5*transferPartSize), true,
			[]string{"big", "failed after", "arc.tar not written", "aborted"}},
		{"the sizing listing", noList(1), false, []string{"arc.tar", "AccessDenied"}},
		{"the listing archived", noList(2), false, []string{"AccessDenied", "arc.tar not written"}},
		{"a key that can't be archived, found before the upload", tarStub(map[string]tarObject{"big": {body: big}, "../x": {body: []byte("x")}}, 0),
			false, []string{"../x", "arc.tar not written", "1 of the source's keys", "--exclude"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dest := newStreamStub()
			manifest := filepath.Join(t.TempDir(), "m.jsonl")
			if err := os.WriteFile(manifest, []byte("old"), 0o600); err != nil {
				t.Fatal(err)
			}
			err := tarToS3{source: tt.source, dest: dest, manifest: manifest}.run(t)
			if err == nil || exitCode(err) != exitFailed {
				t.Fatalf("error %v, exit %d; want exit %d", err, exitCode(err), exitFailed)
			}
			for _, want := range tt.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q, want it to say %q", err, want)
				}
			}
			checkNothing(t, dest)
			if tt.begun && len(dest.creating) != 1 {
				t.Error("no multipart upload was begun, so its abort wasn't tested")
			}
			if b, err := os.ReadFile(manifest); err != nil || string(b) != "old" {
				t.Errorf("the manifest file is %q (%v), want it as it was", b, err)
			}
		})
	}
}

// An interrupt aborts the upload and stops the downloads, and leaves no object and no manifest.
func TestTarToS3Interrupted(t *testing.T) {
	saved := streamContext
	defer func() { streamContext = saved }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	streamContext = func() (context.Context, context.CancelFunc) { return ctx, cancel }
	stub := tarStub(map[string]tarObject{"big": {body: pattern(4 * transferPartSize)}, "slow": {body: []byte("x")}}, 0)
	source := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/slow" { // never answers: only the interrupt ends it
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		return stub(r)
	})
	dest := newStreamStub()
	watched := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		resp, err := dest.Do(r)
		if r.URL.Query().Has("partNumber") {
			cancel()
		}
		return resp, err
	})
	manifest := filepath.Join(t.TempDir(), "m.jsonl")
	err := tarToS3{source: source, dest: watched, manifest: manifest}.run(t)
	if err == nil || !strings.Contains(err.Error(), "interrupted") || strings.Contains(err.Error(), "slow") {
		t.Errorf("error %v, want interrupted, and not the download it stopped", err)
	}
	checkNothing(t, dest)
	if len(dest.creating) != 1 {
		t.Error("no multipart upload was begun, so its abort wasn't tested")
	}
	if _, err := os.Stat(manifest); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the manifest file: %v, want none", err)
	}
}

// The request that makes the object failing with no refusal from S3 leaves it unknown whether the archive is there, and
// the error says so: S3 finishes it here, and its answer never arrives. Refused, it is a plain failure.
func TestTarToS3Unconfirmed(t *testing.T) {
	saved := streamContext
	defer func() { streamContext = saved }()
	for name, size := range map[string]int{"one PutObject": 1, "multipart": 4 * transferPartSize} {
		for _, refused := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, refused %v", name, refused), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				streamContext = func() (context.Context, context.CancelFunc) { return ctx, cancel }
				dest := newStreamStub()
				last := func(r *http.Request) bool {
					q := r.URL.Query()
					return (r.Method == http.MethodPut && !q.Has("partNumber")) ||
						(r.Method == http.MethodPost && q.Has("uploadId"))
				}
				client := refuse(dest, last)
				if !refused {
					client = func(r *http.Request) (*http.Response, error) {
						resp, err := dest.Do(r)
						if last(r) {
							cancel()
							return nil, context.Canceled
						}
						return resp, err
					}
				}
				manifest := filepath.Join(t.TempDir(), "m.jsonl")
				err := tarToS3{source: tarStub(map[string]tarObject{"a": {body: pattern(size)}}, 0), dest: client,
					manifest: manifest}.run(t)
				if err == nil || exitCode(err) != exitFailed ||
					strings.Contains(err.Error(), "may have been written") == refused ||
					strings.Contains(err.Error(), "not written: ") != refused {
					t.Errorf("error %v, exit %d", err, exitCode(err))
				}
				if _, there := dest.objects["arc.tar"]; there == refused {
					t.Errorf("the archive is there: %v", there)
				}
				if _, err := os.Stat(manifest); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("the manifest file: %v, want none", err)
				}
			})
		}
	}
}

// refuse answers 403 to dest's requests that match, and passes on the rest.
func refuse(dest *streamStub, match func(*http.Request) bool) httpClientFunc {
	return func(r *http.Request) (*http.Response, error) {
		if match(r) {
			if r.Body != nil {
				_, _ = io.Copy(io.Discard, r.Body)
			}
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{},
				Body: io.NopCloser(strings.NewReader("<Error><Code>AccessDenied</Code></Error>"))}, nil
		}
		return dest.Do(r)
	}
}

// The upload itself failing ends the run, reported once, with no manifest; one whose abort fails too says that its
// parts may be left.
func TestTarToS3UploadFails(t *testing.T) {
	source := tarStub(map[string]tarObject{"a": {body: pattern(4 * transferPartSize)}, "b": {body: []byte("b")}}, 0)
	for _, abortFails := range []bool{false, true} {
		dest := newStreamStub()
		client := refuse(dest, func(r *http.Request) bool {
			return r.URL.Query().Has("partNumber") || (abortFails && r.Method == http.MethodDelete)
		})
		rec := &recordingReporter{}
		err := tarToS3{source: source, dest: client, manifest: "s3://dest/m.jsonl", rep: rec}.run(t)
		if !strings.Contains(strings.Join(rec.notes, "\n"), "no manifest was written: any already at s3://dest/m.jsonl") {
			t.Errorf("notes %q, want one that no manifest was written", rec.notes)
		}
		var list copyErrorList
		if !errors.As(err, &list) || len(list.errorList) != 1 || !strings.Contains(err.Error(), "the upload failed") {
			t.Errorf("error %v, want the upload's failure once", err)
		}
		// The abort's command, for the parts left.
		if got := strings.Contains(fmt.Sprint(err), "may still hold its parts") &&
			strings.Contains(fmt.Sprint(err), ": s3kor rm --multi-part-only --upload-id "); got != abortFails {
			t.Errorf("abort refused: %v; error %v", abortFails, err)
		}
		if len(dest.objects) != 0 || (!abortFails && dest.aborted != 1) {
			t.Errorf("objects %d, aborted %d; want none, and the upload aborted", len(dest.objects), dest.aborted)
		}
	}
}

// A manifest that can't be uploaded fails the run, and the archive, which is complete, stays.
func TestTarToS3ManifestFails(t *testing.T) {
	dest := newStreamStub()
	client := refuse(dest, func(r *http.Request) bool { return r.URL.Path == "/m.jsonl" })
	err := tarToS3{source: tarStub(map[string]tarObject{"a": {body: []byte("a")}}, 0), dest: client,
		manifest: "s3://dest/m.jsonl"}.run(t)
	if err == nil || exitCode(err) != exitFailed || !strings.Contains(err.Error(), "m.jsonl (the manifest) not written") ||
		!strings.Contains(err.Error(), "s3://dest/arc.tar is complete") {
		t.Errorf("error %v, want the manifest's, saying the archive is complete", err)
	}
	if n := len(readTar(t, bytes.NewReader(dest.objects["arc.tar"]))); n != 2 {
		t.Errorf("the archive has %d entries, want the object and the manifest", n)
	}
}

// --no-clobber: an archive that exists is kept without reading the source; a manifest that exists stops the run, so no
// archive is left beside another one's manifest; an archive made meanwhile is kept, and no manifest is written.
func TestTarToS3NoClobber(t *testing.T) {
	source := tarStub(map[string]tarObject{"a": {body: []byte("a")}}, 0)
	unread := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		t.Errorf("the source was read: %s %s", r.Method, r.URL)
		return source(r)
	})
	file := filepath.Join(t.TempDir(), "m.jsonl")
	if err := os.WriteFile(file, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("the archive exists", func(t *testing.T) {
		dest, rec := newStreamStub(), &recordingReporter{}
		dest.objects["arc.tar"] = []byte("old")
		if err := (tarToS3{source: unread, dest: dest, manifest: file, rep: rec,
			opts: []copierOption{noClobberOption()}}).run(t); err != nil {
			t.Fatal(err)
		}
		if string(dest.objects["arc.tar"]) != "old" || len(rec.events) != 1 || rec.events[0].op != opKept {
			t.Errorf("archive %q, events %+v; want it kept", dest.objects["arc.tar"], rec.events)
		}
		if !strings.Contains(strings.Join(rec.notes, "\n"), "no manifest was written") {
			t.Errorf("notes %q, want one that no manifest was written", rec.notes)
		}
	})
	for _, manifest := range []string{file, "s3://dest/m.jsonl"} {
		t.Run("the manifest exists: "+filepath.Ext(manifest)+fmt.Sprint(isS3URI(manifest)), func(t *testing.T) {
			dest := newStreamStub()
			dest.objects["m.jsonl"] = []byte("old")
			err := tarToS3{source: unread, dest: dest, manifest: manifest, opts: []copierOption{noClobberOption()}}.run(t)
			if err == nil || !strings.Contains(err.Error(), "--no-clobber keeps it") {
				t.Errorf("error %v, want the manifest's", err)
			}
			if len(dest.objects) != 1 {
				t.Error("something was written")
			}
		})
	}
	t.Run("the archive is made meanwhile", func(t *testing.T) {
		dest, rec := newStreamStub(), &recordingReporter{}
		racing := httpClientFunc(func(r *http.Request) (*http.Response, error) {
			dest.mu.Lock()
			dest.objects["arc.tar"] = []byte("raced")
			dest.mu.Unlock()
			return source(r)
		})
		if err := (tarToS3{source: racing, dest: dest, manifest: "s3://dest/m.jsonl", rep: rec,
			opts: []copierOption{noClobberOption()}}).run(t); err != nil {
			t.Fatal(err)
		}
		if string(dest.objects["arc.tar"]) != "raced" || len(dest.objects) != 1 {
			t.Errorf("objects %q, want the raced archive alone", dest.objects)
		}
		if n := len(rec.events); n == 0 || rec.events[n-1].op != opKept {
			t.Errorf("events %+v, want the last to be kept", rec.events)
		}
		if !strings.Contains(strings.Join(rec.notes, "\n"), "no manifest was written") {
			t.Errorf("notes %q, want one that no manifest was written", rec.notes)
		}
	})
}

// An archived object fails the archive, unless --skip-archived leaves it out.
func TestTarToS3SkipArchived(t *testing.T) {
	stub := tarStub(map[string]tarObject{"a": {body: []byte("a")}, "cold": {body: []byte("c")}}, 0)
	source := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/cold" {
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(
				"<Error><Code>InvalidObjectState</Code><StorageClass>GLACIER</StorageClass></Error>"))}, nil
		}
		return stub(r)
	})
	dest := newStreamStub()
	if err := (tarToS3{source: source, dest: dest}).run(t); err == nil || archivedCount(err) != 1 {
		t.Errorf("error %v, want the archived object's", err)
	}
	checkNothing(t, dest)
	if err := (tarToS3{source: source, dest: dest, opts: []copierOption{withSkipArchived(true)}}).run(t); err != nil {
		t.Fatal(err)
	}
	if n := len(readTar(t, bytes.NewReader(dest.objects["arc.tar"]))); n != 2 {
		t.Errorf("%d entries, want a and the manifest", n)
	}
}

// A source with nothing to archive, a mistyped prefix say, never replaces an archive with an empty one: neither where
// the listing is empty, nor where --skip-archived skips all there is.
func TestTarToS3Nothing(t *testing.T) {
	cold := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/cold" {
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(
				"<Error><Code>InvalidObjectState</Code><StorageClass>GLACIER</StorageClass></Error>"))}, nil
		}
		return tarStub(map[string]tarObject{"cold": {body: []byte("c")}}, 0)(r)
	})
	for _, tt := range []struct {
		name   string
		source httpClientFunc
		exit   int
		want   string
	}{
		{"an empty listing", tarStub(nil, 0), exitUsage, "no object to archive"},
		{"all skipped", cold, exitFailed, "no object was left to archive"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dest := newStreamStub()
			dest.objects["arc.tar"], dest.objects["m.jsonl"] = []byte("old"), []byte("old")
			err := tarToS3{source: tt.source, dest: dest, manifest: "s3://dest/m.jsonl",
				opts: []copierOption{withSkipArchived(true)}}.run(t)
			if err == nil || exitCode(err) != tt.exit || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %v, exit %d; want %q, exit %d", err, exitCode(err), tt.want, tt.exit)
			}
			if string(dest.objects["arc.tar"]) != "old" || string(dest.objects["m.jsonl"]) != "old" {
				t.Errorf("objects %q, want the old archive and manifest untouched", dest.objects)
			}
		})
	}
}

// An archive over 5 TiB is refused before anything is uploaded; one whose source outgrows the parts its listing allowed
// for is aborted, with an error that says so.
func TestTarToS3Size(t *testing.T) {
	dest := newStreamStub()
	err := tarToS3{source: largeListingStub(6, 1<<40), dest: dest}.run(t)
	if err == nil || exitCode(err) != exitUsage || !strings.Contains(err.Error(), "5 TiB") {
		t.Errorf("error %v, exit %d; want refused as over 5 TiB (exit %d)", err, exitCode(err), exitUsage)
	}
	checkNothing(t, dest)

	saved := uploadPartLimit
	defer func() { uploadPartLimit = saved }()
	uploadPartLimit = 2
	before := tarStub(map[string]tarObject{"a": {body: []byte("a")}}, 0)
	after := tarStub(map[string]tarObject{"a": {body: pattern(4 * transferPartSize)}}, 0)
	var lists atomic.Int64
	growing := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("list-type") == "2" && lists.Add(1) == 1 {
			return before(r)
		}
		return after(r)
	})
	for _, skip := range []bool{false, true} { // with --skip-archived, restored objects may be why
		lists.Store(0)
		dest = newStreamStub()
		err = tarToS3{source: growing, dest: dest, opts: []copierOption{withSkipArchived(skip)}}.run(t)
		if err == nil || !strings.Contains(err.Error(), "the source grew") ||
			strings.Contains(err.Error(), "are restored") != skip {
			t.Errorf("skip archived %t: error %v, want the source to have grown, or objects restored if skipping", skip, err)
		}
		checkNothing(t, dest)
		if len(dest.creating) != 1 {
			t.Errorf("skip archived %t: no multipart upload was begun, so its abort wasn't tested", skip)
		}
	}
}

// With --skip-archived, objects in an archived class may be left out, so they count towards the parts alone, not the
// 5 TiB limit or an S3KOR_OPT_ class. Without it they count as any other.
func TestTarEstimateSkipArchived(t *testing.T) {
	const size = 6 << 40
	for _, skip := range []bool{true, false} {
		est := tarEstimate{skipArchived: skip}
		for key, class := range map[string]types.ObjectStorageClass{"a": types.ObjectStorageClassGlacier,
			"b": types.ObjectStorageClassDeepArchive, "c": types.ObjectStorageClassStandard} {
			n := int64(size)
			if key == "c" {
				n = 1000
			}
			est.add(types.Object{Key: aws.String(key), Size: aws.Int64(n), StorageClass: class})
		}
		if small := est.most() < 1<<20; small != skip || (est.archived >= 2*size) != skip {
			t.Errorf("skip %v: up to %d bytes and %d archived; want the archived objects apart only when skipped", skip,
				est.most(), est.archived)
		}
	}
}

func TestTarPartSize(t *testing.T) {
	for most, want := range map[int64]int64{
		1 << 20:   minPartSize,
		40 << 30:  minPartSize,
		500 << 30: (550<<30 + 9999) / 10000,
		5 << 40:   (5<<40 + 5<<40/10 + 9999) / 10000, // the largest archive taken has its tenth to spare too
		20 << 40:  (5<<40 + 5<<40/10 + 9999) / 10000, // mostly objects that --skip-archived may skip
	} {
		if got := tarPartSize(most); got != want {
			t.Errorf("tarPartSize(%d) = %d, want %d", most, got, want)
		}
	}
	// Whatever the size, up to the largest archive taken, it and a tenth more fit in S3's 10,000 parts.
	for _, most := range []int64{0, 1, 1 << 20, 45 << 30, 46 << 30, 100<<30 + 1, 1 << 40, 5<<40 - 1, 5 << 40} {
		if size := tarPartSize(most); size < minPartSize || size*10000 < most+most/10 {
			t.Errorf("tarPartSize(%d) = %d: %d bytes don't fit in 10,000 parts", most, size, most+most/10)
		}
	}
}

// An archive that can't be ended (a full TMPDIR, say) is reported by that cause, not only as a cancelled upload.
func TestTarToS3ArchiveFails(t *testing.T) {
	dest := newStreamStub()
	source := tarStub(map[string]tarObject{"a": {body: pattern(2*transferPartSize + 1)}}, 0)
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if strings.HasPrefix(r.URL.Host, "bucket.") {
			return source(r)
		}
		return dest.Do(r)
	})
	cp, err := NewTarUploader(false, "s3://bucket/", "s3://dest/arc.tar", "", 4, nil, offlineSessionWith(t, client),
		uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.tar.archive.spool.Close(); err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, func() { err = cp.copy() })
	if err == nil || exitCode(err) != exitFailed ||
		!strings.Contains(err.Error(), "the archive couldn't be made (writing the manifest") {
		t.Errorf("error %v, want the manifest's temporary file named as the cause", err)
	}
	checkNothing(t, dest)
}

// The archive or its manifest inside the source being archived is refused, unless a filter leaves it out.
func TestTarToS3InsideSource(t *testing.T) {
	exclude := func(pattern string) *selectFlags {
		sf := &selectFlags{}
		if err := (ruleFlag{sf: sf}).Set(pattern); err != nil {
			t.Fatal(err)
		}
		return sf
	}
	for _, tt := range []struct {
		source, tar, manifest string
		sel                   *selectFlags
		refused               string
	}{
		{source: "s3://b/logs/", tar: "s3://b/logs/x.tar", refused: "--tar s3://b/logs/x.tar is inside"},
		{source: "s3://b", tar: "s3://b/x.tar", refused: "inside"},
		{source: "s3://b/logs", tar: "s3://b/logs.tar", refused: "inside"}, // the prefix logs takes logs.tar
		{source: "s3://b/logs/", tar: "s3://b//logs/x.tar", refused: "inside"},
		{source: "s3://b/logs/", tar: "s3://b/x.tar", manifest: "s3://b/logs/m", refused: "--tar-manifest"},
		{source: "s3://b/logs/", tar: "s3://b/logs.tar"},
		{source: "s3://b/logs/", tar: "s3://other/logs/x.tar"},
		{source: "s3://b/logs/*.gz", tar: "s3://b/logs/x.tar", sel: &selectFlags{}},
		{source: "s3://b/", tar: "s3://b/x.tar", sel: exclude("*.tar")},
	} {
		_, err := NewTarUploader(false, tt.source, tt.tar, tt.manifest, 2, nil, offlineSession(t), uploadTemplate(), "",
			false, withSelection(tt.sel))
		if (tt.refused == "" && err != nil) || (tt.refused != "" && (err == nil || !strings.Contains(err.Error(), tt.refused))) {
			t.Errorf("%s --tar %s --tar-manifest %q: error %v, want %q", tt.source, tt.tar, tt.manifest, err, tt.refused)
		}
	}
}

// What cp's flags may be with an S3 --tar, and what still can't be with a file.
func TestTarToS3Flags(t *testing.T) {
	manifest := *cpTarManifest
	defer func() { *cpTarManifest = manifest }()
	for _, tt := range []struct {
		args    []string
		wantErr string // "" accepted
	}{
		{[]string{"--tar", "s3://d/k.tar"}, ""},
		{[]string{"--tar", "S3://d/k.tar", "--dest-profile", "p", "--no-clobber", "--tar-manifest", "s3://d/m"}, ""},
		{[]string{"--tar", "s3://d/k.tar", "--storage-class", StorageClassOptimizeIA, "--tar-manifest", "m"}, ""},
		{[]string{"--tar", "s3://d"}, "name the object"},
		{[]string{"--tar", "s3://d/p/"}, "name the object"},
		{[]string{"--tar", "s3://d/k.tar", "--tar-manifest", "s3://d/"}, "name the object"},
		{[]string{"--tar", "s3://d/k.tar", "--tar-manifest", "s3://d//k.tar"}, "different object"},
		{[]string{"--tar", "s3://d/k.tar", "--if-size-differ"}, "--no-clobber works"},
		{[]string{"--tar", "s3://d/k.tar", "--part-size", "64MiB"}, "--part-size"},
		{[]string{"--tar", "k.tar", "--no-clobber"}, "--no-clobber"},
		{[]string{"--tar", "k.tar", "--dest-profile", "p"}, "--dest-profile"},
		{[]string{"--tar", "k.tar", "--tar-manifest", "s3://d/m"}, "only with an archive that does"},
	} {
		*cpTarManifest = ""
		_, _, err := cpParse(t, append([]string{"cp", "-r", "s3://b/p/"}, tt.args...)...)
		if (tt.wantErr == "" && err != nil) || (tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr))) {
			t.Errorf("%q: error %v, want %q", tt.args, err, tt.wantErr)
		}
	}
}

// Checking that the manifest's file can be written leaves no file behind, and one that is there as it was.
func TestCheckWritable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "m")
	if err := checkWritable(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the file it checked with is left: %v", err)
	}
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := checkWritable(path); err != nil {
		t.Error(err)
	}
	if b, _ := os.ReadFile(path); string(b) != "old" {
		t.Errorf("the file is %q, want it as it was", b)
	}
	for _, bad := range []string{dir, filepath.Join(dir, "missing", "m")} {
		if checkWritable(bad) == nil {
			t.Errorf("%s: no error", bad)
		}
	}
	if err := checkWritable(os.DevNull); err != nil {
		t.Error(err)
	}
}

// The headers that describe the archive aren't the manifest's, and --content-type needs no --metadata-directive.
// The archive gets its flags' properties. The manifest gets them too, but for the archive's own headers and its storage
// class: it is always in STANDARD, to be read without a restore.
func TestTarToS3Properties(t *testing.T) {
	dest := newStreamStub()
	template := uploadTemplate()
	template.StorageClass = tmtypes.StorageClassDeepArchive
	if err := (tarToS3{source: tarStub(map[string]tarObject{"a": {body: []byte("a")}}, 0), dest: dest,
		template: template, manifest: "s3://dest/m.jsonl", opts: []copierOption{withObjectProps(testProps("application/x-custom",
			map[string]string{"owner": "me"}, nil))}}).run(t); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{"arc.tar": "application/x-custom", "m.jsonl": tarManifestContentType} {
		h, class := dest.headers[key], tmtypes.StorageClassStandard
		if key == "arc.tar" {
			class = tmtypes.StorageClassDeepArchive
		}
		if h.Get("Content-Type") != want || h.Get("X-Amz-Meta-Owner") != "me" ||
			h.Get("X-Amz-Storage-Class") != string(class) {
			t.Errorf("%s: headers %v, want Content-Type %s, the metadata and %s", key, h, want, class)
		}
	}
}

// Memory doesn't grow with the archive: 275 MiB of large objects through it hold about the 100 MiB read ahead and the
// upload's few parts.
func TestTarToS3MemoryBounded(t *testing.T) {
	const objects, size = 25, 2*transferPartSize + 1<<20
	const maxHeap = 192 << 20
	source := headWithoutBody(largeListingStub(objects, size))
	var uploaded atomic.Int64
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if strings.HasPrefix(r.URL.Host, "bucket.") {
			return source(r)
		}
		if r.Body != nil {
			n, err := io.Copy(io.Discard, r.Body)
			if err != nil {
				return nil, err
			}
			uploaded.Add(n)
		}
		resp := okResponse("<R><UploadId>u</UploadId></R>")
		resp.Header.Set("ETag", `"e"`)
		return resp, nil
	})
	cp, err := NewTarUploader(false, "s3://bucket/", "s3://dest/arc.tar", "", 4, nil, offlineSessionWith(t, client),
		uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	var heap uint64
	waitOrFail(t, func() { heap, err = peakHeap(cp.copy) })
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("live heap peaked at %d MiB", heap>>20)
	if heap > maxHeap {
		t.Errorf("live heap peaked at %d MiB, want at most %d MiB", heap>>20, maxHeap>>20)
	}
	if n := uploaded.Load(); n < objects*size {
		t.Errorf("uploaded %d bytes, want over %d", n, objects*size)
	}
}

// A manifest file that can't be written to its end is never left cut off: a new one is removed, an old one emptied.
func TestWriteManifestFileFails(t *testing.T) {
	cut := func() io.Reader {
		return io.MultiReader(strings.NewReader(`{"name":"a"}`+"\n"), iotest.ErrReader(errors.New("disk full")))
	}
	path := filepath.Join(t.TempDir(), "m.jsonl")
	if err := writeManifestFile(path, cut(), false); err == nil {
		t.Error("a new file: no error")
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a new file: %v, want it removed", err)
	}
	if err := os.WriteFile(path, []byte("an older archive's"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeManifestFile(path, cut(), false); err == nil {
		t.Error("an old file: no error")
	}
	if b, err := os.ReadFile(path); err != nil || len(b) != 0 {
		t.Errorf("an old file: %q (%v), want it empty", b, err)
	}
}
