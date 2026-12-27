package main

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// uploadPages answers ListMultipartUploads for prefix logs/ with two pages of two uploads each, and ListParts: a.bin has
// three parts over two pages, b.bin none, c.bin has ended since, and d.bin's are partsStatus's.
func uploadPages(t *testing.T, partsStatus int) *fakeS3 {
	upload := func(key, id, class string) string {
		return `<Upload><Key>` + key + `</Key><UploadId>` + id + `</UploadId><Initiated>2026-01-02T03:04:05Z</Initiated>` +
			class + `</Upload>`
	}
	return &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		q := r.URL.Query()
		switch id := q.Get("uploadId"); {
		case q.Has("uploads"):
			if got := q.Get("prefix"); got != "logs/" {
				t.Errorf("listed the uploads under %q, want logs/", got)
			}
			if q.Get("key-marker") == "" {
				return 200, nil, `<ListMultipartUploadsResult><IsTruncated>true</IsTruncated>` +
					`<NextKeyMarker>logs/b.bin</NextKeyMarker><NextUploadIdMarker>idb</NextUploadIdMarker>` +
					upload("logs/a.bin", "ida", "<StorageClass>GLACIER_IR</StorageClass>") + upload("logs/b.bin", "idb", "") +
					`</ListMultipartUploadsResult>`
			}
			return 200, nil, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated>` +
				upload("logs/c.bin", "idc", "") + upload("logs/d.bin", "idd", "") + `</ListMultipartUploadsResult>`
		case id == "ida" && q.Get("part-number-marker") == "":
			return 200, nil, `<ListPartsResult><IsTruncated>true</IsTruncated><NextPartNumberMarker>2</NextPartNumberMarker>` +
				`<Part><PartNumber>1</PartNumber><Size>1024</Size></Part><Part><PartNumber>2</PartNumber><Size>1024</Size></Part>` +
				`</ListPartsResult>`
		case id == "ida":
			return 200, nil, `<ListPartsResult><IsTruncated>false</IsTruncated>` +
				`<Part><PartNumber>3</PartNumber><Size>512</Size></Part></ListPartsResult>`
		case id == "idc":
			return 404, nil, s3Error("NoSuchUpload")
		case id == "idd" && partsStatus != 200:
			return partsStatus, nil, s3Error("AccessDenied")
		}
		return 200, nil, `<ListPartsResult><IsTruncated>false</IsTruncated></ListPartsResult>`
	}}
}

// lsUploads is ls --multi-part of s3://bkt/logs/ through fake.
func lsUploads(t *testing.T, fake *fakeS3, sf *selectFlags, jsonRep *jsonReporter) (string, error) {
	t.Helper()
	source := &url.URL{Scheme: "s3", Host: "bkt", Path: "/logs/"}
	sel, err := resolveSelection(source, sf, false)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err = listUploads(offlineSessionWith(t, fake).s3Client(), *source, sel, 4, &out, jsonRep)
	return out.String(), err
}

func TestLsUploads(t *testing.T) {
	const a = "2026-01-02T03:04:05Z\tGLACIER_IR\t3 parts\t2.5 KiB\tida\tlogs/a.bin\n"
	const b = "2026-01-02T03:04:05Z\tSTANDARD\t0 parts\t0 B\tidb\tlogs/b.bin\n"
	out, err := lsUploads(t, uploadPages(t, 200), nil, nil)
	if want := a + b + "2026-01-02T03:04:05Z\tSTANDARD\t0 parts\t0 B\tidd\tlogs/d.bin\n"; err != nil || out != want {
		t.Errorf("error %v, printed:\n%swant:\n%s", err, out, want)
	}

	// Parts that can't be listed don't hide the upload, but fail the run.
	out, err = lsUploads(t, uploadPages(t, 403), nil, nil)
	if want := a + b + "2026-01-02T03:04:05Z\tSTANDARD\t-\t-\tidd\tlogs/d.bin\n"; out != want {
		t.Errorf("printed:\n%swant:\n%s", out, want)
	}
	if err == nil || exitCode(err) != exitFailed || !strings.Contains(err.Error(), "the parts of 1 upload couldn't be listed") {
		t.Errorf("error %v, want one for the parts of 1 upload", err)
	}

	denied := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 403, nil, s3Error("AccessDenied") }}
	if out, err = lsUploads(t, denied, nil, nil); err == nil || out != "" {
		t.Errorf("a refused listing: error %v, printed %q", err, out)
	}
}

// The date filters compare an upload's start, and one they leave out isn't asked for its parts.
func TestLsUploadsFilters(t *testing.T) {
	sf := &selectFlags{attrs: attrFilter{older: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
	fake := uploadPages(t, 200)
	if out, err := lsUploads(t, fake, sf, nil); err != nil || out != "" || len(fake.calls) != 2 {
		t.Errorf("error %v, printed %q, requests %q; want nothing listed, by the two pages alone", err, out, fake.calls)
	}
}

func TestLsUploadsJSON(t *testing.T) {
	var out bytes.Buffer
	j := newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	plain, err := lsUploads(t, uploadPages(t, 403), nil, j)
	if err == nil || plain != "" {
		t.Errorf("error %v, plain output %q", err, plain)
	}
	_ = j.end(err) // as switchCommand does: no second error or summary
	records, summary := parseJSONLines(t, out.String())
	if len(records) != 4 {
		t.Fatalf("records %+v, want a, b, d and the error", records)
	}
	a, d := records[0], records[2]
	if a.Op != "multipart_upload" || a.Src != "s3://bkt/logs/a.bin" || a.Key != "logs/a.bin" || a.UploadID != "ida" ||
		a.Started != "2026-01-02T03:04:05Z" || a.StorageClass != "GLACIER_IR" || aws.ToInt64(a.Parts) != 3 ||
		aws.ToInt64(a.Size) != 2560 {
		t.Errorf("record %+v, want a.bin's", a)
	}
	if d.UploadID != "idd" || d.Parts != nil || d.Size != nil {
		t.Errorf("record %+v, want d.bin's, without parts or size", d)
	}
	if records[3].Op != "error" || aws.ToInt64(summary.Uploads) != 3 || *summary.Bytes != 2560 || *summary.Objects != 0 ||
		*summary.Failed != 1 {
		t.Errorf("error %+v, summary %+v; want 3 uploads, 2560 bytes, 1 failure", records[3], summary)
	}
}

func TestCheckLsUploads(t *testing.T) {
	given := &optionalValue{value: "s3://b/", given: true}
	for name, c := range map[string]struct {
		uri      *optionalValue
		versions bool
		sf       selectFlags
		ok       bool
	}{
		"a prefix":       {uri: given, ok: true},
		"no URL":         {uri: &optionalValue{}},
		"--all-versions": {uri: given, versions: true},
		"--min-size":     {uri: given, sf: selectFlags{attrs: attrFilter{hasMin: true, minSize: 1}}},
		"--older-than":   {uri: given, sf: selectFlags{attrs: attrFilter{older: time.Now()}}, ok: true},
	} {
		if err := checkLsUploads(c.uri, c.versions, &c.sf); (err == nil) != c.ok {
			t.Errorf("%s: %v, want ok %v", name, err, c.ok)
		}
	}
}

func TestUploadLineNoDate(t *testing.T) {
	u := types.MultipartUpload{Key: aws.String("k"), UploadId: aws.String("i")}
	if got, want := uploadLine(u, uploadParts{parts: 1, bytes: 5}), "-\tSTANDARD\t1 part\t5 B\ti\tk"; got != want {
		t.Errorf("line %q, want %q", got, want)
	}
}

// du --multi-part prints the uploads after the objects' totals, which stay as they are, and nothing at all where an
// upload's parts can't be listed.
func TestDuUploads(t *testing.T) {
	du := func(partsStatus int, multiPart, byClass bool, sf *selectFlags) (string, int, error) {
		uploads := uploadPages(t, partsStatus)
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			if q := r.URL.Query(); q.Has("uploads") || q.Has("uploadId") {
				return uploads.answer(r)
			}
			return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>logs/x</Key><Size>7</Size>` +
				`<LastModified>2026-01-02T03:04:05Z</LastModified></Contents></ListBucketResult>`
		}}
		var out bytes.Buffer
		err := diskUsage(offlineSessionWith(t, fake), false, "s3://bkt/logs/", false, byClass, false, multiPart, true, &out, sf)
		return out.String(), len(fake.calls), err
	}
	const objects = "Total Objects: 1\n   Total Size: 7\n"
	for name, c := range map[string]struct {
		multiPart, byClass bool
		want               string
	}{
		"without the flag": {want: objects},
		"totals":           {multiPart: true, want: objects + "Unfinished Uploads: 3\n        Parts Size: 2560\n"},
		"by class": {multiPart: true, byClass: true, want: "STANDARD: Objects: 1, Size: 7\n" + objects +
			"GLACIER_IR: Uploads: 1, Size: 2560\nSTANDARD: Uploads: 2, Size: 0\n" +
			"Unfinished Uploads: 3\n        Parts Size: 2560\n"},
	} {
		if out, _, err := du(200, c.multiPart, c.byClass, nil); err != nil || out != c.want {
			t.Errorf("%s: error %v, printed:\n%swant:\n%s", name, err, out, c.want)
		}
	}

	out, _, err := du(403, true, false, nil)
	if err == nil || exitCode(err) != exitFailed || !strings.Contains(err.Error(), "logs/d.bin") || out != "" {
		t.Errorf("parts refused: error %v, printed %q; want exit 1, naming logs/d.bin, and nothing printed", err, out)
	}

	size := &selectFlags{attrs: attrFilter{hasMin: true, minSize: 1}}
	if _, calls, err := du(200, true, false, size); exitCode(err) != exitUsage || calls != 0 {
		t.Errorf("--min-size: error %v after %d requests, want a usage error before any", err, calls)
	}
	if out, _, err := du(200, false, false, size); err != nil || out != objects {
		t.Errorf("--min-size without --multi-part: error %v, printed %q", err, out)
	}
	b := &selectFlags{}
	if err := (ruleFlag{sf: b}).Set("*a.bin"); err != nil { // --exclude
		t.Fatal(err)
	}
	if out, _, err := du(200, true, false, b); err != nil || out != objects+"Unfinished Uploads: 2\n        Parts Size: 0\n" {
		t.Errorf("--exclude '*a.bin': error %v, printed %q, want b.bin's and d.bin's uploads", err, out)
	}
	old := &selectFlags{attrs: attrFilter{older: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
	want := "Total Objects: 0\n   Total Size: 0\nUnfinished Uploads: 0\n        Parts Size: 0\n"
	if out, _, err := du(200, true, false, old); err != nil || out != want {
		t.Errorf("--older-than: error %v, printed %q, want %q", err, out, want)
	}
}
