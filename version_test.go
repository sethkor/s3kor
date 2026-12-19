package main

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// versionFake answers every S3 request with an empty 200 (HeadObject with a size) and records each request.
type versionFake struct {
	mu   sync.Mutex
	reqs []*http.Request
}

func (f *versionFake) Do(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, r)
	f.mu.Unlock()
	h := http.Header{}
	if r.Method == http.MethodHead {
		h.Set("Content-Length", "5")
		h.Set("ETag", `"e"`)
	}
	body := ""
	if r.URL.Query().Has("tagging") {
		body = `<Tagging><TagSet></TagSet></Tagging>`
	} else if r.Method == http.MethodPut && r.Header.Get("x-amz-copy-source") != "" {
		body = `<CopyObjectResult><ETag>"e"</ETag></CopyObjectResult>`
		if r.URL.Query().Has("partNumber") {
			body = `<CopyPartResult><ETag>"e"</ETag></CopyPartResult>`
		}
	}
	return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)), Request: r}, nil
}

func (f *versionFake) last() *http.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reqs[len(f.reqs)-1]
}

func TestVersionedObject(t *testing.T) {
	for _, tc := range []struct {
		uri  string
		many bool
		key  string
	}{
		{"s3://b/dir/k.txt", false, "dir/k.txt"},
		{"s3://b/k", true, ""}, // -r, --all-versions or --tar
		{"s3://b/", false, ""},
		{"s3://b/dir/", false, ""}, // a folder marker's key: a copy's destination name would come out odd
		{"s3://b", false, ""},
		{"/tmp/k", false, ""},
		{"S3://B/k", false, "k"}, // as typed, so these pass the literal check
		{"s3://b/k x", false, "k x"},
		{"s3://b/a+b", false, "a+b"},
		{"s3://b/ünï", false, "ünï"},
		{"s3://b/k;x", false, "k;x"},
		{"s3://b/k?x", false, ""},        // a wildcard: one object only (--raw takes it literally)
		{"s3://b/k*", false, ""},         //
		{"s3://b/k#x", false, "k#x"},     // # and % are part of the key
		{"s3://b/k%20x", false, "k%20x"}, // not decoded
		{"s3://user@b/k", false, ""},     // not a bucket name
		{"s3://b:1/k", false, ""},        //
	} {
		_, key, err := versionedObject(tc.uri, tc.many, nil)
		if key != tc.key || (err == nil) != (tc.key != "") {
			t.Errorf("versionedObject(%q, %v) = %q, %v; want %q", tc.uri, tc.many, key, err, tc.key)
		}
	}
}

// pinVersion pins the source object's reads and copies to the version, and nothing else.
func TestPinVersion(t *testing.T) {
	fake := &versionFake{}
	sess := offlineSessionWith(t, fake)
	if err := pinVersion(sess, "s3://b/dir/k.txt", "v 1", false, nil); err != nil {
		t.Fatal(err)
	}
	svc := sess.s3Client()
	ctx := context.Background()
	versionOf := func() string { return fake.last().URL.Query().Get("versionId") }

	get := &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("dir/k.txt")}
	if _, err := svc.GetObject(ctx, get); err != nil {
		t.Fatal(err)
	}
	if versionOf() != "v 1" {
		t.Errorf("GetObject of the source: versionId %q, want v 1", versionOf())
	}
	if get.VersionId != nil {
		t.Error("the caller's input was changed")
	}
	if _, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("dir/k.txt")}); err != nil {
		t.Fatal(err)
	}
	if versionOf() != "v 1" {
		t.Errorf("HeadObject of the source: versionId %q, want v 1", versionOf())
	}
	if _, err := svc.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String("b"), Key: aws.String("dir/k.txt")}); err != nil {
		t.Fatal(err)
	}
	if versionOf() != "v 1" {
		t.Errorf("GetObjectTagging of the source: versionId %q, want v 1", versionOf())
	}
	// A restore's destination is the same key: --no-clobber's and --if-*'s HeadObject asks for the current object.
	if _, err := svc.HeadObject(destinationRead(ctx), &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("dir/k.txt")}); err != nil {
		t.Fatal(err)
	}
	if versionOf() != "" {
		t.Errorf("HeadObject of the destination: versionId %q, want none", versionOf())
	}

	for _, other := range []*s3.GetObjectInput{
		{Bucket: aws.String("b"), Key: aws.String("dir/k.txt.bak")},
		{Bucket: aws.String("other"), Key: aws.String("dir/k.txt")},
	} {
		if _, err := svc.GetObject(ctx, other); err != nil {
			t.Fatal(err)
		}
		if versionOf() != "" {
			t.Errorf("GetObject of s3://%s/%s: versionId %q, want none", *other.Bucket, *other.Key, versionOf())
		}
	}

	// A server-side copy over its own key, as a restore is: the source is pinned, the destination isn't touched.
	source := copySource("b", "dir/k.txt") // as copyObjects writes it
	copyIn := &s3.CopyObjectInput{Bucket: aws.String("b"), Key: aws.String("dir/k.txt"), CopySource: aws.String(source)}
	if _, err := svc.CopyObject(ctx, copyIn); err != nil {
		t.Fatal(err)
	}
	r := fake.last()
	if got, want := r.Header.Get("x-amz-copy-source"), source+"?versionId=v+1"; got != want {
		t.Errorf("CopyObject's source %q, want %q", got, want)
	}
	if r.URL.Query().Has("versionId") {
		t.Errorf("CopyObject's destination was given a version: %s", r.URL)
	}
	if aws.ToString(copyIn.CopySource) != source {
		t.Error("the caller's CopyObject input was changed")
	}
	if _, err := svc.UploadPartCopy(ctx, &s3.UploadPartCopyInput{Bucket: aws.String("d"), Key: aws.String("k"),
		CopySource: aws.String(source), PartNumber: aws.Int32(1), UploadId: aws.String("u")}); err != nil {
		t.Fatal(err)
	}
	if got := fake.last().Header.Get("x-amz-copy-source"); got != source+"?versionId=v+1" {
		t.Errorf("UploadPartCopy's source %q, want the version", got)
	}

	if err := pinVersion(sess, "s3://b/k", "v", true, nil); err == nil {
		t.Error("pinVersion with -r: want an error")
	}
	before := len(sess.cfg.APIOptions)
	if err := pinVersion(sess, "s3://b/k", "", false, nil); err != nil || len(sess.cfg.APIOptions) != before {
		t.Errorf("no --version-id: %v, %d API options, want none added", err, len(sess.cfg.APIOptions)-before)
	}
}

// cp --version-id lists the one version with a HeadObject, not the keys the source's key prefixes.
func TestListVersion(t *testing.T) {
	fake := &versionFake{}
	bl, err := listerFor("s3://b/dir/k.txt", false, 4, offlineSessionWith(t, fake).s3Client())
	if err != nil {
		t.Fatal(err)
	}
	bl.versionID = "v1"
	bl.objects = make(chan []types.Object, 1)
	bl.sizeChan = make(chan objectCounter, 1)
	if err = bl.listObjects(true); err != nil {
		t.Fatal(err)
	}
	page := <-bl.objects
	size := <-bl.sizeChan
	if len(page) != 1 || aws.ToString(page[0].Key) != "dir/k.txt" || aws.ToInt64(page[0].Size) != 5 || aws.ToString(page[0].ETag) != `"e"` {
		t.Errorf("listed %+v, want dir/k.txt of 5 bytes", page)
	}
	if size != (objectCounter{count: 1, size: 5}) {
		t.Errorf("size %+v, want 1 object of 5 bytes", size)
	}
	if _, open := <-bl.objects; open {
		t.Error("objects channel not closed")
	}
	if len(fake.reqs) != 1 || fake.reqs[0].Method != http.MethodHead || fake.reqs[0].URL.Query().Get("versionId") != "v1" {
		t.Errorf("requests %v, want one HeadObject of version v1", fake.reqs)
	}
}

// rm --version-id deletes that version with DeleteObject and reports it.
func TestDeleteVersion(t *testing.T) {
	fake := &versionFake{}
	bd, err := NewBucketDeleter(false, "s3://b/k.txt", nil, 4, false, false, false, offlineSessionWith(t, fake), nil)
	if err != nil {
		t.Fatal(err)
	}
	bd.versionID = "v1"
	if err = bd.delete(); err != nil {
		t.Fatal(err)
	}
	if r := fake.last(); r.Method != http.MethodDelete || r.URL.Query().Get("versionId") != "v1" {
		t.Errorf("request %s %s, want a DELETE of version v1", r.Method, r.URL)
	}
	if got := bd.deleted("k.txt", bd.versionID); got != (objectEvent{op: opDelete, src: "s3://b/k.txt", versionID: "v1"}) {
		t.Errorf("reported as %+v", got)
	}
}

// An empty --version-id is refused, not read as no flag: rm would delete the current object, and cp copy it with every
// key it prefixes. Without the flag the value stays empty.
func TestVersionIDEmptyRefused(t *testing.T) {
	cpID, rmID, catID, headID, raw := *cpVersionID, *rmVersionID, *catVersionID, *headVersionID, cpRawArgs
	defer func() {
		*cpVersionID, *rmVersionID, *catVersionID, *headVersionID, cpRawArgs = cpID, rmID, catID, headID, raw
	}()
	for _, args := range [][]string{
		{"rm", "--version-id", "", "s3://b/k"},
		{"rm", "--version-id=", "s3://b/k"},
		{"cp", "--version-id", "", "s3://b/k", "s3://c/"},
		{"cat", "--version-id", "", "s3://b/k"},
		{"head", "--version-id", "", "s3://b/k"},
	} {
		*cpVersionID, *rmVersionID, *catVersionID, *headVersionID = "", "", "", ""
		cpRawArgs = func() []string { return args }
		if _, err := app.Parse(args); err == nil || !strings.Contains(err.Error(), "given empty") {
			t.Errorf("%q: error %v, want an empty --version-id refused", args, err)
		}
	}
	*rmVersionID = ""
	if _, err := app.Parse([]string{"rm", "--version-id", "v1", "s3://b/k"}); err != nil || *rmVersionID != "v1" {
		t.Errorf("rm --version-id v1: %v, value %q", err, *rmVersionID)
	}
	*rmVersionID = ""
	if _, err := app.Parse([]string{"rm", "s3://b/k"}); err != nil || *rmVersionID != "" {
		t.Errorf("rm without --version-id: %v, value %q", err, *rmVersionID)
	}
}
