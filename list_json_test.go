package main

import (
	"bytes"
	"io"
	"net/url"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ls --output=json lists each object with its URI, key, size, mtime (RFC 3339, UTC), ETag without quotes and storage
// class, and nothing on stdout but the records; the summary counts them.
func TestListJSON(t *testing.T) {
	var out bytes.Buffer
	j := newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	bl := &BucketLister{source: url.URL{Scheme: "s3", Host: "b"}, objects: make(chan []types.Object, 1), json: j}
	mtime := time.Date(2026, 1, 2, 13, 4, 5, 0, time.FixedZone("AEST", 10*3600))
	bl.objects <- []types.Object{
		{Key: aws.String("a/x.txt"), Size: aws.Int64(7), LastModified: &mtime, ETag: aws.String(`"abc"`),
			StorageClass: types.ObjectStorageClassStandardIa},
		{Key: aws.String("empty"), Size: aws.Int64(0)},
	}
	close(bl.objects)
	j.start(layoutCount)
	bl.printAllObjects(false)
	_ = j.end(nil)

	records, summary := parseJSONLines(t, out.String())
	seven, zero := int64(7), int64(0)
	want := []jsonRecord{
		{Schema: jsonSchema, Op: "list", Src: "s3://b/a/x.txt", Key: "a/x.txt", Size: &seven,
			Mtime: "2026-01-02T03:04:05Z", ETag: "abc", StorageClass: "STANDARD_IA"},
		{Schema: jsonSchema, Op: "list", Src: "s3://b/empty", Key: "empty", Size: &zero},
	}
	if len(records) != len(want) {
		t.Fatalf("records %+v, want %+v", records, want)
	}
	for i := range want {
		got := records[i]
		if got.Size == nil || *got.Size != *want[i].Size {
			t.Errorf("record %d size %v, want %d", i, got.Size, *want[i].Size)
		}
		got.Size, want[i].Size = nil, nil
		if got != want[i] {
			t.Errorf("record %d %+v, want %+v", i, got, want[i])
		}
	}
	if *summary.Objects != 2 || *summary.Bytes != 7 || *summary.Failed != 0 {
		t.Errorf("summary %+v, want 2 objects, 7 bytes", summary)
	}
}

// ls --all-versions --output=json gives each version its version ID and is_latest, and marks a delete marker, which
// has no size and is counted apart: it isn't an object.
func TestListVersionsJSON(t *testing.T) {
	var out bytes.Buffer
	j := newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	bl := &BucketLister{source: url.URL{Scheme: "s3", Host: "b"}, json: j}
	j.start(layoutCount)
	bl.listedVersions(
		[]types.ObjectVersion{{Key: aws.String("k"), VersionId: aws.String("v1"), Size: aws.Int64(3),
			IsLatest: aws.Bool(false), ETag: aws.String(`"e"`)}},
		[]types.DeleteMarkerEntry{{Key: aws.String("k"), VersionId: aws.String("v2"), IsLatest: aws.Bool(true)}},
	)
	_ = j.end(nil)

	records, summary := parseJSONLines(t, out.String())
	if len(records) != 2 {
		t.Fatalf("records %+v, want 2", records)
	}
	v, m := records[0], records[1]
	if v.Key != "k" || v.VersionID != "v1" || v.IsLatest == nil || *v.IsLatest || v.DeleteMarker || v.Size == nil ||
		*v.Size != 3 || v.ETag != "e" {
		t.Errorf("version %+v", v)
	}
	if m.Key != "k" || m.VersionID != "v2" || m.IsLatest == nil || !*m.IsLatest || !m.DeleteMarker || m.Size != nil {
		t.Errorf("delete marker %+v", m)
	}
	if *summary.Objects != 1 || *summary.Bytes != 3 || summary.Markers == nil || *summary.Markers != 1 {
		t.Errorf("summary %+v, want 1 object, 3 bytes and 1 marker", summary)
	}
}
