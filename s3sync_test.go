package main

import (
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// sethkor/s3kor#39: a download's local files are keyed like the objects they are compared with, "/" between folders,
// on Windows too.
func TestFile2MapKeysUseSlashes(t *testing.T) {
	dir := t.TempDir()
	rel := filepath.Join("a", "b", "c.txt")
	if err := os.MkdirAll(filepath.Join(dir, "a", "b"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, rel), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(dir, rel))
	if err != nil {
		t.Fatal(err)
	}
	sy := &BucketSyncer{BucketCopier: &BucketCopier{files: make(chan fileJob, 1)}, destMap: map[string]objDateSize{}}
	sy.files <- fileJob{path: rel, info: info}
	close(sy.files)
	var wg sync.WaitGroup
	wg.Add(1)
	sy.file2Map(&wg)
	if _, ok := sy.destMap["a/b/c.txt"]; !ok || len(sy.destMap) != 1 {
		t.Errorf("destMap keys %v, want only a/b/c.txt", keysOf(sy.destMap))
	}
}

func keysOf(m map[string]objDateSize) []string {
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// sethkor/s3kor#76: a folder marker whose folder exists locally needs no download, though the walk (files only) never
// lists it; one whose folder is missing, or is a file, still does. Files are compared by the mode (synccompare_test.go).
func TestMarkerUpToDate(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "p", "there"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "p", "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	sy := &BucketSyncer{BucketCopier: &BucketCopier{dest: url.URL{Path: dir}}}
	obj := func(key string) types.Object {
		return types.Object{Key: aws.String(key), Size: aws.Int64(0), LastModified: aws.Time(time.Now())}
	}
	tests := []struct {
		name string
		key  string
		want bool
	}{
		{"marker, folder exists", "p/there/", true},
		{"marker over the destination's prefix", "p/", true},
		{"marker, folder missing", "p/missing/", false},
		{"marker, a file in the way", "p/file/", false},
		{"marker outside the destination", "../", false}, // its folder exists, but downloadObjects must refuse it
	}
	for _, tt := range tests {
		if got := sy.markerUpToDate(obj(tt.key)); got != tt.want {
			t.Errorf("%s: markerUpToDate(%q) = %v, want %v", tt.name, tt.key, got, tt.want)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/157: syncObjToFile in the default mode, through its destMap lookup: a local
// file of the same size that is newer than its object is skipped; one that is older, one of another size, and a
// missing one are downloaded. A dry run, so the stub serves listings only.
func TestSyncObjToFileDefaultMode(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	dest := t.TempDir()
	past := time.Date(1990, 1, 1, 0, 0, 0, 0, time.UTC)
	for name, size := range map[string]int{"same": 1, "older": 1, "resized": 2} {
		path := filepath.Join(dest, "p", name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chtimes(filepath.Join(dest, "p", "older"), past, past); err != nil {
		t.Fatal(err)
	}
	stub := &bucketsStub{buckets: map[string][]stubObject{
		"src": {{"p/missing", old}, {"p/older", newer}, {"p/resized", old}, {"p/same", old}},
	}}
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://src/", dest, 2, rec, offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.dryRun = true
	waitOrFail(t, func() { err = sy.sync() })
	if err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	var downloaded, skipped []string
	for _, ev := range rec.events {
		switch ev.op {
		case opDownload:
			downloaded = append(downloaded, ev.src)
		case opSkip:
			skipped = append(skipped, ev.src)
		}
	}
	slices.Sort(downloaded)
	wantDown := []string{"s3://src/p/missing", "s3://src/p/older", "s3://src/p/resized"}
	if !slices.Equal(downloaded, wantDown) || !slices.Equal(skipped, []string{"s3://src/p/same"}) {
		t.Errorf("downloaded %q, skipped %q; want downloaded %q, skipped s3://src/p/same", downloaded, skipped, wantDown)
	}
}
