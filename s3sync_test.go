package main

import (
	"net/url"
	"os"
	"path/filepath"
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
