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
// lists it; one whose folder is missing, or is a file, still does. Files are compared on time and size as before.
func TestFileUpToDate(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "p", "there"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "p", "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	older, newer := now.Add(-time.Hour), now.Add(time.Hour)
	var size int64 = 5
	sy := &BucketSyncer{
		BucketCopier: &BucketCopier{dest: url.URL{Path: dir}},
		destMap:      map[string]objDateSize{"p/a.txt": {&now, &size}},
	}
	obj := func(key string, size int64, modified time.Time) types.Object {
		return types.Object{Key: aws.String(key), Size: aws.Int64(size), LastModified: aws.Time(modified)}
	}
	tests := []struct {
		name   string
		object types.Object
		want   bool
	}{
		{"marker, folder exists", obj("p/there/", 0, newer), true},
		{"marker over the destination's prefix", obj("p/", 0, newer), true},
		{"marker, folder missing", obj("p/missing/", 0, older), false},
		{"marker, a file in the way", obj("p/file/", 0, older), false},
		{"marker outside the destination", obj("../", 0, newer), false}, // its folder exists, but downloadObjects must refuse it
		{"file, local newer and same size", obj("p/a.txt", 5, older), true},
		{"file, object newer", obj("p/a.txt", 5, newer), false},
		{"file, size differs", obj("p/a.txt", 6, older), false},
		{"file, not local", obj("p/b.txt", 5, older), false},
	}
	for _, tt := range tests {
		if got := sy.fileUpToDate(tt.object); got != tt.want {
			t.Errorf("%s: fileUpToDate(%q) = %v, want %v", tt.name, aws.ToString(tt.object.Key), got, tt.want)
		}
	}
}
