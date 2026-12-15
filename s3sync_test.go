package main

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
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
