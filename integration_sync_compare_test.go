//go:build integration

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// https://github.com/sethkor/s3kor/issues/116: sync --size-only and --checksum, against a real S3 API.

// noFallBack fails the test if --checksum fell back to the default rule: a single PutObject's MD5 ETag (and any
// checksum) can always be compared, so a fallback there is a bug, not the server.
func noFallBack(t *testing.T, res result) {
	t.Helper()
	if strings.Contains(res.stderr, "--checksum:") {
		t.Fatalf("--checksum fell back to the default rule: %s", strings.TrimSpace(res.stderr))
	}
}

// skipIfNoPartSize skips a multipart test where the server can't give an object's part size (a HeadObject with
// PartNumber, whose support in SeaweedFS, the CI server, varies), and fails it on any other fallback.
func skipIfNoPartSize(t *testing.T, res result) {
	t.Helper()
	if strings.Contains(res.stderr, "part size can't be read") {
		t.Skipf("this server (SeaweedFS in CI) gives no part size for a HeadObject with PartNumber, so --checksum "+
			"fell back to the default rule: %s", strings.TrimSpace(res.stderr))
	}
	noFallBack(t, res)
}

// checkSummary checks a --output=json run's summary: copied objects and skipped (up to date) ones.
func checkSummary(t *testing.T, res result, copied, skipped int64) {
	t.Helper()
	_, summary := jsonLines(t, res.stdout)
	if *summary.Objects != copied || *summary.Skipped != skipped || *summary.Failed != 0 {
		t.Errorf("summary %d copied, %d skipped, %d failed; want %d copied, %d skipped, none failed",
			*summary.Objects, *summary.Skipped, *summary.Failed, copied, skipped)
	}
}

// onlyKeys fails the test unless every request in reqs is for key.
func onlyKeys(t *testing.T, what string, reqs []s3Request, key string, want int) {
	t.Helper()
	n := 0
	for _, r := range reqs {
		if !strings.HasSuffix(r.key, key) {
			t.Errorf("%s %s, want only %s", what, r, key)
		}
		n++
	}
	if n < want {
		t.Errorf("%s %d requests, want at least %d for %s", what, n, want, key)
	}
}

func setTimes(t *testing.T, dir string, when time.Time) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		return os.Chtimes(path, when, when)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationSyncCompareUpload(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	src := localTree(t) // modified an hour ago
	s3kor(t, "sync", src, "s3://"+bucket)

	// A same-sized edit, still dated before the upload: the default rule and --size-only miss it.
	edited := "ALPHA\n"
	if err := os.WriteFile(filepath.Join(src, "a.txt"), []byte(edited), 0o600); err != nil {
		t.Fatal(err)
	}
	setTimes(t, src, time.Now().Add(-time.Hour))

	t.Run("default misses a same-sized edit", func(t *testing.T) {
		checkNoTransfers(t, s3kor(t, "sync", src, "s3://"+bucket))
	})
	t.Run("--size-only misses it too", func(t *testing.T) {
		checkNoTransfers(t, s3kor(t, "sync", "--size-only", src, "s3://"+bucket))
	})
	t.Run("--checksum uploads it, alone", func(t *testing.T) {
		res := s3kor(t, "--output", "json", "sync", "--checksum", src, "s3://"+bucket)
		noFallBack(t, res)
		onlyKeys(t, "wrote", writes(res.reqs), "a.txt", 1)
		checkSummary(t, res, 1, 2)
		if got := string(getObject(t, bucket, "a.txt")); got != edited {
			t.Errorf("a.txt: %q, want %q", got, edited)
		}
	})

	// A touch: the same content, newer than the objects. The default rule would upload every file again.
	setTimes(t, src, time.Now().Add(time.Hour))
	t.Run("--checksum doesn't upload a touched file", func(t *testing.T) {
		res := s3kor(t, "--output", "json", "sync", "--checksum", src, "s3://"+bucket)
		noFallBack(t, res)
		checkNoTransfers(t, res)
		checkSummary(t, res, 0, 3)
	})
	t.Run("--size-only doesn't either", func(t *testing.T) {
		checkNoTransfers(t, s3kor(t, "sync", "--size-only", src, "s3://"+bucket))
	})
	t.Run("default uploads every touched file", func(t *testing.T) {
		res := s3kor(t, "--output", "json", "sync", src, "s3://"+bucket)
		checkSummary(t, res, 3, 0)
	})
}

// A file uploaded in parts has a multipart ETag (or a composite checksum): --checksum hashes the file in the
// object's part size, which it reads with a HeadObject for part 1.
func TestIntegrationSyncCompareMultipart(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	src := t.TempDir()
	big := bigBody() // 12 MiB: 3 parts at the default 5 MiB
	file := filepath.Join(src, "big.bin")
	if err := os.WriteFile(file, big, 0o600); err != nil {
		t.Fatal(err)
	}
	s3kor(t, "sync", src, "s3://"+bucket)

	setTimes(t, src, time.Now().Add(time.Hour)) // a touch
	t.Run("--checksum doesn't upload a touched file", func(t *testing.T) {
		skipOn(t, backendMoto, "it gives an object uploaded in parts its composite CRC32 without the -N part count, "+
			"so the value reads as a full-object checksum that doesn't match the file")
		res := s3kor(t, "--output", "json", "sync", "--checksum", src, "s3://"+bucket)
		skipIfNoPartSize(t, res)
		checkNoTransfers(t, res)
		checkSummary(t, res, 0, 1)
	})

	edited := bytes.Clone(big)
	edited[len(edited)/2] ^= 0xff // in the second part
	if err := os.WriteFile(file, edited, 0o600); err != nil {
		t.Fatal(err)
	}
	setTimes(t, src, time.Now().Add(-time.Hour))
	t.Run("--checksum uploads a same-sized edit", func(t *testing.T) {
		res := s3kor(t, "--output", "json", "sync", "--checksum", src, "s3://"+bucket)
		skipIfNoPartSize(t, res)
		onlyKeys(t, "wrote", writes(res.reqs), "big.bin", 1)
		checkSummary(t, res, 1, 0)
		if got := getObject(t, bucket, "big.bin"); !bytes.Equal(got, edited) {
			t.Errorf("big.bin: sha256 %s, want %s", sum(got), sum(edited))
		}
	})
}

func TestIntegrationSyncCompareDownload(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putFixture(t, bucket, "d/")
	out := t.TempDir()
	s3kor(t, "sync", "s3://"+bucket+"/d/", out)
	local := filepath.Join(out, "d")
	checkFiles(t, local)

	// A same-sized local edit, newer than the objects: the default rule keeps it.
	if err := os.WriteFile(filepath.Join(local, "a.txt"), []byte("ALPHA\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	setTimes(t, local, time.Now().Add(time.Hour))
	t.Run("default misses a same-sized edit", func(t *testing.T) {
		checkNoTransfers(t, s3kor(t, "sync", "s3://"+bucket+"/d/", out))
	})
	t.Run("--checksum downloads it again, alone", func(t *testing.T) {
		res := s3kor(t, "--output", "json", "sync", "--checksum", "s3://"+bucket+"/d/", out)
		noFallBack(t, res)
		onlyKeys(t, "read", reads(res.reqs), "d/a.txt", 1)
		checkSummary(t, res, 1, 2)
		checkFiles(t, local)
	})

	// A touch back in time: the same content, older than the objects. The default rule would download it all again.
	setTimes(t, local, time.Now().Add(-time.Hour))
	t.Run("--checksum doesn't download what it has", func(t *testing.T) {
		res := s3kor(t, "--output", "json", "sync", "--checksum", "s3://"+bucket+"/d/", out)
		noFallBack(t, res)
		checkNoTransfers(t, res)
		checkSummary(t, res, 0, 3)
	})
}

func TestIntegrationSyncCompareS3ToS3(t *testing.T) {
	t.Parallel()
	needServer(t)
	src := newBucket(t, false)
	dest := newBucket(t, false)
	putFixture(t, src, "o/")
	time.Sleep(1100 * time.Millisecond) // Last-Modified is in whole seconds: the copies must be newer
	s3kor(t, "sync", "s3://"+src+"/o/", "s3://"+dest)
	checkObjects(t, dest, "")

	// A same-sized edit at the destination, newer than the source: the default rule keeps it.
	putObject(t, dest, "a.txt", []byte("ALPHA\n"))
	t.Run("default misses a same-sized edit", func(t *testing.T) {
		checkNoTransfers(t, s3kor(t, "sync", "s3://"+src+"/o/", "s3://"+dest))
	})
	t.Run("--checksum copies it again, alone", func(t *testing.T) {
		res := s3kor(t, "--output", "json", "sync", "--checksum", "s3://"+src+"/o/", "s3://"+dest)
		noFallBack(t, res)
		onlyKeys(t, "wrote", writes(res.reqs), "a.txt", 1)
		checkSummary(t, res, 1, 2)
		checkObjects(t, dest, "")
	})

	// A touch: the source written again with the same content, so it is newer than its copy.
	time.Sleep(1100 * time.Millisecond)
	putObject(t, src, "o/sub/b.txt", []byte(fixture["sub/b.txt"]))
	t.Run("--checksum doesn't copy a touched object", func(t *testing.T) {
		res := s3kor(t, "--output", "json", "sync", "--checksum", "s3://"+src+"/o/", "s3://"+dest)
		noFallBack(t, res)
		checkNoTransfers(t, res)
		checkSummary(t, res, 0, 3)
	})
}

// https://github.com/sethkor/s3kor/issues/217: sync --delete with a key range lists and works on only that part of the
// destination, whose keys are under another prefix, from a bucket and from a local folder.
func TestIntegrationSyncKeyRange(t *testing.T) {
	t.Parallel()
	needServer(t)
	src, local := newBucket(t, false), t.TempDir()
	for _, k := range []string{"a/1", "b/1", "b/2", "c/1", "d/1"} {
		putObject(t, src, "from/"+k, []byte("x"))
		path := filepath.Join(local, filepath.FromSlash(k))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tt := range []struct{ name, source, bounds string }{
		{"S3 to S3", "s3://" + src + "/from/", "from/"},
		{"local to S3", local, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dest := newBucket(t, false)
			for _, k := range []string{"a/gone", "b/gone", "c/gone", "d/gone"} {
				putObject(t, dest, "to/"+k, []byte("x"))
			}
			s3kor(t, "sync", "--delete", "--start-after", tt.bounds+"b/1", "--stop-at", tt.bounds+"c/z", tt.source,
				"s3://"+dest+"/to/")
			want := []string{"to/a/gone", "to/b/2", "to/c/1", "to/d/gone"}
			if got := keys(t, dest, "to/"); !slices.Equal(got, want) {
				t.Errorf("the destination has %q, want %q", got, want)
			}
		})
	}
}
