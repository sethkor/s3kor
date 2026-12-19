//go:build integration

package main

import (
	"archive/tar"
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// https://github.com/sethkor/s3kor/issues/74: cp -r --tar round trip. The archive of a prefix, extracted with the
// system's tar, gives back the objects, a folder marker's folder and a large object streamed in parts; the PAX
// records carry the metadata without a warning from tar; and with --tar -, stdout is the archive and nothing else.
func TestIntegrationCpTar(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putFixture(t, bucket, "arc/files/")
	putObjectWithHeaders(t, bucket, "arc/meta.png", []byte("png"))
	putObject(t, bucket, "arc/empty/", nil)
	big := bigBody()
	putObject(t, bucket, "arc/big.bin", big)

	checkArchive := func(t *testing.T, entries []tarEntry) {
		t.Helper()
		names := map[string]*tar.Header{}
		for _, e := range entries {
			names[e.hdr.Name] = e.hdr
		}
		if len(entries) != 7 { // 3 fixture files, meta.png, empty/, big.bin and the manifest
			t.Fatalf("%d entries, want 7: %v", len(entries), names)
		}
		if last := entries[len(entries)-1].hdr.Name; last != tarManifestName {
			t.Errorf("last entry %s, want the manifest", last)
		}
		pax := names["arc/meta.png"].PAXRecords
		if pax[tarXattr+"meta.owner"] != "s3kor" || pax[tarXattr+"content-type"] != "image/png" ||
			pax[tarXattr+"cache-control"] != "max-age=60" || pax[tarXattr+"etag"] == "" {
			t.Errorf("arc/meta.png: PAX records %v, want its metadata, headers and ETag", pax)
		}
		var manifest []manifestRecord
		for _, e := range entries {
			if e.hdr.Name == tarManifestName {
				manifest = readManifest(t, e.data)
			}
			if e.hdr.Name == "arc/big.bin" && !bytes.Equal(e.data, big) {
				t.Errorf("arc/big.bin: %d bytes, sha256 %s; want %d bytes, sha256 %s", len(e.data), sum(e.data),
					len(big), sum(big))
			}
		}
		if len(manifest) != 6 {
			t.Errorf("manifest of %d lines, want 6", len(manifest))
		}
		for _, rec := range manifest {
			if rec.Name == "arc/big.bin" && rec.SHA256 != sha(big) {
				t.Errorf("manifest: arc/big.bin sha256 %s, want %s", rec.SHA256, sha(big))
			}
		}
	}

	t.Run("to a file, extracted with tar", func(t *testing.T) {
		dir := t.TempDir()
		archive, sidecar := filepath.Join(dir, "arc.tar"), filepath.Join(dir, "arc.jsonl")
		s3kor(t, "cp", "-r", "-q", "s3://"+bucket+"/arc/", "--tar", archive, "--tar-manifest", sidecar)

		out := t.TempDir()
		var stderr bytes.Buffer
		untar := exec.Command("tar", "-xf", archive, "-C", out)
		untar.Stderr = &stderr
		if err := untar.Run(); err != nil {
			t.Fatalf("tar -xf: %v\n%s", err, stderr.String())
		}
		if stderr.Len() > 0 {
			t.Errorf("tar -xf warned: %s", stderr.String())
		}
		checkFiles(t, filepath.Join(out, "arc", "files"))
		if got, err := os.ReadFile(filepath.Join(out, "arc", "big.bin")); err != nil || !bytes.Equal(got, big) {
			t.Errorf("arc/big.bin: %d bytes (%v), want %d", len(got), err, len(big))
		}
		if info, err := os.Stat(filepath.Join(out, "arc", "empty")); err != nil || !info.IsDir() {
			t.Errorf("arc/empty/: want a folder, got %v", err)
		}
		inArchive, err := os.ReadFile(filepath.Join(out, tarManifestName))
		if err != nil {
			t.Fatal(err)
		}
		if side, err := os.ReadFile(sidecar); err != nil || !bytes.Equal(side, inArchive) {
			t.Errorf("--tar-manifest differs from the archive's manifest (%v)", err)
		}

		f, err := os.Open(archive)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		checkArchive(t, readTar(t, f))
	})

	// Not quiet: the progress bars must go to stderr.
	t.Run("to stdout", func(t *testing.T) {
		res := s3kor(t, "cp", "-r", "s3://"+bucket+"/arc/", "--tar", "-")
		if len(res.stdout)%512 != 0 {
			t.Errorf("stdout is %d bytes, not whole tar blocks: something else was written to it", len(res.stdout))
		}
		checkArchive(t, readTar(t, strings.NewReader(res.stdout)))
		// Nothing after the archive's end either: the reader stops after its two zero blocks.
		r := strings.NewReader(res.stdout)
		tr := tar.NewReader(r)
		for {
			_, err := tr.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("reading stdout as a tar: %v", err)
			}
		}
		if r.Len() != 0 {
			t.Errorf("%d bytes on stdout after the archive's end", r.Len())
		}
	})

	t.Run("errors", func(t *testing.T) {
		for _, args := range [][]string{
			{"cp", "s3://" + bucket + "/arc/", "--tar", "-"},                    // no -r
			{"cp", "-r", "s3://" + bucket + "/arc/", t.TempDir(), "--tar", "-"}, // a destination too
		} {
			if res := runS3kor(t, nil, args...); res.code != exitUsage || res.stdout != "" {
				t.Errorf("%v: exit %d, stdout %d bytes; want exit %d and nothing on stdout", args, res.code,
					len(res.stdout), exitUsage)
			}
		}
	})
}
