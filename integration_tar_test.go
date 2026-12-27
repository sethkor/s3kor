//go:build integration

package main

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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

	// https://github.com/sethkor/s3kor/issues/386: a mistyped prefix doesn't cost the archive that is there.
	t.Run("nothing to archive", func(t *testing.T) {
		archive := filepath.Join(t.TempDir(), "arc.tar")
		if err := os.WriteFile(archive, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		res := runS3kor(t, nil, "cp", "-r", "s3://"+bucket+"/typo/", "--tar", archive)
		if b, err := os.ReadFile(archive); res.code != exitUsage || err != nil || string(b) != "old" {
			t.Errorf("exit %d, the archive has %d bytes (%v); want exit %d and the old archive\nstderr: %s", res.code,
				len(b), err, exitUsage, res.stderr)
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

// https://github.com/sethkor/s3kor/issues/297: --tar to S3 uploads the archive in parts through --dest-profile, then the
// manifest; --no-clobber keeps it; and a run with an object it can't archive leaves no object, no manifest and no
// unfinished upload.
func TestIntegrationCpTarToS3(t *testing.T) {
	t.Parallel()
	needServer(t)
	source, dest := newBucket(t, false), newBucket(t, false)
	putFixture(t, source, "arc/files/")
	big := bigBody()
	putObject(t, source, "arc/big.bin", big)
	env := itDestProfileEnv(t)
	archive := "s3://" + dest + "/arc.tar"
	args := []string{"cp", "-r", "s3://" + source + "/arc/", "--tar", archive, "--dest-profile", "dest"}

	s3korEnv(t, env, append(args, "--tar-manifest", "s3://"+dest+"/arc.jsonl")...)
	entries := readTar(t, bytes.NewReader(getObject(t, dest, "arc.tar")))
	if len(entries) != 5 || entries[4].hdr.Name != tarManifestName { // 3 fixture files, big.bin and the manifest
		t.Fatalf("%d entries, want 5 with the manifest last", len(entries))
	}
	for _, e := range entries {
		if e.hdr.Name == "arc/big.bin" && !bytes.Equal(e.data, big) {
			t.Errorf("arc/big.bin: sha256 %s, want %s", sum(e.data), sum(big))
		}
	}
	if !bytes.Equal(getObject(t, dest, "arc.jsonl"), entries[4].data) {
		t.Error("the manifest uploaded isn't the archive's")
	}

	// A second run would write other bytes: the archive's own manifest has the time it was made.
	file := filepath.Join(t.TempDir(), "m.jsonl")
	res := s3korEnv(t, env, append(args, "--no-clobber", "--tar-manifest", file)...)
	if _, err := os.Stat(file); !os.IsNotExist(err) || !strings.Contains(res.stdout, "1 not overwritten") {
		t.Errorf("--no-clobber over the archive: manifest file %v, stdout %q; want it kept, and no manifest", err, res.stdout)
	}

	// The manifest's own name at the top of the archive can't be archived.
	putObject(t, source, tarManifestName, []byte("x"))
	bad := runS3kor(t, env, "cp", "-r", "s3://"+source, "--tar", "s3://"+dest+"/bad.tar", "--dest-profile", "dest",
		"--tar-manifest", "s3://"+dest+"/bad.jsonl")
	if bad.code != exitFailed || !strings.Contains(bad.stderr, "bad.tar not written") {
		t.Errorf("exit %d, stderr %q; want exit %d and the archive not written", bad.code, bad.stderr, exitFailed)
	}
	if got, want := keys(t, dest, ""), []string{"arc.jsonl", "arc.tar"}; !slices.Equal(got, want) {
		t.Errorf("the destination holds %q, want %q", got, want)
	}
	var uploads struct{ Uploads []struct{ Key string } }
	awsJSON(t, &uploads, "s3api", "list-multipart-uploads", "--bucket", dest)
	if len(uploads.Uploads) != 0 {
		t.Errorf("unfinished uploads %+v, want none", uploads.Uploads)
	}

	if res := runS3kor(t, nil, "cp", "-r", "s3://"+source, "--tar", "s3://"+source+"/in.tar"); res.code != exitUsage ||
		!strings.Contains(res.stderr, "inside the source") {
		t.Errorf("an archive inside its source: exit %d, stderr %q; want exit %d", res.code, res.stderr, exitUsage)
	}
}

// https://github.com/sethkor/s3kor/issues/304: --tar-split at its least size, 1 GiB, makes two archives of a source of
// 1.2 GiB, that together hold every object, and the index of them.
func TestIntegrationCpTarSplit(t *testing.T) {
	t.Parallel()
	needServer(t)
	skipOn(t, "moto", "it keeps objects in memory, and this is over 2 GiB of them")
	source, dest := newBucket(t, false), newBucket(t, false)
	body := bytes.Repeat(bigBody(), 400<<20/len(bigBody())+1)
	for _, key := range []string{"a", "b", "c"} {
		putObject(t, source, key, body)
	}
	putObject(t, source, "d", []byte("small"))
	res := s3kor(t, "cp", "-r", "s3://"+source, "--tar", "s3://"+dest+"/arc.tar", "--tar-split", "1GiB",
		"--tar-manifest", "s3://"+dest+"/arc.jsonl")
	if !strings.Contains(res.stderr, "into about 2 archives") {
		t.Errorf("stderr %q, want the plan", res.stderr)
	}
	want := []string{"arc-00001.jsonl", "arc-00001.tar", "arc-00002.jsonl", "arc-00002.tar", "arc-index.json"}
	if got := keys(t, dest, ""); !slices.Equal(got, want) {
		t.Fatalf("the destination holds %q, want %q", got, want)
	}
	var index tarIndex
	if err := json.Unmarshal(getObject(t, dest, "arc-index.json"), &index); err != nil || !index.Complete ||
		len(index.Archives) != 2 || index.Archives[0].LastKey != "b" || index.Archives[1].FirstKey != "c" ||
		index.Archives[0].ETag == "" {
		t.Fatalf("index %+v (%v), want a complete one, of a to b and c to d", index, err)
	}
	objects := map[string]string{}
	for _, a := range index.Archives {
		data := getObject(t, dest, a.Name)
		if int64(len(data)) != a.Size || a.Size > 1<<30 {
			t.Errorf("%s: %d bytes, want the index's %d, at most 1 GiB", a.Name, len(data), a.Size)
		}
		tr := tar.NewReader(bytes.NewReader(data))
		for {
			hdr, err := tr.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("%s: %v", a.Name, err)
			}
			h := sha256.New()
			if _, err := io.Copy(h, tr); err != nil {
				t.Fatal(err)
			}
			if hdr.Name != tarManifestName {
				objects[hdr.Name] = hex.EncodeToString(h.Sum(nil))
			}
		}
	}
	big := sha(body)
	if want := map[string]string{"a": big, "b": big, "c": big, "d": sha([]byte("small"))}; !maps.Equal(objects, want) {
		t.Errorf("the archives hold %v, want %v", objects, want)
	}
}

// A set of one archive, run again over a longer earlier set: the index is right, and what is left is named and kept.
func TestIntegrationCpTarSplitAgain(t *testing.T) {
	t.Parallel()
	needServer(t)
	source, dest := newBucket(t, false), newBucket(t, false)
	putFixture(t, source, "arc/files/")
	putObject(t, dest, "arc-00002.tar", []byte("old"))
	args := []string{"cp", "-r", "s3://" + source, "--tar", "s3://" + dest + "/arc.tar", "--tar-split", "1GiB"}
	for range 2 { // the second replaces the first's index
		if res := s3kor(t, args...); !strings.Contains(res.stderr, "arc-00002.tar, left by an earlier run") {
			t.Errorf("stderr %q, want arc-00002.tar named", res.stderr)
		}
	}
	if string(getObject(t, dest, "arc-00002.tar")) != "old" {
		t.Error("arc-00002.tar was changed")
	}
	if res := s3kor(t, append(args, "--no-clobber")...); !strings.Contains(res.stdout, "1 not overwritten") {
		t.Errorf("--no-clobber over a complete set: stdout %q, want it kept", res.stdout)
	}
	if res := runS3kor(t, nil, append(args[:len(args)-1:len(args)-1], "500")...); res.code != exitUsage ||
		!strings.Contains(res.stderr, "has no unit") {
		t.Errorf("--tar-split 500: exit %d, stderr %q; want exit %d", res.code, res.stderr, exitUsage)
	}
}
