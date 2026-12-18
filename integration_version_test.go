//go:build integration

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// putVersion puts body in a versioned bucket and returns the new version's ID.
func putVersion(t *testing.T, bucket, key string, body []byte) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "body")
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	var out struct{ VersionId string }
	awsJSON(t, &out, "s3api", "put-object", "--bucket", bucket, "--key", key, "--body", file)
	if out.VersionId == "" {
		t.Fatalf("put %s: no version ID", key)
	}
	return out.VersionId
}

// versionIDs is the version IDs of key, sorted.
func versionIDs(t *testing.T, bucket, key string) []string {
	t.Helper()
	var ids []string
	for _, v := range versions(t, bucket).Versions {
		if v.Key == key {
			ids = append(ids, v.VersionId)
		}
	}
	slices.Sort(ids)
	return ids
}

// https://github.com/sethkor/s3kor/issues/122: cp --version-id copies and downloads an older version (only that key,
// not the keys it prefixes), restores it over its own key, and rm --version-id deletes one version for good.
func TestIntegrationVersionID(t *testing.T) {
	needServer(t)
	bucket := newBucket(t, true)
	first := putVersion(t, bucket, "x.txt", []byte("one\n"))
	putObject(t, bucket, "x.txt", []byte("two\n"))
	putObject(t, bucket, "x.txt.bak", []byte("bak\n"))
	if got := string(getObject(t, bucket, "x.txt")); got != "two\n" {
		t.Fatalf("setup: x.txt is %q, want two", got)
	}

	t.Run("cp to another key", func(t *testing.T) {
		s3kor(t, "cp", "--version-id", first, "s3://"+bucket+"/x.txt", "s3://"+bucket+"/restored/")
		if got, want := keys(t, bucket, "restored/"), []string{"restored/x.txt"}; !slices.Equal(got, want) {
			t.Fatalf("keys %q, want %q", got, want)
		}
		if got := string(getObject(t, bucket, "restored/x.txt")); got != "one\n" {
			t.Errorf("copied %q, want the first version", got)
		}
	})

	t.Run("download", func(t *testing.T) {
		dir := t.TempDir()
		s3kor(t, "cp", "--version-id", first, "s3://"+bucket+"/x.txt", dir)
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 || entries[0].Name() != "x.txt" {
			t.Fatalf("downloaded %v, want x.txt alone", entries)
		}
		if got, _ := os.ReadFile(filepath.Join(dir, "x.txt")); string(got) != "one\n" {
			t.Errorf("downloaded %q, want the first version", got)
		}
	})

	t.Run("download of a large version, in parts", func(t *testing.T) {
		big := bigBody()
		bigVersion := putVersion(t, bucket, "big.bin", big)
		putObject(t, bucket, "big.bin", []byte("small now\n"))
		dir := t.TempDir()
		s3kor(t, "cp", "--version-id", bigVersion, "s3://"+bucket+"/big.bin", dir)
		got, err := os.ReadFile(filepath.Join(dir, "big.bin"))
		if err != nil {
			t.Fatal(err)
		}
		if sum(got) != sum(big) {
			t.Errorf("downloaded %d bytes (sum %s), want the first version's %d (sum %s)", len(got), sum(got), len(big), sum(big))
		}
	})

	// The --dest-profile copy downloads and uploads again (dest.go): a small version in one GetObject, a large one
	// in ranged parts after a HeadObject.
	t.Run("--dest-profile", func(t *testing.T) {
		big := bigBody()
		bigVersion := putVersion(t, bucket, "big2.bin", big)
		putObject(t, bucket, "big2.bin", []byte("small now\n"))
		other := newBucket(t, false)
		config := filepath.Join(t.TempDir(), "config")
		profile := fmt.Sprintf(
			"[profile dest]\naws_access_key_id = %s\naws_secret_access_key = %s\nregion = %s\nendpoint_url = %s\n",
			os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), itRegion, itProxyURL)
		if err := os.WriteFile(config, []byte(profile), 0o600); err != nil {
			t.Fatal(err)
		}
		for version, key := range map[string]string{first: "x.txt", bigVersion: "big2.bin"} {
			args := []string{"cp", "--dest-profile", "dest", "--version-id", version, "s3://" + bucket + "/" + key, "s3://" + other + "/"}
			if res := runS3kor(t, []string{"AWS_CONFIG_FILE=" + config}, args...); res.code != 0 {
				t.Fatalf("%v: exit %d\nstderr: %s", args, res.code, res.stderr)
			}
		}
		if got := string(getObject(t, other, "x.txt")); got != "one\n" {
			t.Errorf("x.txt: %q, want the first version", got)
		}
		if got := getObject(t, other, "big2.bin"); sum(got) != sum(big) {
			t.Errorf("big2.bin: %d bytes (sum %s), want the first version's %d (sum %s)", len(got), sum(got), len(big), sum(big))
		}
	})

	t.Run("restore over its own key", func(t *testing.T) {
		s3kor(t, "cp", "--version-id", first, "s3://"+bucket+"/x.txt", "s3://"+bucket+"/")
		if got := string(getObject(t, bucket, "x.txt")); got != "one\n" {
			t.Errorf("x.txt is %q after the restore, want the first version's", got)
		}
		if got := string(getObject(t, bucket, "x.txt.bak")); got != "bak\n" {
			t.Errorf("x.txt.bak is %q, want it untouched", got)
		}
	})

	// --no-clobber and --if-* check the key's current object, not the version being restored.
	t.Run("restore with --no-clobber and --if-size-differ", func(t *testing.T) {
		v := putVersion(t, bucket, "u.txt", []byte("old\n"))
		putObject(t, bucket, "u.txt", []byte("newer\n"))
		s3kor(t, "cp", "--no-clobber", "--version-id", v, "s3://"+bucket+"/u.txt", "s3://"+bucket+"/")
		if got := string(getObject(t, bucket, "u.txt")); got != "newer\n" {
			t.Errorf("--no-clobber over a current object: u.txt is %q, want it kept", got)
		}
		s3kor(t, "cp", "--if-size-differ", "--version-id", v, "s3://"+bucket+"/u.txt", "s3://"+bucket+"/")
		if got := string(getObject(t, bucket, "u.txt")); got != "old\n" {
			t.Errorf("--if-size-differ: u.txt is %q, want the old version restored", got)
		}
		s3kor(t, "rm", "s3://"+bucket+"/u.txt") // a delete marker
		s3kor(t, "cp", "--no-clobber", "--version-id", v, "s3://"+bucket+"/u.txt", "s3://"+bucket+"/")
		if got := string(getObject(t, bucket, "u.txt")); got != "old\n" {
			t.Errorf("--no-clobber undelete: u.txt is %q, want the old version restored", got)
		}
	})

	t.Run("rm one version", func(t *testing.T) {
		before := versionIDs(t, bucket, "x.txt")
		s3kor(t, "rm", "--version-id", first, "s3://"+bucket+"/x.txt")
		after := versionIDs(t, bucket, "x.txt")
		if slices.Contains(after, first) || len(after) != len(before)-1 {
			t.Errorf("versions %q after deleting %s, want %q without it", after, first, before)
		}
		for _, m := range versions(t, bucket).DeleteMarkers {
			if m.Key == "x.txt" {
				t.Errorf("rm --version-id added a delete marker: %v", m)
			}
		}
	})

	t.Run("a missing version exits 1", func(t *testing.T) {
		res := runS3kor(t, nil, "cp", "--version-id", first, "s3://"+bucket+"/x.txt", t.TempDir()) // deleted above
		if res.code != exitFailed {
			t.Errorf("exit %d, want %d\nstderr: %s", res.code, exitFailed, res.stderr)
		}
	})

	t.Run("refused with -r", func(t *testing.T) {
		for _, args := range [][]string{
			{"cp", "-r", "--version-id", first, "s3://" + bucket + "/x.txt", t.TempDir()},
			{"rm", "-r", "--version-id", first, "s3://" + bucket + "/x.txt"},
			{"rm", "--all-versions", "--version-id", first, "s3://" + bucket + "/x.txt"},
		} {
			res := runS3kor(t, nil, args...)
			if res.code != exitUsage {
				t.Errorf("%v: exit %d, want %d\nstderr: %s", args, res.code, exitUsage, res.stderr)
			}
			if w := writes(res.reqs); len(w) > 0 {
				t.Errorf("%v: wrote %v", args, w)
			}
		}
	})
}
