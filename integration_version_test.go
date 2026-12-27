//go:build integration

package main

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// putVersion puts body in a versioned bucket, with any extra put-object arguments, and returns the new version's ID.
func putVersion(t *testing.T, bucket, key string, body []byte, args ...string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "body")
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	var out struct{ VersionId string }
	awsJSON(t, &out, append([]string{"s3api", "put-object", "--bucket", bucket, "--key", key, "--body", file}, args...)...)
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
	t.Parallel()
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
			os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), itRegion, itProxy(t).url)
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

	// https://github.com/sethkor/s3kor/issues/143: naming the key itself restores it, as aws s3 cp does, a key in a
	// folder too.
	t.Run("restore naming its own key", func(t *testing.T) {
		v := putVersion(t, bucket, "dir/r.txt", []byte("old\n"))
		putObject(t, bucket, "dir/r.txt", []byte("newer\n"))
		s3kor(t, "cp", "--version-id", v, "s3://"+bucket+"/dir/r.txt", "s3://"+bucket+"/dir/r.txt")
		if got, want := keys(t, bucket, "dir/"), []string{"dir/r.txt"}; !slices.Equal(got, want) {
			t.Errorf("keys %q, want %q", got, want)
		}
		if got := string(getObject(t, bucket, "dir/r.txt")); got != "old\n" {
			t.Errorf("dir/r.txt is %q, want the old version restored", got)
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

// A --dest-profile copy reads the version's headers and tags itself (dest.go: the GetObject of a small object or the
// HeadObject of one in parts, then GetObjectTagging for either), so the pin must reach each read: the copy gets the
// pinned version's Content-Type, metadata and tags, not the current object's.
func TestIntegrationVersionIDDestProfileHeaders(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, true)
	other := newBucket(t, false)
	env := itDestProfileEnv(t)
	for key, body := range map[string][]byte{"x.txt": []byte("one\n"), "big.bin": bigBody()} {
		version := putVersion(t, bucket, key, body,
			"--metadata", "owner=first", "--content-type", "text/x-first", "--tagging", "team=first")
		putObjectArgs(t, bucket, key, []byte("two\n"), "--metadata", "owner=second", "--content-type", "text/x-second",
			"--tagging", "team=second")

		s3korEnv(t, env, "cp", "--dest-profile", "dest", "--version-id", version, "s3://"+bucket+"/"+key, "s3://"+other+"/")
		if got := getObject(t, other, key); sum(got) != sum(body) {
			t.Errorf("%s: %d bytes, want the pinned version's %d", key, len(got), len(body))
		}
		if h := itHead(t, other, key); h.Metadata["owner"] != "first" || !strings.HasPrefix(h.ContentType, "text/x-first") {
			t.Errorf("%s: %+v; want the pinned version's owner=first and text/x-first", key, h)
		}
		if got, want := objectTags(t, other, key), map[string]string{"team": "first"}; !maps.Equal(got, want) {
			t.Errorf("%s: tags %v, want the pinned version's %v", key, got, want)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/367: undelete brings back what rm deleted, whatever the server's own way of
// listing versions, and removes no version, nor a marker below the newest one.
func TestIntegrationUndelete(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, true)
	uri := "s3://" + bucket + "/"
	putObject(t, bucket, "twice.txt", []byte("twice\n"))
	putObject(t, bucket, "again.txt", []byte("old\n"))
	putObject(t, bucket, "live.txt", []byte("live\n"))
	bare := putVersion(t, bucket, "bare.txt", []byte("bare\n"))
	// moto lists versions apart from markers, with dates to the second, so undelete can only order those a second apart.
	tick := func() { time.Sleep(1100 * time.Millisecond) }
	tick()
	for _, key := range []string{"twice.txt", "again.txt", "bare.txt"} {
		s3kor(t, "rm", uri+key)
	}
	s3kor(t, "rm", "--version-id", bare, uri+"bare.txt")
	tick()
	putObject(t, bucket, "again.txt", []byte("new\n"))
	tick()
	s3kor(t, "rm", uri+"again.txt")
	s3kor(t, "rm", uri+"twice.txt")
	before := versions(t, bucket)
	if len(before.Versions) != 4 || len(before.DeleteMarkers) != 5 {
		t.Fatalf("setup: %+v, want 4 versions and 5 delete markers", before)
	}

	res := s3kor(t, "--dry-run", "undelete", "-r", "-v", uri)
	if after := versions(t, bucket); !slices.Equal(after.Versions, before.Versions) ||
		!slices.Equal(after.DeleteMarkers, before.DeleteMarkers) {
		t.Errorf("--dry-run changed %+v to %+v", before, after)
	}
	if want := "(dryrun) undelete: " + uri + "twice.txt (2 delete markers)\n"; !strings.Contains(res.stdout, want) {
		t.Errorf("--dry-run printed %q, want %q in it", res.stdout, want)
	}

	res = s3kor(t, "undelete", "-r", "-v", uri)
	for _, want := range []string{"undelete: " + uri + "again.txt\n", "undelete: " + uri + "twice.txt (2 delete markers)\n",
		"Done: 2 objects undeleted in ", "(3 delete markers removed), 1 skipped (no version left)\n"} {
		if !strings.Contains(res.stdout, want) {
			t.Errorf("printed %q, want %q in it", res.stdout, want)
		}
	}
	for key, want := range map[string]string{"twice.txt": "twice\n", "again.txt": "new\n", "live.txt": "live\n"} {
		if got := string(getObject(t, bucket, key)); got != want {
			t.Errorf("%s is %q, want %q", key, got, want)
		}
	}
	after := versions(t, bucket)
	if !slices.Equal(after.Versions, before.Versions) {
		t.Errorf("versions %+v, want the same as before, %+v", after.Versions, before.Versions)
	}
	var markers []string
	for _, m := range after.DeleteMarkers {
		markers = append(markers, m.Key)
	}
	slices.Sort(markers)
	if want := []string{"again.txt", "bare.txt"}; !slices.Equal(markers, want) {
		t.Errorf("delete markers left on %q, want %q: the one below again.txt's newest version, and bare.txt's", markers, want)
	}

	// One key.
	s3kor(t, "rm", uri+"live.txt")
	s3kor(t, "undelete", uri+"live.txt")
	if got := string(getObject(t, bucket, "live.txt")); got != "live\n" {
		t.Errorf("live.txt is %q, want it back", got)
	}
	if res := runS3kor(t, nil, "undelete", uri+"none.txt"); res.code != exitFailed {
		t.Errorf("a key that isn't there: exit %d, want %d\nstderr: %s", res.code, exitFailed, res.stderr)
	}

	// A pattern of one level lists that level alone (https://github.com/sethkor/s3kor/issues/391).
	putObject(t, bucket, "d/live.txt", []byte("below\n"))
	s3kor(t, "rm", uri+"live.txt")
	s3kor(t, "rm", uri+"d/live.txt")
	s3kor(t, "undelete", uri+"live*")
	if got := keys(t, bucket, ""); !slices.Contains(got, "live.txt") || slices.Contains(got, "d/live.txt") {
		t.Errorf("after undelete of live*: %q, want live.txt back and d/live.txt not", got)
	}
	for _, args := range [][]string{{"undelete", uri + "*"}, {"ls", "--all-versions", uri + "*"}, {"du", "--all-versions", uri + "*"}} {
		res := s3kor(t, args...)
		if strings.Contains(res.stdout, "d/live.txt") {
			t.Errorf("%q printed %q, with a key below the level", args, res.stdout)
		}
		for _, r := range res.reqs {
			if r.query.Has("versions") && r.query.Get("delimiter") != "/" {
				t.Errorf("%q listed below its level: %v", args, r.query)
			}
		}
	}
	if slices.Contains(keys(t, bucket, ""), "d/live.txt") {
		t.Error("undelete of * brought back d/live.txt")
	}
}
