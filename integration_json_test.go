//go:build integration

package main

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// jsonLines parses stdout as --output=json: every line a JSON object of schema 1. It returns the records but the
// last, sorted by src (objects finish in any order), and the last, which must be the summary.
func jsonLines(t *testing.T, stdout string) (records []jsonRecord, summary jsonRecord) {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	for _, line := range lines {
		var rec jsonRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("stdout line %q is not JSON: %v\nstdout: %s", line, err, stdout)
		}
		if rec.Schema != jsonSchema {
			t.Errorf("line %q: schema %d, want %d", line, rec.Schema, jsonSchema)
		}
		records = append(records, rec)
	}
	summary = records[len(records)-1]
	records = records[:len(records)-1]
	if summary.Op != "summary" || summary.Objects == nil || summary.Bytes == nil || summary.Skipped == nil ||
		summary.Kept == nil || summary.Failed == nil || summary.Seconds == nil {
		t.Fatalf("last line %+v, want the summary", summary)
	}
	slices.SortFunc(records, func(a, b jsonRecord) int { return strings.Compare(a.Src, b.Src) })
	return records, summary
}

// https://github.com/sethkor/s3kor/issues/120: --output=json, for cp, sync, rm and ls.
func TestIntegrationJSONOutput(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putFixture(t, bucket, "out/")

	t.Run("cp", func(t *testing.T) {
		out := t.TempDir()
		res := s3kor(t, "--output", "json", "cp", "-r", "s3://"+bucket+"/out/", out)
		records, summary := jsonLines(t, res.stdout)
		var want []jsonRecord
		for _, key := range fixtureKeys("out/") {
			size := int64(len(fixture[strings.TrimPrefix(key, "out/")]))
			want = append(want, jsonRecord{Schema: jsonSchema, Op: "download", Src: "s3://" + bucket + "/" + key,
				Dst: filepath.Join(out, filepath.FromSlash(key)), Size: &size})
		}
		if len(records) != len(want) {
			t.Fatalf("records %+v, want %+v", records, want)
		}
		for i := range want {
			if records[i].Op != want[i].Op || records[i].Src != want[i].Src || records[i].Dst != want[i].Dst ||
				records[i].Size == nil || *records[i].Size != *want[i].Size {
				t.Errorf("record %+v, want %+v", records[i], want[i])
			}
		}
		if *summary.Objects != 3 || *summary.Bytes != 42 || *summary.Failed != 0 {
			t.Errorf("summary %+v, want 3 objects, 42 bytes, none failed", summary)
		}
		if strings.Contains(res.stdout, "\x1b[") {
			t.Errorf("stdout has escape codes: %q", res.stdout)
		}
	})

	t.Run("sync up to date", func(t *testing.T) {
		src := localTree(t)
		s3kor(t, "cp", "-q", "-r", src, "s3://"+bucket+"/up/")
		res := s3kor(t, "--output", "json", "sync", src, "s3://"+bucket+"/up/")
		records, summary := jsonLines(t, res.stdout)
		if len(records) != 3 || *summary.Skipped != 3 || *summary.Objects != 0 {
			t.Errorf("records %+v, summary %+v; want 3 skips", records, summary)
		}
		for _, rec := range records {
			if rec.Op != "skip" || rec.Size == nil {
				t.Errorf("record %+v, want a skip with its size", rec)
			}
		}
	})

	// https://github.com/sethkor/s3kor/issues/146: a kept record (an object --no-clobber keeps) carries no dry_run in
	// a dry run, as a skip doesn't; only would-be copies and deletes do, and the summary.
	t.Run("cp --no-clobber --dry-run kept", func(t *testing.T) {
		out := t.TempDir()
		s3kor(t, "cp", "-q", "-r", "s3://"+bucket+"/out/", out)
		res := s3kor(t, "--dry-run", "--output", "json", "cp", "-r", "--no-clobber", "s3://"+bucket+"/out/", out)
		records, summary := jsonLines(t, res.stdout)
		if len(records) != 3 || *summary.Kept != 3 || *summary.Objects != 0 || !summary.DryRun {
			t.Errorf("records %+v, summary %+v; want 3 kept, a dry run's summary", records, summary)
		}
		for _, rec := range records {
			if rec.Op != "kept" || rec.DryRun {
				t.Errorf("record %+v, want a kept record without dry_run", rec)
			}
		}
		for _, line := range strings.Split(strings.TrimSuffix(res.stdout, "\n"), "\n") {
			if strings.Contains(line, `"op":"kept"`) && strings.Contains(line, "dry_run") {
				t.Errorf("kept record %s has dry_run", line)
			}
		}
	})

	t.Run("mv", func(t *testing.T) {
		src := localTree(t)
		res := s3kor(t, "--output", "json", "mv", "-r", src, "s3://"+bucket+"/mv/")
		records, summary := jsonLines(t, res.stdout)
		var got []string
		for _, rec := range records {
			if rec.Op != "move" || rec.Size == nil || !strings.HasPrefix(rec.Dst, "s3://"+bucket+"/mv/") {
				t.Errorf("record %+v, want a move to s3://%s/mv/ with its size", rec, bucket)
			}
			got = append(got, rec.Dst)
		}
		var want []string
		for _, key := range fixtureKeys("mv/") {
			want = append(want, "s3://"+bucket+"/"+key)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) || *summary.Objects != 3 || *summary.Failed != 0 {
			t.Errorf("moved to %q, summary %+v; want %q, 3 objects", got, summary, want)
		}
	})

	t.Run("ls", func(t *testing.T) {
		res := s3kor(t, "--output", "json", "ls", "s3://"+bucket+"/out/")
		records, summary := jsonLines(t, res.stdout)
		var got []string
		for _, rec := range records {
			got = append(got, rec.Key)
			if rec.Op != "list" || rec.Src != "s3://"+bucket+"/"+rec.Key || rec.Size == nil ||
				*rec.Size != int64(len(fixture[strings.TrimPrefix(rec.Key, "out/")])) {
				t.Errorf("record %+v: want a list record with the key's URI and size", rec)
			}
			if rec.ETag == "" || strings.Contains(rec.ETag, `"`) {
				t.Errorf("record %+v: want an ETag without quotes", rec)
			}
			if _, err := time.Parse(time.RFC3339, rec.Mtime); err != nil {
				t.Errorf("record %+v: mtime: %v", rec, err)
			}
			if rec.VersionID != "" || rec.IsLatest != nil {
				t.Errorf("record %+v: want no version fields without --all-versions", rec)
			}
		}
		if want := fixtureKeys("out/"); !slices.Equal(got, want) {
			t.Errorf("listed %q, want %q", got, want)
		}
		if *summary.Objects != 3 || *summary.Bytes != 42 || *summary.Failed != 0 {
			t.Errorf("summary %+v, want 3 objects, 42 bytes", summary)
		}
	})

	t.Run("ls --all-versions", func(t *testing.T) {
		versioned := newBucket(t, true)
		putObject(t, versioned, "v.txt", []byte("1\n"))
		putObject(t, versioned, "v.txt", []byte("22\n"))
		awsCLI(t, "s3api", "delete-object", "--bucket", versioned, "--key", "v.txt")
		res := s3kor(t, "--output", "json", "ls", "--all-versions", "s3://"+versioned)
		records, summary := jsonLines(t, res.stdout)
		var ids, markers []string
		latest := 0
		for _, rec := range records {
			if rec.Key != "v.txt" || rec.VersionID == "" || rec.IsLatest == nil {
				t.Errorf("record %+v: want v.txt with a version ID and is_latest", rec)
				continue
			}
			if *rec.IsLatest {
				latest++
			}
			if rec.DeleteMarker {
				markers = append(markers, rec.VersionID)
				if rec.Size != nil {
					t.Errorf("delete marker %+v has a size", rec)
				}
				continue
			}
			ids = append(ids, rec.VersionID)
		}
		v := versions(t, versioned)
		var wantIDs, wantMarkers []string
		for _, x := range v.Versions {
			wantIDs = append(wantIDs, x.VersionId)
		}
		for _, x := range v.DeleteMarkers {
			wantMarkers = append(wantMarkers, x.VersionId)
		}
		for _, l := range [][]string{ids, markers, wantIDs, wantMarkers} {
			slices.Sort(l)
		}
		if !slices.Equal(ids, wantIDs) || !slices.Equal(markers, wantMarkers) || len(wantMarkers) != 1 {
			t.Errorf("versions %q and markers %q, want %q and %q", ids, markers, wantIDs, wantMarkers)
		}
		if latest != 1 {
			t.Errorf("%d records are the latest, want 1 (the delete marker)", latest)
		}
		if *summary.Objects != 3 {
			t.Errorf("summary %+v, want 3", summary)
		}

		res = s3kor(t, "--output", "json", "rm", "-r", "--all-versions", "s3://"+versioned)
		records, _ = jsonLines(t, res.stdout)
		var deleted []string
		for _, rec := range records {
			if rec.Op != "delete" || rec.Src != "s3://"+versioned+"/v.txt" {
				t.Errorf("record %+v, want a delete of v.txt, its version in version_id", rec)
			}
			deleted = append(deleted, rec.VersionID)
		}
		slices.Sort(deleted)
		if want := slices.Sorted(slices.Values(append(slices.Clone(wantIDs), wantMarkers...))); !slices.Equal(deleted, want) {
			t.Errorf("deleted versions %q, want %q", deleted, want)
		}
	})

	t.Run("rm", func(t *testing.T) {
		putFixture(t, bucket, "up/") // whether or not the sync subtest ran
		res := s3kor(t, "--output", "json", "rm", "-r", "s3://"+bucket+"/up/")
		records, _ := jsonLines(t, res.stdout)
		var got []string
		for _, rec := range records {
			if rec.Op != "delete" || rec.Size != nil {
				t.Errorf("record %+v, want a delete without a size", rec)
			}
			got = append(got, rec.Src)
		}
		var want []string
		for _, key := range fixtureKeys("up/") {
			want = append(want, "s3://"+bucket+"/"+key)
		}
		if !slices.Equal(got, want) {
			t.Errorf("deleted %q, want %q", got, want)
		}
	})

	t.Run("a failed listing is an error record, and exits 1", func(t *testing.T) {
		res := runS3kor(t, nil, "--output", "json", "ls", "s3://s3kor-it-no-such-bucket/")
		if res.code != exitFailed {
			t.Errorf("exit %d, want %d\nstderr: %s", res.code, exitFailed, res.stderr)
		}
		records, summary := jsonLines(t, res.stdout)
		if len(records) != 1 || records[0].Op != "error" || !strings.Contains(records[0].Error, "NoSuchBucket") ||
			*summary.Failed != 1 {
			t.Errorf("records %+v, summary %+v; want one NoSuchBucket error", records, summary)
		}
		if !strings.Contains(res.stderr, "NoSuchBucket") {
			t.Errorf("stderr %q, want the error there too", res.stderr)
		}
	})

	t.Run("a setup error is an error record, and exits 2", func(t *testing.T) {
		res := runS3kor(t, nil, "--output", "json", "cp", filepath.Join(t.TempDir(), "missing"), "s3://"+bucket+"/")
		if res.code != exitUsage {
			t.Errorf("exit %d, want %d\nstderr: %s", res.code, exitUsage, res.stderr)
		}
		records, summary := jsonLines(t, res.stdout)
		if len(records) != 1 || records[0].Op != "error" || *summary.Failed != 1 || *summary.Objects != 0 {
			t.Errorf("records %+v, summary %+v; want one error", records, summary)
		}
	})

	t.Run("commands that print their own result refuse it", func(t *testing.T) {
		for _, args := range [][]string{{"du", "s3://" + bucket + "/out/"}, {"head", "s3://" + bucket + "/out/a.txt"},
			{"mb", "s3://" + bucket + "-new"}, {"rb", "--force", "s3://" + bucket}, {"presign", "s3://" + bucket + "/out/a.txt"}} {
			res := runS3kor(t, nil, append([]string{"--output", "json"}, args...)...)
			if res.code != exitUsage || res.stdout != "" || !strings.Contains(res.stderr, "--output=json") {
				t.Errorf("%q: exit %d, stdout %q, stderr %q; want exit %d, nothing on stdout and why on stderr", args,
					res.code, res.stdout, res.stderr, exitUsage)
			}
		}
	})

	t.Run("--tar - is refused", func(t *testing.T) {
		res := runS3kor(t, nil, "--output", "json", "cp", "-r", "s3://"+bucket+"/out/", "--tar", "-")
		if res.code != exitUsage || res.stdout != "" || !strings.Contains(res.stderr, "--tar -") {
			t.Errorf("exit %d, stdout %q, stderr %q; want exit %d, nothing on stdout and why on stderr", res.code,
				res.stdout, res.stderr, exitUsage)
		}
	})
}
