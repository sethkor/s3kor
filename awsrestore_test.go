//go:build awsintegration

// Real restores (https://github.com/sethkor/s3kor/issues/229), in the restore bucket: unversioned, ap-southeast-2,
// objects expiring after about 7 days. Each run uploads its own fresh objects of a few bytes straight into an archive
// class (a PutObject with the storage class archives at once, with no lifecycle transition), so nothing shared is
// restored and nothing needs resetting: a run can be repeated at once.
//
//   - TestAWSRestore, a whole cycle in minutes: GLACIER, restored at tier Expedited, read back. Not on a push, to keep
//     the cost down: integration-aws.yml sets S3KOR_AWS_RESTORE=1 on the nightly, by-hand and release runs.
//   - TestAWSRestorePending, DEEP_ARCHIVE across runs, its state kept in S3: about once a week it uploads an object
//     under restore/pending/ and asks for a Standard restore (up to 12 hours), and each run checks the objects there
//     whose restore has finished. integration-aws.yml sets S3KOR_AWS_RESTORE_PENDING=1 on the nightly and by-hand
//     runs only, which its concurrency group runs one at a time, so no two runs check the same object at once.
//
// Both skip while the test account has no restore bucket, or while S3 refuses their RestoreObject with AccessDenied.
// Once that setup is in place, the aws-integration environment's S3KOR_AWS_RESTORE_READY variable is set to 1, and
// both are then failures, so a deleted bucket or a narrowed policy can't pass as a skip. They need s3:RestoreObject on
// the bucket, and only on it: staging's DEEP_ARCHIVE object stays out of reach of a real restore (TestAWSArchived
// only plans one).
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var awsRestore string // the restore bucket

const (
	// restorePending is where TestAWSRestorePending's DEEP_ARCHIVE objects wait for their restore, across runs.
	restorePending = "restore/pending/"
	// restoreSeedEvery: a new DEEP_ARCHIVE object is uploaded once the newest under restorePending is older than this.
	// The nightly run's start drifts by minutes, so a little over 6 days makes it weekly; the bucket's expiry (about
	// 7 days) removes the old ones.
	restoreSeedEvery = 6*24*time.Hour + 12*time.Hour
	// restorePendingMax: a DEEP_ARCHIVE object whose Standard restore (up to 12 hours) is still in progress this long
	// after upload fails the test.
	restorePendingMax = 3 * 24 * time.Hour
	// restoreAskWithin: a pending object with no restore asked for, younger than this, is one whose run died before
	// asking, so a later run asks; an older one had its restored copy expire before any run checked it.
	restoreAskWithin = 24 * time.Hour
	// restoreWait caps TestAWSRestore's wait for an Expedited restore (1 to 5 minutes). The wait also ends a minute
	// before the test binary's -timeout (integration-aws.yml's 23 minutes), so a slow restore fails this test alone,
	// and TestMain's cleanup still runs.
	restoreWait = 10 * time.Minute
	// restoreWaitMargin is how long before the binary's -timeout the wait gives up.
	restoreWaitMargin = time.Minute
	// restoreCheckedTag marks a pending object a run has dealt with: checked, or failed for taking too long. The
	// object stays until the bucket's expiry removes it, so the newest one still says when the last was uploaded.
	restoreCheckedTag = "s3kor-checked"
)

// restoreReady reports whether the restore bucket and the role's s3:RestoreObject on it are in place
// (S3KOR_AWS_RESTORE_READY=1): the skips for their absence are then failures.
func restoreReady() bool { return os.Getenv("S3KOR_AWS_RESTORE_READY") == "1" }

// needRestore skips the test unless the environment variable is 1 and the restore bucket exists.
func needRestore(t *testing.T, env string) {
	t.Helper()
	needAWS(t)
	if os.Getenv(env) != "1" {
		t.Skip(env + " is not 1: a real restore costs money, so integration-aws.yml asks for one only on some runs")
	}
	if _, err := awsOut(nil, "s3api", "head-bucket", "--region", awsRegion, "--bucket", awsRestore); err != nil {
		if code := awsErrorCode(err); !restoreReady() && (code == "404" || code == "NotFound" || code == "NoSuchBucket") {
			t.Skip("the test account has no restore bucket yet (https://github.com/sethkor/s3kor/issues/229)")
		}
		t.Fatal(err)
	}
}

// putArchived uploads body to the restore bucket straight into the storage class, with the aws CLI.
func putArchived(t *testing.T, key, class string, body []byte) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "body")
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	awsCLI(t, "s3api", "put-object", "--bucket", awsRestore, "--key", key, "--body", file, "--storage-class", class)
}

// restoreRecords runs s3kor restore --output=json with args and returns its result and records.
func restoreRecords(t *testing.T, args ...string) (awsResult, []jsonRecord) {
	t.Helper()
	res := runS3korAWS(t, nil, append([]string{"restore", "--output=json"}, args...)...)
	var recs []jsonRecord
	for line := range strings.Lines(res.stdout) {
		var rec jsonRecord
		if json.Unmarshal([]byte(line), &rec) == nil {
			recs = append(recs, rec)
		}
	}
	return res, recs
}

// awsRestoreState is restore --status's state for the one object src: already_restored, in_progress, not_started or
// not_archived.
func awsRestoreState(t *testing.T, src string) string {
	t.Helper()
	res, recs := restoreRecords(t, "--status", src)
	if res.code != exitOK {
		t.Fatalf("restore --status %s: exit %d\nstderr: %s", src, res.code, res.stderr)
	}
	for _, rec := range recs {
		if rec.Op == "status" && rec.Src == src {
			return rec.Reason
		}
	}
	return "not_archived" // --status gives a record per archived object only
}

// wantRestore checks a restore's summary: how many were requested, already restored and in progress.
func wantRestore(t *testing.T, what string, res awsResult, requested, restored, inProgress int64) {
	t.Helper()
	sum := summary(t, res)
	if res.code != exitOK || count(sum.Requested) != requested || count(sum.AlreadyRestored) != restored ||
		count(sum.InProgress) != inProgress {
		t.Fatalf("%s: exit %d, %d requested, %d already restored, %d in progress; want 0, %d, %d, %d\nstdout: %s"+
			"\nstderr: %s", what, res.code, count(sum.Requested), count(sum.AlreadyRestored), count(sum.InProgress),
			requested, restored, inProgress, res.stdout, res.stderr)
	}
}

// restoreDenied reports whether S3 refused res's RestoreObject with AccessDenied: the restore bucket can be made
// before the role is allowed s3:RestoreObject on it. Only a line naming RestoreObject counts, so an AccessDenied from
// the plan's HeadObject stays a failure.
func restoreDenied(res awsResult) bool {
	if res.code == exitOK {
		return false
	}
	for line := range strings.Lines(res.stdout + res.stderr) {
		if strings.Contains(line, "RestoreObject") && strings.Contains(line, "AccessDenied") {
			return true
		}
	}
	return false
}

// skipIfNoRestoreAccess skips the test if S3 refused res's restore with AccessDenied (restoreDenied), until
// S3KOR_AWS_RESTORE_READY says the permission is in place.
func skipIfNoRestoreAccess(t *testing.T, res awsResult) {
	t.Helper()
	if !restoreReady() && restoreDenied(res) {
		t.Skip("the role may not restore in the restore bucket yet (s3:RestoreObject; " +
			"https://github.com/sethkor/s3kor/issues/229)")
	}
}

// wantContent downloads src with s3kor and checks it holds body.
func wantContent(t *testing.T, src string, body []byte) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "restored")
	s3korAWS(t, "cp", src, file)
	if got := fileSum(t, file); got != bytesSum(body) {
		t.Errorf("cp %s: SHA-256 %s, want %s", src, got, bytesSum(body))
	}
}

func TestAWSRestore(t *testing.T) {
	needRestore(t, "S3KOR_AWS_RESTORE")
	prefix := "restore/" + awsRun + "/"
	key := prefix + "glacier.txt"
	body := []byte("s3kor restore test, run " + awsRun + "\n")
	putArchived(t, key, "GLACIER", body)
	t.Cleanup(func() {
		// Whether or not the test got far: deleting it now costs what the expiry would (GLACIER's 90-day minimum).
		if _, err := awsOut(nil, "s3api", "delete-object", "--region", awsRegion, "--bucket", awsRestore,
			"--key", key); err != nil {
			t.Error(err)
		}
	})
	src := s3uri(awsRestore, key)
	dir := t.TempDir()

	// Archived: cp fails it, and --skip-archived skips it.
	res := runS3korAWS(t, nil, "cp", src, filepath.Join(dir, "archived"))
	if res.code != exitFailed || !strings.Contains(res.stderr, "s3kor: 1 object is archived (GLACIER)") {
		t.Errorf("cp %s: exit %d, want 1, saying 1 object is archived (GLACIER)\nstderr: %s", src, res.code, res.stderr)
	}
	res = runS3korAWS(t, nil, "cp", "-r", "--skip-archived", s3uri(awsRestore, prefix), filepath.Join(dir, "skipped"))
	if res.code != exitOK || !strings.Contains(res.stderr, src+": skipped: GLACIER,") {
		t.Errorf("cp -r --skip-archived: exit %d, want 0, with a note that %s was skipped as GLACIER\nstderr: %s",
			res.code, src, res.stderr)
	}
	if got := awsRestoreState(t, src); got != "not_started" {
		t.Fatalf("restore --status %s: %s, want not_started", src, got)
	}

	// The restore. Expedited without provisioned capacity can be refused (503 GlacierExpeditedRetrievalNotAvailable):
	// a skip, not a failure; TestAWSRestorePending covers the slow path.
	restore := []string{"--yes", "--tier", "Expedited", "--days", "1", src}
	res, _ = restoreRecords(t, restore...)
	skipIfNoRestoreAccess(t, res)
	// s3kor doesn't retry it (noRetryCodes), so this is quick.
	if res.code != exitOK && strings.Contains(res.stdout+res.stderr, "GlacierExpeditedRetrievalNotAvailable") {
		t.Skip("S3 has no Expedited capacity now (GlacierExpeditedRetrievalNotAvailable); TestAWSRestorePending covers " +
			"the Standard tier")
	}
	wantRestore(t, "restore", res, 1, 0, 0)
	// Again, while S3 restores it: the plan skips it as in progress (or, if S3 was that quick, already restored), and
	// nothing is requested.
	res, _ = restoreRecords(t, restore...)
	if sum := summary(t, res); res.code != exitOK || count(sum.Requested) != 0 ||
		count(sum.InProgress)+count(sum.AlreadyRestored) != 1 {
		t.Fatalf("restore again: exit %d, %d requested, %d in progress, %d already restored; want 0, 0, and 1 in "+
			"progress or restored\nstdout: %s\nstderr: %s", res.code, count(sum.Requested), count(sum.InProgress),
			count(sum.AlreadyRestored), res.stdout, res.stderr)
	}

	waitStart := time.Now()
	deadline := waitStart.Add(restoreWait)
	if d, ok := t.Deadline(); ok && d.Add(-restoreWaitMargin).Before(deadline) {
		deadline = d.Add(-restoreWaitMargin)
	}
	for {
		var h struct{ Restore string }
		awsJSON(t, &h, "s3api", "head-object", "--bucket", awsRestore, "--key", key)
		if strings.Contains(h.Restore, `ongoing-request="false"`) {
			break
		}
		if !strings.Contains(h.Restore, `ongoing-request="true"`) {
			t.Fatalf("head-object %s: x-amz-restore %q, want a restore in progress", src, h.Restore)
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: the Expedited restore hasn't finished after %s", src,
				time.Since(waitStart).Round(time.Second))
		}
		time.Sleep(20 * time.Second)
	}

	// Restored: cp reads it, and restore finds it already restored and requests nothing.
	wantContent(t, src, body)
	res, _ = restoreRecords(t, restore...)
	wantRestore(t, "restore once restored", res, 0, 1, 0)
	if got := awsRestoreState(t, src); got != "already_restored" {
		t.Errorf("restore --status %s: %s, want already_restored", src, got)
	}
}

// restoreBody is what TestAWSRestorePending uploads under key, so a later run can check it without other state.
func restoreBody(key string) []byte { return []byte("s3kor restore test, " + key + "\n") }

func TestAWSRestorePending(t *testing.T) {
	needRestore(t, "S3KOR_AWS_RESTORE_PENDING")
	var list struct {
		Contents []struct {
			Key          string
			LastModified time.Time
		}
	}
	awsJSON(t, &list, "s3api", "list-objects-v2", "--bucket", awsRestore, "--prefix", restorePending)
	var newest time.Time
	for _, obj := range list.Contents {
		if obj.LastModified.After(newest) {
			newest = obj.LastModified
		}
		if awsObjectTags(t, awsRestore, obj.Key)[restoreCheckedTag] != "" {
			continue
		}
		t.Run(strings.TrimPrefix(obj.Key, restorePending), func(t *testing.T) {
			checkPending(t, obj.Key, time.Since(obj.LastModified))
		})
	}
	// About once a week, a new one, its restore asked for now; a later run checks it.
	if time.Since(newest) < restoreSeedEvery {
		return
	}
	key := restorePending + time.Now().UTC().Format("2006-01-02") + "-" + awsRun + "/deep.txt"
	putArchived(t, key, "DEEP_ARCHIVE", restoreBody(key))
	// --days 2: the restored copy is still there for the next nightly run, a day later, after up to 12 hours' restore.
	res, _ := restoreRecords(t, "--yes", "--tier", "Standard", "--days", "2", s3uri(awsRestore, key))
	if restoreDenied(res) {
		// Not left behind as the newest: it would hold back the next upload for restoreSeedEvery, and a later run
		// would find it with no restore asked for.
		if _, err := awsOut(nil, "s3api", "delete-object", "--region", awsRegion, "--bucket", awsRestore,
			"--key", key); err != nil {
			t.Error(err)
		}
	}
	skipIfNoRestoreAccess(t, res)
	wantRestore(t, "restore of a new DEEP_ARCHIVE object", res, 1, 0, 0)
	t.Logf("uploaded %s and asked for its restore; a later run checks it", key)
}

// checkPending checks one DEEP_ARCHIVE object under restorePending, uploaded age ago: once restored, it's read back
// and restore finds it already restored; one whose restore is still in progress after restorePendingMax fails. Once
// dealt with, passed or failed, it's tagged, so no later run checks or fails it again: ok, failed, or unchecked for
// one whose restored copy expired before any run read it.
func checkPending(t *testing.T, key string, age time.Duration) {
	src := s3uri(awsRestore, key)
	done := true
	result := "ok"
	defer func() {
		// Deferred, so a check that stops the test with t.Fatal tags it too.
		if !done {
			return
		}
		if t.Failed() {
			result = "failed"
		}
		if _, err := awsOut(nil, "s3api", "put-object-tagging", "--region", awsRegion, "--bucket", awsRestore,
			"--key", key, "--tagging", fmt.Sprintf(`{"TagSet":[{"Key":%q,"Value":%q}]}`, restoreCheckedTag,
				result)); err != nil {
			t.Error(err)
		}
	}()
	switch state := awsRestoreState(t, src); state {
	case "already_restored":
		wantContent(t, src, restoreBody(key))
		res, _ := restoreRecords(t, "--yes", "--tier", "Standard", "--days", "2", src)
		wantRestore(t, "restore once restored", res, 0, 1, 0)
	case "in_progress":
		if age > restorePendingMax {
			t.Errorf("%s: restore still in progress %s after upload, want it done within %s", src,
				age.Round(time.Hour), restorePendingMax)
			return
		}
		t.Logf("%s: in progress, %s after upload", src, age.Round(time.Minute))
		done = false
	case "not_started":
		if age > restoreAskWithin {
			// Its restored copy expired before any run checked it (nights missed): nothing to check, and no fault
			// of restore's.
			t.Logf("%s: no restore and no restored copy %s after upload; left unchecked", src, age.Round(time.Hour))
			result = "unchecked"
			return
		}
		// The run that uploaded it died before asking for its restore. A later run checks it.
		done = false
		res, _ := restoreRecords(t, "--yes", "--tier", "Standard", "--days", "2", src)
		skipIfNoRestoreAccess(t, res)
		wantRestore(t, "restore of a pending object with none asked for", res, 1, 0, 0)
	default:
		t.Errorf("%s: %s, want a DEEP_ARCHIVE object", src, state)
	}
}
