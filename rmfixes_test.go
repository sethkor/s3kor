package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// The minors of rm, undelete and presign in https://github.com/sethkor/s3kor/issues/391.

// refusingDeletes answers a listing of keys, or of a version v of each, and refuses every DeleteObjects.
func refusingDeletes(keys []string) *fakeS3 {
	return &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		if r.Method == http.MethodPost {
			return 403, nil, s3Error("AccessDenied")
		}
		root, entry := "ListBucketResult", "<Contents><Key>%s</Key><Size>1</Size></Contents>"
		if r.URL.Query().Has("versions") {
			root, entry = "ListVersionsResult", "<Version><Key>%s</Key><VersionId>v</VersionId><Size>1</Size></Version>"
		}
		var b strings.Builder
		for _, k := range keys {
			fmt.Fprintf(&b, entry, k)
		}
		return 200, nil, "<" + root + "><IsTruncated>false</IsTruncated>" + b.String() + "</" + root + ">"
	}}
}

// A DeleteObjects that fails as a whole is a failure of each of its keys: --output json has a record for every one, and
// stderr one line that says which keys, however many there are.
func TestDeleteBatchFails(t *testing.T) {
	keys := numbered("k", deleteBatchSize)
	for _, versions := range []bool{false, true} {
		var out bytes.Buffer
		bd, err := NewBucketDeleter(false, "s3://bkt/", newReporter(outputJSON, &out, io.Discard, false), 4, versions, true,
			false, offlineSessionWith(t, refusingDeletes(keys)), &selectFlags{})
		if err != nil {
			t.Fatal(err)
		}
		err = bd.delete()
		records, summary := parseJSONLines(t, out.String())
		version := ""
		if versions {
			version = "v"
		}
		var got, want []string
		for _, rec := range records {
			if rec.Op != "error" || rec.VersionID != version || !strings.Contains(rec.Error, "AccessDenied") {
				t.Fatalf("versions %v: record %+v, want a key's error", versions, rec)
			}
			got = append(got, rec.Src)
		}
		for _, k := range keys {
			want = append(want, "s3://bkt/"+k)
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) || *summary.Failed != int64(len(keys)) {
			t.Errorf("versions %v: %d records and failed %d, want one for each of %d keys: %.300q", versions, len(got),
				*summary.Failed, len(keys), got)
		}
		var text strings.Builder
		if code := reportError(&text, err, false); code != exitFailed {
			t.Errorf("exit %d, want %d", code, exitFailed)
		}
		if n := strings.Count(text.String(), "\n"); n != 2 || !strings.Contains(text.String(), "s3://bkt/"+keys[0]) ||
			!strings.Contains(text.String(), "997 more") || !strings.Contains(text.String(), "s3kor: 1000 failed") {
			t.Errorf("versions %v: printed %d lines, %.500q; want the error once, naming its keys, and 1000 failed", versions, n,
				text.String())
		}
	}
}

// As TestDeleteBatchFails, for undelete: a record for each key it couldn't bring back, whatever its markers.
func TestUndeleteBatchFails(t *testing.T) {
	b := newVersionedBucket(t, "a m2* 3", "a m1* 2", "a v1 1", "b m3* 2", "b v2 1")
	b.refused = true
	var out bytes.Buffer
	u, err := newUndeleter(offlineSessionWith(t, &fakeS3{answer: b.answer}), false, "s3://bkt/", true, 4, &selectFlags{},
		newReporter(outputJSON, &out, io.Discard, false))
	if err != nil {
		t.Fatal(err)
	}
	err = u.undelete()
	records, summary := parseJSONLines(t, out.String())
	var got []string
	for _, rec := range records {
		got = append(got, rec.Op+" "+rec.Src)
	}
	if want := []string{"error s3://bkt/a", "error s3://bkt/b"}; !slices.Equal(got, want) || *summary.Failed != 2 {
		t.Errorf("records %q and failed %d, want %q and 2", got, *summary.Failed, want)
	}
	if n := failureCount(err); n != 2 {
		t.Errorf("%d failures, want 2: %v", n, err)
	}
}

// A versions listing that repeats one marker ends undelete with an error, rather than going round for ever.
func TestUndeleteMarkerRepeated(t *testing.T) {
	pages := 0
	fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) {
		if pages++; pages > 5 {
			return 400, nil, s3Error("ForEver")
		}
		return 200, nil, "<ListVersionsResult><IsTruncated>true</IsTruncated>" +
			"<NextKeyMarker>k</NextKeyMarker><NextVersionIdMarker>v</NextVersionIdMarker>" +
			"<Version><Key>k</Key><VersionId>v</VersionId><IsLatest>true</IsLatest></Version></ListVersionsResult>"
	}}
	u, err := newUndeleter(offlineSessionWith(t, fake), false, "s3://bkt/", true, 4, &selectFlags{}, &recordingReporter{})
	if err != nil {
		t.Fatal(err)
	}
	if err = u.undelete(); err == nil || !strings.Contains(err.Error(), errNoContinuation.Error()) || pages != 2 {
		t.Errorf("error %v after %d pages, want errNoContinuation after 2", err, pages)
	}
}

// rm --files-from sends a key that the list has again to one request only, however far apart the two are within the keys
// it remembers: in a versioned bucket a second delete is a second delete marker.
func TestRmFilesFromRepeats(t *testing.T) {
	stub := newListedS3("b/again")
	list := "again\n" + strings.Join(numbered("k", 2*deleteBatchSize), "\n") + "\nagain\n"
	if err := runListed(t, stub.fake, nil, strings.NewReader(list), "rm", "--files-from", "-", "s3://b"); err != nil {
		t.Fatal(err)
	}
	sent := 0
	for _, batch := range stub.batches {
		for _, key := range batch {
			if key == "again" {
				sent++
			}
		}
	}
	if sent != 1 {
		t.Errorf("the repeated key was deleted %d times, want once", sent)
	}
}

// rm -r --all-versions of a whole bucket asks first on a terminal, and only there. /dev/urandom stands in for one: it is
// a character device (isConsole), and what it answers isn't yes.
func TestRmWholeBucketAsks(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no /dev/urandom to stand in for a terminal")
	}
	for _, tc := range []struct {
		name, stdin string
		args        []string
		exit        int
		deleted     bool
	}{
		{"a terminal", "/dev/urandom", []string{"rm", "-r", "--all-versions", "s3://b"}, exitUsage, false},
		{"--yes", "/dev/urandom", []string{"rm", "-r", "--all-versions", "--yes", "s3://b/"}, exitOK, true},
		{"--dry-run", "/dev/urandom", []string{"--dry-run", "rm", "-r", "--all-versions", "s3://b/"}, exitOK, false},
		{"a prefix", "/dev/urandom", []string{"rm", "-r", "--all-versions", "s3://b/p"}, exitOK, true},
		{"current versions", "/dev/urandom", []string{"rm", "-r", "s3://b/"}, exitOK, true},
		{"no terminal", os.DevNull, []string{"rm", "-r", "--all-versions", "s3://b/"}, exitOK, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in, err := os.Open(tc.stdin)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = in.Close() }()
			stdin := os.Stdin
			defer func() { os.Stdin = stdin }()
			os.Stdin = in
			var deleted atomic.Bool
			listing := refusingDeletes([]string{"p/k"}).answer
			fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
				if r.Method == http.MethodPost {
					deleted.Store(true)
					return 200, nil, "<DeleteResult></DeleteResult>"
				}
				return listing(r)
			}}
			err = runListed(t, fake, &recordingReporter{}, nil, tc.args...)
			if exitCode(err) != tc.exit || deleted.Load() != tc.deleted {
				t.Errorf("error %v (exit %d), deleted %v; want exit %d and %v", err, exitCode(err), deleted.Load(), tc.exit, tc.deleted)
			}
			if tc.exit == exitUsage && (err == nil || !strings.Contains(err.Error(), "not confirmed")) {
				t.Errorf("error %v, want it not confirmed", err)
			}
		})
	}
}

// presign says when the credentials that sign the URL expire before it does.
func TestPresignCredentialsExpireFirst(t *testing.T) {
	soon := time.Now().Add(10 * time.Minute)
	for _, tc := range []struct {
		name    string
		creds   aws.Credentials
		expires string
		note    bool
	}{
		{"before the URL", aws.Credentials{CanExpire: true, Expires: soon}, "3600", true},
		{"after the URL", aws.Credentials{CanExpire: true, Expires: soon}, "60", false},
		{"never", aws.Credentials{}, "3600", false},
	} {
		tc.creds.AccessKeyID, tc.creds.SecretAccessKey, tc.creds.SessionToken = "AKID", "SECRET", "TOKEN"
		sess := offlineSession(t)
		sess.cfg.Credentials = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return tc.creds, nil
		})
		command, err := app.Parse([]string{"presign", "--expires-in", tc.expires, "s3://b/k"})
		if err != nil {
			t.Fatal(err)
		}
		rec := &recordingReporter{}
		if err = commands[command].run(sess, rec); err != nil {
			t.Fatal(err)
		}
		if noted := len(rec.notes) == 1 && strings.Contains(rec.notes[0], expiryText(soon)); noted != tc.note || len(rec.notes) > 1 {
			t.Errorf("%s: notes %q, want one with the credentials' expiry: %v", tc.name, rec.notes, tc.note)
		}
	}
}
