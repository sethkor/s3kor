//go:build awsintegration

package main

import (
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sethkor/s3kor/internal/stagingset"
)

// awsLock is the Object Lock bucket: versioned, and S3 locks every object in it for a day from its upload (GOVERNANCE,
// by the bucket's default). The role may not lift a lock, so nothing here is ever cleaned up: awsCleanup leaves the
// bucket out, and its lifecycle rules remove a run's few objects within about 3 days.
var awsLock string

// TestAWSObjectLock: what s3kor does in a bucket with Object Lock. Uploads, in one part and in two, and an S3 to S3
// copy go in, and head shows each one's lock; rm adds a delete marker, as in any versioned bucket; and rm of the locked
// version itself, which S3 refuses, is a failure (exit 1) that names it, and leaves it there.
//
// Three small objects a run, under a prefix no other run has, even one with the same S3KOR_AWS_RUN.
func TestAWSObjectLock(t *testing.T) {
	needAWS(t)
	p := testPrefix(t) + strings.ToLower(rand.Text()) + "/"
	body := make([]byte, minPartSize+1024) // just over the 5 MiB threshold: two parts
	_, _ = rand.Read(body)
	dir := t.TempDir()
	small, large := filepath.Join(dir, "small.bin"), filepath.Join(dir, "large.bin")
	for name, b := range map[string][]byte{small: body[:1024], large: body} {
		if err := os.WriteFile(name, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	src := manifest(t)[stagingset.GoldenPrefix+"headers/logo.png"]

	for _, c := range []struct{ name, from, sum, parts string }{
		{"upload", small, bytesSum(body[:1024]), ""},
		{"multipart-upload", large, bytesSum(body), "-2"},
		{"copy", s3uri(awsMain, golden(src.Key)), src.SHA256, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			key := p + c.name
			s3korAWS(t, "cp", c.from, s3uri(awsLock, key))
			if sum := objectSum(t, awsLock, key); sum != c.sum {
				t.Errorf("SHA-256 %s, want %s", sum, c.sum)
			}
			if h := awsHeadObject(t, awsLock, key); partSuffix(h.ETag) != c.parts {
				t.Errorf("ETag %s: want parts %q", h.ETag, c.parts)
			}
			type lock struct {
				LastModified, ObjectLockRetainUntilDate time.Time
				ObjectLockMode                          string
			}
			var got, want lock
			out := s3korAWS(t, "head", s3uri(awsLock, key)).stdout
			if err := json.Unmarshal([]byte(out), &got); err != nil {
				t.Fatalf("head: %v\n%s", err, out)
			}
			if got.ObjectLockMode != "GOVERNANCE" {
				t.Errorf("head: ObjectLockMode %q, want GOVERNANCE (S3 leaves the lock out without s3:GetObjectRetention)\n%s",
					got.ObjectLockMode, out)
			}
			// A day from the upload, give or take an hour: how S3 rounds it isn't s3kor's.
			if d := got.ObjectLockRetainUntilDate.Sub(got.LastModified); d < 23*time.Hour || d > 25*time.Hour {
				t.Errorf("head: ObjectLockRetainUntilDate is %s after LastModified, want about a day\n%s", d, out)
			}
			// And what the aws CLI says; s3kor prints whole seconds.
			awsJSON(t, &want, "s3api", "head-object", "--bucket", awsLock, "--key", key)
			if got.ObjectLockMode != want.ObjectLockMode ||
				!got.ObjectLockRetainUntilDate.Equal(want.ObjectLockRetainUntilDate.Truncate(time.Second)) {
				t.Errorf("head: %s until %s, but aws s3api head-object says %s until %s", got.ObjectLockMode,
					got.ObjectLockRetainUntilDate, want.ObjectLockMode, want.ObjectLockRetainUntilDate)
			}
		})
	}

	t.Run("rm", func(t *testing.T) {
		key := p + "upload" // uploaded above
		uri := s3uri(awsLock, key)
		type version struct {
			Key, VersionId string
			IsLatest       bool
		}
		type listing struct{ Versions, DeleteMarkers []version }
		list := func() (l listing) {
			awsJSON(t, &l, "s3api", "list-object-versions", "--bucket", awsLock, "--prefix", key)
			return l
		}
		before := list()
		if len(before.Versions) != 1 || len(before.DeleteMarkers) != 0 {
			t.Fatalf("before rm: %+v, want the uploaded version alone", before)
		}
		locked := before.Versions[0].VersionId

		s3korAWS(t, "rm", uri)
		l := list()
		if len(l.DeleteMarkers) != 1 || !l.DeleteMarkers[0].IsLatest || len(l.Versions) != 1 || l.Versions[0].VersionId != locked {
			t.Fatalf("after rm: %+v, want the version, under a delete marker", l)
		}
		// A marker isn't locked. That the role can delete it by its version shows that the refusals below are the
		// lock's, not a missing s3:DeleteObjectVersion.
		s3korAWS(t, "rm", "--version-id", l.DeleteMarkers[0].VersionId, uri)

		// One DeleteObject, then DeleteObjects, whose refusal comes inside a 200 response.
		for _, args := range [][]string{{"--version-id", locked}, {"--all-versions"}} {
			res := runS3korAWS(t, nil, append(append([]string{"rm", "--output", "json"}, args...), uri)...)
			if res.code != exitFailed {
				t.Errorf("rm %s of a locked version: exit %d, want %d", args[0], res.code, exitFailed)
			}
			refused := false
			for line := range strings.Lines(res.stdout) {
				var rec jsonRecord
				if err := json.Unmarshal([]byte(line), &rec); err != nil {
					t.Errorf("rm %s: %v in %q", args[0], err, line)
				}
				if rec.Op == "delete" {
					t.Errorf("rm %s says it deleted a locked version: %s", args[0], line)
				}
				if rec.Op == "error" && rec.Src == uri && rec.VersionID == locked && strings.Contains(rec.Error, "AccessDenied") {
					refused = true
					t.Logf("rm %s: %s", args[0], rec.Error)
				}
			}
			if !refused {
				t.Errorf("rm %s: no AccessDenied error record for the locked version\nstdout: %s\nstderr: %s", args[0],
					res.stdout, res.stderr)
			}
		}
		if l = list(); len(l.DeleteMarkers) != 0 || len(l.Versions) != 1 || l.Versions[0].VersionId != locked {
			t.Errorf("after the refused deletes: %+v, want the locked version alone", l)
		}
		if sum := objectSum(t, awsLock, key); sum != bytesSum(body[:1024]) {
			t.Errorf("after the refused deletes: SHA-256 %s, want %s", sum, bytesSum(body[:1024]))
		}
	})
}
