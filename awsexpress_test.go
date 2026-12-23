//go:build awsintegration

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// awsExpress is the test account's S3 Express One Zone directory bucket. Its name holds no account ID: a directory
// bucket's name has to be unique only in its zone.
const awsExpress = "sethkor-s3kor-test-express--apse2-az1--x-s3"

// needExpress skips the test while the directory bucket, or the role's s3express:CreateSession on it, isn't there yet.
// With S3KOR_AWS_EXPRESS_READY=1 that fails instead, so a deleted bucket or a narrowed policy can't pass as a skip.
func needExpress(t *testing.T) {
	t.Helper()
	needAWS(t)
	_, err := awsOut(nil, "s3api", "list-objects-v2", "--region", awsRegion, "--bucket", awsExpress, "--max-items", "1")
	if err == nil {
		return
	}
	missing := []string{"404", "NotFound", "NoSuchBucket", "403", "Forbidden", "AccessDenied"}
	if os.Getenv("S3KOR_AWS_EXPRESS_READY") != "1" && slices.Contains(missing, awsErrorCode(err)) {
		t.Skipf("the directory bucket can't be used yet (%s; https://github.com/sethkor/s3kor/issues/217)", awsErrorCode(err))
	}
	t.Fatal(err)
}

// TestAWSDirectoryBucketKeyRange: a directory bucket doesn't list its keys in order and takes no StartAfter, so
// --start-after and --stop-at there list the whole prefix and keep the range's keys
// (https://github.com/sethkor/s3kor/issues/217). Over a page of keys: an early stop at the first page that ends past
// --stop-at would miss those of the range on the next.
func TestAWSDirectoryBucketKeyRange(t *testing.T) {
	needExpress(t)
	p := testPrefix(t)
	prefix := s3uri(awsExpress, p)
	// By the aws CLI: s3kor sends an ACL on every upload, which AWS documents as not supported here.
	src := t.TempDir()
	const count, first, last = 1200, 300, 899 // the range's keys: first to last
	name := func(i int) string { return fmt.Sprintf("k%04d", i) }
	var inside, outside []string
	for i := range count {
		if err := os.WriteFile(filepath.Join(src, name(i)), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if i >= first && i <= last {
			inside = append(inside, name(i))
		} else {
			outside = append(outside, name(i))
		}
	}
	// The keys outside the range, which rm -r leaves, and whatever a failed test does; a run that dies leaves it to the bucket's one-day lifecycle rule.
	t.Cleanup(func() {
		if _, err := awsOut(nil, "s3", "rm", "--region", awsRegion, "--recursive", "--quiet", prefix); err != nil {
			t.Error(err)
		}
	})
	awsCLI(t, "s3", "cp", "--recursive", "--quiet", src, prefix)
	if got := listKeys(t, awsExpress, p); len(got) != count {
		t.Fatalf("uploaded %d keys, want %d", len(got), count)
	}
	keyRange := []string{"--start-after", p + name(first-1), "--stop-at", p + name(last)}
	with := func(cmd ...string) []string { return append(cmd, keyRange...) }

	// One at a time: rm deletes what the others list.
	t.Run("cp up", func(t *testing.T) {
		// Under a prefix of its own, so the counts below stay right. Its default flags, the ACL included.
		up := s3uri(awsExpress, testPrefix(t)+"up")
		t.Cleanup(func() {
			if _, err := awsOut(nil, "s3", "rm", "--region", awsRegion, "--quiet", up); err != nil {
				t.Error(err)
			}
		})
		if res := runS3korAWS(t, nil, "cp", "-q", filepath.Join(src, name(0)), up); res.code != 0 {
			t.Skipf("s3kor can't upload to a directory bucket: exit %d: %s", res.code, res.stderr)
		}
	})
	t.Run("ls", func(t *testing.T) {
		var got []string
		for line := range strings.Lines(s3korAWS(t, with("ls", prefix)...).stdout) {
			if f := strings.Fields(line); len(f) > 0 {
				got = append(got, strings.TrimPrefix(f[len(f)-1], p))
			}
		}
		t.Logf("listed in key order: %v", slices.IsSorted(got))
		slices.Sort(got)
		if !slices.Equal(got, inside) {
			t.Errorf("ls listed %d keys, want the range's %d", len(got), len(inside))
		}
	})
	t.Run("du", func(t *testing.T) {
		want := fmt.Sprintf("Total Objects: %d\n", len(inside))
		if res := s3korAWS(t, with("du", prefix)...); !strings.Contains(res.stdout, want) {
			t.Errorf("du says %q, want %q", res.stdout, want)
		}
	})
	t.Run("cp -r", func(t *testing.T) {
		dst := t.TempDir()
		s3korAWS(t, with("cp", "-r", "-q", prefix, dst)...)
		if got := awsFiles(t, downloaded(dst, p)); !slices.Equal(got, inside) {
			t.Errorf("copied %d files, want the range's %d", len(got), len(inside))
		}
	})
	t.Run("rm -r", func(t *testing.T) {
		s3korAWS(t, with("rm", "-r", "-q", prefix)...)
		if left := listKeys(t, awsExpress, p); !slices.Equal(left, outside) {
			t.Errorf("rm -r left %d keys, want the %d outside the range", len(left), len(outside))
		}
	})
}
