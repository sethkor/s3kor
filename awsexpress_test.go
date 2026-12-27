//go:build awsintegration

package main

import (
	"bytes"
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

// emptyExpress deletes everything under prefix in the directory bucket when the test ends. A run that dies leaves its
// objects to the bucket's one-day lifecycle rule.
func emptyExpress(t *testing.T, prefix string) {
	t.Helper()
	t.Cleanup(func() {
		if _, err := awsOut(nil, "s3", "rm", "--region", awsRegion, "--recursive", "--quiet", s3uri(awsExpress, prefix)); err != nil {
			t.Error(err)
		}
	})
}

// TestAWSDirectoryBucketKeyRange: a directory bucket doesn't list its keys in order and takes no StartAfter, so
// --start-after and --stop-at there list the whole prefix and keep the range's keys
// (https://github.com/sethkor/s3kor/issues/217). Over a page of keys: an early stop at the first page that ends past
// --stop-at would miss those of the range on the next.
func TestAWSDirectoryBucketKeyRange(t *testing.T) {
	needExpress(t)
	p := testPrefix(t)
	prefix := s3uri(awsExpress, p)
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
	emptyExpress(t, p) // the keys outside the range, which rm -r leaves, and whatever a failed test does
	s3korAWS(t, "cp", "-r", "-q", src, prefix)
	if got := listKeys(t, awsExpress, p); len(got) != count {
		t.Fatalf("uploaded %d keys, want %d", len(got), count)
	}
	keyRange := []string{"--start-after", p + name(first-1), "--stop-at", p + name(last)}
	with := func(cmd ...string) []string { return append(cmd, keyRange...) }

	// One at a time: rm deletes what the others list.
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
	t.Run("ls --folders", func(t *testing.T) { // in no order either; the level above gives the test's own folder
		got := strings.Fields(s3korAWS(t, with("ls", "--folders", prefix)...).stdout)
		slices.Sort(got)
		if len(got) != len(inside) || got[0] != p+inside[0] {
			t.Errorf("listed %d keys, want the range's %d", len(got), len(inside))
		}
		folder := strings.TrimSuffix(p, "/")
		if got := s3korAWS(t, "ls", "--folders", s3uri(awsExpress, folder)).stdout; got != p+"\n" {
			t.Errorf("listed %q for %s, want the folder %s", got, folder, p)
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

// TestAWSDirectoryBucketWrites writes to a directory bucket each way s3kor can, with no upload flags: it takes no ACL
// and only its own storage class, so the flags' defaults once failed every one of them
// (https://github.com/sethkor/s3kor/issues/337). Only a server-side copy over 5 GiB, in parts, isn't tried.
func TestAWSDirectoryBucketWrites(t *testing.T) {
	needExpress(t)
	p := testPrefix(t)
	emptyExpress(t, p)
	src := t.TempDir()
	small, large := filepath.Join(src, "small.txt"), filepath.Join(src, "large.bin")
	for name, size := range map[string]int{small: 1000, large: 12 << 20} { // over 5 MiB: in parts
		if err := os.WriteFile(name, bytes.Repeat([]byte("s3kor!"), size/6), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	both := []string{"large.bin", "small.txt"}
	// check fails unless the keys under dir are want, and those that are src's files hold their contents.
	check := func(t *testing.T, dir string, want []string) {
		t.Helper()
		if got := listKeys(t, awsExpress, p+dir); !slices.Equal(got, want) {
			t.Fatalf("%s holds %v, want %v", dir, got, want)
		}
		if len(want) == 0 {
			return
		}
		dst := t.TempDir()
		s3korAWS(t, "cp", "-r", "-q", s3uri(awsExpress, p+dir), dst)
		for _, name := range want {
			if slices.Contains(both, name) &&
				fileSum(t, filepath.Join(downloaded(dst, p+dir), name)) != fileSum(t, filepath.Join(src, name)) {
				t.Errorf("%s%s came back different", dir, name)
			}
		}
	}

	t.Run("cp", func(t *testing.T) {
		s3korAWS(t, "cp", small, s3uri(awsExpress, p+"cp/"))
		s3korAWS(t, "cp", large, s3uri(awsExpress, p+"cp/"))
		check(t, "cp/", both)
		if h := awsHeadObject(t, awsExpress, p+"cp/small.txt"); h.StorageClass != "EXPRESS_ONEZONE" {
			t.Errorf("storage class %s, want EXPRESS_ONEZONE", h.StorageClass)
		}
	})
	// The bucket's Region comes from its name: S3 has no GetBucketLocation for it, and its host is in no other Region
	// (issue 391).
	for _, args := range [][]string{{"--region", "us-east-1", "--detect-region"}, {"--region", ""}} {
		t.Run("ls "+strings.Join(args, " "), func(t *testing.T) {
			if out := s3korAWS(t, append(args, "ls", s3uri(awsExpress, p+"cp/"))...).stdout; !strings.Contains(out, "small.txt") {
				t.Errorf("no small.txt in\n%s", out)
			}
		})
	}
	t.Run("cp --sse", func(t *testing.T) {
		s3korAWS(t, "cp", "--sse", "AES256", small, s3uri(awsExpress, p+"sse/"))
		check(t, "sse/", []string{"small.txt"})
	})
	t.Run("cp --no-clobber", func(t *testing.T) {
		for range 2 { // the second is kept
			s3korAWS(t, "cp", "--no-clobber", small, s3uri(awsExpress, p+"kept/"))
		}
		check(t, "kept/", []string{"small.txt"})
	})
	t.Run("stdin", func(t *testing.T) {
		if res := runS3korAWS(t, []byte("from stdin"), "cp", "-", s3uri(awsExpress, p+"stdin/x")); res.code != 0 {
			t.Fatalf("exit %d: %s", res.code, res.stderr)
		}
		check(t, "stdin/", []string{"x"})
	})
	t.Run("sync", func(t *testing.T) {
		s3korAWS(t, "sync", src, s3uri(awsExpress, p+"sync/"))
		check(t, "sync/", both)
		s3korAWS(t, "sync", src, s3uri(awsExpress, p+"noslash")) // S3 lists only prefixes ending in / there
		check(t, "noslash/", both)
	})
	t.Run("one key back", func(t *testing.T) {
		dst := filepath.Join(t.TempDir(), "back.txt")
		s3korAWS(t, "cp", s3uri(awsExpress, p+"cp/small.txt"), dst)
		if fileSum(t, dst) != fileSum(t, small) {
			t.Error("cp/small.txt came back different")
		}
	})
	t.Run("mv", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "small.txt")
		b, err := os.ReadFile(small)
		if err == nil {
			err = os.WriteFile(file, b, 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
		s3korAWS(t, "mv", file, s3uri(awsExpress, p+"mv/"))
		check(t, "mv/", []string{"small.txt"})
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Errorf("mv left its source: %v", err)
		}
	})
	t.Run("S3 to S3", func(t *testing.T) { // from a general purpose bucket, then within the directory bucket
		from := s3uri(awsMain, p+"s3/")
		s3korAWS(t, "cp", "-r", "-q", src, from)
		s3korAWS(t, "cp", "-r", "-q", from, s3uri(awsExpress, p+"s3cp/"))
		check(t, "s3cp/", both)
		s3korAWS(t, "sync", "-q", from, s3uri(awsExpress, p+"s3sync/"))
		check(t, "s3sync/", both)
		s3korAWS(t, "mv", "-r", "-q", s3uri(awsExpress, p+"s3cp/"), s3uri(awsExpress, p+"s3mv/"))
		check(t, "s3mv/", both)
		check(t, "s3cp/", nil)
	})
	t.Run("--dest-profile", func(t *testing.T) { // downloaded and uploaded
		env := providersEnv(t, "unused", "unused")
		from := s3uri(awsMain, p+"profile/")
		s3korAWS(t, "cp", "-r", "-q", src, from)
		res, err := runProviders(env, awsBinary, "--profile", profAWS, "cp", "-r", "-q", from,
			s3uri(awsExpress, p+"profile/"), "--dest-profile", profAWS)
		if err != nil || res.code != 0 {
			t.Fatalf("exit %d (%v): %s", res.code, err, res.stderr)
		}
		check(t, "profile/", both)
	})
	t.Run("--tar", func(t *testing.T) {
		s3korAWS(t, "cp", "-r", "--tar", s3uri(awsExpress, p+"tar/a.tar"), "--tar-manifest", s3uri(awsExpress, p+"tar/a.json"),
			s3uri(awsMain, golden("golden/tree/")))
		check(t, "tar/", []string{"a.json", "a.tar"})
	})
	t.Run("--tar-split", func(t *testing.T) { // --no-clobber looks for an earlier run's archives
		s3korAWS(t, "cp", "-r", "--no-clobber", "--tar-split", "1GiB", "--tar", s3uri(awsExpress, p+"split/a.tar"),
			s3uri(awsMain, golden("golden/tree/")))
		check(t, "split/", []string{"a-00001.tar", "a-index.json"})
	})
	t.Run("refused before writing", func(t *testing.T) {
		for _, flag := range [][]string{{"--storage-class", "STANDARD"}, {"--acl", "private"}, {"--tags", "a=b"}} {
			res := runS3korAWS(t, nil, append([]string{"cp", small, s3uri(awsExpress, p+"refused/")}, flag...)...)
			if res.code == 0 || !strings.Contains(res.stderr, "directory bucket") {
				t.Errorf("%v: exit %d, stderr %q; want a refusal naming a directory bucket", flag, res.code, res.stderr)
			}
		}
		check(t, "refused/", nil)
	})
}
