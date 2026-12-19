//go:build integration

package main

import (
	"bytes"
	"strings"
	"testing"
)

// https://github.com/sethkor/s3kor/issues/118: cp - uploads stdin, cp ... - and cat write an object to stdout, and
// stdout carries the object and nothing else.
func TestIntegrationStdio(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, true)
	big := bigBody()
	small := []byte("small object\n")

	t.Run("cp - uploads stdin, small and in parts", func(t *testing.T) {
		for key, body := range map[string][]byte{"in/small.txt": small, "in/big.bin": big} {
			res := runS3korIn(t, nil, body, "cp", "--metadata", "owner=s3kor", "-", "s3://"+bucket+"/"+key)
			if res.code != 0 {
				t.Fatalf("%s: exit %d\nstderr: %s", key, res.code, res.stderr)
			}
			if got := getObject(t, bucket, key); !bytes.Equal(got, body) {
				t.Errorf("%s: uploaded %s, want stdin's %s", key, sum(got), sum(body))
			}
			var h struct {
				ContentType string
				Metadata    map[string]string
			}
			awsJSON(t, &h, "s3api", "head-object", "--bucket", bucket, "--key", key)
			if h.ContentType != "application/octet-stream" || h.Metadata["owner"] != "s3kor" {
				t.Errorf("%s: Content-Type %q, metadata %v; want application/octet-stream and owner=s3kor", key,
					h.ContentType, h.Metadata)
			}
		}
		if w := writes(runS3korIn(t, nil, big, "cp", "-", "s3://"+bucket+"/in/again.bin").reqs); len(w) < 3 {
			t.Errorf("writes %v, want a multipart upload", w)
		}
	})

	t.Run("cp - --no-clobber keeps an object that exists", func(t *testing.T) {
		res := runS3korIn(t, nil, []byte("new"), "cp", "--no-clobber", "-", "s3://"+bucket+"/in/small.txt")
		if res.code != 0 || len(writes(res.reqs)) != 0 {
			t.Errorf("exit %d, writes %v; want 0 and none\nstderr: %s", res.code, writes(res.reqs), res.stderr)
		}
		if got := getObject(t, bucket, "in/small.txt"); !bytes.Equal(got, small) {
			t.Errorf("object %q, want it kept", got)
		}
	})

	t.Run("cat and cp ... - write the object to stdout alone", func(t *testing.T) {
		for _, args := range [][]string{
			{"cat", "s3://" + bucket + "/in/big.bin"},
			{"cat", "-c", "2", "--part-size", "6MiB", "s3://" + bucket + "/in/big.bin"},
			{"cp", "s3://" + bucket + "/in/big.bin", "-"},
			{"cp", "-v", "s3://" + bucket + "/in/big.bin", "-"},
		} {
			res := s3kor(t, args...)
			if res.stdout != string(big) {
				t.Errorf("%q: stdout %s (%d bytes), want the object's %s", args, sum([]byte(res.stdout)),
					len(res.stdout), sum(big))
			}
			if args[0] == "cp" && !strings.Contains(res.stderr, "Done: 1 object") {
				t.Errorf("%q: stderr %q, want the summary there", args, res.stderr)
			}
		}
		if res := s3kor(t, "cat", "s3://"+bucket+"/in/small.txt"); res.stdout != string(small) || res.stderr != "" {
			t.Errorf("cat: stdout %q, stderr %q; want the object and nothing else", res.stdout, res.stderr)
		}
	})

	t.Run("--version-id", func(t *testing.T) {
		first := putVersion(t, bucket, "v.txt", []byte("one\n"))
		putObject(t, bucket, "v.txt", []byte("two\n"))
		for _, args := range [][]string{
			{"cat", "--version-id", first, "s3://" + bucket + "/v.txt"},
			{"cp", "--version-id", first, "s3://" + bucket + "/v.txt", "-"},
		} {
			if res := s3kor(t, args...); res.stdout != "one\n" {
				t.Errorf("%q: stdout %q, want the first version", args, res.stdout)
			}
		}
	})

	t.Run("refusals", func(t *testing.T) {
		obj := "s3://" + bucket + "/in/small.txt"
		for _, args := range [][]string{
			{"--output", "json", "cp", obj, "-"},
			{"--output", "json", "cat", obj},
			{"--dry-run", "cp", obj, "-"},
			{"--dry-run", "cp", "-", obj},
			{"--dry-run", "cat", obj},
			{"cp", "-r", "s3://" + bucket + "/in/", "-"},
			{"cp", "--if-size-differ", "-", obj},
			{"cp", "-", "-"},
			{"cp", "", obj},
			{"cat", "s3://" + bucket + "/in/"},
		} {
			res := runS3korIn(t, nil, []byte("x"), args...)
			if res.code != exitUsage || res.stdout != "" || len(writes(res.reqs)) != 0 {
				t.Errorf("%q: exit %d, stdout %q, writes %v; want exit %d, nothing written\nstderr: %s", args,
					res.code, res.stdout, writes(res.reqs), exitUsage, res.stderr)
			}
		}
		if got := getObject(t, bucket, "in/small.txt"); !bytes.Equal(got, small) {
			t.Errorf("object %q, want it unchanged", got)
		}
	})

	t.Run("a missing object", func(t *testing.T) {
		res := runS3kor(t, nil, "cat", "s3://"+bucket+"/missing")
		if res.code != exitFailed || res.stdout != "" {
			t.Errorf("exit %d, stdout %q; want exit %d and nothing on stdout\nstderr: %s", res.code, res.stdout,
				exitFailed, res.stderr)
		}
	})
}
