//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
)

// bucketNames lists the server's buckets.
func bucketNames(t *testing.T) []string {
	t.Helper()
	var out struct{ Buckets []struct{ Name string } }
	awsJSON(t, &out, "s3api", "list-buckets")
	var names []string
	for _, b := range out.Buckets {
		names = append(names, b.Name)
	}
	return names
}

// unusedBucketName is a bucket name no test uses, for mb to create.
func unusedBucketName(t *testing.T) string {
	t.Helper()
	suffix := make([]byte, 4)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("s3kor-it-%d-%s", itBuckets.Add(1), hex.EncodeToString(suffix))
}

// https://github.com/sethkor/s3kor/issues/119: mb and rb, rb --force on a versioned bucket with an upload in
// progress and on an unversioned one.
func TestIntegrationMbRb(t *testing.T) {
	t.Parallel()
	needServer(t)

	t.Run("mb, then rb of the empty bucket", func(t *testing.T) {
		name := unusedBucketName(t)
		if res := s3kor(t, "mb", "s3://"+name); res.stdout != "make_bucket: "+name+"\n" {
			t.Errorf("mb printed %q", res.stdout)
		}
		if !slices.Contains(bucketNames(t), name) {
			t.Fatalf("mb: %s not created", name)
		}
		if res := s3kor(t, "rb", "s3://"+name); res.stdout != "remove_bucket: "+name+"\n" {
			t.Errorf("rb printed %q", res.stdout)
		}
		if slices.Contains(bucketNames(t), name) {
			t.Errorf("rb: %s still there", name)
		}
	})

	t.Run("rb refuses a bucket with objects without --force", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObject(t, bucket, "keep.txt", []byte("keep\n"))
		res := runS3kor(t, nil, "rb", "s3://"+bucket)
		if res.code != exitFailed {
			t.Errorf("exit %d, want %d\nstderr: %s", res.code, exitFailed, res.stderr)
		}
		if !slices.Contains(bucketNames(t), bucket) || !slices.Equal(keys(t, bucket, ""), []string{"keep.txt"}) {
			t.Error("rb without --force removed the bucket or its object")
		}
	})

	t.Run("rb --force, versioned, with an upload in progress", func(t *testing.T) {
		bucket := newBucket(t, true)
		putObject(t, bucket, "x.txt", []byte("one\n"))
		putObject(t, bucket, "x.txt", []byte("two\n"))
		putFixture(t, bucket, "dir/")
		awsCLI(t, "s3api", "delete-object", "--bucket", bucket, "--key", "dir/a.txt") // a delete marker
		awsCLI(t, "s3api", "create-multipart-upload", "--bucket", bucket, "--key", "pending.bin")
		res := s3kor(t, "rb", "--force", "s3://"+bucket)
		if !strings.HasSuffix(res.stdout, "remove_bucket: "+bucket+"\n") {
			t.Errorf("printed %q, want it to end with remove_bucket", res.stdout)
		}
		if slices.Contains(bucketNames(t), bucket) {
			t.Errorf("%s still there", bucket)
		}
	})

	t.Run("rb --force, unversioned", func(t *testing.T) {
		bucket := newBucket(t, false)
		putFixture(t, bucket, "")
		s3kor(t, "rb", "--force", "s3://"+bucket)
		if slices.Contains(bucketNames(t), bucket) {
			t.Errorf("%s still there", bucket)
		}
	})

	t.Run("an object URI is refused", func(t *testing.T) {
		bucket := newBucket(t, false)
		for _, cmd := range []string{"mb", "rb"} {
			if res := runS3kor(t, nil, cmd, "s3://"+bucket+"/key"); res.code != exitUsage {
				t.Errorf("%s: exit %d, want %d\nstderr: %s", cmd, res.code, exitUsage, res.stderr)
			}
		}
	})
}

// https://github.com/sethkor/s3kor/issues/119 and https://github.com/sethkor/s3kor/issues/122: head, of the current
// version and of an older one by --version-id.
func TestIntegrationHead(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, true)
	putObject(t, bucket, "obj.png", []byte("first version\n"))
	first := versions(t, bucket).Versions[0].VersionId
	putObjectWithHeaders(t, bucket, "obj.png", []byte("png"))
	awsCLI(t, "s3api", "put-object-tagging", "--bucket", bucket, "--key", "obj.png",
		"--tagging", "TagSet=[{Key=team,Value=data}]")

	var want struct {
		ETag      string
		VersionId string
	}
	awsJSON(t, &want, "s3api", "head-object", "--bucket", bucket, "--key", "obj.png")

	var got headOutput
	res := s3kor(t, "head", "s3://"+bucket+"/obj.png")
	if err := json.Unmarshal([]byte(res.stdout), &got); err != nil {
		t.Fatalf("%v: %s", err, res.stdout)
	}
	if got.ContentLength != 3 || got.ETag != want.ETag || got.VersionId != want.VersionId || got.ContentType != "image/png" ||
		got.Metadata["owner"] != "s3kor" || got.StorageClass == "" || got.LastModified == "" {
		t.Errorf("got %+v, want 3 bytes, ETag %s, version %s, image/png, owner=s3kor", got, want.ETag, want.VersionId)
	}
	if !slices.Equal(got.TagSet, []headTag{{"team", "data"}}) {
		t.Errorf("tags %+v, want team=data", got.TagSet)
	}

	t.Run("--version-id", func(t *testing.T) {
		var old headOutput
		res := s3kor(t, "head", "--version-id", first, "s3://"+bucket+"/obj.png")
		if err := json.Unmarshal([]byte(res.stdout), &old); err != nil {
			t.Fatalf("%v: %s", err, res.stdout)
		}
		if old.ContentLength != int64(len("first version\n")) || old.VersionId != first {
			t.Errorf("got %+v, want version %s of %d bytes", old, first, len("first version\n"))
		}
	})

	t.Run("missing object exits 1", func(t *testing.T) {
		if res := runS3kor(t, nil, "head", "s3://"+bucket+"/missing"); res.code != exitFailed {
			t.Errorf("exit %d, want %d\nstderr: %s", res.code, exitFailed, res.stderr)
		}
	})
}

// https://github.com/sethkor/s3kor/issues/119: a presigned GET downloads the object and a presigned PUT uploads one,
// with no credentials.
func TestIntegrationPresign(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putObject(t, bucket, "dir/get me.txt", []byte("presigned\n"))

	do := func(t *testing.T, method, u string, body []byte) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(context.Background(), method, u, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		got, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s %s: %s\n%s", method, u, resp.Status, got)
		}
		return got
	}

	t.Run("GET", func(t *testing.T) {
		u := strings.TrimSpace(s3kor(t, "presign", "--expires-in", "300", "s3://"+bucket+"/dir/get me.txt").stdout)
		if !strings.Contains(u, "X-Amz-Expires=300") {
			t.Errorf("URL %s, want X-Amz-Expires=300", u)
		}
		if got := do(t, http.MethodGet, u, nil); string(got) != "presigned\n" {
			t.Errorf("downloaded %q", got)
		}
	})

	t.Run("PUT", func(t *testing.T) {
		u := strings.TrimSpace(s3kor(t, "presign", "--put", "s3://"+bucket+"/uploaded.txt").stdout)
		do(t, http.MethodPut, u, []byte("put through a URL\n"))
		if got := getObject(t, bucket, "uploaded.txt"); string(got) != "put through a URL\n" {
			t.Errorf("uploaded %q", got)
		}
	})

	t.Run("--expires-in over 7 days exits 2", func(t *testing.T) {
		if res := runS3kor(t, nil, "presign", "--expires-in", "604801", "s3://"+bucket+"/k"); res.code != exitUsage {
			t.Errorf("exit %d, want %d\nstderr: %s", res.code, exitUsage, res.stderr)
		}
	})
}

// https://github.com/sethkor/s3kor/issues/119: du of a bucket, a prefix, by storage class and with every version.
func TestIntegrationDu(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, true)
	putFixture(t, bucket, "") // 6 + 12 + 24 bytes
	putObject(t, bucket, "old.txt", []byte("1\n"))
	putObject(t, bucket, "old.txt", []byte("22\n"))
	awsCLI(t, "s3api", "delete-object", "--bucket", bucket, "--key", "old.txt") // a delete marker is its current version

	// Every version, as the aws CLI lists them: the fixture's 3 and old.txt's 2 (5 objects, 47 bytes). Old.txt's delete
	// marker comes between the versions in the listing, which aws-sdk-go-v2's service/s3 v1.119.0 mis-parsed.
	var listed struct{ Versions []struct{ Size int64 } }
	awsJSON(t, &listed, "s3api", "list-object-versions", "--bucket", bucket)
	var versionBytes int64
	for _, v := range listed.Versions {
		versionBytes += v.Size
	}
	allVersions := fmt.Sprintf("Total Objects: %d\n   Total Size: %d\n", len(listed.Versions), versionBytes)

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"s3://" + bucket}, "Total Objects: 3\n   Total Size: 42\n"},
		{[]string{"s3://" + bucket + "/sub"}, "Total Objects: 2\n   Total Size: 36\n"},
		{[]string{"--all-versions", "s3://" + bucket}, allVersions},
		{[]string{"--group-by-storage-class", "s3://" + bucket + "/sub/"},
			"STANDARD: Objects: 2, Size: 36\nTotal Objects: 2\n   Total Size: 36\n"},
		{[]string{"--humanize", "s3://" + bucket + "/nothing-here"}, "Total Objects: 0\n   Total Size: 0 B\n"},
	} {
		if res := s3kor(t, append([]string{"du"}, tc.args...)...); res.stdout != tc.want {
			t.Errorf("du %s:\n%s\nwant\n%s", strings.Join(tc.args, " "), res.stdout, tc.want)
		}
	}
}
