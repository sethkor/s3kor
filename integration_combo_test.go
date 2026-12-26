//go:build integration

package main

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// https://github.com/sethkor/s3kor/issues/150: the flags that each command's own test covers alone, in the
// combinations most likely to interact. Each table runs one combination per case.

// itDestProfileEnv is the environment of a command run with --dest-profile dest: a config file whose dest profile
// reaches the server through the recording proxy, as TestIntegrationDestProfile's does.
func itDestProfileEnv(t *testing.T) []string {
	t.Helper()
	config := filepath.Join(t.TempDir(), "config")
	profile := fmt.Sprintf(
		"[profile dest]\naws_access_key_id = %s\naws_secret_access_key = %s\nregion = %s\nendpoint_url = %s\n",
		os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), itRegion, itProxy(t).url)
	if err := os.WriteFile(config, []byte(profile), 0o600); err != nil {
		t.Fatal(err)
	}
	return []string{"AWS_CONFIG_FILE=" + config}
}

// s3korEnv runs the binary with env added and fails the test unless it exits 0.
func s3korEnv(t *testing.T, env []string, args ...string) result {
	t.Helper()
	res := runS3kor(t, env, args...)
	if res.code != 0 {
		t.Fatalf("s3kor %s: exit %d\nstderr: %s", strings.Join(args, " "), res.code, res.stderr)
	}
	return res
}

// partsTo counts the UploadPart and UploadPartCopy requests to bucket.
func partsTo(reqs []s3Request, bucket string) int {
	n := 0
	for _, r := range writes(reqs) {
		if r.bucket == bucket && r.query.Has("partNumber") {
			n++
		}
	}
	return n
}

// writesTo are the writes to bucket.
func writesTo(reqs []s3Request, bucket string) []s3Request {
	var out []s3Request
	for _, r := range writes(reqs) {
		if r.bucket == bucket {
			out = append(out, r)
		}
	}
	return out
}

type itObjectHead struct {
	Metadata                  map[string]string
	ContentType, CacheControl string
}

func itHead(t *testing.T, bucket, key string, extra ...string) itObjectHead {
	t.Helper()
	var h itObjectHead
	awsJSON(t, &h, append([]string{"s3api", "head-object", "--bucket", bucket, "--key", key}, extra...)...)
	return h
}

func objectTags(t *testing.T, bucket, key string) map[string]string {
	t.Helper()
	var tags struct{ TagSet []struct{ Key, Value string } }
	awsJSON(t, &tags, "s3api", "get-object-tagging", "--bucket", bucket, "--key", key)
	got := map[string]string{}
	for _, tag := range tags.TagSet {
		got[tag.Key] = tag.Value
	}
	return got
}

// --part-size and --multipart-threshold with --no-clobber: an upload and a --dest-profile copy (the S3 to S3 copy
// that goes in parts: a server-side copy only does over 5 GiB) send the parts the flags ask for to a new key, then
// keep the key once it exists, writing nothing.
func TestIntegrationComboPartsNoClobber(t *testing.T) {
	t.Parallel()
	needServer(t)
	src := newBucket(t, false)
	dest := newBucket(t, false)
	big := bigBody() // 12 MiB
	dir := t.TempDir()
	file := filepath.Join(dir, "big.bin")
	if err := os.WriteFile(file, big, 0o600); err != nil {
		t.Fatal(err)
	}
	putObject(t, src, "orig/big.bin", big)
	profile := itDestProfileEnv(t)

	for _, tc := range []struct {
		name   string
		remote bool     // a --dest-profile copy of s3://src/orig/big.bin, rather than an upload of file
		flags  []string // the transfer flags
		parts  int      // the parts of a new object: 0 for one PutObject
	}{
		{"upload, part size", false, []string{"--part-size", "6MiB"}, 2},
		{"upload, part size and a lower threshold", false, []string{"--part-size", "5MiB", "--multipart-threshold", "6MiB"}, 3},
		{"upload, threshold above the size", false, []string{"--multipart-threshold", "16MiB"}, 0},
		{"dest-profile copy, part size", true, []string{"--part-size", "6MiB"}, 2},
		{"dest-profile copy, threshold above the size", true, []string{"--multipart-threshold", "16MiB"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := strings.NewReplacer(" ", "-", ",", "").Replace(tc.name) + "/"
			args := append([]string{"cp", "--no-clobber"}, tc.flags...)
			var env []string
			key := prefix + "big.bin"
			if tc.remote { // into a prefix, a single-object S3 source keeps only its name, as aws s3 cp does
				env = profile
				args = append(args, "--dest-profile", "dest", "s3://"+src+"/orig/big.bin", "s3://"+dest+"/"+prefix)
			} else {
				args = append(args, file, "s3://"+dest+"/"+prefix)
			}

			res := s3korEnv(t, env, args...)
			if n := partsTo(res.reqs, dest); n != tc.parts {
				t.Errorf("new object: %d parts, want %d: %v", n, tc.parts, writesTo(res.reqs, dest))
			}
			if got := getObject(t, dest, key); !bytes.Equal(got, big) {
				t.Fatalf("%s: %d bytes, sha256 %s; want %d bytes, sha256 %s", key, len(got), sum(got), len(big), sum(big))
			}

			res = s3korEnv(t, env, args...)
			if !strings.Contains(res.stdout, "1 not overwritten") {
				t.Errorf("again: summary %q, want 1 not overwritten", res.stdout)
			}
			if w := writesTo(res.reqs, dest); len(w) > 0 {
				t.Errorf("again: wrote %v, want nothing", w)
			}
		})
	}
}

// --metadata-directive REPLACE and --tags with --version-id: a copy of an older version takes that version's body,
// and its headers and tags or the flags', as the directive says, whether to another key or over its own.
func TestIntegrationComboVersionID(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, true)
	first := putVersion(t, bucket, "x.txt", []byte("one\n"),
		"--metadata", "owner=first", "--content-type", "text/x-first", "--tagging", "team=first")
	putObjectArgs(t, bucket, "x.txt", []byte("two\n"), "--metadata", "owner=second", "--tagging", "team=second")

	for _, tc := range []struct {
		name     string
		flags    []string
		prefix   string // the destination prefix: "" copies the version over its own key
		meta     string // its owner metadata
		cache    string // its Cache-Control
		tags     map[string]string
		typeWant string // a prefix of its Content-Type
	}{
		{"COPY", nil, "copy/", "first", "", map[string]string{"team": "first"}, "text/x-first"},
		{"COPY with --tags", []string{"--tags", "team=flag"}, "tags/", "first", "", map[string]string{"team": "flag"}, "text/x-first"},
		{"REPLACE", []string{"--metadata-directive", "REPLACE", "--cache-control", "no-cache", "--metadata", "owner=flag"},
			"replace/", "flag", "no-cache", map[string]string{"team": "first"}, "text/plain"},
		{"REPLACE with --tags", []string{"--metadata-directive", "REPLACE", "--metadata", "owner=flag", "--tags", "team=flag"},
			"replacetags/", "flag", "", map[string]string{"team": "flag"}, "text/plain"},
		{"REPLACE with --tags over its own key", []string{"--metadata-directive", "REPLACE", "--content-type", "text/x-flag",
			"--metadata", "owner=restored", "--tags", "team=restored"},
			"", "restored", "", map[string]string{"team": "restored"}, "text/x-flag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := tc.prefix + "x.txt"
			s3kor(t, append(append([]string{"cp", "--version-id", first}, tc.flags...),
				"s3://"+bucket+"/x.txt", "s3://"+bucket+"/"+tc.prefix)...)
			if got := string(getObject(t, bucket, key)); got != "one\n" {
				t.Errorf("%s: %q, want the first version's body", key, got)
			}
			h := itHead(t, bucket, key)
			if h.Metadata["owner"] != tc.meta || h.CacheControl != tc.cache || !strings.HasPrefix(h.ContentType, tc.typeWant) {
				t.Errorf("%s: %+v; want owner=%s, Cache-Control %q, Content-Type %s", key, h, tc.meta, tc.cache, tc.typeWant)
			}
			if got := objectTags(t, bucket, key); !maps.Equal(got, tc.tags) {
				t.Errorf("%s: tags %v, want %v", key, got, tc.tags)
			}
		})
	}

	t.Run("the first version is untouched", func(t *testing.T) {
		if h := itHead(t, bucket, "x.txt", "--version-id", first); h.Metadata["owner"] != "first" {
			t.Errorf("x.txt version %s: %+v, want owner=first", first, h)
		}
	})
}

// mv with the transfer and object-property flags, in each direction: an upload goes in the flags' parts with the
// flags' headers and tags, a download in the flags' parts, an S3 to S3 move with REPLACE takes the flags' headers
// and tags, and one refused for want of REPLACE (a header flag without it) deletes nothing.
func TestIntegrationComboMv(t *testing.T) {
	t.Parallel()
	needServer(t)
	big := bigBody() // 12 MiB
	props := []string{"--cache-control", "max-age=60", "--metadata", "owner=mv", "--tags", "team=mv"}
	checkProps := func(t *testing.T, bucket, key, typ string) {
		t.Helper()
		h := itHead(t, bucket, key)
		if h.CacheControl != "max-age=60" || h.Metadata["owner"] != "mv" || !strings.HasPrefix(h.ContentType, typ) {
			t.Errorf("%s: %+v; want the flags' headers and Content-Type %s", key, h, typ)
		}
		if got := objectTags(t, bucket, key); !maps.Equal(got, map[string]string{"team": "mv"}) {
			t.Errorf("%s: tags %v, want team=mv", key, got)
		}
	}
	gone := func(t *testing.T, bucket, prefix string) {
		t.Helper()
		if got := keys(t, bucket, prefix); len(got) != 0 {
			t.Errorf("source objects left: %q", got)
		}
	}

	for _, tc := range []struct {
		name  string
		flags []string
		parts int
		typ   string
	}{
		{"upload, part size", append([]string{"--part-size", "6MiB", "--content-type", "text/x-mv"}, props...), 2, "text/x-mv"},
		{"upload, threshold", append([]string{"--multipart-threshold", "16MiB"}, props...), 0, ""}, // its type, a guess for .bin, isn't checked: it depends on the host's MIME table
	} {
		t.Run(tc.name, func(t *testing.T) {
			bucket := newBucket(t, false)
			file := filepath.Join(t.TempDir(), "big.bin")
			if err := os.WriteFile(file, big, 0o600); err != nil {
				t.Fatal(err)
			}
			res := s3kor(t, append(append([]string{"mv"}, tc.flags...), file, "s3://"+bucket+"/up/")...)
			if n := partsTo(res.reqs, bucket); n != tc.parts {
				t.Errorf("%d parts, want %d", n, tc.parts)
			}
			if got := getObject(t, bucket, "up/big.bin"); !bytes.Equal(got, big) {
				t.Fatalf("up/big.bin: %d bytes, want the 12 MiB moved", len(got))
			}
			checkProps(t, bucket, "up/big.bin", tc.typ)
			if _, err := os.Stat(file); !os.IsNotExist(err) {
				t.Errorf("%s still there: %v", file, err)
			}
		})
	}

	t.Run("download, part size, object flags ignored", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObject(t, bucket, "down/big.bin", big)
		out := t.TempDir()
		res := s3kor(t, append([]string{"mv", "-r", "--part-size", "6MiB"}, append(props, "s3://"+bucket+"/down/", out)...)...)
		if n := len(reads(res.reqs)); n != 2 {
			t.Errorf("downloaded in %d requests, want 2 of 6 MiB", n)
		}
		if got, err := os.ReadFile(filepath.Join(out, "down", "big.bin")); err != nil || !bytes.Equal(got, big) {
			t.Errorf("downloaded %d bytes (%v), want the 12 MiB moved", len(got), err)
		}
		gone(t, bucket, "down/")
	})

	// One CopyObject: --part-size changes nothing for a server-side copy under 5 GiB (MaxCopyPartSize).
	t.Run("S3 to S3, REPLACE, part size unused", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObjectWithHeaders(t, bucket, "from/big.bin", big)
		res := s3kor(t, append([]string{"mv", "-r", "--part-size", "6MiB", "--metadata-directive", "REPLACE", "--content-type", "text/x-mv"},
			append(props, "s3://"+bucket+"/from/", "s3://"+bucket+"/to/")...)...)
		if n := partsTo(res.reqs, bucket); n != 0 {
			t.Errorf("%d parts, want one CopyObject", n)
		}
		if got := getObject(t, bucket, "to/big.bin"); !bytes.Equal(got, big) {
			t.Fatalf("to/big.bin: %d bytes, want the 12 MiB moved", len(got))
		}
		checkProps(t, bucket, "to/big.bin", "text/x-mv")
		gone(t, bucket, "from/")
	})

	t.Run("S3 to S3, --tags alone keeps the source's headers", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObjectWithHeaders(t, bucket, "from/a.png", []byte("png"))
		s3kor(t, "mv", "--tags", "team=mv", "s3://"+bucket+"/from/a.png", "s3://"+bucket+"/to/")
		checkHeaders(t, bucket, "to/a.png") // into a prefix, a single-object source keeps only its name
		if got := objectTags(t, bucket, "to/a.png"); !maps.Equal(got, map[string]string{"team": "mv"}) {
			t.Errorf("tags %v, want team=mv", got)
		}
		gone(t, bucket, "from/")
	})

	t.Run("S3 to S3 without REPLACE: refused, nothing moved", func(t *testing.T) {
		bucket := newBucket(t, false)
		putFixture(t, bucket, "from/")
		// Header flags only: --metadata on its own asks for REPLACE, as in aws s3 cp (withObjectProps).
		res := runS3kor(t, nil, "mv", "-r", "--cache-control", "max-age=60", "--tags", "team=mv",
			"s3://"+bucket+"/from/", "s3://"+bucket+"/to/")
		if res.code != exitUsage || !strings.Contains(res.stderr, "REPLACE") {
			t.Errorf("exit %d, stderr %q; want exit %d asking for REPLACE", res.code, res.stderr, exitUsage)
		}
		if w := writes(res.reqs); len(w) > 0 {
			t.Errorf("wrote or deleted %v", w)
		}
		checkObjects(t, bucket, "from/")
	})
}

// --request-payer with each command that reaches S3: every request it makes, through either profile, carries
// x-amz-request-payer. presign reaches nothing. The cases that only read their source share two buckets; those that
// change their source make their own, so no case depends on another.
func TestIntegrationComboRequestPayer(t *testing.T) {
	t.Parallel()
	needServer(t)
	skipOn(t, backendMoto, "it checks only the headers s3kor sends, the same on any server, so it runs once, on SeaweedFS, to save time")
	withFixture := func(t *testing.T) string {
		t.Helper()
		b := newBucket(t, false)
		putFixture(t, b, "src/")
		return b
	}
	// withVersions is a versioned bucket where v.txt has two versions, and the first's ID.
	withVersions := func(t *testing.T) (string, string) {
		t.Helper()
		b := newBucket(t, true)
		first := putVersion(t, b, "v.txt", []byte("one\n"))
		putObject(t, b, "v.txt", []byte("two\n"))
		return b, first
	}
	shared := withFixture(t) // read only, from here on
	putObject(t, shared, "src/big.bin", bigBody())
	sharedV, sharedFirst := withVersions(t) // read only too
	bigFile := func(t *testing.T) string {
		t.Helper()
		file := filepath.Join(t.TempDir(), "big.bin")
		if err := os.WriteFile(file, bigBody(), 0o600); err != nil {
			t.Fatal(err)
		}
		return file
	}

	for _, tc := range []struct {
		name    string
		profile bool // run with itDestProfileEnv
		args    func(t *testing.T) []string
	}{
		{"ls", false, func(t *testing.T) []string { return []string{"ls", "s3://" + shared + "/src/"} }},
		{"ls --all-versions", false, func(t *testing.T) []string { return []string{"ls", "--all-versions", "s3://" + sharedV} }},
		{"du", false, func(t *testing.T) []string { return []string{"du", "s3://" + shared} }},
		{"du --all-versions", false, func(t *testing.T) []string { return []string{"du", "--all-versions", "s3://" + sharedV} }},
		{"head", false, func(t *testing.T) []string { return []string{"head", "s3://" + shared + "/src/a.txt"} }},
		{"head --version-id", false, func(t *testing.T) []string {
			return []string{"head", "--version-id", sharedFirst, "s3://" + sharedV + "/v.txt"}
		}},
		{"cp upload", false, func(t *testing.T) []string {
			return []string{"cp", "-r", localTree(t), "s3://" + newBucket(t, false) + "/up/"}
		}},
		{"cp upload in parts", false, func(t *testing.T) []string {
			return []string{"cp", bigFile(t), "s3://" + newBucket(t, false) + "/up/"}
		}},
		{"cp download in parts", false, func(t *testing.T) []string {
			return []string{"cp", "-r", "s3://" + shared + "/src/", t.TempDir()}
		}},
		{"cp S3 to S3", false, func(t *testing.T) []string {
			return []string{"cp", "-r", "s3://" + shared + "/src/", "s3://" + newBucket(t, false) + "/copy/"}
		}},
		{"cp --no-clobber S3 to S3", false, func(t *testing.T) []string {
			dest := newBucket(t, false)
			putFixture(t, dest, "copy/")
			return []string{"cp", "-r", "--no-clobber", "s3://" + shared + "/src/", "s3://" + dest + "/copy/"}
		}},
		{"cp --dest-profile", true, func(t *testing.T) []string {
			return []string{"cp", "-r", "--dest-profile", "dest", "s3://" + shared + "/src/", "s3://" + newBucket(t, false) + "/p/"}
		}},
		{"cp --version-id", false, func(t *testing.T) []string {
			return []string{"cp", "--version-id", sharedFirst, "s3://" + sharedV + "/v.txt", "s3://" + newBucket(t, false) + "/restored/"}
		}},
		{"cp --tar", false, func(t *testing.T) []string {
			return []string{"cp", "-r", "s3://" + shared + "/src/", "--tar", filepath.Join(t.TempDir(), "a.tar")}
		}},
		{"sync up", false, func(t *testing.T) []string {
			return []string{"sync", localTree(t), "s3://" + newBucket(t, false) + "/sync/"}
		}},
		{"sync down", false, func(t *testing.T) []string { return []string{"sync", "s3://" + shared + "/src/", t.TempDir()} }},
		{"sync S3 to S3 --delete", false, func(t *testing.T) []string {
			dest := newBucket(t, false)
			putObject(t, dest, "copy/stale.txt", []byte("stale\n"))
			return []string{"sync", "--delete", "s3://" + shared + "/src/", "s3://" + dest + "/copy/"}
		}},
		{"sync --dest-profile", true, func(t *testing.T) []string {
			return []string{"sync", "--dest-profile", "dest", "s3://" + shared + "/src/", "s3://" + newBucket(t, false) + "/p/"}
		}},
		{"mv upload", false, func(t *testing.T) []string {
			return []string{"mv", "-r", localTree(t), "s3://" + newBucket(t, false) + "/mv/"}
		}},
		{"mv S3 to S3", false, func(t *testing.T) []string {
			return []string{"mv", "-r", "s3://" + withFixture(t) + "/src/", "s3://" + newBucket(t, false) + "/mv/"}
		}},
		{"mv download", false, func(t *testing.T) []string {
			return []string{"mv", "-r", "s3://" + withFixture(t) + "/src/", t.TempDir()}
		}},
		{"rm", false, func(t *testing.T) []string { return []string{"rm", "s3://" + withFixture(t) + "/src/a.txt"} }},
		{"rm -r", false, func(t *testing.T) []string { return []string{"rm", "-r", "s3://" + withFixture(t) + "/src/"} }},
		{"rm --version-id", false, func(t *testing.T) []string {
			b, first := withVersions(t)
			return []string{"rm", "--version-id", first, "s3://" + b + "/v.txt"}
		}},
		{"rm -r --all-versions", false, func(t *testing.T) []string {
			b, _ := withVersions(t)
			return []string{"rm", "-r", "--all-versions", "s3://" + b + "/"}
		}},
		{"undelete -r", false, func(t *testing.T) []string {
			b, _ := withVersions(t)
			s3kor(t, "rm", "s3://"+b+"/v.txt")
			return []string{"undelete", "-r", "s3://" + b + "/"}
		}},
		{"mb", false, func(t *testing.T) []string {
			name := unusedBucketName(t)
			t.Cleanup(func() {
				if !t.Failed() {
					awsCLI(t, "s3api", "delete-bucket", "--bucket", name)
				}
			})
			return []string{"mb", "s3://" + name}
		}},
		{"rb --force", false, func(t *testing.T) []string { return []string{"rb", "--force", "s3://" + withFixture(t)} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var env []string
			if tc.profile {
				env = itDestProfileEnv(t)
			}
			args := tc.args(t)
			res := s3korEnv(t, env, append([]string{"--request-payer", "requester"}, args...)...)
			if len(res.reqs) == 0 {
				t.Fatalf("no requests reached S3")
			}
			var missing []string
			for _, r := range res.reqs {
				if r.payer != "requester" {
					missing = append(missing, r.String())
				}
			}
			if len(missing) > 0 {
				t.Errorf("%d of %d requests without x-amz-request-payer: requester: %q", len(missing), len(res.reqs), missing)
			}
		})
	}
}

// --no-guess-mime-type: an upload sends no Content-Type, so the object gets the server's default, as one put with
// none does. Not on SeaweedFS, which guesses one itself (TestUploadNoGuessSendsNoType checks that s3kor sends none).
func TestIntegrationComboNoGuessMimeType(t *testing.T) {
	t.Parallel()
	needServer(t)
	skipOn(t, backendSeaweed, "it guesses a Content-Type itself for an upload without one")
	bucket := newBucket(t, false)
	putObject(t, bucket, "control.html", []byte("<p>control</p>")) // the aws CLI's put-object sends no Content-Type
	want := itHead(t, bucket, "control.html").ContentType
	if strings.HasPrefix(want, "text/html") {
		t.Fatalf("the server guessed %q for an object put without a Content-Type", want)
	}
	// The multipart control: up/big.html goes up in parts, and a server's default could differ for those.
	if got := multipartControl(t, bucket, "control-parts.html"); got != want {
		t.Fatalf("an object put in parts without a Content-Type got %q, one put whole %q", got, want)
	}
	dir := t.TempDir()
	for name, body := range map[string][]byte{"small.html": []byte("<p>hi</p>"), "big.html": bigBody()} {
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s3kor(t, "cp", "-r", "--no-guess-mime-type", "--part-size", "6MiB", dir, "s3://"+bucket+"/up/")
	for _, key := range []string{"up/small.html", "up/big.html"} {
		if got := itHead(t, bucket, key).ContentType; got != want {
			t.Errorf("%s: Content-Type %q, want %q, as an object put without one", key, got, want)
		}
	}
}

// multipartControl puts key in one part through the aws CLI's create-multipart-upload, which sends no Content-Type,
// and returns the Content-Type the server gave it.
func multipartControl(t *testing.T, bucket, key string) string {
	t.Helper()
	var up struct{ UploadId string }
	awsJSON(t, &up, "s3api", "create-multipart-upload", "--bucket", bucket, "--key", key)
	file := filepath.Join(t.TempDir(), "part")
	if err := os.WriteFile(file, []byte("<p>control in parts</p>"), 0o600); err != nil {
		t.Fatal(err)
	}
	var part struct{ ETag string }
	awsJSON(t, &part, "s3api", "upload-part", "--bucket", bucket, "--key", key, "--upload-id", up.UploadId,
		"--part-number", "1", "--body", file)
	parts := fmt.Sprintf(`{"Parts":[{"ETag":%q,"PartNumber":1}]}`, part.ETag)
	awsCLI(t, "s3api", "complete-multipart-upload", "--bucket", bucket, "--key", key, "--upload-id", up.UploadId,
		"--multipart-upload", parts)
	return itHead(t, bucket, key).ContentType
}

// onResponse has hook see each response before s3kor does, until the test ends.
func onResponse(t *testing.T, hook func(*http.Response)) {
	t.Helper()
	p := itProxy(t)
	p.onResponse.Store(&hook)
	t.Cleanup(func() { p.onResponse.Store(nil) })
}

// --no-clobber when the destination appears between s3kor's HeadObject of it (404) and its write: the write's
// If-None-Match: * gets 412 Precondition Failed, s3kor heads the key again (from stdin, the 412 alone does), finds it
// and keeps it. The proxy writes the racing object once it has seen that 404, before passing it on. A server that
// answers 501 to If-None-Match is skipped by name: s3kor then writes without it (overwrite.go, writeOnce), or from
// stdin, which it can't read again, fails, so the race isn't caught there.
func TestIntegrationComboNoClobberRace(t *testing.T) {
	t.Parallel()
	needServer(t)
	src := newBucket(t, false)
	putObject(t, src, "orig/small.txt", []byte("small\n"))
	big := bigBody()
	putObject(t, src, "orig/big.bin", big)
	dir := t.TempDir()
	small, bigFile := filepath.Join(dir, "small.txt"), filepath.Join(dir, "big.bin")
	if err := os.WriteFile(small, []byte("small\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bigFile, big, 0o600); err != nil {
		t.Fatal(err)
	}
	racer := []byte("written by someone else\n")
	racerFile := filepath.Join(dir, "racer")
	if err := os.WriteFile(racerFile, racer, 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name     string
		profile  bool
		key      string // the destination key (a single-object source into the bucket keeps only its name)
		refused  string // the write that gets 412: PUT (PutObject, CopyObject) or POST (CompleteMultipartUpload)
		skipMoto string // why moto can't run the case, if it can't
		args     func(prefix string) []string
		stdin    []byte // the body on stdin, for a source of -
	}{
		{"upload, one PutObject", false, "small.txt", http.MethodPut, "", func(p string) []string { return []string{small, p} }, nil},
		{"upload in parts", false, "big.bin", http.MethodPost, "", func(p string) []string { return []string{"--part-size", "6MiB", bigFile, p} }, nil},
		{"S3 to S3, CopyObject", false, "small.txt", http.MethodPut,
			"it ignores If-None-Match on CopyObject and overwrites the object", func(p string) []string {
				return []string{"s3://" + src + "/orig/small.txt", p}
			}, nil},
		{"dest-profile, one PutObject", true, "small.txt", http.MethodPut, "", func(p string) []string {
			return []string{"--dest-profile", "dest", "s3://" + src + "/orig/small.txt", p}
		}, nil},
		{"dest-profile in parts", true, "big.bin", http.MethodPost, "", func(p string) []string {
			return []string{"--dest-profile", "dest", "--part-size", "6MiB", "s3://" + src + "/orig/big.bin", p}
		}, nil},
		// From stdin (a source of -, its body in the case's stdin). The object flags only show that they
		// don't change the path: the object kept is the racer's.
		{"stdin, one PutObject", false, "in/small.txt", http.MethodPut, "", func(p string) []string {
			return []string{"--metadata", "owner=stdin", "-", p + "in/small.txt"}
		}, []byte("small\n")},
		{"stdin in parts, --expected-size", false, "in/big.bin", http.MethodPost, "", func(p string) []string {
			return []string{"--part-size", "6MiB", "--expected-size", "12MiB", "--tags", "team=stdin", "-", p + "in/big.bin"}
		}, big},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.skipMoto != "" {
				skipOn(t, backendMoto, tc.skipMoto)
			}
			dest := newBucket(t, false)
			path := "/" + dest + "/" + tc.key
			racerEnv := isolatedEnv(t, "AWS_REQUEST_CHECKSUM_CALCULATION=when_required") // as awsCLIEnv's
			var (
				mu       sync.Mutex
				raced    bool
				raceErr  error
				statuses []string // the responses to the writes of the key after the race
			)
			onResponse(t, func(resp *http.Response) {
				if resp.Request.URL.Path != path {
					return
				}
				mu.Lock()
				defer mu.Unlock()
				switch {
				case !raced && resp.Request.Method == http.MethodHead && resp.StatusCode == http.StatusNotFound:
					raced = true
					ctx, cancel := context.WithTimeout(context.Background(), itTimeout)
					defer cancel()
					cmd := exec.CommandContext(ctx, "aws", "--endpoint-url", itEndpoint, "s3api", "put-object",
						"--bucket", dest, "--key", tc.key, "--body", racerFile)
					cmd.Env = racerEnv
					if out, err := cmd.CombinedOutput(); err != nil {
						raceErr = fmt.Errorf("%v: %s", err, out)
					}
				case raced && resp.Request.Method != http.MethodHead && resp.Request.Method != http.MethodGet:
					statuses = append(statuses, fmt.Sprintf("%s %d", resp.Request.Method, resp.StatusCode))
				}
			})
			var env []string
			if tc.profile {
				env = itDestProfileEnv(t)
			}
			args := append([]string{"cp", "--no-clobber"}, tc.args("s3://"+dest+"/")...)
			res := runS3korIn(t, env, tc.stdin, args...)
			itProxy(t).onResponse.Store(nil)

			mu.Lock()
			defer mu.Unlock()
			if raceErr != nil {
				t.Fatalf("the racing write: %v", raceErr)
			}
			if !raced {
				t.Fatalf("no HeadObject of %s answered 404, so there was no race\nstderr: %s", path, res.stderr)
			}
			if slices.ContainsFunc(statuses, func(s string) bool { return strings.HasSuffix(s, " 501") }) {
				t.Skipf("not on %s: it answers 501 to If-None-Match (%v)", itBackend, statuses)
			}
			if res.code != 0 {
				t.Fatalf("exit %d, want 0\nstderr: %s", res.code, res.stderr)
			}
			if want := tc.refused + " 412"; !slices.Contains(statuses, want) {
				t.Errorf("writes after the race %v, want %s", statuses, want)
			}
			if !strings.Contains(res.stdout, "1 not overwritten") {
				t.Errorf("summary %q, want 1 not overwritten", res.stdout)
			}
			if got := getObject(t, dest, tc.key); !bytes.Equal(got, racer) {
				t.Errorf("%s: %d bytes, want the racing object kept", tc.key, len(got))
			}
		})
	}
}
