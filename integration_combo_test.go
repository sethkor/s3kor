//go:build integration

package main

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
		os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), itRegion, itProxyURL)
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
			if tc.remote {
				key = prefix + "orig/big.bin" // a single-object S3 source keeps its key under the destination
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
	needServer(t)
	bucket := newBucket(t, true)
	file := filepath.Join(t.TempDir(), "body")
	if err := os.WriteFile(file, []byte("one\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var put struct{ VersionId string }
	awsJSON(t, &put, "s3api", "put-object", "--bucket", bucket, "--key", "x.txt", "--body", file,
		"--metadata", "owner=first", "--content-type", "text/x-first", "--tagging", "team=first")
	first := put.VersionId
	if first == "" {
		t.Fatal("put x.txt: no version ID")
	}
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

	t.Run("S3 to S3, REPLACE and part size", func(t *testing.T) {
		bucket := newBucket(t, false)
		putObjectWithHeaders(t, bucket, "from/big.bin", big)
		s3kor(t, append([]string{"mv", "-r", "--part-size", "6MiB", "--metadata-directive", "REPLACE", "--content-type", "text/x-mv"},
			append(props, "s3://"+bucket+"/from/", "s3://"+bucket+"/to/")...)...)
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
		checkHeaders(t, bucket, "to/from/a.png") // a single-object source keeps its key under the destination
		if got := objectTags(t, bucket, "to/from/a.png"); !maps.Equal(got, map[string]string{"team": "mv"}) {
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
// x-amz-request-payer. presign reaches nothing. The cases run in order and some use what an earlier one made (mv's
// three directions, cp then sync --delete then rm -r of copy/, mb then rb), so run the whole test, not one case.
func TestIntegrationComboRequestPayer(t *testing.T) {
	needServer(t)
	bucket := newBucket(t, false)
	versioned := newBucket(t, true)
	other := newBucket(t, false)
	putFixture(t, bucket, "src/")
	putObject(t, bucket, "src/big.bin", bigBody())
	first := putVersion(t, versioned, "v.txt", []byte("one\n"))
	putObject(t, versioned, "v.txt", []byte("two\n"))
	local := localTree(t)
	profile := itDestProfileEnv(t)
	tmp := func() string { return t.TempDir() }
	mbName := unusedBucketName(t)

	for _, tc := range []struct {
		name string
		env  []string
		args func() []string
	}{
		{"ls", nil, func() []string { return []string{"ls", "s3://" + bucket + "/src/"} }},
		{"ls --all-versions", nil, func() []string { return []string{"ls", "--all-versions", "s3://" + versioned} }},
		{"du", nil, func() []string { return []string{"du", "s3://" + bucket} }},
		{"du --all-versions", nil, func() []string { return []string{"du", "--all-versions", "s3://" + versioned} }},
		{"head", nil, func() []string { return []string{"head", "s3://" + bucket + "/src/a.txt"} }},
		{"head --version-id", nil, func() []string { return []string{"head", "--version-id", first, "s3://" + versioned + "/v.txt"} }},
		{"cp upload", nil, func() []string { return []string{"cp", "-r", local, "s3://" + other + "/up/"} }},
		{"cp upload in parts", nil, func() []string {
			file := filepath.Join(tmp(), "big.bin")
			if err := os.WriteFile(file, bigBody(), 0o600); err != nil {
				t.Fatal(err)
			}
			return []string{"cp", file, "s3://" + other + "/upbig/"}
		}},
		{"cp download in parts", nil, func() []string { return []string{"cp", "-r", "s3://" + bucket + "/src/", tmp()} }},
		{"cp S3 to S3", nil, func() []string { return []string{"cp", "-r", "s3://" + bucket + "/src/", "s3://" + other + "/copy/"} }},
		{"cp --no-clobber S3 to S3", nil, func() []string {
			return []string{"cp", "-r", "--no-clobber", "s3://" + bucket + "/src/", "s3://" + other + "/copy/"}
		}},
		{"cp --dest-profile", profile, func() []string {
			return []string{"cp", "-r", "--dest-profile", "dest", "s3://" + bucket + "/src/", "s3://" + other + "/viaprofile/"}
		}},
		{"cp --version-id", nil, func() []string {
			return []string{"cp", "--version-id", first, "s3://" + versioned + "/v.txt", "s3://" + other + "/version/"}
		}},
		{"cp --tar", nil, func() []string {
			return []string{"cp", "-r", "s3://" + bucket + "/src/", "--tar", filepath.Join(tmp(), "a.tar")}
		}},
		{"sync up", nil, func() []string { return []string{"sync", local, "s3://" + other + "/sync/"} }},
		{"sync down", nil, func() []string { return []string{"sync", "s3://" + bucket + "/src/", tmp()} }},
		{"sync S3 to S3 --delete", nil, func() []string {
			return []string{"sync", "--delete", "s3://" + bucket + "/src/", "s3://" + other + "/copy/"}
		}},
		{"sync --dest-profile", profile, func() []string {
			return []string{"sync", "--dest-profile", "dest", "s3://" + bucket + "/src/", "s3://" + other + "/syncprofile/"}
		}},
		{"mv upload", nil, func() []string { return []string{"mv", "-r", localTree(t), "s3://" + other + "/mvup/"} }},
		{"mv S3 to S3", nil, func() []string { return []string{"mv", "-r", "s3://" + other + "/mvup/", "s3://" + other + "/mvs3/"} }},
		{"mv download", nil, func() []string { return []string{"mv", "-r", "s3://" + other + "/mvs3/", tmp()} }},
		{"rm", nil, func() []string { return []string{"rm", "s3://" + other + "/up/a.txt"} }},
		{"rm -r", nil, func() []string { return []string{"rm", "-r", "s3://" + other + "/copy/"} }},
		{"rm --version-id", nil, func() []string { return []string{"rm", "--version-id", first, "s3://" + versioned + "/v.txt"} }},
		{"rm -r --all-versions", nil, func() []string { return []string{"rm", "-r", "--all-versions", "s3://" + versioned + "/"} }},
		{"mb", nil, func() []string { return []string{"mb", "s3://" + mbName} }},
		{"rb --force", nil, func() []string { return []string{"rb", "--force", "s3://" + mbName} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := tc.args()
			res := s3korEnv(t, tc.env, append([]string{"--request-payer", "requester"}, args...)...)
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
				slices.Sort(missing)
				t.Errorf("%d of %d requests without x-amz-request-payer: requester: %q", len(missing), len(res.reqs), missing)
			}
		})
	}
}

// --no-guess-mime-type: an upload sends no Content-Type, so the object's isn't the one s3kor would guess (S3 stores its
// default; this checks only that it isn't text/html). Not on SeaweedFS, which guesses
// one itself (TestNoGuessMimeType checks that s3kor sends none).
func TestIntegrationComboNoGuessMimeType(t *testing.T) {
	needServer(t)
	skipOn(t, backendSeaweed, "it guesses a Content-Type itself for an upload without one")
	bucket := newBucket(t, false)
	dir := t.TempDir()
	for name, body := range map[string][]byte{"small.html": []byte("<p>hi</p>"), "big.html": bigBody()} {
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s3kor(t, "cp", "-r", "--no-guess-mime-type", "--part-size", "6MiB", dir, "s3://"+bucket+"/up/")
	for _, key := range []string{"up/small.html", "up/big.html"} {
		if h := itHead(t, bucket, key); strings.HasPrefix(h.ContentType, "text/html") {
			t.Errorf("%s: Content-Type %q, want none guessed", key, h.ContentType)
		}
	}
}
