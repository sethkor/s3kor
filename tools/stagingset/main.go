// Command stagingset writes the manifest of the real-S3 integration tests' golden set, seeds the staging bucket with
// it, and checks the bucket against it (internal/stagingset; CONTRIBUTING.md, "Real-S3 integration tests").
//
//	go run ./tools/stagingset manifest > internal/stagingset/manifest.json
//	go run ./tools/stagingset seed -bucket BUCKET [-key KEY | -listing]
//	go run ./tools/stagingset verify -bucket BUCKET
//	go run ./tools/stagingset layouts
//
// seed and verify run the aws CLI with the environment's credentials (AWS_PROFILE): an identity that may write to the
// staging bucket, which the tests' own role may not.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/sethkor/s3kor/internal/stagingset"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch cmd, args := os.Args[1], os.Args[2:]; cmd {
	case "manifest":
		err = manifest()
	case "seed":
		err = withBucket(cmd, args, seed)
	case "verify":
		err = withBucket(cmd, args, verify)
	case "layouts":
		layouts()
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "stagingset:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: stagingset manifest | seed -bucket BUCKET [-key KEY | -listing] | verify -bucket BUCKET | layouts")
	os.Exit(2)
}

func manifest() error {
	m, err := stagingset.Manifest()
	if err != nil {
		return err
	}
	return stagingset.WriteManifest(os.Stdout, m)
}

// layouts prints the listing set's layouts for the listing benchmark (tools/benchlisting.sh), a line each: its
// prefix, its key count, its Faster bound (0 for none), what the bound holds ("du", or "du and compare") and what the
// parallel listing should do with it, separated by tabs. One with an Above has a second line, for its prefix without the
// /, whose bound is du's.
func layouts() {
	for _, l := range stagingset.Layouts() {
		line := func(prefix, held, expect string) {
			fmt.Printf("%s\t%d\t%g\t%s\t%s\n", prefix, len(l.Keys()), l.Faster, held, expect)
		}
		line(l.Prefix(), "du and compare", l.Expect)
		if l.Above != "" {
			line(strings.TrimSuffix(l.Prefix(), "/"), "du", l.Above)
		}
	}
}

func withBucket(cmd string, args []string, run func(bucket, only string) error) error {
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	bucket := fs.String("bucket", "", "the staging bucket")
	only := fs.String("key", "", "seed only this key (seed)")
	listing := fs.Bool("listing", false, "seed only the listing set (seed)")
	_ = fs.Parse(args)
	if *bucket == "" || fs.NArg() != 0 || (cmd == "verify" && (*only != "" || *listing)) || (*only != "" && *listing) {
		usage()
	}
	if *listing {
		return seedListing(*bucket)
	}
	return run(*bucket, *only)
}

// aws runs the aws CLI with stdin (none if nil) and returns its stdout.
func aws(stdin io.Reader, args ...string) ([]byte, error) {
	cmd := exec.Command("aws", append([]string{"--output", "json"}, args...)...)
	cmd.Stdin = stdin
	// No checksum unless asked for (--checksum-algorithm): aws CLI 2.23 and later send a CRC32 on every upload by
	// default, which would depend on the CLI's version and config.
	cmd.Env = append(os.Environ(), "AWS_REQUEST_CHECKSUM_CALCULATION=when_required")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("aws %s: %w\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return stdout.Bytes(), nil
}

func uri(bucket, key string) string { return "s3://" + bucket + "/" + key }

// escapeKey URL-encodes each segment of key, as a copy source must be.
func escapeKey(key string) string {
	segs := strings.Split(key, "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return strings.Join(segs, "/")
}

// seed uploads every object of the golden set (or only the one named), over any object of that key, then the listing
// set (seedListing) unless one was named. The big object is composed in the bucket from the 64 MiB block (put).
func seed(bucket, only string) error {
	done := false
	for _, o := range stagingset.Objects() {
		if only != "" && o.Key != only {
			continue
		}
		done = true
		fmt.Fprintln(os.Stderr, "seeding", uri(bucket, o.Key))
		var err error
		if o.Key == stagingset.BigKey {
			err = seedBig(bucket, o)
		} else {
			err = put(bucket, o)
		}
		if err != nil {
			return err
		}
	}
	if !done {
		return fmt.Errorf("no object %q in the set", only)
	}
	if only == "" {
		return seedListing(bucket)
	}
	return nil
}

// seedListing makes the listing set's 1-byte objects in a local folder and syncs it to ListingPrefix with the aws CLI,
// which uploads them several at once. --size-only uploads only the keys not there yet, so a seed run again costs only
// a listing, and --delete removes any key under ListingPrefix the set no longer has.
func seedListing(bucket string) error {
	dir, err := os.MkdirTemp("", "stagingset-listing-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	keys := stagingset.ListingKeys()
	for _, k := range keys {
		name := filepath.Join(dir, filepath.FromSlash(strings.TrimPrefix(k, stagingset.ListingPrefix)))
		if err = os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
			return err
		}
		if err = os.WriteFile(name, []byte(stagingset.ListingContent), 0o644); err != nil {
			return err
		}
	}
	fmt.Fprintf(os.Stderr, "seeding the %d keys of %s (only those not there yet)\n", len(keys), uri(bucket, stagingset.ListingPrefix))
	cmd := exec.Command("aws", "s3", "sync", "--size-only", "--delete", "--only-show-errors",
		"--content-type", "text/plain", dir, uri(bucket, stagingset.ListingPrefix))
	cmd.Env = append(os.Environ(), "AWS_REQUEST_CHECKSUM_CALCULATION=when_required")
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err = cmd.Run(); err != nil {
		return fmt.Errorf("aws s3 sync: %w", err)
	}
	return nil
}

// put uploads one object with s3api, so its headers, metadata, tags, storage class and part count are exactly the
// set's, whatever the aws CLI's s3 settings say: in one PUT, or in parts of SeedPartSize. Only an object with a
// ChecksumAlgorithm gets that checksum from the CLI (aws); S3 adds its own default (CRC64NVME) to the others.
func put(bucket string, o stagingset.Object) error {
	headers := []string{"--bucket", bucket, "--key", o.Key, "--content-type", o.ContentType,
		"--storage-class", o.StorageClass}
	if o.CacheControl != "" {
		headers = append(headers, "--cache-control", o.CacheControl)
	}
	if o.ContentDisposition != "" {
		headers = append(headers, "--content-disposition", o.ContentDisposition)
	}
	if len(o.Metadata) > 0 {
		meta, err := json.Marshal(o.Metadata)
		if err != nil {
			return err
		}
		headers = append(headers, "--metadata", string(meta))
	}
	if len(o.Tags) > 0 {
		tags := url.Values{}
		for k, v := range o.Tags {
			tags.Set(k, v)
		}
		headers = append(headers, "--tagging", tags.Encode())
	}
	if o.ChecksumAlgorithm != "" {
		headers = append(headers, "--checksum-algorithm", o.ChecksumAlgorithm)
	}
	dir, err := os.MkdirTemp("", "stagingset-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	body := filepath.Join(dir, "part")
	content := stagingset.Content(o)

	if o.Parts == 0 {
		if err = writeFile(body, content, o.Size); err != nil {
			return err
		}
		_, err = aws(nil, append([]string{"s3api", "put-object", "--body", body}, headers...)...)
		return err
	}

	out, err := aws(nil, append([]string{"s3api", "create-multipart-upload"}, headers...)...)
	if err != nil {
		return err
	}
	var mpu struct{ UploadId string }
	if err = json.Unmarshal(out, &mpu); err != nil {
		return err
	}
	var parts []part
	left := o.Size
	for n := 1; left > 0; n++ {
		size := min(left, stagingset.SeedPartSize)
		left -= size
		if err = writeFile(body, content, size); err != nil {
			return abort(bucket, o.Key, mpu.UploadId, err)
		}
		args := []string{"s3api", "upload-part", "--bucket", bucket, "--key", o.Key, "--upload-id", mpu.UploadId,
			"--part-number", strconv.Itoa(n), "--body", body}
		if o.ChecksumAlgorithm != "" {
			args = append(args, "--checksum-algorithm", o.ChecksumAlgorithm)
		}
		if out, err = aws(nil, args...); err != nil {
			return abort(bucket, o.Key, mpu.UploadId, err)
		}
		p := part{PartNumber: n}
		if err = json.Unmarshal(out, &p); err != nil {
			return abort(bucket, o.Key, mpu.UploadId, err)
		}
		parts = append(parts, p)
	}
	if len(parts) != o.Parts {
		return abort(bucket, o.Key, mpu.UploadId, fmt.Errorf("%s: %d parts, want %d", o.Key, len(parts), o.Parts))
	}
	return complete(bucket, o.Key, mpu.UploadId, parts)
}

// part is one part of a multipart upload, as upload-part answers and complete-multipart-upload takes it.
type part struct {
	ETag          string
	ChecksumCRC32 string `json:",omitempty"`
	PartNumber    int
}

func complete(bucket, key, uploadID string, parts []part) error {
	list, err := json.Marshal(struct{ Parts []part }{parts})
	if err != nil {
		return abort(bucket, key, uploadID, err)
	}
	if _, err = aws(nil, "s3api", "complete-multipart-upload", "--bucket", bucket, "--key", key,
		"--upload-id", uploadID, "--multipart-upload", string(list)); err != nil {
		return abort(bucket, key, uploadID, err)
	}
	return nil
}

func abort(bucket, key, uploadID string, cause error) error {
	_, err := aws(nil, "s3api", "abort-multipart-upload", "--bucket", bucket, "--key", key, "--upload-id", uploadID)
	return errors.Join(cause, err)
}

// writeFile writes the next size bytes of content to name.
func writeFile(name string, content io.Reader, size int64) error {
	f, err := os.Create(name)
	if err != nil {
		return err
	}
	n, err := io.CopyN(f, content, size)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil && n != size {
		err = fmt.Errorf("%s: generated %d bytes, want %d", name, n, size)
	}
	return err
}

// seedBig uploads the 64 MiB block, joins BigParts copies of it into the big object with UploadPartCopy, then deletes
// the block. Only the block crosses the network.
func seedBig(bucket string, big stagingset.Object) (err error) {
	block := stagingset.BigBlock()
	if err = put(bucket, block); err != nil {
		return err
	}
	// The block goes, whether or not the big object was made.
	defer func() {
		if _, derr := aws(nil, "s3api", "delete-object", "--bucket", bucket, "--key", block.Key); derr != nil {
			err = errors.Join(err, derr)
		}
	}()
	out, err := aws(nil, "s3api", "create-multipart-upload", "--bucket", bucket, "--key", big.Key,
		"--content-type", big.ContentType, "--storage-class", big.StorageClass)
	if err != nil {
		return err
	}
	var mpu struct{ UploadId string }
	if err = json.Unmarshal(out, &mpu); err != nil {
		return err
	}
	var parts []part
	for n := 1; n <= stagingset.BigParts; n++ {
		out, err = aws(nil, "s3api", "upload-part-copy", "--bucket", bucket, "--key", big.Key,
			"--upload-id", mpu.UploadId, "--part-number", strconv.Itoa(n), "--copy-source", bucket+"/"+escapeKey(block.Key))
		if err != nil {
			return abort(bucket, big.Key, mpu.UploadId, err)
		}
		var res struct{ CopyPartResult struct{ ETag string } }
		if err = json.Unmarshal(out, &res); err != nil {
			return abort(bucket, big.Key, mpu.UploadId, err)
		}
		parts = append(parts, part{ETag: res.CopyPartResult.ETag, PartNumber: n})
		fmt.Fprintf(os.Stderr, "  part %d of %d\n", n, stagingset.BigParts)
	}
	return complete(bucket, big.Key, mpu.UploadId, parts)
}

type head struct {
	ContentLength      int64
	ContentType        string
	CacheControl       string
	ContentDisposition string
	Metadata           map[string]string
	StorageClass       string
	ETag               string
	ChecksumCRC32      string
}

// verify checks that the bucket holds the set and nothing else: each object's size, headers, metadata, tags, storage
// class, part count and checksum algorithm, and the SHA-256 of every object up to 64 MiB (downloaded) against the
// committed manifest; and under ListingPrefix, the listing set's keys (their count and checksum), each of 1 byte.
func verify(bucket, _ string) error {
	m, err := stagingset.CommittedFile()
	if err != nil {
		return err
	}
	committed := m.Objects
	want := map[string]stagingset.Object{}
	for _, o := range committed {
		want[o.Key] = o
	}
	// Key and size only: the listing set makes this listing large.
	out, err := aws(nil, "s3api", "list-objects-v2", "--bucket", bucket, "--query", "Contents[].[Key,Size]")
	if err != nil {
		return err
	}
	var contents [][2]json.RawMessage
	if t := bytes.TrimSpace(out); len(t) > 0 && !bytes.Equal(t, []byte("null")) {
		if err = json.Unmarshal(t, &contents); err != nil {
			return err
		}
	}
	var problems []string
	found := map[string]bool{}
	var listingKeys []string
	wrongSize := 0
	for _, c := range contents {
		var key string
		var size int64
		if err = errors.Join(json.Unmarshal(c[0], &key), json.Unmarshal(c[1], &size)); err != nil {
			return err
		}
		if strings.HasPrefix(key, stagingset.ListingPrefix) {
			listingKeys = append(listingKeys, key) // in key order, as S3 lists them
			if size != int64(len(stagingset.ListingContent)) {
				if wrongSize++; wrongSize <= 10 { // the first few, not up to the whole set
					problems = append(problems, fmt.Sprintf("%s: size %d, want %d", key, size, len(stagingset.ListingContent)))
				}
			}
			continue
		}
		found[key] = true
		if _, ok := want[key]; !ok {
			problems = append(problems, key+": not in the set")
		}
	}
	if wrongSize > 10 {
		problems = append(problems, fmt.Sprintf("%s: %d objects of the wrong size in all", stagingset.ListingPrefix, wrongSize))
	}
	if got := stagingset.ListingSummary(listingKeys); got != m.Listing {
		problems = append(problems, fmt.Sprintf("%s: %d keys with checksum %s, want %d with %s (seed -listing)",
			stagingset.ListingPrefix, got.Keys, got.SHA256, m.Listing.Keys, m.Listing.SHA256))
	}
	for _, o := range committed {
		if !found[o.Key] {
			problems = append(problems, o.Key+": missing")
			continue
		}
		problems = append(problems, verifyObject(bucket, o)...)
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "\n"))
	}
	fmt.Fprintf(os.Stderr, "%s holds the %d objects of the set and the %d keys of the listing set, as the manifest says\n",
		bucket, len(committed), m.Listing.Keys)
	return nil
}

func verifyObject(bucket string, o stagingset.Object) []string {
	var problems []string
	bad := func(format string, args ...any) { problems = append(problems, o.Key+": "+fmt.Sprintf(format, args...)) }
	out, err := aws(nil, "s3api", "head-object", "--bucket", bucket, "--key", o.Key, "--checksum-mode", "ENABLED")
	if err != nil {
		return []string{err.Error()}
	}
	var h head
	if err = json.Unmarshal(out, &h); err != nil {
		return []string{o.Key + ": " + err.Error()}
	}
	if h.StorageClass == "" {
		h.StorageClass = "STANDARD" // head-object leaves it out for STANDARD
	}
	if h.ContentLength != o.Size {
		bad("size %d, want %d", h.ContentLength, o.Size)
	}
	if h.ContentType != o.ContentType || h.CacheControl != o.CacheControl || h.ContentDisposition != o.ContentDisposition {
		bad("Content-Type %q, Cache-Control %q, Content-Disposition %q; want %q, %q, %q", h.ContentType, h.CacheControl,
			h.ContentDisposition, o.ContentType, o.CacheControl, o.ContentDisposition)
	}
	if !maps.Equal(h.Metadata, o.Metadata) && (len(h.Metadata) > 0 || len(o.Metadata) > 0) {
		bad("metadata %v, want %v", h.Metadata, o.Metadata)
	}
	if h.StorageClass != o.StorageClass {
		bad("storage class %s, want %s", h.StorageClass, o.StorageClass)
	}
	if parts := partCount(h.ETag); parts != o.Parts {
		bad("ETag %s: %d parts, want %d", h.ETag, parts, o.Parts)
	}
	if o.ChecksumAlgorithm == "CRC32" && h.ChecksumCRC32 == "" {
		bad("no CRC32 checksum")
	}
	if o.ChecksumAlgorithm != "CRC32" && h.ChecksumCRC32 != "" {
		bad("a CRC32 checksum it wasn't seeded with")
	}
	if o.StorageClass == "STANDARD" {
		problems = append(problems, verifyTags(bucket, o)...)
	}
	if o.Size <= 64<<20 && o.StorageClass == "STANDARD" {
		problems = append(problems, verifySum(bucket, o)...)
	}
	return problems
}

func partCount(etag string) int {
	_, n, ok := strings.Cut(strings.Trim(etag, `"`), "-")
	if !ok {
		return 0
	}
	parts, _ := strconv.Atoi(n)
	return parts
}

func verifyTags(bucket string, o stagingset.Object) []string {
	out, err := aws(nil, "s3api", "get-object-tagging", "--bucket", bucket, "--key", o.Key)
	if err != nil {
		return []string{err.Error()}
	}
	var t struct{ TagSet []struct{ Key, Value string } }
	if err = json.Unmarshal(out, &t); err != nil {
		return []string{o.Key + ": " + err.Error()}
	}
	got := map[string]string{}
	for _, kv := range t.TagSet {
		got[kv.Key] = kv.Value
	}
	if !maps.Equal(got, o.Tags) && (len(got) > 0 || len(o.Tags) > 0) {
		return []string{fmt.Sprintf("%s: tags %v, want %v", o.Key, got, o.Tags)}
	}
	return nil
}

func verifySum(bucket string, o stagingset.Object) []string {
	cmd := exec.Command("aws", "s3", "cp", "--no-progress", uri(bucket, o.Key), "-")
	h := sha256.New()
	var stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = h, &stderr
	if err := cmd.Run(); err != nil {
		return []string{fmt.Sprintf("%s: download: %v\n%s", o.Key, err, stderr.String())}
	}
	if sum := hex.EncodeToString(h.Sum(nil)); sum != o.SHA256 {
		return []string{fmt.Sprintf("%s: SHA-256 %s, want %s", o.Key, sum, o.SHA256)}
	}
	return nil
}
