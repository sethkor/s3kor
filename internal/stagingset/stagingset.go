// Package stagingset is the golden set of objects in the staging bucket of s3kor's real-S3 integration tests
// (awsintegration_test.go): what each object is called, how big it is, its headers, tags and storage class, and its
// content, which is generated, not stored. The same key always gives the same bytes, so the tests can check a copy
// against the committed manifest (manifest.json) without the objects ever being in the repo. It also defines the
// listing key set (listing.go), which the listing benchmark times.
//
// tools/stagingset seeds the staging bucket from it, checks the bucket against it, and writes the manifest.
package stagingset

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	mathrand "math/rand/v2"
	"slices"
	"strconv"
	"strings"
)

// The staging bucket's prefixes.
const (
	// GoldenPrefix holds the objects each run copies into its own prefix of the main bucket, and into scratch, by
	// server-side copy. It has neither a big object nor the archived one.
	GoldenPrefix = "golden/"
	// BigKey is the object over 5 GiB, for a server-side copy that must go in parts (UploadPartCopy): S3's CopyObject
	// stops at 5 GiB. A run's reset doesn't copy it: only TestAWSBigCopy and TestAWSKMS do, deleting
	// their copies after.
	BigKey = "big/5.5GiB.bin"
	// BenchBigKey is the benchmarks' own object over 5 GiB, the same bytes as BigKey's, so that a benchmark and a
	// TestAWSBigCopy running at once don't read the same object (https://github.com/sethkor/s3kor/issues/246).
	BenchBigKey = "bench/5.5GiB.bin"
	// ArchiveKey is the one tiny DEEP_ARCHIVE object, under its own prefix so the reset never tries to copy it (S3
	// refuses a copy of an archived object): https://github.com/sethkor/s3kor/issues/187.
	ArchiveKey = "archive/deep-archive.txt"
)

// Each big object (Composed) is BigParts copies of one generated BigBlockSize block, joined by UploadPartCopy, so
// seeding it uploads 64 MiB rather than 5.5 GiB. BigBlockKey is the block's key while the seed composes one; seed
// deletes it after.
const (
	BigBlockSize = 64 << 20
	BigParts     = 88 // 88 × 64 MiB = 5.5 GiB
	BigBlockKey  = "big/block-64MiB.bin"
)

// Object is one object of the golden set.
type Object struct {
	Key                string            `json:"key"`
	Size               int64             `json:"size"`
	SHA256             string            `json:"sha256"` // hex, of the content; filled in by Manifest
	ContentType        string            `json:"content_type"`
	CacheControl       string            `json:"cache_control,omitempty"`
	ContentDisposition string            `json:"content_disposition,omitempty"`
	Metadata           map[string]string `json:"metadata,omitempty"`
	Tags               map[string]string `json:"tags,omitempty"`
	StorageClass       string            `json:"storage_class"` // as S3 lists it
	// ChecksumAlgorithm is the checksum the seed asks S3 for. On an object uploaded in parts it's a composite one
	// (the checksum of the parts' checksums, with -N), which sync --checksum has to compare.
	ChecksumAlgorithm string `json:"checksum_algorithm,omitempty"`
	// Parts is how many parts the seed uploads the object in: 0 for a single PUT.
	Parts int  `json:"parts"`
	text  bool // printable lines rather than random bytes
}

// SeedPartSize is the part size the seed uploads with (the aws CLI's default chunk size, given explicitly), so an
// object's part count, and so its ETag and composite checksum, doesn't depend on the CLI's defaults.
const SeedPartSize = 8 << 20

const (
	mib = 1 << 20
	gib = 1 << 30
)

// Objects is the golden set, sorted by key.
func Objects() []Object {
	objs := []Object{
		// A small tree, as a recursive copy or sync must keep it.
		textObject("golden/tree/a.txt", 120),
		textObject("golden/tree/nested/b.txt", 1500),
		textObject("golden/tree/nested/deeper/c.txt", 4096),
		{Key: "golden/tree/nested/deeper/d.log", Size: 300, ContentType: "text/plain", text: true}, // not .txt, for filters
		textObject("golden/tree/empty.txt", 0),

		// Keys that need escaping in a URL, or that s3kor might take as a wildcard (? needs --raw).
		textObject("golden/names/with space.txt", 64),
		textObject("golden/names/ünïcödé 日本語.txt", 64),
		textObject("golden/names/question?mark.txt", 64),
		textObject("golden/names/hash#sign.txt", 64),
		textObject("golden/names/percent%2Fsign.txt", 64), // a literal %2F: decoding it twice would make a /
		textObject("golden/names/plus+sign.txt", 64),      // a + read as a space would name another key

		// Headers, user metadata and tags, which a copy keeps (COPY) or replaces (REPLACE).
		{
			Key: "golden/headers/logo.png", Size: 2048, ContentType: "image/png",
			CacheControl: "max-age=60", ContentDisposition: `attachment; filename="logo.png"`,
			Metadata: map[string]string{"owner": "s3kor", "set": "golden"},
			Tags:     map[string]string{"team": "s3kor", "kind": "golden"},
		},

		// Exactly one 5 MiB part (s3kor's default part size and threshold: not over it), and one in parts with a
		// composite CRC32.
		{Key: "golden/multipart/5MiB.bin", Size: 5 * mib, ContentType: "application/octet-stream"},
		{Key: "golden/multipart/12MiB.bin", Size: 12 * mib, ContentType: "application/octet-stream", ChecksumAlgorithm: "CRC32"},

		{Key: BigKey, Size: BigParts * BigBlockSize, ContentType: "application/octet-stream", Parts: BigParts},
		{Key: BenchBigKey, Size: BigParts * BigBlockSize, ContentType: "application/octet-stream", Parts: BigParts},

		{Key: ArchiveKey, Size: 64, ContentType: "text/plain", StorageClass: "DEEP_ARCHIVE", text: true},
	}
	for i := range objs {
		o := &objs[i]
		if o.StorageClass == "" {
			o.StorageClass = "STANDARD"
		}
		if o.Parts == 0 && o.Size > SeedPartSize {
			o.Parts = int((o.Size + SeedPartSize - 1) / SeedPartSize)
		}
	}
	slices.SortFunc(objs, func(a, b Object) int { return strings.Compare(a.Key, b.Key) })
	return objs
}

func textObject(key string, size int64) Object {
	return Object{Key: key, Size: size, ContentType: "text/plain", text: true}
}

// Golden is the objects under GoldenPrefix: what a run's reset copies.
func Golden() []Object {
	var out []Object
	for _, o := range Objects() {
		if strings.HasPrefix(o.Key, GoldenPrefix) {
			out = append(out, o)
		}
	}
	return out
}

// Lookup is the object with this key.
func Lookup(key string) (Object, bool) {
	for _, o := range Objects() {
		if o.Key == key {
			return o, true
		}
	}
	return Object{}, false
}

// Content is the object's bytes: Size of them, the same every time. o must come from Objects, Golden or Lookup, not
// from the manifest, which doesn't say whether an object is text.
func Content(o Object) io.Reader {
	if Composed(o) {
		block, err := io.ReadAll(Content(BigBlock())) // generated once, not BigParts times
		if err != nil {
			panic(err) // a ChaCha8 stream doesn't fail
		}
		readers := make([]io.Reader, BigParts)
		for i := range readers {
			readers[i] = bytes.NewReader(block)
		}
		return io.MultiReader(readers...)
	}
	if o.text {
		return io.LimitReader(&lines{key: o.Key}, o.Size)
	}
	seed := sha256.Sum256([]byte("s3kor-stagingset/v1\x00" + o.Key))
	return io.LimitReader(mathrand.NewChaCha8(seed), o.Size)
}

// Composed says whether the seed joins o from copies of BigBlock (UploadPartCopy) rather than uploading it.
func Composed(o Object) bool { return o.Key == BigKey || o.Key == BenchBigKey }

// BigBlock is the block the big objects repeat.
func BigBlock() Object {
	return Object{Key: BigBlockKey, Size: BigBlockSize, ContentType: "application/octet-stream",
		StorageClass: "STANDARD", Parts: BigBlockSize / SeedPartSize}
}

// lines is an endless run of numbered text lines naming the key.
type lines struct {
	key string
	n   int
	buf []byte
}

func (l *lines) Read(p []byte) (int, error) {
	for len(l.buf) < len(p) {
		l.n++
		l.buf = append(l.buf, "s3kor staging object "+strconv.Quote(l.key)+" line "+strconv.Itoa(l.n)+"\n"...)
	}
	n := copy(p, l.buf)
	l.buf = l.buf[n:]
	return n, nil
}

// Sum is the hex SHA-256 of the object's content.
func Sum(o Object) (string, error) {
	h := sha256.New()
	n, err := io.Copy(h, bufio.NewReaderSize(Content(o), 1<<20))
	if err != nil {
		return "", err
	}
	if n != o.Size {
		return "", fmt.Errorf("%s: generated %d bytes, want %d", o.Key, n, o.Size)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// File is manifest.json: the golden set with each object's SHA-256, and the listing set's count and checksum.
type File struct {
	Objects []Object `json:"objects"`
	Listing Listing  `json:"listing"`
}

// Manifest is the manifest the generator makes, as manifest.json should hold it.
func Manifest() (File, error) {
	objs := Objects()
	composed := "" // the big objects' SHA-256: they hold the same 5.5 GiB, so it is hashed once
	for i := range objs {
		if Composed(objs[i]) && composed != "" {
			objs[i].SHA256 = composed
			continue
		}
		sum, err := Sum(objs[i])
		if err != nil {
			return File{}, err
		}
		objs[i].SHA256 = sum
		if Composed(objs[i]) {
			composed = sum
		}
	}
	return File{Objects: objs, Listing: ListingSummary(ListingKeys())}, nil
}

// WriteManifest writes m as manifest.json's indented JSON.
func WriteManifest(w io.Writer, m File) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(m)
}

//go:embed manifest.json
var manifestJSON []byte

// CommittedFile is manifest.json as committed: what the staging bucket was seeded with.
func CommittedFile() (File, error) {
	var m File
	if err := json.Unmarshal(manifestJSON, &m); err != nil {
		return File{}, fmt.Errorf("manifest.json: %w", err)
	}
	return m, nil
}

// Committed is the golden set's objects as manifest.json records them.
func Committed() ([]Object, error) {
	m, err := CommittedFile()
	return m.Objects, err
}

// SortedTags is the object's tags as Key=Value pairs in key order.
func SortedTags(o Object) []string {
	var out []string
	for _, k := range slices.Sorted(maps.Keys(o.Tags)) {
		out = append(out, k+"="+o.Tags[k])
	}
	return out
}
