package checksum

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"hash"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// Known vectors: the CRC catalogue's check values for "123456789", and S3's multipart forms worked by hand
// (independently of this code) for "abcdefghij" in parts of 4 bytes.
func TestDigestParts(t *testing.T) {
	b64 := base64.StdEncoding.EncodeToString
	tests := []struct {
		name    string
		data    string
		newHash func() hash.Hash
		part    int64
		encode  func([]byte) string
		want    string
		parts   int
	}{
		{"CRC64NVME", "123456789", checksumAlgos[0].newHash, 0, b64, "rosUhgp5mIg=", 0}, // 0xae8b14860a799888
		{"CRC32C", "123456789", checksumAlgos[1].newHash, 0, b64, "4waSgw==", 0},        // 0xe3069283
		{"CRC32", "123456789", checksumAlgos[2].newHash, 0, b64, "y/Q5Jg==", 0},         // 0xcbf43926
		{"SHA1", "123456789", checksumAlgos[3].newHash, 0, b64, "98O8HYCOBHMq32eZZczDTKeuNEE=", 0},
		{"SHA256", "123456789", checksumAlgos[4].newHash, 0, b64, "FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU=", 0},
		{"MD5 ETag", "abcdefghij", md5.New, 0, hex.EncodeToString, "a925576942e94b2ef57a066101b48876", 0},
		{"multipart MD5 ETag", "abcdefghij", md5.New, 4, hex.EncodeToString, "446feba4c1b5cc7ad93bf4d44a0e36ac", 3},
		{"composite CRC32", "abcdefghij", checksumAlgos[2].newHash, 4, b64, "VuNwKg==", 3},
		{"parts exactly fill it", "abcdefgh", md5.New, 4, hex.EncodeToString, "", 2},
	}
	for _, tt := range tests {
		got, parts, err := digestParts(strings.NewReader(tt.data), tt.newHash, tt.part)
		if err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		if parts != tt.parts || (tt.want != "" && tt.encode(got) != tt.want) {
			t.Errorf("%s: %s in %d parts, want %s in %d", tt.name, tt.encode(got), parts, tt.want, tt.parts)
		}
	}
	// The exact fit: the digest of the two parts' MD5s, with no empty third part.
	a, b := md5.Sum([]byte("abcd")), md5.Sum([]byte("efgh"))
	want := md5.Sum(append(a[:], b[:]...))
	got, _, _ := digestParts(strings.NewReader("abcdefgh"), md5.New, 4)
	if !bytes.Equal(got, want[:]) {
		t.Errorf("parts exactly fill it: %x, want %x", got, want)
	}
}

func TestSplitPartsAndMD5ETag(t *testing.T) {
	for _, tt := range []struct {
		v      string
		digest string
		parts  int
		md5    bool
	}{
		{"a925576942e94b2ef57a066101b48876", "a925576942e94b2ef57a066101b48876", 0, true},
		{"446feba4c1b5cc7ad93bf4d44a0e36ac-3", "446feba4c1b5cc7ad93bf4d44a0e36ac", 3, true},
		{"VuNwKg==-3", "VuNwKg==", 3, false},
		{"abc-x", "abc-x", -1, false},
		{"a925576942e94b2ef57a066101b48876-0", "a925576942e94b2ef57a066101b48876-0", -1, false},
		{"not-an-md5-at-all-zzzzzzzzzzzzzzz", "not-an-md5-at-all-zzzzzzzzzzzzzzz", -1, false},
		{"zz25576942e94b2ef57a066101b48876", "zz25576942e94b2ef57a066101b48876", 0, false},
	} {
		digest, parts := splitParts(tt.v)
		if digest != tt.digest || parts != tt.parts {
			t.Errorf("splitParts(%q) = %q, %d; want %q, %d", tt.v, digest, parts, tt.digest, tt.parts)
		}
		if got := isMD5ETag(tt.v); got != tt.md5 {
			t.Errorf("isMD5ETag(%q) = %v, want %v", tt.v, got, tt.md5)
		}
	}
}

func TestPartSizeFits(t *testing.T) {
	for _, tt := range []struct {
		size, part int64
		n          int
		want       bool
	}{
		{10, 4, 3, true},
		{8, 4, 2, true},
		{10, 5, 3, false},
		{10, 3, 3, false},
		{10, 0, 3, false},
		{10, 4, 0, false},
	} {
		if got := partSizeFits(tt.size, tt.part, tt.n); got != tt.want {
			t.Errorf("partSizeFits(%d, %d, %d) = %v, want %v", tt.size, tt.part, tt.n, got, tt.want)
		}
	}
}

// remote is a remoteObject for tests, its part 1 part bytes (0: none to read).
func remote(size int64, etag, why string, sums map[string]string, part int64) *remoteObject {
	return &remoteObject{size: size, etag: etag, why: why, sums: sums, firstPart: func() (int64, error) {
		if part == 0 {
			return 0, errors.New("no part sizes")
		}
		return part, nil
	}}
}

// sums of "abcdefghij" and of a same-sized edit, "abcdefghiJ".
const (
	md5Whole    = "a925576942e94b2ef57a066101b48876"
	md5Parts4   = "446feba4c1b5cc7ad93bf4d44a0e36ac-3"
	crc32Parts4 = "VuNwKg==-3"
)

func b64Sum(h hash.Hash, data string) string {
	_, _ = h.Write([]byte(data))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// https://github.com/sethkor/s3kor/issues/116: each rule --checksum uses for a local file against an object.
func TestFileVsObject(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(path, []byte("abcdefghij"), 0o600); err != nil {
		t.Fatal(err)
	}
	crc64Whole := b64Sum(checksumAlgos[0].newHash(), "abcdefghij")
	crc64Edited := b64Sum(checksumAlgos[0].newHash(), "abcdefghiJ")
	sha256Whole := b64Sum(sha256.New(), "abcdefghij")
	sha1Whole := b64Sum(sha1.New(), "abcdefghij")
	edited := md5.Sum([]byte("abcdefghiJ"))
	md5Edited := hex.EncodeToString(edited[:])
	kms := "an SSE-KMS object's ETag isn't its MD5"
	tests := []struct {
		name   string
		r      *remoteObject
		want   Result
		reason string // in the why, for Unknown
	}{
		{"size differs", remote(11, md5Whole, "", nil, 0), Differs, ""},
		{"CRC64NVME, same", remote(10, "x", kms, map[string]string{"CRC64NVME": crc64Whole}, 0), Same, ""},
		{"CRC64NVME, edited", remote(10, md5Whole, "", map[string]string{"CRC64NVME": crc64Edited}, 0), Differs, ""},
		{"SHA256, same", remote(10, "", "", map[string]string{"SHA256": sha256Whole}, 0), Same, ""},
		{"SHA1, same", remote(10, "", "", map[string]string{"SHA1": sha1Whole}, 0), Same, ""},
		{"composite CRC32 in parts of 4", remote(10, "", "", map[string]string{"CRC32": crc32Parts4}, 4), Same, ""},
		{"composite CRC32, parts of 3 don't fit 3 parts", remote(10, "", "", map[string]string{"CRC32": "AAAAAA==-3"}, 5), Unknown, "parts"},
		{"composite CRC32, layout unknown, ETag decides", remote(10, md5Whole, "", map[string]string{"CRC32": crc32Parts4}, 0), Same, ""},
		{"MD5 ETag, same", remote(10, md5Whole, "", nil, 0), Same, ""},
		{"MD5 ETag, edited", remote(10, md5Edited, "", nil, 0), Differs, ""},
		{"multipart ETag in parts of 4", remote(10, md5Parts4, "", nil, 4), Same, ""},
		{"multipart ETag, other content", remote(10, "00000000000000000000000000000000-3", "", nil, 4), Differs, ""},
		{"multipart ETag, part size unreadable", remote(10, md5Parts4, "", nil, 0), Unknown, "part size"},
		{"SSE-KMS, no checksum", remote(10, md5Whole, kms, nil, 0), Unknown, "SSE-KMS"},
		{"no checksum, ETag not an MD5", remote(10, "opaque", "", nil, 0), Unknown, "ETag isn't an MD5"},
	}
	for _, tt := range tests {
		got, why := fileVsObject(path, 10, tt.r)
		if got != tt.want || (tt.want == Unknown && !strings.Contains(why, tt.reason)) {
			t.Errorf("%s: %v (%q), want %v (%q)", tt.name, got, why, tt.want, tt.reason)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/116: each rule --checksum uses for two objects.
func TestObjectVsObject(t *testing.T) {
	kms := "an SSE-KMS object's ETag isn't its MD5"
	sums := func(name, v string) map[string]string { return map[string]string{name: v} }
	tests := []struct {
		name     string
		src, dst *remoteObject
		want     Result
	}{
		{"size differs", remote(10, md5Whole, "", nil, 0), remote(11, md5Whole, "", nil, 0), Differs},
		{"same full checksum", remote(10, "a", kms, sums("CRC64NVME", "x"), 0), remote(10, "b", kms, sums("CRC64NVME", "x"), 0), Same},
		{"different full checksum", remote(10, md5Whole, "", sums("CRC64NVME", "x"), 0), remote(10, md5Whole, "", sums("CRC64NVME", "y"), 0), Differs},
		{"checksums of different kinds, ETags decide", remote(10, md5Whole, "", sums("CRC32", "x"), 0), remote(10, md5Whole, "", sums("SHA256", "y"), 0), Same},
		{"same MD5 ETag", remote(10, md5Whole, "", nil, 0), remote(10, md5Whole, "", nil, 0), Same},
		{"different MD5 ETag", remote(10, md5Whole, "", nil, 0), remote(10, "00000000000000000000000000000000", "", nil, 0), Differs},
		{"multipart ETags, same part size, differ", remote(10, md5Parts4, "", nil, 4), remote(10, "00000000000000000000000000000000-3", "", nil, 4), Differs},
		{"multipart ETags, other part sizes", remote(10, md5Parts4, "", nil, 4), remote(10, "00000000000000000000000000000000-3", "", nil, 5), Unknown},
		{"multipart against whole ETag", remote(10, md5Parts4, "", nil, 4), remote(10, md5Whole, "", nil, 0), Unknown},
		{"same multipart ETag", remote(10, md5Parts4, "", nil, 0), remote(10, md5Parts4, "", nil, 0), Same},
		{"SSE-KMS source, no checksum", remote(10, md5Whole, kms, nil, 0), remote(10, md5Whole, "", nil, 0), Unknown},
		{"SSE-KMS destination, no checksum", remote(10, md5Whole, "", nil, 0), remote(10, md5Whole, kms, nil, 0), Unknown},
		{"composite checksums, other part counts, ETags decide", remote(10, md5Whole, "", sums("CRC32", "x-2"), 5), remote(10, md5Whole, "", sums("CRC32", "y-3"), 4), Same},
		// An object uploaded in parts with a composite CRC32 against one with a full-object CRC64NVME.
		{"composite against full, same part size", remote(10, md5Parts4, "", sums("CRC32", "x-3"), 4), remote(10, md5Parts4, "", sums("CRC64NVME", "y"), 4), Same},
		{"composite against full, same part size, differ", remote(10, md5Parts4, "", sums("CRC32", "x-3"), 4), remote(10, "00000000000000000000000000000000-3", "", sums("CRC64NVME", "y"), 4), Differs},
		{"composite against full, other part sizes", remote(10, md5Parts4, "", sums("CRC32", "x-3"), 4), remote(10, "00000000000000000000000000000000-2", "", sums("CRC64NVME", "y"), 5), Unknown},
		{"composite against full, SSE-KMS", remote(10, "a-3", kms, sums("CRC32", "x-3"), 4), remote(10, "b-3", kms, sums("CRC64NVME", "y"), 4), Unknown},
	}
	for _, tt := range tests {
		if got, why := objectVsObject(tt.src, tt.dst); got != tt.want {
			t.Errorf("%s: %v (%q), want %v", tt.name, got, why, tt.want)
		}
	}
}

// fakeHeader answers HeadObject from a fixed response, and records each request.
type fakeHeader struct {
	mu    sync.Mutex
	whole *s3.HeadObjectOutput
	part  *s3.HeadObjectOutput
	err   error
	reqs  []*s3.HeadObjectInput
}

func (f *fakeHeader) HeadObject(_ context.Context, in *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, in)
	if f.err != nil {
		return nil, f.err
	}
	if in.PartNumber != nil {
		return f.part, nil
	}
	return f.whole, nil
}

func TestHeadRemote(t *testing.T) {
	f := &fakeHeader{
		whole: &s3.HeadObjectOutput{ContentLength: aws.Int64(10), ETag: aws.String(`"` + md5Parts4 + `"`),
			ServerSideEncryption: types.ServerSideEncryptionAwsKms, ChecksumCRC32: aws.String(crc32Parts4)},
		part: &s3.HeadObjectOutput{ContentLength: aws.Int64(4), PartsCount: aws.Int32(3)},
	}
	r, err := headRemote(context.Background(), f, "b", "k")
	if err != nil {
		t.Fatal(err)
	}
	if r.size != 10 || r.etag != md5Parts4 || !strings.Contains(r.why, "SSE-KMS") || r.sums["CRC32"] != crc32Parts4 || len(r.sums) != 1 {
		t.Errorf("headRemote = %+v", r)
	}
	if f.reqs[0].ChecksumMode != types.ChecksumModeEnabled {
		t.Errorf("HeadObject without ChecksumMode ENABLED: %+v", f.reqs[0])
	}
	for range 2 { // read once
		if p, err := r.firstPart(); p != 4 || err != nil {
			t.Errorf("firstPart = %d, %v; want 4", p, err)
		}
	}
	if len(f.reqs) != 2 || aws.ToInt32(f.reqs[1].PartNumber) != 1 || aws.ToString(f.reqs[1].IfMatch) != `"`+md5Parts4+`"` {
		t.Errorf("requests %+v, want one more for part 1 of the version headed", f.reqs)
	}

	f.part = &s3.HeadObjectOutput{ContentLength: aws.Int64(10)} // a server that ignores PartNumber
	r, _ = headRemote(context.Background(), f, "b", "k")
	if _, err := r.firstPart(); err == nil {
		t.Error("firstPart without PartsCount: no error")
	}

	f.whole = &s3.HeadObjectOutput{ContentLength: aws.Int64(1), ETag: aws.String(`"e"`), SSECustomerAlgorithm: aws.String("AES256")}
	if r, _ = headRemote(context.Background(), f, "b", "k"); !strings.Contains(r.why, "SSE-C") {
		t.Errorf("SSE-C object: why %q", r.why)
	}
}
