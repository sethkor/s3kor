package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"hash/crc64"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/minio/crc64nvme"
)

var goCRC64Table = crc64.MakeTable(0x9a6c9329ac4bc9b5)

// goCRC64NVME is data's CRC64NVME by Go's own hash/crc64, to check the one sent (partCRC64NVME) against.
func goCRC64NVME(data []byte) uint64 { return crc64.Checksum(data, goCRC64Table) }

// base64CRC64 is sum as S3's headers give it.
func base64CRC64(sum uint64) string {
	return base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint64(nil, sum))
}

// partsStub answers uploads in parts, giving each part back the checksum it was sent with and each part copied a
// CRC64NVME one, as S3 does, and notes the checksum each request of an upload in parts asks for. A part's CRC64NVME is
// checked against its body, as S3 does. Anything else goes to other.
type partsStub struct {
	other func(*http.Request) (*http.Response, error)
	mu    sync.Mutex
	asked []string
}

func (s *partsStub) Do(r *http.Request) (*http.Response, error) {
	q := r.URL.Query()
	part, copied := q.Has("partNumber"), r.Header.Get("X-Amz-Copy-Source") != ""
	end := r.Method == http.MethodPost && q.Has("uploadId")
	if !q.Has("uploads") && !part && !end {
		return s.other(r)
	}
	var body []byte
	if r.Body != nil {
		var err error
		if body, err = io.ReadAll(r.Body); err != nil {
			return nil, err
		}
	}
	trailer := strings.ToLower(r.Header.Get("X-Amz-Trailer"))
	var note string
	var resp *http.Response
	switch {
	case q.Has("uploads"):
		note = "create " + r.Header.Get("X-Amz-Checksum-Algorithm") + " " + r.Header.Get("X-Amz-Checksum-Type")
		resp = okResponse(`<InitiateMultipartUploadResult><UploadId>up</UploadId></InitiateMultipartUploadResult>`)
	case part && copied:
		note = "copied part"
		resp = okResponse(`<CopyPartResult><ETag>"e"</ETag><ChecksumCRC64NVME>AAAAAAAAAAA=</ChecksumCRC64NVME></CopyPartResult>`)
	case part:
		note = "part " + trailer
		resp = okResponse("")
		resp.Header.Set("ETag", `"e"`)
		const crc64Header = "x-amz-checksum-crc64nvme"
		if sum := r.Header.Get(crc64Header); sum != "" {
			note = "part, sum in the header " + crc64Header
			if want := base64CRC64(goCRC64NVME(body)); sum != want || trailer != "" {
				note += fmt.Sprintf(" %s of a body whose own is %s, trailer %q", sum, want, trailer)
			}
			if payload := r.Header.Get("X-Amz-Content-Sha256"); payload != "UNSIGNED-PAYLOAD" { // hashing it costs more
				note += ", signed with its body's hash " + payload
			}
			resp.Header.Set(crc64Header, sum)
		} else if trailer == "x-amz-checksum-crc32" {
			resp.Header.Set(trailer, "AAAAAA==")
		}
	default:
		note = fmt.Sprintf("complete %s: %d CRC64NVME, %d CRC32", r.Header.Get("X-Amz-Checksum-Type"),
			bytes.Count(body, []byte("<ChecksumCRC64NVME>")), bytes.Count(body, []byte("<ChecksumCRC32>")))
		resp = okResponse(`<CompleteMultipartUploadResult><ETag>"e-2"</ETag></CompleteMultipartUploadResult>`)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked = append(s.asked, note)
	return resp, nil
}

// https://github.com/sethkor/s3kor/issues/368: on AWS, every way of writing an object in parts asks for a full-object
// CRC64NVME checksum, on each request that has to agree on it. A custom endpoint, a directory bucket and
// AWS_REQUEST_CHECKSUM_CALCULATION=when_required get what they did before.
func TestMultipartChecksums(t *testing.T) {
	const size = transferPartSize + 1 // two parts
	src := t.TempDir()
	sparseFiles(t, src, map[string]int64{"big.bin": size})

	// Worked out by s3kor and sent before the body (partCRC64NVME), not by the SDK after it.
	const partSum = "part, sum in the header x-amz-checksum-crc64nvme"
	full := []string{"complete FULL_OBJECT: 2 CRC64NVME, 0 CRC32", "create CRC64NVME FULL_OBJECT",
		partSum, partSum}
	// The transfer manager's: it completes an upload without its parts' CRC64NVME (fullChecksumClient).
	fullManager := slices.Concat([]string{"complete FULL_OBJECT: 0 CRC64NVME, 0 CRC32"}, full[1:])
	crc32 := []string{"complete : 0 CRC64NVME, 2 CRC32", "create CRC32 ", "part x-amz-checksum-crc32", "part x-amz-checksum-crc32"}
	none := []string{"complete : 0 CRC64NVME, 0 CRC32", "create  ", "part ", "part "}
	const copySize = MaxCopyPartSize + 1
	copied := slices.Repeat([]string{"copied part"}, int(copyParts(copySize, DefaultCopyPartSize)))
	fullCopy := slices.Concat([]string{fmt.Sprintf("complete FULL_OBJECT: %d CRC64NVME, 0 CRC32", len(copied))}, copied,
		[]string{"create CRC64NVME FULL_OBJECT"})
	plainCopy := slices.Concat([]string{"complete : 0 CRC64NVME, 0 CRC32"}, copied, []string{"create  "})

	for _, store := range []struct {
		name, bucket, endpoint string
		calculation            aws.RequestChecksumCalculation
		managed, sent, copied  []string // by the transfer manager, by --dest-profile, by S3
	}{
		{"AWS", "dest", "", aws.RequestChecksumCalculationWhenSupported, fullManager, full, fullCopy},
		{"when_required", "dest", "", aws.RequestChecksumCalculationWhenRequired, none, none, plainCopy},
		{"custom endpoint", "dest", "https://store.example", aws.RequestChecksumCalculationWhenSupported, crc32, crc32, plainCopy},
		{"directory bucket", testDirectoryBucket, "", aws.RequestChecksumCalculationWhenSupported, crc32, crc32, plainCopy},
	} {
		for _, path := range []struct {
			name, source string
			size         int64 // the source object's
			serverSide   bool
			want         []string
		}{
			{"upload", src, 0, true, store.managed},
			{"stdin", "-", 0, true, store.managed},
			{"--dest-profile", "s3://src/p/", size, false, store.sent},
			{"server-side copy", "s3://src/p/", copySize, true, store.copied},
		} {
			t.Run(store.name+" "+path.name, func(t *testing.T) {
				rest := newDirectoryStub()
				source := remoteCopyStub(map[string]int64{"p/big": path.size}, rest.Do)
				stub := &partsStub{other: func(r *http.Request) (*http.Response, error) {
					if r.URL.Query().Has("session") { // a directory bucket's CreateSession
						return rest.Do(r)
					}
					if store.endpoint != "" { // path-style: remoteCopyStub wants the key alone
						r = r.Clone(r.Context())
						_, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
						r.URL.Path = "/" + key
					}
					return source(r)
				}}
				sess := offlineSessionWith(t, stub)
				sess.cfg.RequestChecksumCalculation = store.calculation
				if store.endpoint != "" {
					sess.endpoint = aws.String(store.endpoint)
				}
				streams := path.source == stdio
				opts := []copierOption{withTransferSizes(transferSizes{part: transferPartSize})}
				if streams {
					opts = append(opts, withStreams())
				}
				cp, err := NewBucketCopier(false, path.source, "s3://"+store.bucket+"/d/big", 4, nil, sess,
					defaultUploadTemplate(), "", !streams, false, opts...)
				if err != nil {
					t.Fatal(err)
				}
				cp.serverSide = path.serverSide // false: as --dest-profile sets it
				if streams {
					cp.stdin = bytes.NewReader(make([]byte, size))
				}
				waitOrFail(t, func() { err = cp.copy() })
				if err != nil {
					t.Fatal(err)
				}
				slices.Sort(stub.asked)
				if !slices.Equal(stub.asked, path.want) {
					t.Errorf("asked for %q, want %q", stub.asked, path.want)
				}
			})
		}
	}
}

// A file in one part keeps the SDK's CRC32, which is of the whole object already.
func TestOnePartChecksum(t *testing.T) {
	src := t.TempDir()
	sparseFiles(t, src, map[string]int64{"small.bin": 10})
	stub := newDirectoryStub()
	cp, err := NewBucketCopier(false, src, "s3://dest/d", 4, nil, offlineSessionWith(t, stub), defaultUploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, func() { err = cp.copy() })
	if err != nil {
		t.Fatal(err)
	}
	if len(stub.writes) != 1 {
		t.Fatalf("%d writes, want 1", len(stub.writes))
	}
	for key, h := range stub.writes {
		if got := strings.ToLower(h.Get("X-Amz-Trailer")); got != "x-amz-checksum-crc32" {
			t.Errorf("%s: trailer %q, want x-amz-checksum-crc32", key, got)
		}
	}
}

// The checksum sent with a part agrees with CRC-64/NVME's published check value, and with Go's own hash/crc64 for every
// length and alignment about the sizes at which the assembly changes its method (128 and 1,024 bytes), for whole parts,
// and for data written in pieces.
func TestCRC64NVME(t *testing.T) {
	if got := crc64nvme.Checksum([]byte("123456789")); got != 0xae8b14860a799888 {
		t.Errorf("the check value is %#x, want 0xae8b14860a799888", got)
	}
	data := make([]byte, transferPartSize+64)
	random := rand.NewChaCha8([32]byte{})
	_, _ = random.Read(data)
	same := func(p []byte, from int) {
		t.Helper()
		if got, want := crc64nvme.Checksum(p), goCRC64NVME(p); got != want {
			t.Fatalf("%d bytes from %d: %#x, want %#x", len(p), from, got, want)
		}
	}
	for from := range 17 {
		for size := range 1300 {
			same(data[from:from+size], from)
		}
		same(data[from:from+(64<<10+1)], from)
	}
	for _, from := range []int{0, 1, 15} {
		same(data[from:from+transferPartSize], from)
	}
	for _, piece := range []int{1, 127, 1023, 32 << 10} {
		sum := crc64nvme.New()
		for p := range slices.Chunk(data[:100<<10], piece) {
			_, _ = sum.Write(p)
		}
		if got, want := sum.Sum64(), goCRC64NVME(data[:100<<10]); got != want {
			t.Errorf("in pieces of %d: %#x, want %#x", piece, got, want)
		}
	}
}

// partCRC64NVME sums what is left to send of a body and leaves it where it was, and leaves a body that isn't an
// io.ReadSeeker to the SDK.
func TestPartCRC64NVME(t *testing.T) {
	data := []byte("skipped, then the part")
	body := bytes.NewReader(data)
	if _, err := body.Seek(9, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	in := &s3.UploadPartInput{Body: body}
	if err := partCRC64NVME(in); err != nil {
		t.Fatal(err)
	}
	if got, want := aws.ToString(in.ChecksumCRC64NVME), base64CRC64(goCRC64NVME(data[9:])); got != want {
		t.Errorf("checksum %q, want %q", got, want)
	}
	if left, err := io.ReadAll(body); err != nil || !bytes.Equal(left, data[9:]) {
		t.Errorf("left to send: %q, %v; want %q", left, err, data[9:])
	}

	in = &s3.UploadPartInput{Body: io.MultiReader(bytes.NewReader(data))}
	if err := partCRC64NVME(in); err != nil {
		t.Fatal(err)
	}
	if in.ChecksumCRC64NVME != nil || in.ChecksumAlgorithm != types.ChecksumAlgorithmCrc64nvme {
		t.Errorf("not an io.ReadSeeker: checksum %q, algorithm %q; want none, for the SDK to work out as CRC64NVME",
			aws.ToString(in.ChecksumCRC64NVME), in.ChecksumAlgorithm)
	}
}
