package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// partsStub answers uploads in parts, giving each part back the checksum it was sent with and each part copied a
// CRC64NVME one, as S3 does, and notes the checksum each request of an upload in parts asks for. Anything else goes to
// other.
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
		switch trailer {
		case "x-amz-checksum-crc64nvme":
			resp.Header.Set(trailer, "AAAAAAAAAAA=")
		case "x-amz-checksum-crc32":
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

	full := []string{"complete FULL_OBJECT: 2 CRC64NVME, 0 CRC32", "create CRC64NVME FULL_OBJECT",
		"part x-amz-checksum-crc64nvme", "part x-amz-checksum-crc64nvme"}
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
