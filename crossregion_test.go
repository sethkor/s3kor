package main

import (
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// regionStub serves two buckets in different Regions for an S3 to S3 copy or sync with --detect-region: each answers
// GetBucketLocation with its own Region, and every other request is recorded with the Region it was signed for, so a
// test can check that each bucket's requests went through that bucket's client. The session is in us-east-1, the
// buckets elsewhere, so a request sent through the session's client, or the other bucket's, shows.
type regionStub struct {
	regions map[string]string // bucket to Region
	objects map[string][]stubSized
	mu      sync.Mutex
	reqs    []regionRequest
}

// stubSized is one key a regionStub lists, with its size and LastModified.
type stubSized struct {
	key      string
	size     int64
	modified string
}

// regionRequest is one request a regionStub answered, other than GetBucketLocation.
type regionRequest struct {
	op, bucket, region string
}

var sigV4Region = regexp.MustCompile(`Credential=[^/]+/[^/]+/([^/]+)/s3/`)

func (s *regionStub) client() httpClientFunc {
	return func(r *http.Request) (*http.Response, error) {
		bucket, _, _ := strings.Cut(r.URL.Host, ".")
		q := r.URL.Query()
		if q.Has("location") {
			return okResponse(fmt.Sprintf(`<LocationConstraint>%s</LocationConstraint>`, s.regions[bucket])), nil
		}
		region := ""
		if m := sigV4Region.FindStringSubmatch(r.Header.Get("Authorization")); m != nil {
			region = m[1]
		}
		var op string
		var resp *http.Response
		switch {
		case q.Get("list-type") == "2":
			op = "ListObjectsV2"
			var b strings.Builder
			fmt.Fprintf(&b, `<ListBucketResult><Name>%s</Name><IsTruncated>false</IsTruncated>`, bucket)
			for _, o := range s.objects[bucket] {
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>%s</LastModified><ETag>"e"</ETag><Size>%d</Size></Contents>`,
					o.key, o.modified, o.size)
			}
			fmt.Fprintf(&b, "<KeyCount>%d</KeyCount></ListBucketResult>", len(s.objects[bucket]))
			resp = okResponse(b.String())
		case r.Method == http.MethodHead:
			op = "HeadObject"
			key := strings.TrimPrefix(r.URL.Path, "/")
			i := slices.IndexFunc(s.objects[bucket], func(o stubSized) bool { return o.key == key })
			if i < 0 { // still recorded below, so a HEAD of a missing key is checked for its Region too
				resp = &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}
				break
			}
			resp = okResponse("")
			resp.Header.Set("Content-Length", strconv.FormatInt(s.objects[bucket][i].size, 10))
			resp.Header.Set("ETag", `"e"`)
			resp.Header.Set("X-Amz-Tagging-Count", "1")
		case r.Method == http.MethodGet && q.Has("tagging"):
			op = "GetObjectTagging"
			resp = okResponse(`<Tagging><TagSet><Tag><Key>team</Key><Value>x</Value></Tag></TagSet></Tagging>`)
		case r.Method == http.MethodPost && q.Has("uploads"):
			op = "CreateMultipartUpload"
			resp = okResponse(`<InitiateMultipartUploadResult><UploadId>u</UploadId></InitiateMultipartUploadResult>`)
		case r.Method == http.MethodPut && q.Has("partNumber") && r.Header.Get("X-Amz-Copy-Source") != "":
			op = "UploadPartCopy"
			resp = okResponse(`<CopyPartResult><ETag>"p"</ETag></CopyPartResult>`)
		case r.Method == http.MethodPost && q.Has("uploadId"):
			op = "CompleteMultipartUpload"
			resp = okResponse(`<CompleteMultipartUploadResult><ETag>"c"</ETag></CompleteMultipartUploadResult>`)
		case r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "":
			op = "CopyObject"
			resp = okResponse(`<CopyObjectResult><ETag>"e"</ETag></CopyObjectResult>`)
		default:
			return nil, fmt.Errorf("unexpected %s %s", r.Method, r.URL)
		}
		if r.Body != nil {
			_, _ = io.Copy(io.Discard, r.Body)
		}
		s.mu.Lock()
		s.reqs = append(s.reqs, regionRequest{op, bucket, region})
		s.mu.Unlock()
		resp.Request = r
		return resp, nil
	}
}

// check fails unless every request went to its bucket's Region, and the requests made include each of want, an
// operation on a bucket ("CopyObject dst").
func (s *regionStub) check(t *testing.T, want ...string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[string]bool{}
	for _, r := range s.reqs {
		seen[r.op+" "+r.bucket] = true
		if r.region != s.regions[r.bucket] {
			t.Errorf("%s on %s signed for %q, want the bucket's Region %q", r.op, r.bucket, r.region, s.regions[r.bucket])
		}
	}
	for _, w := range want {
		if !seen[w] {
			t.Errorf("no %s; requests %v", w, s.reqs)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/196: an S3 to S3 copy across Regions sends every request about the
// destination (CopyObject, a multipart copy's upload and parts, sync's listing of it) through the destination
// bucket's client, in its Region, and only the source's listing, HEAD and tagging read through the source's. The
// copier and syncer are built with detectRegion set, as by --detect-region, so each client's Region comes from its
// bucket's GetBucketLocation, and NewBucketCopier's and NewSync's wiring is covered too.
// The emulators have one Region, so without this only the real-S3 tests would catch the two clients swapped.
func TestCopyAcrossRegions(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	regions := map[string]string{"src": "ap-southeast-2", "dst": "us-west-2"}
	source := []stubSized{
		{"p/small", 1, old},
		{"p/big", MaxCopyPartSize + 1, old}, // over CopyObject's limit: a multipart copy
	}

	t.Run("cp", func(t *testing.T) {
		stub := &regionStub{regions: regions, objects: map[string][]stubSized{"src": source}}
		rec := &recordingReporter{}
		cp, err := NewBucketCopier(true, "s3://src/p/", "s3://dst/out/", 4, rec, offlineSessionWith(t, stub.client()),
			uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		if got := cp.svc.Options().Region; got != regions["src"] {
			t.Errorf("source client in %q, want %q", got, regions["src"])
		}
		if got := cp.destSvc.Options().Region; got != regions["dst"] {
			t.Errorf("destination client in %q, want %q", got, regions["dst"])
		}
		waitOrFail(t, func() { err = cp.copy() })
		if err != nil {
			t.Fatal(err)
		}
		rec.check(t)
		stub.check(t, "ListObjectsV2 src", "CopyObject dst", "HeadObject src", "GetObjectTagging src",
			"CreateMultipartUpload dst", "UploadPartCopy dst", "CompleteMultipartUpload dst")
	})

	// sync lists and compares the destination in its own Region: p/small is up to date there, p/big isn't.
	t.Run("sync", func(t *testing.T) {
		stub := &regionStub{regions: regions, objects: map[string][]stubSized{
			"src": source,
			"dst": {{"out/small", 1, newer}},
		}}
		rec := &recordingReporter{}
		sy, err := NewSync(true, "s3://src/p/", "s3://dst/out/", 4, rec, offlineSessionWith(t, stub.client()),
			uploadTemplate(), "", false)
		if err != nil {
			t.Fatal(err)
		}
		waitOrFail(t, func() { err = sy.sync() })
		if err != nil {
			t.Fatal(err)
		}
		rec.check(t)
		stub.check(t, "ListObjectsV2 src", "ListObjectsV2 dst", "HeadObject src", "GetObjectTagging src",
			"CreateMultipartUpload dst", "UploadPartCopy dst", "CompleteMultipartUpload dst")
		stub.mu.Lock()
		defer stub.mu.Unlock()
		for _, r := range stub.reqs {
			if r.op == "CopyObject" {
				t.Errorf("sync copied p/small, which is up to date in the destination")
			}
		}
	})
}
