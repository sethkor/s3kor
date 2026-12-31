package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func init() {
	wantFlags["rb"] = []string{"quiet q false", "force  false", "concurrent c 30", "parallel-listing  true"}
}

// fakeS3 answers an S3 client's requests in a unit test: it is given each request and returns the status, headers
// and body to answer with. calls records each request as "METHOD /path?query". Requests may come from several
// goroutines at once (rb --force lists the multipart uploads while it deletes); read calls once they are done.
type fakeS3 struct {
	answer func(r *http.Request) (int, http.Header, string)
	mu     sync.Mutex
	calls  []string
}

func (f *fakeS3) Do(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	f.calls = append(f.calls, r.Method+" "+r.URL.EscapedPath()+"?"+r.URL.RawQuery)
	f.mu.Unlock()
	status, header, body := f.answer(r)
	if header == nil {
		header = http.Header{}
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)), Request: r}, nil
}

// s3Error is the body of an S3 error response.
func s3Error(code string) string {
	return `<?xml version="1.0" encoding="UTF-8"?><Error><Code>` + code + `</Code><Message>test</Message></Error>`
}

func TestSplitS3URI(t *testing.T) {
	for _, tc := range []struct {
		uri, bucket, key string
		ok               bool
	}{
		{"s3://b", "b", "", true},
		{"s3://b/", "b", "", true},
		{"S3://b/k", "b", "k", true},
		{"s3://b/dir/k?x#y%20", "b", "dir/k?x#y%20", true}, // taken as is, not as a URL's query or fragment
		{"s3://", "", "", false},
		{"s3:///k", "", "", false},
		{"b/k", "", "", false},
		{"/tmp/b", "", "", false},
		{"s3://prod?x", "", "", false}, // url.Parse would read the bucket as prod
		{"s3://prod#x/k", "", "", false},
		{"s3://user@prod/", "", "", false},
		{"s3://prod:80/k", "", "", false},
		{"s3://my_Old.bucket-1/k", "my_Old.bucket-1", "k", true},
	} {
		bucket, key, err := splitS3URI(tc.uri)
		if (err == nil) != tc.ok || bucket != tc.bucket || key != tc.key {
			t.Errorf("splitS3URI(%q) = %q, %q, %v; want %q, %q, ok %v", tc.uri, bucket, key, err, tc.bucket, tc.key, tc.ok)
		}
	}
	if _, err := bucketOnly("s3://b/k"); err == nil {
		t.Error("bucketOnly(s3://b/k): want an error, a key was given")
	}
	if _, _, err := objectURI("s3://b/"); err == nil {
		t.Error("objectURI(s3://b/): want an error, no key was given")
	}
}

func TestCreateBucketInput(t *testing.T) {
	for region, want := range map[string]string{
		"":                   "",
		"us-east-1":          "",
		customEndpointRegion: "",
		"ap-southeast-2":     "ap-southeast-2",
	} {
		in := createBucketInput("b", region)
		got := ""
		if in.CreateBucketConfiguration != nil {
			got = string(in.CreateBucketConfiguration.LocationConstraint)
		}
		if got != want || aws.ToString(in.Bucket) != "b" {
			t.Errorf("region %q: location constraint %q, want %q", region, got, want)
		}
	}
}

func TestMakeBucket(t *testing.T) {
	fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 200, nil, "" }}
	sess := offlineSessionWith(t, fake)
	sess.cfg.Region = "ap-southeast-2"
	var out bytes.Buffer
	if err := makeBucket(sess, "s3://new-bucket", &out); err != nil {
		t.Fatal(err)
	}
	if out.String() != "make_bucket: new-bucket\n" {
		t.Errorf("printed %q", out.String())
	}
	if len(fake.calls) != 1 || !strings.HasPrefix(fake.calls[0], "PUT ") {
		t.Errorf("requests %q, want one PUT", fake.calls)
	}

	err := makeBucket(sess, "s3://new-bucket/key", &out)
	if exitCode(err) != exitUsage {
		t.Errorf("an object URI: %v, want a usage error", err)
	}

	sess.cfg.Region = ""
	calls := len(fake.calls)
	if err = makeBucket(sess, "s3://new-bucket", &out); exitCode(err) != exitUsage || !strings.Contains(err.Error(), "--region") {
		t.Errorf("no region: %v, want a usage error naming --region", err)
	}
	if len(fake.calls) != calls {
		t.Errorf("no region: sent %q", fake.calls[calls:])
	}
}

func TestRemoveBucket(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 204, nil, "" }}
		var out bytes.Buffer
		if err := removeBucket(offlineSessionWith(t, fake), false, "s3://b/", false, 4, true, nil, &out); err != nil {
			t.Fatal(err)
		}
		if out.String() != "remove_bucket: b\n" || len(fake.calls) != 1 || !strings.HasPrefix(fake.calls[0], "DELETE /") {
			t.Errorf("printed %q, requests %q; want remove_bucket and one DELETE", out.String(), fake.calls)
		}
	})

	t.Run("not empty, without --force", func(t *testing.T) {
		fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 409, nil, s3Error("BucketNotEmpty") }}
		var out bytes.Buffer
		err := removeBucket(offlineSessionWith(t, fake), false, "s3://b", false, 4, true, nil, &out)
		if err == nil || !strings.Contains(err.Error(), "BucketNotEmpty") || exitCode(err) != exitFailed {
			t.Errorf("error %v, want BucketNotEmpty, exit 1", err)
		}
		if out.Len() != 0 {
			t.Errorf("printed %q, want nothing", out.String())
		}
	})

	t.Run("--force with a bucket name url.Parse would read as another: nothing sent", func(t *testing.T) {
		for _, uri := range []string{"s3://prod?x", "s3://prod#x", "s3://user@prod"} {
			fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 200, nil, "" }}
			err := removeBucket(offlineSessionWith(t, fake), false, uri, true, 4, true, nil, io.Discard)
			if exitCode(err) != exitUsage || len(fake.calls) != 0 {
				t.Errorf("rb --force %s: %v, requests %q; want a usage error and none sent", uri, err, fake.calls)
			}
		}
	})

	t.Run("--force, listing fails: the bucket is kept", func(t *testing.T) {
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			switch {
			case r.URL.Query().Has("versioning"):
				return 200, nil, `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`
			case r.URL.Query().Has("uploads"):
				return 200, nil, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>`
			case r.URL.Query().Has("versions"):
				return 403, nil, s3Error("AccessDenied")
			}
			return 204, nil, ""
		}}
		var out bytes.Buffer
		err := removeBucket(offlineSessionWith(t, fake), false, "s3://b", true, 4, true, nil, &out)
		if err == nil || !strings.Contains(err.Error(), "AccessDenied") || !strings.Contains(err.Error(), "not removed") {
			t.Errorf("error %v, want AccessDenied and not removed", err)
		}
		for _, c := range fake.calls {
			if strings.HasPrefix(c, "DELETE ") {
				t.Errorf("deleted the bucket after the emptying failed: %q", fake.calls)
			}
		}
	})

	t.Run("--force on a never-versioned bucket lists objects, not versions", func(t *testing.T) {
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			q := r.URL.Query()
			switch {
			case q.Has("versioning"):
				return 200, nil, `<VersioningConfiguration></VersioningConfiguration>`
			case q.Has("uploads"):
				return 200, nil, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>`
			case q.Get("list-type") == "2":
				return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated>` +
					`<Contents><Key>a</Key><Size>1</Size></Contents></ListBucketResult>`
			case q.Has("delete"):
				return 200, nil, `<DeleteResult></DeleteResult>`
			case q.Has("versions"):
				t.Error("listed versions of a never-versioned bucket")
				return 403, nil, s3Error("AccessDenied")
			}
			return 204, nil, ""
		}}
		var out bytes.Buffer
		if err := removeBucket(offlineSessionWith(t, fake), false, "s3://b", true, 4, true, nil, &out); err != nil {
			t.Fatal(err)
		}
		var deletes, bucketDeletes int
		for _, c := range fake.calls {
			if strings.HasPrefix(c, "POST ") && strings.Contains(c, "delete") {
				deletes++
			}
			// The bucket itself: "DELETE /?" virtual-hosted, "DELETE /b?" path-style (the SDK's choice for a
			// bucket name as short as b).
			if c == "DELETE /?" || c == "DELETE /b?" {
				bucketDeletes++
			}
		}
		if deletes != 1 || bucketDeletes != 1 || out.String() != "remove_bucket: b\n" {
			t.Errorf("requests %q, printed %q; want one DeleteObjects, then the bucket deleted", fake.calls, out.String())
		}
	})

	// https://github.com/sethkor/s3kor/issues/147: under --detect-region, rb --force asks for the bucket's region
	// once, and empties and removes it through that one client.
	t.Run("--force --detect-region looks the region up once", func(t *testing.T) {
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			q := r.URL.Query()
			switch {
			case q.Has("location"):
				return 200, nil, `<LocationConstraint>ap-southeast-2</LocationConstraint>`
			case q.Has("versioning"):
				return 200, nil, `<VersioningConfiguration></VersioningConfiguration>`
			case q.Has("uploads"):
				return 200, nil, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>`
			case q.Get("list-type") == "2":
				return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`
			}
			return 204, nil, ""
		}}
		if err := removeBucket(offlineSessionWith(t, fake), true, "s3://b", true, 4, true, nil, io.Discard); err != nil {
			t.Fatal(err)
		}
		lookups := 0
		for _, c := range fake.calls {
			if strings.Contains(c, "location") {
				lookups++
			}
		}
		if lookups != 1 {
			t.Errorf("%d GetBucketLocation calls, want 1: %q", lookups, fake.calls)
		}
	})
}

func TestPresignURL(t *testing.T) {
	svc := offlineSession(t).s3Client()
	for _, put := range []bool{false, true} {
		u, err := presignURL(context.Background(), svc, "b", "dir/a b.txt", put, 600)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := url.Parse(u)
		if err != nil {
			t.Fatal(err)
		}
		q := parsed.Query()
		if q.Get("X-Amz-Expires") != "600" || q.Get("X-Amz-Signature") == "" || !strings.HasSuffix(parsed.EscapedPath(), "/dir/a%20b.txt") {
			t.Errorf("put %v: %s, want the key, X-Amz-Expires=600 and a signature", put, u)
		}
		for name := range q {
			if strings.HasPrefix(strings.ToLower(name), "x-amz-checksum") || strings.EqualFold(name, "x-amz-sdk-checksum-algorithm") {
				t.Errorf("put %v: %s signs a checksum (%s): an upload through it would fail", put, u, name)
			}
		}
	}
	for _, expires := range []int64{0, -1, maxPresignExpiry + 1} {
		if _, err := presignURL(context.Background(), svc, "b", "k", false, expires); exitCode(err) != exitUsage {
			t.Errorf("--expires-in %d: %v, want a usage error", expires, err)
		}
	}
	if _, err := presignURL(context.Background(), svc, "b", "k", false, maxPresignExpiry); err != nil {
		t.Errorf("--expires-in %d (7 days): %v", maxPresignExpiry, err)
	}
}

func TestNewHeadOutput(t *testing.T) {
	modified := time.Date(2026, 5, 1, 12, 30, 0, 0, time.FixedZone("AEST", 10*3600))
	out := newHeadOutput(&s3.HeadObjectOutput{
		ContentLength: aws.Int64(42),
		ETag:          aws.String(`"abc"`),
		LastModified:  &modified,
		Metadata:      map[string]string{"owner": "me"},
		ChecksumCRC32: aws.String("AAAAAA=="),
	}, nil)
	body, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"LastModified":"2026-05-01T02:30:00+00:00","ContentLength":42,"ChecksumCRC32":"AAAAAA==","ETag":"\"abc\"",` +
		`"Metadata":{"owner":"me"},"StorageClass":"STANDARD","TagSet":[]}`
	if string(body) != want {
		t.Errorf("got  %s\nwant %s", body, want)
	}

	out = newHeadOutput(&s3.HeadObjectOutput{StorageClass: types.StorageClassGlacier, VersionId: aws.String("v1")},
		[]types.Tag{{Key: aws.String("k"), Value: aws.String("v")}})
	if out.StorageClass != "GLACIER" || out.VersionId != "v1" || len(out.TagSet) != 1 || out.TagSet[0] != (headTag{"k", "v"}) {
		t.Errorf("got %+v", out)
	}
}

func TestHeadObject(t *testing.T) {
	answer := func(tagStatus int) func(r *http.Request) (int, http.Header, string) {
		return func(r *http.Request) (int, http.Header, string) {
			if r.URL.Query().Has("tagging") {
				if tagStatus != 200 {
					return tagStatus, nil, s3Error("AccessDenied")
				}
				return 200, nil, `<Tagging><TagSet><Tag><Key>team</Key><Value>data</Value></Tag></TagSet></Tagging>`
			}
			if r.Header.Get("x-amz-checksum-mode") != "ENABLED" {
				t.Errorf("HeadObject without x-amz-checksum-mode: ENABLED")
			}
			if got := r.URL.Query().Get("versionId"); got != "v2" {
				t.Errorf("HeadObject versionId %q, want v2", got)
			}
			return 200, http.Header{"Content-Length": {"7"}, "Etag": {`"e"`}, "X-Amz-Version-Id": {"v2"}}, ""
		}
	}

	var out bytes.Buffer
	fake := &fakeS3{answer: answer(200)}
	if err := headObject(offlineSessionWith(t, fake), false, "s3://b/k", "v2", &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	var got headOutput
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("%v: %s", err, out.String())
	}
	if got.ContentLength != 7 || got.ETag != `"e"` || got.VersionId != "v2" || len(got.TagSet) != 1 || got.TagSet[0].Key != "team" {
		t.Errorf("got %+v", got)
	}
	if !strings.Contains(out.String(), "\n    \"ContentLength\": 7,") {
		t.Errorf("want four-space indents, as the aws CLI prints: %s", out.String())
	}

	t.Run("tags refused: printed without them, a warning, exit 0", func(t *testing.T) {
		out.Reset()
		var warn bytes.Buffer
		err := headObject(offlineSessionWith(t, &fakeS3{answer: answer(403)}), false, "s3://b/k", "v2", &out, &warn)
		if err != nil || !strings.Contains(out.String(), `"ContentLength": 7`) || !strings.Contains(out.String(), `"TagSet": []`) {
			t.Errorf("error %v, printed %q; want the head printed with no tags and no error", err, out.String())
		}
		if !strings.Contains(warn.String(), "AccessDenied") {
			t.Errorf("warning %q, want the tagging error", warn.String())
		}
	})

	t.Run("no key", func(t *testing.T) {
		if err := headObject(offlineSession(t), false, "s3://b", "", &out, io.Discard); exitCode(err) != exitUsage {
			t.Errorf("%v, want a usage error", err)
		}
	})
}

func TestDuTotals(t *testing.T) {
	var tot duTotals
	tot.add(1024, "")
	tot.add(512, "STANDARD")
	tot.add(2048, "GLACIER")

	for _, tc := range []struct {
		humanize, byClass bool
		want              string
	}{
		{false, false, "Total Objects: 3\n   Total Size: 3584\n"},
		{true, false, "Total Objects: 3\n   Total Size: 3.5 KiB\n"},
		{false, true, "GLACIER: Objects: 1, Size: 2048\nSTANDARD: Objects: 2, Size: 1536\n" +
			"Total Objects: 3\n   Total Size: 3584\n"},
	} {
		var out bytes.Buffer
		tot.write(&out, tc.humanize, tc.byClass)
		if out.String() != tc.want {
			t.Errorf("humanize %v, byClass %v:\n%s\nwant\n%s", tc.humanize, tc.byClass, out.String(), tc.want)
		}
	}

	var empty duTotals
	var out bytes.Buffer
	empty.write(&out, false, true)
	if out.String() != "Total Objects: 0\n   Total Size: 0\n" {
		t.Errorf("empty: %q", out.String())
	}
}

func TestCountObjects(t *testing.T) {
	t.Run("current objects, two pages", func(t *testing.T) {
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			if r.URL.Query().Get("prefix") != "dir/" {
				t.Errorf("prefix %q, want dir/", r.URL.Query().Get("prefix"))
			}
			if r.URL.Query().Get("continuation-token") == "" {
				return 200, nil, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>n</NextContinuationToken>` +
					`<Contents><Key>dir/a</Key><Size>10</Size><StorageClass>STANDARD</StorageClass></Contents></ListBucketResult>`
			}
			return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated>` +
				`<Contents><Key>dir/b</Key><Size>5</Size><StorageClass>GLACIER</StorageClass></Contents></ListBucketResult>`
		}}
		tot, err := countObjects(context.Background(), offlineSessionWith(t, fake).s3Client(), "b", "dir/", nil, false, listWorkers)
		if err != nil {
			t.Fatal(err)
		}
		if tot.total != (duCount{2, 15}) || tot.byClass["GLACIER"] != (duCount{1, 5}) {
			t.Errorf("got %+v", tot)
		}
	})

	t.Run("all versions: delete markers aren't counted", func(t *testing.T) {
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			if !r.URL.Query().Has("versions") {
				t.Errorf("request %s, want a version listing", r.URL)
			}
			// Versions and delete markers interleaved, in key order, as S3 lists them. aws-sdk-go-v2's service/s3
			// v1.119.0 kept only the versions after the last delete marker (here, it lost a's two).
			return 200, nil, `<ListVersionsResult><IsTruncated>false</IsTruncated>` +
				`<Version><Key>a</Key><VersionId>1</VersionId><Size>3</Size></Version>` +
				`<Version><Key>a</Key><VersionId>2</VersionId><Size>4</Size></Version>` +
				`<DeleteMarker><Key>b</Key><VersionId>3</VersionId></DeleteMarker>` +
				`<Version><Key>b</Key><VersionId>4</VersionId><Size>5</Size></Version></ListVersionsResult>`
		}}
		tot, err := countObjects(context.Background(), offlineSessionWith(t, fake).s3Client(), "b", "", nil, true, listWorkers)
		if err != nil {
			t.Fatal(err)
		}
		if tot.total != (duCount{3, 12}) {
			t.Errorf("got %+v, want 3 versions, 12 bytes", tot.total)
		}
	})

	t.Run("a failed listing prints nothing", func(t *testing.T) {
		fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 404, nil, s3Error("NoSuchBucket") }}
		var out bytes.Buffer
		err := diskUsage(offlineSessionWith(t, fake), false, "s3://b", false, false, false, false, true, &out, nil)
		if err == nil || exitCode(err) != exitFailed || out.Len() != 0 {
			t.Errorf("error %v, printed %q; want exit 1 and nothing printed", err, out.String())
		}
		var se setupError
		if errors.As(err, &se) {
			t.Errorf("a listing failure is no usage error: %v", err)
		}
	})
}

// --request-payer goes into a presigned URL's query string, not a signed header, so the URL alone works on a
// Requester Pays bucket: a header the presigner signed would have to be sent with it.
func TestPresignRequestPayer(t *testing.T) {
	sess := offlineSession(t)
	sess.requestPayer = true
	for _, put := range []bool{false, true} {
		u, err := presignURL(context.Background(), sess.s3Client(), "b", "k", put, 600)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := url.Parse(u)
		if err != nil {
			t.Fatal(err)
		}
		q := parsed.Query()
		if q.Get("x-amz-request-payer") != "requester" || q.Get("X-Amz-SignedHeaders") != "host" {
			t.Errorf("put %v: %s, want x-amz-request-payer=requester in the query and only host signed", put, u)
		}
	}
}

// presign refuses --no-sign-request in presignObject itself, before any request, and prints nothing
// (https://github.com/sethkor/s3kor/issues/147).
func TestPresignSigns(t *testing.T) {
	if err := presignSigns(false); err != nil {
		t.Fatalf("presignSigns(false) = %v, want nil", err)
	}
	fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 200, nil, "" }}
	var out bytes.Buffer
	err := presignObject(offlineSessionWith(t, fake), true, true, "s3://b/k", false, 600, &out, func(string) {})
	var se setupError
	if !errors.As(err, &se) || out.Len() != 0 || len(fake.calls) != 0 {
		t.Fatalf("presign --no-sign-request: %v, printed %q, requests %q; want a setupError, nothing printed or sent",
			err, out.String(), fake.calls)
	}
	out.Reset()
	if err := presignObject(offlineSessionWith(t, fake), false, false, "s3://b/k", false, 600, &out, func(string) {}); err != nil ||
		!strings.HasPrefix(out.String(), "https://") {
		t.Errorf("presign: %v, printed %q; want a URL", err, out.String())
	}
}

// fakeBucket is a bucket of keys (in key order) for listing tests. Its answer is a fakeS3 answer to ListObjectsV2,
// honouring prefix, delimiter, start-after and continuation-token with pages of pageSize entries; its ListObjectsV2 gives the same
// pages without HTTP, for a bucket name the SDK would send elsewhere (a directory bucket's). lists records each listing as "prefix|delimiter|token", with "|after=<key>" added for
// one with a start-after.
type fakeBucket struct {
	keys     []string
	pageSize int
	// serialDelay slows the serial listing: each of its pages after the first (a listing without a delimiter, from a
	// token or a start, of the prefix the first listing without one asked for) waits this long first, so the folders a
	// parallel listing lists alongside it are taken before it reaches them. 0 is 20 ms; below 0, none.
	serialDelay time.Duration
	mu          sync.Mutex
	lists       []string
	serial      string // the prefix of the first listing without a delimiter
	serialSet   bool
	// delimitedTried counts the listings with a delimiter that a wrapper (noDelimiter) refused before they got here.
	delimitedTried int
}

// page is the listing of prefix with delimiter ("" for none) of the keys after startAfter ("" for all), from token (""
// for the first page).
func (b *fakeBucket) page(prefix, delimiter, startAfter, token string) *s3.ListObjectsV2Output {
	l := prefix + "|" + delimiter + "|" + token
	if startAfter != "" {
		l += "|after=" + startAfter
	}
	b.mu.Lock()
	b.lists = append(b.lists, l)
	if !b.serialSet && delimiter == "" {
		b.serial, b.serialSet = prefix, true
	}
	slow := delimiter == "" && prefix == b.serial && (token != "" || startAfter != "")
	b.mu.Unlock()
	if slow && b.serialDelay >= 0 {
		d := b.serialDelay
		if d == 0 {
			d = 20 * time.Millisecond
		}
		time.Sleep(d)
	}
	type entry struct{ key, folder string }
	var entries []entry
	for _, k := range b.keys {
		if !strings.HasPrefix(k, prefix) || k <= startAfter {
			continue
		}
		if i := strings.Index(k[len(prefix):], delimiter); delimiter != "" && i >= 0 {
			folder := k[:len(prefix)+i+len(delimiter)]
			if len(entries) == 0 || entries[len(entries)-1].folder != folder {
				entries = append(entries, entry{folder: folder})
			}
			continue
		}
		entries = append(entries, entry{key: k})
	}
	start := 0
	if token != "" {
		start, _ = strconv.Atoi(token)
	}
	end := min(start+b.pageSize, len(entries))
	out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(end < len(entries))}
	if end < len(entries) {
		out.NextContinuationToken = aws.String(strconv.Itoa(end))
	}
	for _, e := range entries[start:end] {
		if e.folder != "" {
			out.CommonPrefixes = append(out.CommonPrefixes, types.CommonPrefix{Prefix: aws.String(e.folder)})
		} else {
			out.Contents = append(out.Contents, types.Object{Key: aws.String(e.key), Size: aws.Int64(1)})
		}
	}
	return out
}

func (b *fakeBucket) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (
	*s3.ListObjectsV2Output, error) {
	if err := ctx.Err(); err != nil {
		return nil, err // as a cancelled request fails
	}
	return b.page(aws.ToString(in.Prefix), aws.ToString(in.Delimiter), aws.ToString(in.StartAfter),
		aws.ToString(in.ContinuationToken)), nil
}

func (b *fakeBucket) answer(r *http.Request) (int, http.Header, string) {
	q := r.URL.Query()
	if q.Get("list-type") != "2" {
		return 501, nil, s3Error("NotImplemented")
	}
	out := b.page(q.Get("prefix"), q.Get("delimiter"), q.Get("start-after"), q.Get("continuation-token"))
	var x strings.Builder
	x.WriteString("<ListBucketResult><IsTruncated>" + strconv.FormatBool(aws.ToBool(out.IsTruncated)) + "</IsTruncated>")
	if out.NextContinuationToken != nil {
		x.WriteString("<NextContinuationToken>" + *out.NextContinuationToken + "</NextContinuationToken>")
	}
	for _, o := range out.Contents {
		x.WriteString("<Contents><Key>" + aws.ToString(o.Key) + "</Key><Size>1</Size></Contents>")
	}
	for _, p := range out.CommonPrefixes {
		x.WriteString("<CommonPrefixes><Prefix>" + aws.ToString(p.Prefix) + "</Prefix></CommonPrefixes>")
	}
	x.WriteString("</ListBucketResult>")
	return 200, nil, x.String()
}

// listed says whether a listing of prefix (with any delimiter, from any page) was made.
func (b *fakeBucket) listed(prefix string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, l := range b.lists {
		if strings.Split(l, "|")[0] == prefix {
			return true
		}
	}
	return false
}

// serialPages counts the serial listing's requests (prefix, no delimiter, any page), and says how many a listing of
// it one page after another would make: the parallel listing must never make more.
func (b *fakeBucket) serialPages(prefix string) (made, plain int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, l := range b.lists {
		if f := strings.Split(l, "|"); f[0] == prefix && f[1] == "" {
			made++
		}
	}
	n := 0
	for _, k := range b.keys {
		if strings.HasPrefix(k, prefix) {
			n++
		}
	}
	return made, max(1, (n+b.pageSize-1)/b.pageSize)
}

// resumed says whether a listing with a start-after was made: the serial listing jumping past folders listed on their
// own.
func (b *fakeBucket) resumed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, l := range b.lists {
		if strings.Contains(l, "|after=") {
			return true
		}
	}
	return false
}

// ranged says whether a key range was listed: a listing with a start-after and no delimiter.
func (b *fakeBucket) ranged() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.ContainsFunc(b.lists, func(l string) bool {
		return strings.Contains(l, "|after=") && strings.Contains(l, "||")
	})
}

// folderListed says whether a folder was listed on its own: a listing without a delimiter, of another prefix than the
// serial listing's.
func (b *fakeBucket) folderListed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.ContainsFunc(b.lists, func(l string) bool {
		f := strings.Split(l, "|")
		return f[1] == "" && f[0] != b.serial
	})
}

// delimited counts the listings with a delimiter, the ones a parallel listing makes.
func (b *fakeBucket) delimited() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, l := range b.lists {
		if strings.Split(l, "|")[1] != "" {
			n++
		}
	}
	return n
}

// lookups counts the listings with a delimiter from a start-after: only a lookup of folders makes one, not a level's own
// delimited listing.
func (b *fakeBucket) lookups() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, l := range b.lists {
		if strings.Split(l, "|")[1] != "" && strings.Contains(l, "|after=") {
			n++
		}
	}
	return n
}

// folderKeys is n keys in each of folders, each under prefix, in key order.
func folderKeys(prefix string, folders []string, n int) []string {
	var keys []string
	for _, f := range folders {
		for i := range n {
			keys = append(keys, fmt.Sprintf("%s%s/%04d", prefix, f, i))
		}
	}
	return keys
}
