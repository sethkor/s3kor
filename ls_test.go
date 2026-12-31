package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func init() {
	wantFlags["ls"] = append([]string{"all-versions  false", "multi-part  false", "long l false", "humanize  false",
		"folders  false", "concurrent c 30", "parallel-listing  true"}, selectFlagNames...)
}

// bucketPages answers ListBuckets with two pages, the last bucket with no Region or date, as a server that doesn't
// send them. It refuses a request that doesn't ask for pages, to which S3 gives no Region.
func bucketPages(r *http.Request) (int, http.Header, string) {
	const head = `<ListAllMyBucketsResult><Buckets>`
	q := r.URL.Query()
	if r.Method != http.MethodGet || strings.Trim(r.URL.Path, "/") != "" || q.Get("max-buckets") != "1000" {
		return 400, nil, s3Error("InvalidRequest")
	}
	switch q.Get("continuation-token") {
	case "":
		return 200, nil, head + `<Bucket><Name>alpha</Name><CreationDate>2026-01-02T03:04:05.000Z</CreationDate>` +
			`<BucketRegion>ap-southeast-2</BucketRegion></Bucket>` +
			`<Bucket><Name>beta</Name><CreationDate>2026-02-03T04:05:06.000Z</CreationDate>` +
			`<BucketRegion>us-east-1</BucketRegion></Bucket></Buckets><ContinuationToken>t/2=</ContinuationToken>` +
			`</ListAllMyBucketsResult>`
	case "t/2=":
		return 200, nil, head + `<Bucket><Name>gamma</Name></Bucket></Buckets></ListAllMyBucketsResult>`
	}
	return 400, nil, s3Error("InvalidArgument")
}

// ls with no argument prints every page's bucket names, one per line, with and without a Region set.
func TestLsBuckets(t *testing.T) {
	for region, host := range map[string]string{"ap-southeast-2": "ap-southeast-2", "": bucketListRegion} {
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			if !strings.Contains(r.URL.Host, host) {
				t.Errorf("region %q: asked %s, want %s", region, r.URL.Host, host)
			}
			return bucketPages(r)
		}}
		sess := offlineSessionWith(t, fake)
		sess.cfg.Region = region
		var out bytes.Buffer
		if err := listBuckets(sess, &out, false, nil); err != nil {
			t.Fatalf("region %q: %v", region, err)
		}
		if got, want := out.String(), "alpha\nbeta\ngamma\n"; got != want {
			t.Errorf("region %q: printed %q, want %q", region, got, want)
		}
		if len(fake.calls) != 2 {
			t.Errorf("region %q: %d requests, want one a page: %q", region, len(fake.calls), fake.calls)
		}
	}
}

func TestLsNoBuckets(t *testing.T) {
	sess := offlineSessionWith(t, &fakeS3{answer: func(*http.Request) (int, http.Header, string) {
		return 200, nil, `<ListAllMyBucketsResult><Buckets></Buckets></ListAllMyBucketsResult>`
	}})
	var out bytes.Buffer
	if err := listBuckets(sess, &out, false, nil); err != nil || out.Len() != 0 {
		t.Errorf("printed %q, %v; want nothing", out.String(), err)
	}
}

// --output=json gives a bucket record each, with the creation date and Region where the server sent them, and a
// summary that counts buckets, not objects.
func TestLsBucketsJSON(t *testing.T) {
	var out, plain bytes.Buffer
	j := newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	if err := listBuckets(offlineSessionWith(t, &fakeS3{answer: bucketPages}), &plain, false, j); err != nil {
		t.Fatal(err)
	}
	_ = j.end(nil) // as switchCommand does: no second summary
	records, summary := parseJSONLines(t, out.String())
	want := []jsonRecord{
		{Schema: jsonSchema, Op: "bucket", Bucket: "alpha", Created: "2026-01-02T03:04:05Z", Region: "ap-southeast-2"},
		{Schema: jsonSchema, Op: "bucket", Bucket: "beta", Created: "2026-02-03T04:05:06Z", Region: "us-east-1"},
		{Schema: jsonSchema, Op: "bucket", Bucket: "gamma"},
	}
	if !slices.Equal(records, want) {
		t.Errorf("records %+v, want %+v", records, want)
	}
	if summary.Buckets == nil || *summary.Buckets != 3 || *summary.Objects != 0 || *summary.Failed != 0 {
		t.Errorf("summary %+v, want 3 buckets, no objects", summary)
	}
	if plain.Len() != 0 {
		t.Errorf("plain output %q with json", plain.String())
	}
}

// A refused list exits 1. One that fails on a later page keeps what it listed, and json's error comes before a summary
// that counts it.
func TestLsBucketsFails(t *testing.T) {
	denied := func(*http.Request) (int, http.Header, string) { return 403, nil, s3Error("AccessDenied") }
	err := listBuckets(offlineSessionWith(t, &fakeS3{answer: denied}), io.Discard, false, nil)
	if err == nil || !strings.Contains(err.Error(), "AccessDenied") || exitCode(err) != exitFailed {
		t.Errorf("error %v, exit %d; want AccessDenied, exit %d", err, exitCode(err), exitFailed)
	}

	var out bytes.Buffer
	j := newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	err = listBuckets(offlineSessionWith(t, &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		if r.URL.Query().Has("continuation-token") {
			return denied(r)
		}
		return bucketPages(r)
	}}), io.Discard, false, j)
	if err == nil {
		t.Fatal("no error from a refused second page")
	}
	_ = j.end(err)
	records, summary := parseJSONLines(t, out.String())
	if len(records) != 3 || records[2].Op != "error" || summary.Buckets == nil || *summary.Buckets != 2 ||
		*summary.Failed != 1 {
		t.Errorf("records %+v, summary %+v; want 2 buckets, then the error", records, summary)
	}
}

// Without an S3 URL, a flag that selects keys is refused, not ignored; so is an unsigned request.
func TestLsBucketsRefusals(t *testing.T) {
	if err := checkLsBuckets(false, &selectFlags{}, false); err != nil {
		t.Errorf("no flags: %v", err)
	}
	for _, tc := range []struct {
		name     string
		versions bool
		sf       selectFlags
		unsigned bool
		want     string
	}{
		{"all-versions", true, selectFlags{}, false, "--all-versions"},
		{"include", false, selectFlags{rules: []filterRule{{include: true}}}, false, "--include"},
		{"raw", false, selectFlags{raw: true}, false, "--raw"},
		{"size", false, selectFlags{attrs: attrFilter{hasMin: true}}, false, "size and date"},
		{"date", false, selectFlags{attrs: attrFilter{older: time.Now()}}, false, "size and date"},
		{"start-after", false, selectFlags{keys: keyRange{startAfter: "a"}}, false, "--start-after"},
		{"stop-at", false, selectFlags{keys: keyRange{stopAt: "a"}}, false, "--stop-at"},
		{"no-sign-request", false, selectFlags{}, true, "--no-sign-request"},
	} {
		if err := checkLsBuckets(tc.versions, &tc.sf, tc.unsigned); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want one naming %s", tc.name, err, tc.want)
		}
	}
}

// Only AWS refuses an unsigned list: a custom endpoint may allow one.
func TestLsBucketsUnsigned(t *testing.T) {
	saved := *pNoSignRequest
	t.Cleanup(func() { *pNoSignRequest = saved })
	*pNoSignRequest = true
	for _, endpoint := range []*string{nil, aws.String("http://localhost:9000")} {
		fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) {
			return 200, nil, `<ListAllMyBucketsResult><Buckets></Buckets></ListAllMyBucketsResult>`
		}}
		sess := offlineSessionWith(t, fake)
		sess.endpoint = endpoint
		err := runLsBuckets(sess, false, nil)
		if refused := err != nil && exitCode(err) == exitUsage && len(fake.calls) == 0; refused != (endpoint == nil) {
			t.Errorf("endpoint %q: error %v after %d requests", aws.ToString(endpoint), err, len(fake.calls))
		}
	}
}

// An empty argument (a script's unset variable) is a bad URL, not a request for the buckets.
func TestLsEmptyArgument(t *testing.T) {
	saved := *lsPath
	t.Cleanup(func() { *lsPath = saved })
	for _, tc := range []struct {
		args  []string
		given bool
	}{{[]string{"ls"}, false}, {[]string{"ls", ""}, true}, {[]string{"ls", "s3://b/k"}, true}} {
		*lsPath = optionalValue{}
		if _, err := app.Parse(tc.args); err != nil {
			t.Fatalf("%q: %v", tc.args, err)
		}
		if lsPath.given != tc.given {
			t.Errorf("%q: given %v, want %v", tc.args, lsPath.given, tc.given)
		}
	}
	*lsPath = optionalValue{given: true}
	fake := &fakeS3{answer: bucketPages}
	err := runLs(offlineSessionWith(t, fake), newReporter(outputSummary, io.Discard, io.Discard, false))
	if err == nil || !errors.As(err, new(setupError)) || len(fake.calls) != 0 {
		t.Errorf("empty argument: error %v after %d requests, want exit 2 and none", err, len(fake.calls))
	}
}
