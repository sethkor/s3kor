package main

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// sethkor/s3kor#64: every header that a copy creating a new object carries reaches it, on both kinds of request.
func TestObjectHeadersRoundTrip(t *testing.T) {
	want := objectHeaders{
		Metadata:           map[string]string{"owner": "me"},
		CacheControl:       aws.String("max-age=60"),
		ContentDisposition: aws.String("attachment"),
		ContentEncoding:    aws.String("gzip"),
		ContentLanguage:    aws.String("en-AU"),
		ContentType:        aws.String("image/png"),
		Expires:            aws.Time(time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)),
	}
	const expires = "Wed, 02 Jan 2030 03:04:05 GMT"
	check := func(t *testing.T, got objectHeaders) {
		t.Helper()
		if got.Metadata["owner"] != "me" || len(got.Metadata) != 1 {
			t.Errorf("Metadata %v", got.Metadata)
		}
		for name, pair := range map[string][2]*string{
			"CacheControl":       {got.CacheControl, want.CacheControl},
			"ContentDisposition": {got.ContentDisposition, want.ContentDisposition},
			"ContentEncoding":    {got.ContentEncoding, want.ContentEncoding},
			"ContentLanguage":    {got.ContentLanguage, want.ContentLanguage},
			"ContentType":        {got.ContentType, want.ContentType},
		} {
			if aws.ToString(pair[0]) != aws.ToString(pair[1]) {
				t.Errorf("%s %q, want %q", name, aws.ToString(pair[0]), aws.ToString(pair[1]))
			}
		}
		if got.Expires == nil || !got.Expires.Equal(*want.Expires) {
			t.Errorf("Expires %v, want %v", got.Expires, want.Expires)
		}
	}

	t.Run("head to multipart", func(t *testing.T) {
		var create s3.CreateMultipartUploadInput
		headersFromHead(&s3.HeadObjectOutput{
			Metadata: want.Metadata, CacheControl: want.CacheControl, ContentDisposition: want.ContentDisposition,
			ContentEncoding: want.ContentEncoding, ContentLanguage: want.ContentLanguage, ContentType: want.ContentType,
			ExpiresString: aws.String(expires),
		}).toMultipart(&create)
		check(t, objectHeaders{Metadata: create.Metadata, CacheControl: create.CacheControl,
			ContentDisposition: create.ContentDisposition, ContentEncoding: create.ContentEncoding,
			ContentLanguage: create.ContentLanguage, ContentType: create.ContentType, Expires: create.Expires})
	})
	t.Run("get to upload", func(t *testing.T) {
		var up transfermanager.UploadObjectInput
		headersFromGet(&s3.GetObjectOutput{
			Metadata: want.Metadata, CacheControl: want.CacheControl, ContentDisposition: want.ContentDisposition,
			ContentEncoding: want.ContentEncoding, ContentLanguage: want.ContentLanguage, ContentType: want.ContentType,
			ExpiresString: aws.String(expires),
		}).toUpload(&up)
		check(t, objectHeaders{Metadata: up.Metadata, CacheControl: up.CacheControl,
			ContentDisposition: up.ContentDisposition, ContentEncoding: up.ContentEncoding,
			ContentLanguage: up.ContentLanguage, ContentType: up.ContentType, Expires: up.Expires})
	})
}

func TestParseExpires(t *testing.T) {
	if parseExpires(nil) != nil || parseExpires(aws.String("not a date")) != nil {
		t.Error("parseExpires: want nil for a missing or unparseable value")
	}
}

// stubTagging answers GetObjectTagging, counts the calls and keeps the last input.
type stubTagging struct {
	tags  []types.Tag
	err   error
	calls int
	opts  int
	in    *s3.GetObjectTaggingInput
}

func (s *stubTagging) GetObjectTagging(_ context.Context, in *s3.GetObjectTaggingInput, opts ...func(*s3.Options)) (*s3.GetObjectTaggingOutput, error) {
	s.calls++
	s.opts = len(opts)
	s.in = in
	return &s3.GetObjectTaggingOutput{TagSet: s.tags}, s.err
}

// sethkor/s3kor#64: a copy that creates a new object carries the source's tags, read only when it has some.
func TestSourceTagging(t *testing.T) {
	t.Run("untagged: no request", func(t *testing.T) {
		stub := &stubTagging{}
		got, err := sourceTagging(context.Background(), stub, "b", "k", aws.Int32(0))
		if got != nil || err != nil || stub.calls != 0 {
			t.Errorf("got %v, %v after %d calls; want nil, nil, no call", got, err, stub.calls)
		}
	})
	t.Run("tagged", func(t *testing.T) {
		stub := &stubTagging{tags: []types.Tag{
			{Key: aws.String("team"), Value: aws.String("a&b")},
			{Key: aws.String("env"), Value: aws.String("prod")},
		}}
		got, err := sourceTagging(context.Background(), stub, "b", "k", aws.Int32(2))
		if err != nil || aws.ToString(got) != "env=prod&team=a%26b" {
			t.Errorf("got %q, %v; want env=prod&team=a%%26b", aws.ToString(got), err)
		}
		// A version ID would make AWS check s3:GetObjectVersionTagging instead (sethkor/s3kor#68's review).
		if stub.in.VersionId != nil {
			t.Errorf("sent VersionId %q, want none", aws.ToString(stub.in.VersionId))
		}
	})
	// sethkor/s3kor#70: a space is %20, a literal + stays %2B, in keys and values alike.
	t.Run("spaces and plus signs", func(t *testing.T) {
		stub := &stubTagging{tags: []types.Tag{
			{Key: aws.String("cost centre"), Value: aws.String("two words")},
			{Key: aws.String("note"), Value: aws.String("a+b c=d")},
		}}
		got, err := sourceTagging(context.Background(), stub, "b", "k", aws.Int32(2))
		const want = "cost%20centre=two%20words&note=a%2Bb%20c%3Dd"
		if err != nil || aws.ToString(got) != want {
			t.Errorf("got %q, %v; want %s", aws.ToString(got), err, want)
		}
		// The encoded form reads back as the tags, as S3 reads the header.
		q, err := url.ParseQuery(aws.ToString(got))
		if err != nil || q.Get("cost centre") != "two words" || q.Get("note") != "a+b c=d" {
			t.Errorf("ParseQuery: %v, %v", q, err)
		}
	})
	t.Run("request options are passed on", func(t *testing.T) {
		stub := &stubTagging{tags: []types.Tag{{Key: aws.String("k"), Value: aws.String("v")}}}
		if _, err := sourceTagging(context.Background(), stub, "b", "k", aws.Int32(1), func(*s3.Options) {}); err != nil {
			t.Fatal(err)
		}
		if stub.opts != 1 {
			t.Errorf("%d request options reached GetObjectTagging, want 1", stub.opts)
		}
	})
	t.Run("a failed read fails the copy", func(t *testing.T) {
		stub := &stubTagging{err: errors.New("AccessDenied")}
		if _, err := sourceTagging(context.Background(), stub, "b", "k", aws.Int32(1)); err == nil {
			t.Error("want the error")
		}
	})
}

// https://github.com/sethkor/s3kor/issues/142: mv's multipart copies read the tags even without a tag count (AWS
// gives none to a caller without s3:GetObjectTagging), and fail if they can't be read, so the source and its tags stay.
func TestRequiredSourceTagging(t *testing.T) {
	t.Run("a count of 0: no request, as sourceTagging", func(t *testing.T) {
		stub := &stubTagging{}
		if got, err := requiredSourceTagging(context.Background(), stub, "b", "k", aws.Int32(0)); got != nil || err != nil || stub.calls != 0 {
			t.Errorf("got %v, %v after %d calls; want nil, nil, no call", got, err, stub.calls)
		}
	})
	t.Run("no count, readable: the tags", func(t *testing.T) {
		stub := &stubTagging{tags: []types.Tag{{Key: aws.String("k"), Value: aws.String("v")}}}
		got, err := requiredSourceTagging(context.Background(), stub, "b", "k", nil)
		if err != nil || aws.ToString(got) != "k=v" || stub.calls != 1 {
			t.Errorf("got %q, %v after %d calls; want k=v after one", aws.ToString(got), err, stub.calls)
		}
	})
	t.Run("no count, untagged: none", func(t *testing.T) {
		stub := &stubTagging{}
		if got, err := requiredSourceTagging(context.Background(), stub, "b", "k", nil); got != nil || err != nil {
			t.Errorf("got %v, %v; want nil, nil", got, err)
		}
	})
	t.Run("no count, not readable: the copy fails", func(t *testing.T) {
		stub := &stubTagging{err: &smithy.GenericAPIError{Code: "AccessDenied"}}
		_, err := requiredSourceTagging(context.Background(), stub, "b", "k", nil)
		if err == nil || !strings.Contains(err.Error(), "isn't moved, to keep them") {
			t.Errorf("error %v, want the tags' read failing the move", err)
		}
	})
	t.Run("no count, no tagging on the endpoint (501): none", func(t *testing.T) {
		stub := &stubTagging{err: &smithy.GenericAPIError{Code: "NotImplemented"}}
		if got, err := requiredSourceTagging(context.Background(), stub, "b", "k", nil); got != nil || err != nil {
			t.Errorf("got %v, %v; want nil, nil", got, err)
		}
	})
}

// A directory bucket has no object tags, so mv's multipart copy from one doesn't ask for them.
func TestRequiredSourceTaggingDirectoryBucket(t *testing.T) {
	stub := &stubTagging{}
	got, err := requiredSourceTagging(context.Background(), stub, testDirectoryBucket, "k", nil)
	if got != nil || err != nil || stub.calls != 0 {
		t.Errorf("got %v, %v after %d calls; want nil, nil, no call", got, err, stub.calls)
	}
}
