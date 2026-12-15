package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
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
	t.Run("download to upload", func(t *testing.T) {
		var up transfermanager.UploadObjectInput
		headersFromDownload(&transfermanager.DownloadObjectOutput{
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

// stubTagging answers GetObjectTagging and counts the calls.
type stubTagging struct {
	tags  []types.Tag
	err   error
	calls int
}

func (s *stubTagging) GetObjectTagging(context.Context, *s3.GetObjectTaggingInput, ...func(*s3.Options)) (*s3.GetObjectTaggingOutput, error) {
	s.calls++
	return &s3.GetObjectTaggingOutput{TagSet: s.tags}, s.err
}

// sethkor/s3kor#64: a copy that creates a new object carries the source's tags, read only when it has some.
func TestSourceTagging(t *testing.T) {
	t.Run("untagged: no request", func(t *testing.T) {
		stub := &stubTagging{}
		got, err := sourceTagging(context.Background(), stub, "b", "k", nil, aws.Int32(0))
		if got != nil || err != nil || stub.calls != 0 {
			t.Errorf("got %v, %v after %d calls; want nil, nil, no call", got, err, stub.calls)
		}
	})
	t.Run("tagged", func(t *testing.T) {
		stub := &stubTagging{tags: []types.Tag{
			{Key: aws.String("team"), Value: aws.String("a&b")},
			{Key: aws.String("env"), Value: aws.String("prod")},
		}}
		got, err := sourceTagging(context.Background(), stub, "b", "k", nil, aws.Int32(2))
		if err != nil || aws.ToString(got) != "env=prod&team=a%26b" {
			t.Errorf("got %q, %v; want env=prod&team=a%%26b", aws.ToString(got), err)
		}
	})
	t.Run("a failed read fails the copy", func(t *testing.T) {
		stub := &stubTagging{err: errors.New("AccessDenied")}
		if _, err := sourceTagging(context.Background(), stub, "b", "k", nil, aws.Int32(1)); err == nil {
			t.Error("want the error")
		}
	})
}

func TestRealVersion(t *testing.T) {
	if realVersion(nil) != nil || realVersion(aws.String("")) != nil || realVersion(aws.String("null")) != nil {
		t.Error("want nil for no version or null")
	}
	if got := aws.ToString(realVersion(aws.String("v3"))); got != "v3" {
		t.Errorf("realVersion(v3) = %q", got)
	}
}
