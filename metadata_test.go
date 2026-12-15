package main

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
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
	}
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
	}

	t.Run("head to multipart", func(t *testing.T) {
		var create s3.CreateMultipartUploadInput
		headersFromHead(&s3.HeadObjectOutput{
			Metadata: want.Metadata, CacheControl: want.CacheControl, ContentDisposition: want.ContentDisposition,
			ContentEncoding: want.ContentEncoding, ContentLanguage: want.ContentLanguage, ContentType: want.ContentType,
		}).toMultipart(&create)
		check(t, objectHeaders{create.Metadata, create.CacheControl, create.ContentDisposition, create.ContentEncoding,
			create.ContentLanguage, create.ContentType})
	})
	t.Run("download to upload", func(t *testing.T) {
		var up transfermanager.UploadObjectInput
		headersFromDownload(&transfermanager.DownloadObjectOutput{
			Metadata: want.Metadata, CacheControl: want.CacheControl, ContentDisposition: want.ContentDisposition,
			ContentEncoding: want.ContentEncoding, ContentLanguage: want.ContentLanguage, ContentType: want.ContentType,
		}).toUpload(&up)
		check(t, objectHeaders{up.Metadata, up.CacheControl, up.ContentDisposition, up.ContentEncoding,
			up.ContentLanguage, up.ContentType})
	})
}
