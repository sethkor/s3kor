package main

import (
	"context"
	"fmt"
	"net/url"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
)

// Keys with characters that XML 1.0 can't carry, control characters for most (https://github.com/sethkor/s3kor/issues/391).

// urlEncodeListings has a client's listings ask for their keys URL-encoded, and decodes them. S3 sends a character that
// XML 1.0 can't carry as a reference to it, which no XML parser takes, so a page with one such key would fail the whole
// listing. The aws CLI asks for it too. It is on every client, so no listing has to know. A server that doesn't say it
// has encoded them (EncodingType) hasn't.
func urlEncodeListings(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		// After listWholeFolders, which reads the keys of a page.
		return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("s3korURLEncodeListings", urlEncodeListing),
			middleware.After)
	})
}

func urlEncodeListing(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (
	middleware.InitializeOutput, middleware.Metadata, error) {
	switch params := in.Parameters.(type) {
	case *s3.ListObjectsV2Input:
		c := *params
		c.EncodingType = types.EncodingTypeUrl
		in.Parameters = &c
	case *s3.ListObjectVersionsInput:
		c := *params
		c.EncodingType = types.EncodingTypeUrl
		in.Parameters = &c
	case *s3.ListMultipartUploadsInput:
		c := *params
		c.EncodingType = types.EncodingTypeUrl
		in.Parameters = &c
	}
	out, metadata, err := next.HandleInitialize(ctx, in)
	if err != nil {
		return out, metadata, err
	}
	var d urlDecoder
	switch page := out.Result.(type) {
	case *s3.ListObjectsV2Output:
		if page.EncodingType == types.EncodingTypeUrl {
			d.decode(&page.Prefix, &page.Delimiter, &page.StartAfter)
			for i := range page.Contents {
				d.decode(&page.Contents[i].Key)
			}
			for i := range page.CommonPrefixes {
				d.decode(&page.CommonPrefixes[i].Prefix)
			}
		}
	case *s3.ListObjectVersionsOutput:
		if page.EncodingType == types.EncodingTypeUrl {
			d.decode(&page.Prefix, &page.Delimiter, &page.KeyMarker, &page.NextKeyMarker)
			for i := range page.Versions {
				d.decode(&page.Versions[i].Key)
			}
			for i := range page.DeleteMarkers {
				d.decode(&page.DeleteMarkers[i].Key)
			}
			for i := range page.CommonPrefixes {
				d.decode(&page.CommonPrefixes[i].Prefix)
			}
		}
	case *s3.ListMultipartUploadsOutput:
		if page.EncodingType == types.EncodingTypeUrl {
			d.decode(&page.Prefix, &page.Delimiter, &page.KeyMarker, &page.NextKeyMarker)
			for i := range page.Uploads {
				d.decode(&page.Uploads[i].Key)
			}
			for i := range page.CommonPrefixes {
				d.decode(&page.CommonPrefixes[i].Prefix)
			}
		}
	}
	return out, metadata, d.err
}

// urlDecoder decodes a page's names, and keeps the first failure: a name that isn't URL-encoded, though the page says so,
// fails the listing rather than being taken for another.
type urlDecoder struct{ err error }

func (d *urlDecoder) decode(names ...**string) {
	for _, name := range names {
		if *name == nil {
			continue
		}
		s, err := url.QueryUnescape(**name) // S3 sends a space as +
		if err != nil {
			if d.err == nil {
				d.err = fmt.Errorf("a listing page's name %q isn't URL-encoded, as the page says: %w", **name, err)
			}
			continue
		}
		*name = aws.String(s)
	}
}

// inXML reports whether XML 1.0 can carry s, so whether a DeleteObjects can name a key s: the SDK puts U+FFFD in place of
// a character it can't.
func inXML(s string) bool {
	for i, r := range s {
		switch {
		case r == utf8.RuneError:
			if _, width := utf8.DecodeRuneInString(s[i:]); width == 1 {
				return false
			}
		case r < ' ' && r != '\t' && r != '\n' && r != '\r', r == 0xFFFE, r == 0xFFFF:
			return false
		}
	}
	return true
}
