package main

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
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
// has encoded them (EncodingType) hasn't, and one at a custom endpoint that says so is checked (namesCheck).
func urlEncodeListings(o *s3.Options) {
	var checks [3]*namesCheck // of each listing, as a store can encode the names of one and not of another
	if o.BaseEndpoint != nil {
		for i := range checks {
			checks[i] = &namesCheck{asking: make(chan struct{}, 1)}
		}
	}
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		// After listWholeFolders, which reads the keys of a page.
		return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("s3korURLEncodeListings",
			func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (
				middleware.InitializeOutput, middleware.Metadata, error) {
				return urlEncodeListing(ctx, in, next, checks)
			}), middleware.After)
	})
}

func urlEncodeListing(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler,
	checks [3]*namesCheck) (middleware.InitializeOutput, middleware.Metadata, error) {
	plain := in
	var check *namesCheck
	switch params := in.Parameters.(type) {
	case *s3.ListObjectsV2Input:
		check = checks[0]
		c := *params
		c.EncodingType = types.EncodingTypeUrl
		in.Parameters = &c
	case *s3.ListObjectVersionsInput:
		check = checks[1]
		c := *params
		c.EncodingType = types.EncodingTypeUrl
		in.Parameters = &c
	case *s3.ListMultipartUploadsInput:
		check = checks[2]
		c := *params
		c.EncodingType = types.EncodingTypeUrl
		in.Parameters = &c
	}
	out, metadata, err := next.HandleInitialize(ctx, in)
	if err != nil {
		return out, metadata, err
	}
	encoded, names, marker := pageNames(out.Result)
	if !encoded {
		return out, metadata, nil
	}
	if check != nil {
		if raw, err := check.sentRaw(ctx, plain, next, out.Result, names); raw || err != nil {
			return out, metadata, err
		}
	}
	var d urlDecoder
	d.decode(names...)
	if marker != nil {
		d.decode(marker)
	}
	return out, metadata, d.err
}

// pageNames is the names of a listing page's entries, the marker of the next page if it is a name, and whether the page
// says that they are encoded. What a page repeats of its request (Prefix, StartAfter) isn't read by anything here, and
// some stores that encode the rest send it as it is.
func pageNames(result any) (encoded bool, names []**string, marker **string) {
	var encoding types.EncodingType
	var folders []types.CommonPrefix
	switch page := result.(type) {
	case *s3.ListObjectsV2Output:
		encoding, folders = page.EncodingType, page.CommonPrefixes
		for i := range page.Contents {
			names = append(names, &page.Contents[i].Key)
		}
	case *s3.ListObjectVersionsOutput:
		encoding, folders, marker = page.EncodingType, page.CommonPrefixes, &page.NextKeyMarker
		for i := range page.Versions {
			names = append(names, &page.Versions[i].Key)
		}
		for i := range page.DeleteMarkers {
			names = append(names, &page.DeleteMarkers[i].Key)
		}
	case *s3.ListMultipartUploadsOutput:
		encoding, folders, marker = page.EncodingType, page.CommonPrefixes, &page.NextKeyMarker
		for i := range page.Uploads {
			names = append(names, &page.Uploads[i].Key)
		}
	}
	for i := range folders {
		names = append(names, &folders[i].Prefix)
	}
	return encoding == types.EncodingTypeUrl, names, marker
}

// namesCheck finds out, once for each kind of listing of a client, whether its store sends names as they are though its
// pages say they are URL-encoded: decoded, a+b would be the key "a b", and rm or mv would act on that one. Only a client
// with a custom endpoint has one.
type namesCheck struct {
	asking  chan struct{} // has an element while a listing asks or reads the rest, so that those side by side ask once
	settled bool
	raw     bool
}

// sentRaw reports whether names, of the entries of a page that says they are encoded, are to be taken as they are. The
// first page with a name that decoding would change is asked for again without the encoding (plain): there, a store that
// encodes has the decoded name, and one that doesn't the same one. A page that doesn't tell leaves it to a later one.
// page is the page's output, which is as it was afterwards.
func (c *namesCheck) sentRaw(ctx context.Context, plain middleware.InitializeInput, next middleware.InitializeHandler,
	page any, names []**string) (bool, error) {
	select {
	case c.asking <- struct{}{}:
		defer func() { <-c.asking }()
	case <-ctx.Done():
		return false, ctx.Err()
	}
	if c.settled {
		return c.raw, nil
	}
	sent := make([]string, len(names))
	changed := map[string]string{} // what each name decodes to, or itself if it doesn't
	for i, name := range names {
		sent[i] = aws.ToString(*name)
		if decoded, err := url.QueryUnescape(sent[i]); err != nil {
			changed[sent[i]] = sent[i]
		} else if decoded != sent[i] {
			changed[sent[i]] = decoded
		}
	}
	if len(changed) == 0 {
		return false, nil
	}
	defer setAside(page)()
	out, _, err := next.HandleInitialize(ctx, plain)
	if err != nil {
		// A name that XML can't carry: only encoded could the page be read.
		if notInXML(err) {
			c.settled = true
			return false, nil
		}
		return false, fmt.Errorf("list again without URL-encoded names, to see that the store encodes them: %w", err)
	}
	_, again, _ := pageNames(out.Result)
	there := map[string]bool{}
	plainNames := make([]string, len(again))
	for i, name := range again {
		plainNames[i] = aws.ToString(*name)
		there[plainNames[i]] = true
	}
	// The same names throughout are raw, even with both a+b and "a b" among them: encoded, one would differ.
	raw, encoded := slices.Equal(sent, plainNames), false
	for name, decoded := range changed {
		raw = raw || there[name] && (decoded == name || !there[decoded])
		encoded = encoded || !there[name] && there[decoded]
	}
	c.settled, c.raw = raw != encoded, raw && !encoded // neither, or both, if the bucket changed in between
	return c.raw, nil
}

// setAside empties a listing's output, and gives the function that puts it back. The SDK makes one output for a call, not
// one for each answer (deserializeResponseMiddleware's, in service/s3 v1.119.2; older ones made one each), so the second
// page's entries would be added to the first's: TestListNamesNotEncoded fails without this.
func setAside(page any) func() {
	switch page := page.(type) {
	case *s3.ListObjectsV2Output:
		first := *page
		*page = s3.ListObjectsV2Output{}
		return func() { *page = first }
	case *s3.ListObjectVersionsOutput:
		first := *page
		*page = s3.ListObjectVersionsOutput{}
		return func() { *page = first }
	case *s3.ListMultipartUploadsOutput:
		first := *page
		*page = s3.ListMultipartUploadsOutput{}
		return func() { *page = first }
	}
	return func() {}
}

// notInXML reports whether a page couldn't be read for a character that XML can't carry, rather than for being cut short.
func notInXML(err error) bool {
	var syntax *xml.SyntaxError
	return errors.As(err, &syntax) && (strings.HasPrefix(syntax.Msg, "illegal character code") ||
		strings.HasPrefix(syntax.Msg, "invalid character entity") || strings.HasPrefix(syntax.Msg, "invalid UTF-8"))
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
