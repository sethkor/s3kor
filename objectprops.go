package main

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
)

// The --metadata-directive values, as aws s3 cp's.
const (
	metadataCopy    = "COPY"
	metadataReplace = "REPLACE"
)

// objectPropsFlags are cp's and sync's flags that set the headers, metadata and tags of the objects they write.
type objectPropsFlags struct {
	contentType        *string
	noGuessMimeType    *bool
	cacheControl       *string
	contentEncoding    *string
	contentDisposition *string
	expires            *string
	metadata           *keyValues
	metadataDirective  *string
	tags               *keyValues
}

// objectPropsFlagsFor adds the object property flags to cmd.
func objectPropsFlagsFor(cmd *kingpin.CmdClause) objectPropsFlags {
	f := objectPropsFlags{
		contentType: cmd.Flag("content-type", "Content-Type of the objects written, instead of one guessed from "+
			"each file's extension.").PlaceHolder("TYPE").String(),
		noGuessMimeType: cmd.Flag("no-guess-mime-type", "Don't guess a Content-Type from the file's extension: "+
			"objects without --content-type get S3's default.").Bool(),
		cacheControl:       cmd.Flag("cache-control", "Cache-Control header of the objects written.").String(),
		contentEncoding:    cmd.Flag("content-encoding", "Content-Encoding header of the objects written.").String(),
		contentDisposition: cmd.Flag("content-disposition", "Content-Disposition header of the objects written.").String(),
		expires: cmd.Flag("expires", "Expires header of the objects written: a date and time, "+
			"e.g. 2027-01-31T00:00:00Z.").PlaceHolder("TIME").String(),
		metadata: new(keyValues),
		tags:     new(keyValues),
		metadataDirective: cmd.Flag("metadata-directive", "S3 to S3: COPY (the default, unless --metadata is given) keeps each source "+
			"object's metadata and headers, REPLACE sets them from these flags alone.").PlaceHolder("COPY|REPLACE").
			Enum(metadataCopy, metadataReplace),
	}
	cmd.Flag("metadata", "User metadata of the objects written, KEY=VALUE (repeatable, or comma-separated).").
		PlaceHolder("KEY=VALUE").SetValue(f.metadata)
	cmd.Flag("tags", "Tags of the objects written, KEY=VALUE (repeatable, or comma-separated); "+
		"on an S3 to S3 copy they replace the source's.").PlaceHolder("KEY=VALUE").SetValue(f.tags)
	return f
}

// keyValues is a repeatable kingpin flag value of KEY=VALUE pairs; one value may also hold several, separated by
// commas (the aws CLI's shorthand), so a value itself can't contain a comma. A key given twice keeps the last value.
type keyValues map[string]string

func (kv *keyValues) Set(s string) error {
	if *kv == nil {
		*kv = keyValues{}
	}
	for _, pair := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(pair, "=")
		if !ok || k == "" {
			return fmt.Errorf("%q is not KEY=VALUE", pair)
		}
		(*kv)[k] = v
	}
	return nil
}

func (kv *keyValues) String() string {
	pairs := make([]string, 0, len(*kv))
	for k, v := range *kv {
		pairs = append(pairs, k+"="+v)
	}
	slices.Sort(pairs)
	return strings.Join(pairs, ",")
}

// IsCumulative tells kingpin the flag can be repeated.
func (kv *keyValues) IsCumulative() bool { return true }

// minExpiresSeconds is the least --expires taken as seconds since 1970: the start of 2000.
const minExpiresSeconds = 946684800

// parseExpiresFlag reads --expires as the aws CLI does: RFC 3339 (2027-01-31T00:00:00Z), ISO 8601 without a zone
// (2027-01-31T00:00:00, UTC), a date alone (2027-01-31, midnight UTC), seconds since 1970, or an HTTP date
// (Sun, 31 Jan 2027 00:00:00 GMT). Seconds before 2000 are refused: a compact date such as 20270131 would otherwise
// be read as seconds, a day in 1970.
func parseExpiresFlag(s string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	if secs, err := strconv.ParseInt(s, 10, 64); err == nil {
		if secs < minExpiresSeconds {
			return time.Time{}, fmt.Errorf("--expires %q: a number is seconds since 1970, and that's before 2000; "+
				"for a date give 2027-01-31, 2027-01-31T00:00:00Z or an HTTP date", s)
		}
		return time.Unix(secs, 0).UTC(), nil
	}
	if t, err := http.ParseTime(s); err == nil {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("--expires %q: give a date and time such as 2027-01-31T00:00:00Z", s)
}

// encodeTags is tags as an x-amz-tagging value: URL-encoded KEY=VALUE pairs joined by &, sorted, or nil for none.
func encodeTags(tags map[string]string) *string {
	if len(tags) == 0 {
		return nil
	}
	pairs := make([]string, 0, len(tags))
	for k, v := range tags {
		pairs = append(pairs, tagEscape(k)+"="+tagEscape(v))
	}
	slices.Sort(pairs)
	return aws.String(strings.Join(pairs, "&"))
}

// nonEmpty is s, or nil when it is empty (an unset flag).
func nonEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return aws.String(s)
}

// withObjectProps is the copierOption for the object property flags: it puts the headers, metadata and tags into
// the upload template, which uploads send as they are (with the PutObject, or the CreateMultipartUpload of a file in
// parts), and S3 to S3 copies send with --metadata-directive REPLACE (copyHeaders) or, for tags, always
// (copyTagging). An S3 to S3 copy without REPLACE keeps the source's metadata and headers, so it refuses the flags that
// would set them rather than ignore them, except --metadata, which asks for REPLACE as in aws s3 cp. Downloads ignore them all, as they do --sse and --acl.
func withObjectProps(f objectPropsFlags) copierOption {
	return func(cp *BucketCopier) error {
		t := &cp.template
		t.ContentType = nonEmpty(*f.contentType)
		t.CacheControl = nonEmpty(*f.cacheControl)
		t.ContentEncoding = nonEmpty(*f.contentEncoding)
		t.ContentDisposition = nonEmpty(*f.contentDisposition)
		if *f.expires != "" {
			e, err := parseExpiresFlag(*f.expires)
			if err != nil {
				return err
			}
			t.Expires = &e
		}
		if len(*f.metadata) > 0 {
			t.Metadata = map[string]string(*f.metadata)
		}
		t.Tagging = encodeTags(*f.tags)
		cp.noGuessMimeType = *f.noGuessMimeType
		cp.replaceMetadata = *f.metadataDirective == metadataReplace
		// As aws s3 cp does, --metadata on its own asks for REPLACE.
		if *f.metadataDirective == "" && len(t.Metadata) > 0 {
			cp.replaceMetadata = true
		}

		if cp.source.Scheme == "s3" && cp.dest.Scheme == "s3" && !cp.tarUpload && !cp.replaceMetadata && setsHeaders(*t) {
			return errors.New("an S3 to S3 copy keeps each source object's metadata and headers: add " +
				"--metadata-directive REPLACE to set them from --content-type, --cache-control, --content-encoding, " +
				"--content-disposition and --expires instead")
		}
		return nil
	}
}

// setsHeaders reports whether the template has any of the headers or metadata that --metadata-directive governs.
func setsHeaders(t transfermanager.UploadObjectInput) bool {
	return t.ContentType != nil || t.CacheControl != nil || t.ContentEncoding != nil ||
		t.ContentDisposition != nil || t.Expires != nil || len(t.Metadata) > 0
}

// copyHeaders is the metadata and headers an S3 to S3 copy gives the object copied from the source key: src, the
// source object's, or with --metadata-directive REPLACE the flags' alone, with a Content-Type from --content-type
// or else guessed from the key (uploadContentType).
func (cp *BucketCopier) copyHeaders(src objectHeaders, key string) objectHeaders {
	if !cp.replaceMetadata {
		return src
	}
	return objectHeaders{
		Metadata:           cp.template.Metadata,
		CacheControl:       cp.template.CacheControl,
		ContentDisposition: cp.template.ContentDisposition,
		ContentEncoding:    cp.template.ContentEncoding,
		ContentLanguage:    cp.template.ContentLanguage,
		ContentType:        cp.uploadContentType(key),
		Expires:            cp.template.Expires,
	}
}

// copyTagging is the tags an S3 to S3 copy that creates a new object (--dest-profile, or a multipart copy) gives
// it: --tags, or else the source's, which source reads.
func (cp *BucketCopier) copyTagging(source func() (*string, error)) (*string, error) {
	if cp.template.Tagging != nil {
		return cp.template.Tagging, nil
	}
	return source()
}
