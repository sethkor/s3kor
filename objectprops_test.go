package main

import (
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// objectPropsFlagNames is objectPropsFlagsFor's flags, for TestFlagsUnchanged.
var objectPropsFlagNames = []string{"content-type  ", "no-guess-mime-type  ", "cache-control  ", "content-encoding  ",
	"content-disposition  ", "expires  ", "metadata  ", "metadata-directive  ", "tags  "}

// props is the object property flags as given on the command line: empty strings and nil maps are unset.
type props struct {
	contentType, cacheControl, contentEncoding, contentDisposition, expires, directive string
	noGuess                                                                            bool
	metadata, tags                                                                     keyValues
}

func (p props) flags() objectPropsFlags {
	md, tags := p.metadata, p.tags
	return objectPropsFlags{
		contentType: &p.contentType, noGuessMimeType: &p.noGuess, cacheControl: &p.cacheControl,
		contentEncoding: &p.contentEncoding, contentDisposition: &p.contentDisposition, expires: &p.expires,
		metadata: &md, metadataDirective: &p.directive, tags: &tags,
	}
}

// copierFor is a BucketCopier from source to dest with the flags of p applied.
func copierFor(t *testing.T, source, dest string, p props) (*BucketCopier, error) {
	t.Helper()
	src, err := parseLocation(source)
	if err != nil {
		t.Fatal(err)
	}
	dst, err := parseLocation(dest)
	if err != nil {
		t.Fatal(err)
	}
	cp := &BucketCopier{source: *src, dest: *dst}
	return cp, withObjectProps(p.flags())(cp)
}

func TestKeyValues(t *testing.T) {
	var kv keyValues
	for _, s := range []string{"a=1", "b=2,c=x y", "a=3", "empty="} {
		if err := kv.Set(s); err != nil {
			t.Fatalf("Set(%q): %v", s, err)
		}
	}
	if got := kv.String(); got != "a=3,b=2,c=x y,empty=" {
		t.Errorf("got %q", got)
	}
	for _, bad := range []string{"novalue", "=v", "a=1,b"} {
		if err := new(keyValues).Set(bad); err == nil {
			t.Errorf("Set(%q): no error", bad)
		}
	}
}

func TestParseExpiresFlag(t *testing.T) {
	want := time.Date(2027, 1, 31, 0, 0, 0, 0, time.UTC)
	for _, s := range []string{"2027-01-31T00:00:00Z", "2027-01-31", "Sun, 31 Jan 2027 00:00:00 GMT", "2027-01-31T10:00:00+10:00",
		"2027-01-31T00:00:00", "1801353600"} {
		got, err := parseExpiresFlag(s)
		if err != nil || !got.Equal(want) {
			t.Errorf("parseExpiresFlag(%q) = %v, %v; want %v", s, got, err, want)
		}
	}
	for _, bad := range []string{"next tuesday", "20270131", "0", "-1", "946684799"} {
		if _, err := parseExpiresFlag(bad); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
	if got, err := parseExpiresFlag("946684800"); err != nil || !got.Equal(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("946684800: %v, %v; want the start of 2000", got, err)
	}
}

func TestEncodeTags(t *testing.T) {
	if got := encodeTags(nil); got != nil {
		t.Errorf("no tags: %q, want nil", *got)
	}
	got := aws.ToString(encodeTags(map[string]string{"b": "x y", "a": "1&2", "c+d": ""}))
	if got != "a=1%262&b=x%20y&c%2Bd=" {
		t.Errorf("got %q", got)
	}
}

func TestWithObjectPropsUpload(t *testing.T) {
	cp, err := copierFor(t, t.TempDir(), "s3://b/p/", props{
		contentType: "text/plain", cacheControl: "max-age=60", contentEncoding: "gzip",
		contentDisposition: "attachment", expires: "2027-01-31", metadata: keyValues{"owner": "me"},
		tags: keyValues{"team": "a"},
	})
	if err != nil {
		t.Fatal(err)
	}
	tpl := cp.template
	if aws.ToString(tpl.ContentType) != "text/plain" || aws.ToString(tpl.CacheControl) != "max-age=60" ||
		aws.ToString(tpl.ContentEncoding) != "gzip" || aws.ToString(tpl.ContentDisposition) != "attachment" ||
		tpl.Expires == nil || tpl.Metadata["owner"] != "me" || aws.ToString(tpl.Tagging) != "team=a" {
		t.Errorf("template %+v", tpl)
	}
	if _, err := copierFor(t, t.TempDir(), "s3://b/", props{expires: "soon"}); err == nil {
		t.Error("--expires soon: no error")
	}
}

// --no-guess-mime-type leaves an object without --content-type with S3's default.
func TestNoGuessMimeType(t *testing.T) {
	cp, err := copierFor(t, t.TempDir(), "s3://b/", props{noGuess: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := cp.uploadContentType("a.html"); got != nil {
		t.Errorf("guessed %q with --no-guess-mime-type", *got)
	}
	cp.template.ContentType = aws.String("text/x-mine")
	if got := aws.ToString(cp.uploadContentType("a.html")); got != "text/x-mine" {
		t.Errorf("--content-type %q, want text/x-mine", got)
	}
}

// An S3 to S3 copy keeps the source's metadata unless --metadata-directive REPLACE, so it refuses the flags that would
// be ignored; --tags need no REPLACE, and a download takes the flags without a word.
func TestObjectPropsS3ToS3NeedsReplace(t *testing.T) {
	for _, p := range []props{{contentType: "a/b"}, {cacheControl: "x"}, {metadata: keyValues{"k": "v"}, directive: metadataCopy},
		{expires: "2027-01-31"}, {contentType: "a/b", directive: metadataCopy}} {
		if _, err := copierFor(t, "s3://a/", "s3://b/", p); err == nil || !strings.Contains(err.Error(), "REPLACE") {
			t.Errorf("%+v: %v, want a REPLACE error", p, err)
		}
	}
	for _, p := range []props{{contentType: "a/b", directive: metadataReplace}, {tags: keyValues{"k": "v"}},
		{noGuess: true}, {directive: metadataReplace}} {
		if _, err := copierFor(t, "s3://a/", "s3://b/", p); err != nil {
			t.Errorf("%+v: %v", p, err)
		}
	}
	if _, err := copierFor(t, "s3://a/", t.TempDir(), props{contentType: "a/b"}); err != nil {
		t.Errorf("a download: %v", err)
	}
	// As aws s3 cp, --metadata alone means REPLACE.
	cp, err := copierFor(t, "s3://a/", "s3://b/", props{metadata: keyValues{"k": "v"}, cacheControl: "x"})
	if err != nil || !cp.replaceMetadata {
		t.Errorf("--metadata alone: %v, replace %v; want REPLACE", err, cp != nil && cp.replaceMetadata)
	}
}

func TestCopyObjectWithProps(t *testing.T) {
	t.Run("COPY", func(t *testing.T) {
		cp, err := copierFor(t, "s3://a/", "s3://b/", props{tags: keyValues{"team": "a"}})
		if err != nil {
			t.Fatal(err)
		}
		in := copyObjectTemplate(cp.template, "b")
		if in.MetadataDirective != "" || in.TaggingDirective != types.TaggingDirectiveReplace || aws.ToString(in.Tagging) != "team=a" {
			t.Errorf("MetadataDirective %q, TaggingDirective %q, Tagging %q", in.MetadataDirective, in.TaggingDirective, aws.ToString(in.Tagging))
		}
		src := objectHeaders{ContentType: aws.String("image/png")}
		if got := cp.copyHeaders(src, "x.html"); aws.ToString(got.ContentType) != "image/png" {
			t.Errorf("COPY: Content-Type %q, want the source's", aws.ToString(got.ContentType))
		}
		tags, err := cp.copyTagging(func() (*string, error) { t.Error("read the source's tags"); return nil, nil })
		if err != nil || aws.ToString(tags) != "team=a" {
			t.Errorf("tags %q, %v", aws.ToString(tags), err)
		}
	})
	t.Run("REPLACE", func(t *testing.T) {
		cp, err := copierFor(t, "s3://a/", "s3://b/", props{directive: metadataReplace, cacheControl: "no-cache",
			metadata: keyValues{"k": "v"}})
		if err != nil {
			t.Fatal(err)
		}
		var in s3.CopyObjectInput
		replaceHeaders(&in, cp.copyHeaders(objectHeaders{ContentType: aws.String("image/png"),
			ContentDisposition: aws.String("inline")}, "dir/x.html"))
		if in.MetadataDirective != types.MetadataDirectiveReplace || aws.ToString(in.ContentType) != "text/html; charset=utf-8" ||
			aws.ToString(in.CacheControl) != "no-cache" || in.ContentDisposition != nil || in.Metadata["k"] != "v" {
			t.Errorf("CopyObject %+v: want REPLACE with the flags' headers alone and the type guessed from the key", in)
		}
		tags, err := cp.copyTagging(func() (*string, error) { return aws.String("src=1"), nil })
		if err != nil || aws.ToString(tags) != "src=1" {
			t.Errorf("without --tags: %q, %v; want the source's", aws.ToString(tags), err)
		}
	})
}

// A multipart server-side copy creates its upload with the flags' headers and tags, not the source's, when the
// CopyObjectInput replaces them.
func TestMultipartCopyReplaces(t *testing.T) {
	const part = MinCopyPartSize + 1
	stub := &stubCopyClient{size: 2 * part, meta: objectHeaders{ContentType: aws.String("image/png"),
		Metadata: map[string]string{"owner": "src"}}}
	cp, err := copierFor(t, "s3://src/", "s3://dest/", props{directive: metadataReplace, contentType: "text/x-new",
		metadata: keyValues{"owner": "flag"}, tags: keyValues{"team": "b"}})
	if err != nil {
		t.Fatal(err)
	}
	in := copyObjectTemplate(cp.template, "dest")
	in.Key = aws.String("copy/big.bin")
	replaceHeaders(&in, cp.copyHeaders(objectHeaders{}, "orig/big.bin"))
	c := NewCopyerWithClient(stub, func(c *Copyer) { c.PartSize = part })
	if _, err := c.Copy(&MultiCopyInput{Input: &in, Bucket: aws.String("src"), Key: aws.String("orig/big.bin")}); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if aws.ToString(stub.create.ContentType) != "text/x-new" || stub.create.Metadata["owner"] != "flag" ||
		aws.ToString(stub.create.Tagging) != "team=b" {
		t.Errorf("CreateMultipartUpload ContentType %q, Metadata %v, Tagging %q", aws.ToString(stub.create.ContentType),
			stub.create.Metadata, aws.ToString(stub.create.Tagging))
	}
	if stub.tagged != nil {
		t.Error("read the source's tags, which --tags replace")
	}
}

// cp and sync from disk send the flags' headers, metadata and tags with the PutObject of a small file and the
// CreateMultipartUpload of a large one.
func TestUploadSendsObjectProps(t *testing.T) {
	sizes := map[string]int64{"small.html": 10, "big.html": transferPartSize + 1}
	src := t.TempDir()
	sparseFiles(t, src, sizes)
	p := props{contentType: "text/x-flag", cacheControl: "max-age=60", contentEncoding: "gzip",
		contentDisposition: "attachment", expires: "2027-01-31", metadata: keyValues{"owner": "me"},
		tags: keyValues{"team": "a b"}}
	for _, cmd := range []string{"cp", "sync"} {
		t.Run(cmd, func(t *testing.T) {
			stub := newMultipartStub(0)
			var err error
			if cmd == "cp" {
				var cp *BucketCopier
				cp, err = NewBucketCopier(false, src, "s3://bucket/prefix", 4, nil, offlineSessionWith(t, stub),
					uploadTemplate(), "", true, false, withObjectProps(p.flags()))
				if err == nil {
					waitOrFail(t, func() { err = cp.copy() })
				}
			} else {
				var sy *BucketSyncer
				sy, err = NewSync(false, src, "s3://bucket/prefix", 4, nil, offlineSessionWith(t, stub),
					uploadTemplate(), "", false, withObjectProps(p.flags()))
				if err == nil {
					waitOrFail(t, func() { err = sy.sync() })
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			for name := range sizes {
				h := stub.headersOf("prefix/" + name)
				if h == nil {
					t.Fatalf("%s: no PutObject or CreateMultipartUpload", name)
				}
				for k, want := range map[string]string{"Content-Type": "text/x-flag", "Cache-Control": "max-age=60",
					"Content-Disposition": "attachment", "Expires": "Sun, 31 Jan 2027 00:00:00 GMT",
					"X-Amz-Meta-Owner": "me", "X-Amz-Tagging": "team=a%20b"} {
					if got := h.Get(k); got != want {
						t.Errorf("%s: %s %q, want %q", name, k, got, want)
					}
				}
				if !strings.Contains(h.Get("Content-Encoding"), "gzip") {
					t.Errorf("%s: Content-Encoding %q, want gzip", name, h.Get("Content-Encoding"))
				}
			}
		})
	}
}

// --no-guess-mime-type: an upload from disk sends no Content-Type at all, in one PutObject or a multipart upload.
func TestUploadNoGuessSendsNoType(t *testing.T) {
	sizes := map[string]int64{"small.html": 10, "big.html": transferPartSize + 1}
	src := t.TempDir()
	sparseFiles(t, src, sizes)
	stub := newMultipartStub(0)
	cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", 4, nil, offlineSessionWith(t, stub),
		uploadTemplate(), "", true, false, withObjectProps(props{noGuess: true}.flags()))
	if err == nil {
		waitOrFail(t, func() { err = cp.copy() })
	}
	if err != nil {
		t.Fatal(err)
	}
	types := stub.contentTypes()
	for name := range sizes {
		// Not even the application/octet-stream the SDK gives a PutObject with a body and none (issue 160).
		if got, ok := types["prefix/"+name]; !ok || got != "" {
			t.Errorf("%s: Content-Type %q (sent: %v), want none", name, got, ok)
		}
		// Removed before signing: SigV4 doesn't sign a header that isn't sent.
		if auth := stub.headersOf("prefix/" + name).Get("Authorization"); !strings.Contains(auth, "SignedHeaders=") ||
			strings.Contains(strings.ToLower(auth), "content-type") {
			t.Errorf("%s: Authorization %q, want SignedHeaders without content-type", name, auth)
		}
	}
}
