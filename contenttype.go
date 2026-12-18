package main

import (
	"context"
	"mime"
	"path/filepath"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// webContentTypes are the Content-Types of common web and archive files, which take precedence over the mime
// package's, so an upload's type for these doesn't depend on the host: mime.TypeByExtension adds the host's own
// table (mime.types files on Unix, the registry on Windows), which differs between systems and is missing in minimal
// containers. Keys are lower case, with the dot.
//
// The charset rule is mime's own: a text/* type says "; charset=utf-8", every other type has no parameters.
var webContentTypes = map[string]string{
	".avif":        "image/avif",
	".cjs":         "text/javascript; charset=utf-8",
	".css":         "text/css; charset=utf-8",
	".csv":         "text/csv; charset=utf-8",
	".gif":         "image/gif",
	".gz":          "application/gzip",
	".htm":         "text/html; charset=utf-8",
	".html":        "text/html; charset=utf-8",
	".ico":         "image/x-icon",
	".jpeg":        "image/jpeg",
	".jpg":         "image/jpeg",
	".js":          "text/javascript; charset=utf-8",
	".json":        "application/json",
	".map":         "application/json",
	".md":          "text/markdown; charset=utf-8",
	".mjs":         "text/javascript; charset=utf-8",
	".mp3":         "audio/mpeg",
	".mp4":         "video/mp4",
	".otf":         "font/otf",
	".pdf":         "application/pdf",
	".png":         "image/png",
	".svg":         "image/svg+xml",
	".tar":         "application/x-tar",
	".tgz":         "application/gzip",
	".ttf":         "font/ttf",
	".txt":         "text/plain; charset=utf-8",
	".wasm":        "application/wasm",
	".webm":        "video/webm",
	".webmanifest": "application/manifest+json",
	".webp":        "image/webp",
	".woff":        "font/woff",
	".woff2":       "font/woff2",
	".xml":         "application/xml",
	".yaml":        "application/yaml",
	".yml":         "application/yaml",
	".zip":         "application/zip",
}

// contentTypeFor is the Content-Type for a file named name, from its extension matched in any case: webContentTypes,
// then mime.TypeByExtension, whose text/* types also say "; charset=utf-8". It is "" for a name with no extension or
// one neither knows, which leaves S3's default.
func contentTypeFor(name string) string {
	ext := strings.ToLower(filepath.Ext(name))
	if ext == "" {
		return ""
	}
	if t, ok := webContentTypes[ext]; ok {
		return t
	}
	return mime.TypeByExtension(ext)
}

// uploadContentType is the Content-Type to upload the local file at path with (or, with --metadata-directive
// REPLACE, to copy the object at that key with), or nil for S3's default. --content-type, the template's, wins;
// --no-guess-mime-type turns the guess from the extension off.
func (cp *BucketCopier) uploadContentType(path string) *string {
	if cp.template.ContentType != nil {
		return cp.template.ContentType
	}
	if cp.noGuessMimeType {
		return nil
	}
	if t := contentTypeFor(path); t != "" {
		return aws.String(t)
	}
	return nil
}

// putOptions is the upload manager's option for uploads without --content-type: its PutObject sends no Content-Type
// for an object that has none (--no-guess-mime-type, or an extension nothing knows), so S3 gives the object its own
// default (binary/octet-stream), as it does for an object uploaded in parts and as aws s3 cp's objects get. Without it the SDK's serializer sends application/octet-stream with a PutObject that has a body
// and no Content-Type (https://github.com/sethkor/s3kor/issues/160); CreateMultipartUpload has no body, so it sends
// none there already. UploadPart still sends the SDK's, but a part's Content-Type doesn't become the object's.
func (cp *BucketCopier) putOptions(o *transfermanager.Options) {
	if cp.template.ContentType == nil {
		o.S3 = noDefaultContentTypeClient{o.S3}
	}
}

// noDefaultContentTypeClient is an S3 client whose PutObject sends no Content-Type for an input without one.
type noDefaultContentTypeClient struct{ transfermanager.S3APIClient }

func (c noDefaultContentTypeClient) PutObject(ctx context.Context, in *s3.PutObjectInput,
	optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	return c.S3APIClient.PutObject(ctx, in, slices.Concat(optFns, []func(*s3.Options){withoutDefaultContentType})...)
}

// withoutDefaultContentType adds dropDefaultContentType to a request's middleware stack, right after the serializer
// that sets the default: in the serialize step, so before SigV4 signs the headers in the finalize step.
func withoutDefaultContentType(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		return stack.Serialize.Insert(dropDefaultContentType{}, "OperationSerializer", middleware.After)
	})
}

// dropDefaultContentType removes the Content-Type the serializer gave a PutObject whose input has none. It checks the
// input rather than smithyhttp.GetIsContentTypeDefaultValue, which this SDK's serializer doesn't set.
type dropDefaultContentType struct{}

func (dropDefaultContentType) ID() string { return "s3korDropDefaultContentType" }

func (dropDefaultContentType) HandleSerialize(ctx context.Context, in middleware.SerializeInput,
	next middleware.SerializeHandler) (middleware.SerializeOutput, middleware.Metadata, error) {
	put, ok := in.Parameters.(*s3.PutObjectInput)
	if req, isHTTP := in.Request.(*smithyhttp.Request); ok && isHTTP && put.ContentType == nil {
		req.Header.Del("Content-Type")
	}
	return next.HandleSerialize(ctx, in)
}
