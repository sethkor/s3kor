package main

import (
	"mime"
	"path/filepath"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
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

// uploadContentType is the Content-Type to upload the local file at path with, or nil for S3's default. A type the
// upload template already has wins. The override flags of https://github.com/sethkor/s3kor/issues/117 belong here:
// --content-type sets the template's type, and --no-guess-mime-type returns it (nil, if unset) before the guess.
func (cp *BucketCopier) uploadContentType(path string) *string {
	if cp.template.ContentType != nil {
		return cp.template.ContentType
	}
	if t := contentTypeFor(path); t != "" {
		return aws.String(t)
	}
	return nil
}
