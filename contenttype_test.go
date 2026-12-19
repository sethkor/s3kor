package main

import (
	"mime"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func TestContentTypeFor(t *testing.T) {
	for name, want := range map[string]string{
		"index.html":              "text/html; charset=utf-8",
		"INDEX.HTML":              "text/html; charset=utf-8",
		"site/Page.Htm":           "text/html; charset=utf-8",
		"style.css":               "text/css; charset=utf-8",
		"app.js":                  "text/javascript; charset=utf-8",
		"mod.mjs":                 "text/javascript; charset=utf-8",
		"data.json":               "application/json",
		"logo.svg":                "image/svg+xml",
		"a.png":                   "image/png",
		"a.JPG":                   "image/jpeg",
		"a.jpeg":                  "image/jpeg",
		"a.gif":                   "image/gif",
		"a.webp":                  "image/webp",
		"favicon.ico":             "image/x-icon",
		"notes.txt":               "text/plain; charset=utf-8",
		"feed.xml":                "application/xml",
		"doc.pdf":                 "application/pdf",
		"m.wasm":                  "application/wasm",
		"f.woff":                  "font/woff",
		"f.woff2":                 "font/woff2",
		"v.mp4":                   "video/mp4",
		"a.zip":                   "application/zip",
		"a.tar.gz":                "application/gzip",
		"a.tar":                   "application/x-tar",
		"t.csv":                   "text/csv; charset=utf-8",
		"README.md":               "text/markdown; charset=utf-8",
		"no-extension":            "",
		"dir.d/no-extension":      "",
		"trailing.":               "",
		"x.s3kor-unknown-ext":     "",
		filepath.Join("a", "b.c"): mime.TypeByExtension(".c"), // not in the table: the mime package's, if any
	} {
		if got := contentTypeFor(name); got != want {
			t.Errorf("contentTypeFor(%q) = %q, want %q", name, got, want)
		}
	}
}

// Every built-in type is a valid media type under a lower-case extension, and follows the charset rule: a text/*
// type says charset=utf-8, any other has no parameters.
func TestWebContentTypes(t *testing.T) {
	for ext, typ := range webContentTypes {
		if !strings.HasPrefix(ext, ".") || ext != strings.ToLower(ext) {
			t.Errorf("%q: want a lower-case extension with its dot", ext)
		}
		media, params, err := mime.ParseMediaType(typ)
		if err != nil {
			t.Errorf("%s: %q: %v", ext, typ, err)
			continue
		}
		if strings.HasPrefix(media, "text/") {
			if len(params) != 1 || params["charset"] != "utf-8" {
				t.Errorf("%s: %q, want only charset=utf-8", ext, typ)
			}
		} else if len(params) != 0 {
			t.Errorf("%s: %q, want no parameters", ext, typ)
		}
	}
}

// A Content-Type in the upload template (issue 117's --content-type) wins over the guess.
func TestUploadContentTypeTemplateWins(t *testing.T) {
	cp := &BucketCopier{}
	if got := aws.ToString(cp.uploadContentType("a.html")); got != "text/html; charset=utf-8" {
		t.Errorf("guessed %q, want text/html; charset=utf-8", got)
	}
	if got := cp.uploadContentType("no-extension"); got != nil {
		t.Errorf("no extension: %q, want nil", *got)
	}
	cp.template.ContentType = aws.String("application/x-custom")
	if got := aws.ToString(cp.uploadContentType("a.html")); got != "application/x-custom" {
		t.Errorf("with the template's type: %q, want application/x-custom", got)
	}
}

// https://github.com/sethkor/s3kor/issues/124: cp and sync from disk send each file's Content-Type, with the
// PutObject of a file of up to one part and the CreateMultipartUpload of a larger one, and none for an unknown
// extension.
func TestUploadSendsContentType(t *testing.T) {
	sizes := map[string]int64{
		"page.HTML":           10,                   // PutObject
		"style.css":           transferPartSize + 1, // CreateMultipartUpload
		"data.json":           20,
		"video.mp4":           transferPartSize*2 + 1,
		"no-extension":        30,
		"notes.s3kor-unknown": 40, // an extension nothing knows
	}
	want := map[string]string{
		"page.HTML": "text/html; charset=utf-8",
		"style.css": "text/css; charset=utf-8",
		"data.json": "application/json",
		"video.mp4": "video/mp4",
	}
	src := t.TempDir()
	sparseFiles(t, src, sizes)
	for _, cmd := range []string{"cp", "sync"} {
		t.Run(cmd, func(t *testing.T) {
			stub := newMultipartStub(0)
			var err error
			if cmd == "cp" {
				var cp *BucketCopier
				cp, err = NewBucketCopier(false, src, "s3://bucket/prefix", 4, nil, offlineSessionWith(t, stub),
					uploadTemplate(), "", true, false)
				if err == nil {
					waitOrFail(t, func() { err = cp.copy() })
				}
			} else {
				var sy *BucketSyncer
				sy, err = NewSync(false, src, "s3://bucket/prefix", 4, nil, offlineSessionWith(t, stub),
					uploadTemplate(), "", false)
				if err == nil {
					waitOrFail(t, func() { err = sy.sync() })
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			checkUploaded(t, stub.uploaded(), "prefix", sizes)
			types := stub.contentTypes()
			for name := range sizes {
				got, ok := types["prefix/"+name]
				if !ok {
					t.Errorf("%s: no PutObject or CreateMultipartUpload", name)
					continue
				}
				if w, known := want[name]; known && got != w {
					t.Errorf("%s: Content-Type %q, want %q", name, got, w)
				} else if !known && got != "" {
					// None at all, not the SDK's application/octet-stream (issue 160), so S3 stores its default.
					t.Errorf("%s: Content-Type %q, want none", name, got)
				}
			}
		})
	}
}
