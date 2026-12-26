package main

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
)

// defaultUploadTemplate is the upload template of a command given no upload flags.
func defaultUploadTemplate() transfermanager.UploadObjectInput {
	return flagsUploadTemplate("", "STANDARD", "", "")
}

// https://github.com/sethkor/s3kor/issues/364: every write sends an ACL and server-side encryption only when --acl and
// --sse (or --sse-kms-key-id) are given, private and AES256 included, so that a bucket's own default encryption applies
// and s3:PutObjectAcl isn't needed. Each path is a request made its own way: one PutObject or CreateMultipartUpload from
// disk, stdin or, with --dest-profile, a download; CopyObject; the server-side copy in parts; an archive and its manifest.
// That the flags themselves have no default is TestUploadFlagsGiven's.
func TestWritesSendGivenHeadersOnly(t *testing.T) {
	const acl, sse, kmsKey = "X-Amz-Acl", "X-Amz-Server-Side-Encryption", "X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"
	small, large := int64(10), int64(transferPartSize+1)
	src := t.TempDir()
	sparseFiles(t, src, map[string]int64{"small.bin": small, "large.bin": large})

	type template = transfermanager.UploadObjectInput
	// copyBucket copies source, whose objects are sizes, to s3://dest/d, and returns what created each object there.
	copyBucket := func(t *testing.T, source string, sizes map[string]int64, in template, serverSide bool) *directoryStub {
		t.Helper()
		stub := newDirectoryStub()
		cp, err := NewBucketCopier(false, source, "s3://dest/d/", 4, nil,
			offlineSessionWith(t, remoteCopyStub(sizes, stub.Do)), in, "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		cp.serverSide = serverSide // false: as --dest-profile sets it
		waitOrFail(t, func() { err = cp.copy() })
		if err != nil {
			t.Fatal(err)
		}
		return stub
	}
	for _, tt := range []struct {
		name     string
		template template
		want     map[string]string
	}{
		{"no flags", defaultUploadTemplate(), nil},
		{"--acl private --sse AES256", flagsUploadTemplate("private", "STANDARD", "AES256", ""),
			map[string]string{acl: "private", sse: "AES256"}},
		{"--sse aws:kms", flagsUploadTemplate("", "STANDARD", "aws:kms", ""), map[string]string{sse: "aws:kms"}},
		{"--sse-kms-key-id", flagsUploadTemplate("", "STANDARD", "", "key"),
			map[string]string{sse: "aws:kms", kmsKey: "key"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			want := map[string]string{"X-Amz-Storage-Class": "STANDARD"}
			for k, v := range tt.want {
				want[k] = v
			}
			t.Run("upload", func(t *testing.T) {
				stub := copyBucket(t, src, nil, tt.template, true)
				stub.checkWrite(t, "small.bin", want)
				stub.checkWrite(t, "large.bin", want)
			})
			t.Run("server-side copy", func(t *testing.T) {
				stub := copyBucket(t, "s3://src/p/", map[string]int64{"p/one": small, "p/parts": MaxCopyPartSize + 1}, tt.template, true)
				stub.checkWrite(t, "/one", want)
				stub.checkWrite(t, "/parts", want)
			})
			t.Run("--dest-profile", func(t *testing.T) {
				stub := copyBucket(t, "s3://src/p/", map[string]int64{"p/one": small, "p/parts": large}, tt.template, false)
				stub.checkWrite(t, "/one", want)
				stub.checkWrite(t, "/parts", want)
			})
			t.Run("stdin", func(t *testing.T) {
				for _, size := range []int64{small, large} {
					stub := newDirectoryStub()
					cp, err := NewBucketCopier(false, "-", "s3://dest/key", 4, nil, offlineSessionWith(t, stub), tt.template, "",
						false, false, withStreams(), withTransferSizes(transferSizes{part: transferPartSize}))
					if err != nil {
						t.Fatal(err)
					}
					cp.stdin = bytes.NewReader(make([]byte, size))
					waitOrFail(t, func() { err = cp.copy() })
					if err != nil {
						t.Fatal(err)
					}
					stub.checkWrite(t, "/key", want)
				}
			})
			t.Run("--tar", func(t *testing.T) {
				for name, tar := range map[string]struct {
					opts   []copierOption
					writes int
				}{
					"one archive": {nil, 2},                                     // and its manifest
					"split":       {[]copierOption{withTarSplit(testSplit)}, 3}, // the same, and the index
				} {
					dest := newStreamStub()
					if err := (tarToS3{source: tarStub(map[string]tarObject{"k": {body: pattern(1000)}}, 0), dest: listedStub{dest},
						manifest: "s3://dest/m.jsonl", template: tt.template, opts: tar.opts}).run(t); err != nil {
						t.Fatal(err)
					}
					if len(dest.headers) != tar.writes {
						t.Errorf("%s: %d objects written, want %d", name, len(dest.headers), tar.writes)
					}
					for key, h := range dest.headers {
						checkSent(t, name+": "+key, h, map[string]string{acl: tt.want[acl], sse: tt.want[sse], kmsKey: tt.want[kmsKey]})
					}
				}
			})
		})
	}
}

// checkSent fails unless h has exactly want of the headers want names, "" for one that mustn't be sent.
func checkSent(t *testing.T, what string, h http.Header, want map[string]string) {
	t.Helper()
	for header, v := range want {
		if got := h.Get(header); got != v {
			t.Errorf("%s: %s %q, want %q", what, header, got, v)
		}
	}
}
