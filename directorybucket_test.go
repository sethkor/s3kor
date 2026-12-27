package main

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const testDirectoryBucket = "b--use1-az4--x-s3"

// directoryStub answers for S3 with one object, p/a.txt, in every bucket, and keeps the headers of each request that
// creates an object (PutObject, CopyObject, CreateMultipartUpload), by its URL's host and path.
type directoryStub struct {
	mu     sync.Mutex
	writes map[string]http.Header
}

func newDirectoryStub() *directoryStub {
	return &directoryStub{writes: map[string]http.Header{}}
}

func (s *directoryStub) Do(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			return nil, err
		}
	}
	q := r.URL.Query()
	if (r.Method == http.MethodPut && !q.Has("partNumber")) || q.Has("uploads") {
		s.mu.Lock()
		s.writes[r.URL.Host+r.URL.Path] = r.Header.Clone()
		s.mu.Unlock()
	}
	var resp *http.Response
	switch {
	case q.Has("session"): // S3 Express's CreateSession
		resp = okResponse(`<CreateSessionResult><Credentials><SessionToken>t</SessionToken>` +
			`<SecretAccessKey>s</SecretAccessKey><AccessKeyId>a</AccessKeyId>` +
			`<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>`)
	case q.Has("uploads"):
		resp = okResponse(`<InitiateMultipartUploadResult><UploadId>up</UploadId></InitiateMultipartUploadResult>`)
	case q.Has("uploadId") && r.Method == http.MethodPost:
		resp = okResponse(`<CompleteMultipartUploadResult><ETag>"e"</ETag></CompleteMultipartUploadResult>`)
	case r.Header.Get("X-Amz-Copy-Source") != "":
		resp = okResponse(`<CopyObjectResult><ETag>"e"</ETag></CopyObjectResult>`)
	case q.Has("list-type") && strings.Contains(r.URL.Host, "--x-s3") && q.Get("prefix") != "" && !strings.HasSuffix(q.Get("prefix"), "/"):
		resp = okResponse(s3Error("InvalidRequest")) // only whole folders are listed there
		resp.StatusCode = http.StatusBadRequest
	case q.Has("list-type") && strings.HasPrefix(r.URL.Host, "src."):
		resp = okResponse(`<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>p/a.txt</Key><Size>1</Size>` +
			`<ETag>"e"</ETag><LastModified>2026-01-01T00:00:00Z</LastModified></Contents></ListBucketResult>`)
	case q.Has("list-type"):
		resp = okResponse(`<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`)
	case r.Method == http.MethodGet:
		resp = okResponse("x")
	default:
		resp = okResponse("")
	}
	resp.Header.Set("ETag", `"e"`)
	return resp, nil
}

// checkWrite fails unless one object whose key ends in suffix was written, with exactly want of the headers that a
// directory bucket is particular about.
func (s *directoryStub) checkWrite(t *testing.T, suffix string, want map[string]string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	found := 0
	for name, h := range s.writes {
		if !strings.HasSuffix(name, suffix) {
			continue
		}
		found++
		for _, header := range []string{"X-Amz-Acl", "X-Amz-Storage-Class", "X-Amz-Server-Side-Encryption",
			"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id", "X-Amz-Tagging"} {
			if got := h.Get(header); got != want[header] {
				t.Errorf("%s: %s %q, want %q", name, header, got, want[header])
			}
		}
	}
	if found != 1 {
		t.Errorf("%d writes of %s, want 1: %v", found, suffix, s.writes)
	}
}

// defaultWriteHeaders is what a general purpose bucket is sent for defaultUploadTemplate with class.
func defaultWriteHeaders(class string) map[string]string {
	return map[string]string{"X-Amz-Storage-Class": class}
}

// https://github.com/sethkor/s3kor/issues/337: every write to a directory bucket once sent the default of
// --storage-class (and those --acl and --sse then had), and S3 refused it. A general purpose bucket still gets it.
func TestDirectoryBucketWrites(t *testing.T) {
	src := t.TempDir()
	sparseFiles(t, src, map[string]int64{"small.bin": 10, "large.bin": transferPartSize + 1})
	run := func(t *testing.T, cmd, source, bucket string) *directoryStub {
		t.Helper()
		stub := newDirectoryStub()
		sess, dest := offlineSessionWith(t, stub), "s3://"+bucket+"/d"
		var err error
		if cmd == "sync" {
			var sy *BucketSyncer
			if sy, err = NewSync(false, source, dest, 4, nil, sess, defaultUploadTemplate(), "", false); err == nil {
				waitOrFail(t, func() { err = sy.sync() })
			}
		} else {
			var cp *BucketCopier
			if cp, err = NewBucketCopier(false, source, dest, 4, nil, sess, defaultUploadTemplate(), "", true, false); err == nil {
				waitOrFail(t, func() { err = cp.copy() })
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		return stub
	}
	for bucket, want := range map[string]map[string]string{testDirectoryBucket: nil, "general": defaultWriteHeaders("STANDARD")} {
		for _, cmd := range []string{"cp", "sync"} {
			t.Run(cmd+" up to "+bucket, func(t *testing.T) {
				stub := run(t, cmd, src, bucket)
				stub.checkWrite(t, "small.bin", want) // PutObject
				stub.checkWrite(t, "large.bin", want) // CreateMultipartUpload
			})
			t.Run(cmd+" S3 to S3 to "+bucket, func(t *testing.T) {
				run(t, cmd, "s3://src/p/", bucket).checkWrite(t, "a.txt", want) // CopyObject
			})
		}
	}
}

// The archive and its manifest can go to different buckets, so each is sent what its own bucket takes. --storage-class
// is the archive's alone, so it doesn't stop a manifest going to a directory bucket.
func TestDirectoryBucketTar(t *testing.T) {
	for _, tt := range []struct {
		name, tar, manifest       string
		class                     tmtypes.StorageClass // --storage-class, if given
		wantArchive, wantManifest map[string]string
	}{
		{"archive in a directory bucket", testDirectoryBucket, "general", "", nil, defaultWriteHeaders("STANDARD")},
		{"manifest in a directory bucket", "general", testDirectoryBucket, tmtypes.StorageClassGlacier,
			defaultWriteHeaders("GLACIER"), nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stub := newDirectoryStub()
			template, given := defaultUploadTemplate(), uploadFlagsGiven{storageClass: tt.class != ""}
			if tt.class != "" {
				template.StorageClass = tt.class
			}
			cp, err := NewTarUploader(false, "s3://src/p/", "s3://"+tt.tar+"/arc.tar", "s3://"+tt.manifest+"/arc.json", 4, nil,
				offlineSessionWith(t, stub), template, "", false, withUploadFlagsGiven(&given))
			if err != nil {
				t.Fatal(err)
			}
			waitOrFail(t, func() { err = cp.copy() })
			if err != nil {
				t.Fatal(err)
			}
			stub.checkWrite(t, "arc.tar", tt.wantArchive)
			stub.checkWrite(t, "arc.json", tt.wantManifest)
		})
	}
}

// What a given flag does to a directory bucket: --sse is sent, and one that S3 would refuse for every object is an
// error before any write.
func TestDirectoryBucketFlags(t *testing.T) {
	type input = transfermanager.UploadObjectInput
	for _, tt := range []struct {
		name    string
		change  func(*input)
		given   uploadFlagsGiven
		want    string // ACL|class|encryption sent
		wantErr string
	}{
		{name: "none given", want: "||"},
		{name: "--sse", want: "||AES256",
			change: func(in *input) { in.ServerSideEncryption = tmtypes.ServerSideEncryptionAes256 }},
		{name: "--sse-kms-key-id", want: "||aws:kms",
			change: func(in *input) { *in = flagsUploadTemplate("", "STANDARD", "", "key") }},
		{name: "a Local Zone's class", given: uploadFlagsGiven{storageClass: true}, want: "|ONEZONE_IA|",
			change: func(in *input) { in.StorageClass = tmtypes.StorageClassOnezoneIa }},
		{name: "--storage-class STANDARD", given: uploadFlagsGiven{storageClass: true}, wantErr: "--storage-class STANDARD"},
		{name: "--storage-class S3KOR_OPT_IA", given: uploadFlagsGiven{storageClass: true},
			change: func(in *input) { in.StorageClass = StorageClassOptimizeIA }, wantErr: "--storage-class S3KOR_OPT_IA"},
		{name: "--acl private", wantErr: "--acl private",
			change: func(in *input) { in.ACL = tmtypes.ObjectCannedACLPrivate }},
		{name: "--tags", change: func(in *input) { in.Tagging = aws.String("a=b") }, wantErr: "--tags"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			in := defaultUploadTemplate()
			if tt.change != nil {
				tt.change(&in)
			}
			stub := newDirectoryStub()
			cp, err := NewBucketCopier(false, t.TempDir(), "s3://"+testDirectoryBucket+"/", 2, nil,
				offlineSessionWith(t, stub), in, "", true, false, withUploadFlagsGiven(&tt.given))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) || !strings.Contains(err.Error(), "directory bucket") {
					t.Fatalf("error %v, want one about %s and a directory bucket", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := fmt.Sprintf("%s|%s|%s", cp.template.ACL, cp.template.StorageClass, cp.template.ServerSideEncryption); got != tt.want {
				t.Errorf("ACL|class|encryption %q, want %q", got, tt.want)
			}
		})
	}
}

// What the commands' flags give: --acl and --sse have no default, so without them the template has neither
// (https://github.com/sethkor/s3kor/issues/364), and --storage-class given with its default's value still counts as
// given.
func TestUploadFlagsGiven(t *testing.T) {
	for cmd, f := range map[string]struct {
		given                *uploadFlagsGiven
		acl, sse, class, key *string
	}{
		"cp":   {&cpGiven, cpACL, cpSSE, cpStorageClass, cpSSEKMSKeyID},
		"mv":   {&mvGiven, mvACL, mvSSE, mvStorageClass, mvSSEKMSKeyID},
		"sync": {&syncGiven, syncACL, syncSSE, syncStorageClass, syncSSEKMSKeyID},
	} {
		t.Run(cmd, func(t *testing.T) {
			given, acl, sse, class := *f.given, *f.acl, *f.sse, *f.class
			t.Cleanup(func() { *f.given, *f.acl, *f.sse, *f.class = given, acl, sse, class })
			for _, tt := range []struct {
				args []string
				want uploadFlagsGiven
				sent string // ACL|class|encryption in the template
			}{
				{[]string{"--acl", "private", "--sse=AES256", "--storage-class", "STANDARD"},
					uploadFlagsGiven{storageClass: true}, "private|STANDARD|AES256"},
				{nil, uploadFlagsGiven{}, "|STANDARD|"},
			} {
				*f.given, *f.acl, *f.sse = uploadFlagsGiven{}, "", "" // as at the start: a parse resets no flag without a default
				if _, err := app.Parse(append([]string{cmd, "a", "s3://b/"}, tt.args...)); err != nil {
					t.Fatal(err)
				}
				if *f.given != tt.want {
					t.Errorf("%v: given %+v, want %+v", tt.args, *f.given, tt.want)
				}
				in := flagsUploadTemplate(*f.acl, *f.class, *f.sse, *f.key)
				if got := fmt.Sprintf("%s|%s|%s", in.ACL, in.StorageClass, in.ServerSideEncryption); got != tt.sent {
					t.Errorf("%v: ACL|class|encryption %q, want %q", tt.args, got, tt.sent)
				}
			}
		})
	}
}

// A directory bucket lists only prefixes ending in /, so the folder is listed for any other, and only what the prefix
// starts is kept. Other buckets are asked for the prefix itself.
func TestListWholeFolders(t *testing.T) {
	for _, tt := range []struct{ bucket, prefix, asked, want string }{
		{testDirectoryBucket, "d/ab", "d/", "d/ab d/abc/"},
		{testDirectoryBucket, "d/", "d/", "d/a d/ab d/abc/"},
		{testDirectoryBucket, "d", "", "d/a d/ab d/abc/"},
		{"general", "d/ab", "d/ab", "d/a d/ab d/abc/"}, // as S3 answered: nothing is filtered
	} {
		t.Run(tt.bucket+" "+tt.prefix, func(t *testing.T) {
			asked := "none"
			fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
				q := r.URL.Query()
				if q.Has("session") {
					return 200, nil, `<CreateSessionResult><Credentials><SessionToken>t</SessionToken>` +
						`<SecretAccessKey>s</SecretAccessKey><AccessKeyId>a</AccessKeyId>` +
						`<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>`
				}
				asked = q.Get("prefix")
				return 200, nil, `<ListBucketResult><Contents><Key>d/a</Key></Contents><Contents><Key>d/ab</Key></Contents>` +
					`<CommonPrefixes><Prefix>d/abc/</Prefix></CommonPrefixes></ListBucketResult>`
			}}
			in := &s3.ListObjectsV2Input{Bucket: aws.String(tt.bucket), Prefix: aws.String(tt.prefix)}
			out, err := offlineSessionWith(t, fake).s3Client().ListObjectsV2(t.Context(), in)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, o := range out.Contents {
				got = append(got, aws.ToString(o.Key))
			}
			for _, p := range out.CommonPrefixes {
				got = append(got, aws.ToString(p.Prefix))
			}
			if asked != tt.asked || strings.Join(got, " ") != tt.want {
				t.Errorf("asked for %q and got %q, want %q and %q", asked, got, tt.asked, tt.want)
			}
			if aws.ToString(in.Prefix) != tt.prefix {
				t.Errorf("the caller's input was changed to %q", aws.ToString(in.Prefix))
			}
		})
	}
}

// The same for a listing of unfinished multipart uploads.
func TestListWholeFoldersUploads(t *testing.T) {
	for _, tt := range []struct{ bucket, prefix, asked, want string }{
		{testDirectoryBucket, "d/ab", "d/", "d/ab d/abc"},
		{testDirectoryBucket, "d/", "d/", "d/a d/ab d/abc"},
		{testDirectoryBucket, "d", "", "d/a d/ab d/abc"},
		{"general", "d/ab", "d/ab", "d/a d/ab d/abc"}, // as S3 answered: nothing is filtered
	} {
		t.Run(tt.bucket+" "+tt.prefix, func(t *testing.T) {
			asked := "none"
			fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
				q := r.URL.Query()
				if q.Has("session") {
					return 200, nil, `<CreateSessionResult><Credentials><SessionToken>t</SessionToken>` +
						`<SecretAccessKey>s</SecretAccessKey><AccessKeyId>a</AccessKeyId>` +
						`<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>`
				}
				if !q.Has("uploads") {
					t.Errorf("unexpected %s %s", r.Method, r.URL)
				}
				asked = q.Get("prefix")
				return 200, nil, `<ListMultipartUploadsResult><Upload><Key>d/a</Key><UploadId>1</UploadId></Upload>` +
					`<Upload><Key>d/ab</Key><UploadId>2</UploadId></Upload>` +
					`<Upload><Key>d/abc</Key><UploadId>3</UploadId></Upload></ListMultipartUploadsResult>`
			}}
			in := &s3.ListMultipartUploadsInput{Bucket: aws.String(tt.bucket), Prefix: aws.String(tt.prefix)}
			out, err := offlineSessionWith(t, fake).s3Client().ListMultipartUploads(t.Context(), in)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, u := range out.Uploads {
				got = append(got, aws.ToString(u.Key))
			}
			if asked != tt.asked || strings.Join(got, " ") != tt.want {
				t.Errorf("asked for %q and got %q, want %q and %q", asked, got, tt.asked, tt.want)
			}
			if aws.ToString(in.Prefix) != tt.prefix {
				t.Errorf("the caller's input was changed to %q", aws.ToString(in.Prefix))
			}
		})
	}
}

// The SDK signs every request to a directory bucket with a session's credentials, and once crashed s3kor for want of
// any with --no-sign-request (https://github.com/sethkor/s3kor/issues/391).
func TestDirectoryBucketNoSignRequest(t *testing.T) {
	for _, bucket := range []string{testDirectoryBucket, "ap--use1-az4--xa-s3"} {
		for _, endpoint := range []*string{nil, aws.String("https://s3.example.com")} {
			t.Run(bucket+" "+aws.ToString(endpoint), func(t *testing.T) {
				defer func() {
					if r := recover(); r != nil {
						t.Errorf("panicked: %v", r)
					}
				}()
				fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 403, nil, s3Error("AccessDenied") }}
				sess := offlineSessionWith(t, fake)
				sess.cfg.Credentials, sess.endpoint = aws.AnonymousCredentials{}, endpoint
				_, err := sess.s3Client().HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String("k")})
				if err == nil || !strings.Contains(err.Error(), bucket+" is a directory bucket") ||
					!strings.Contains(err.Error(), "--no-sign-request") || len(fake.calls) != 0 {
					t.Errorf("error %v, requests %q; want one naming the bucket and the flag, and none", err, fake.calls)
				}
			})
		}
	}
}
