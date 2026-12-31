package main

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestSyncDeleteLimit(t *testing.T) {
	tests := []struct {
		name        string
		deleteExtra bool
		max         int
		set         bool
		want        int
		wantErr     bool
	}{
		{"no --max-delete", true, 0, false, -1, false},
		{"neither flag", false, 0, false, -1, false},
		{"a limit", true, 5, true, 5, false},
		{"0 is a limit", true, 0, true, 0, false},
		{"--max-delete without --delete", false, 5, true, 0, true},
		{"negative", true, -1, true, 0, true},
	}
	for _, tt := range tests {
		got, err := syncDeleteLimit(tt.deleteExtra, tt.max, tt.set)
		if (err != nil) != tt.wantErr || (err == nil && got != tt.want) {
			t.Errorf("%s: syncDeleteLimit = %d, %v; want %d, error %v", tt.name, got, err, tt.want, tt.wantErr)
		}
	}
}

// syncerFor is a syncer from source to dest with --delete, holding destMap's keys and what the source has (seen),
// with clients for AWS that nothing is sent through: for the parts of --delete that are only about keys.
func syncerFor(t *testing.T, source, dest string, destKeys, seen []string) *BucketSyncer {
	t.Helper()
	src, err := parseLocation(source)
	if err != nil {
		t.Fatal(err)
	}
	dst, err := parseLocation(dest)
	if err != nil {
		t.Fatal(err)
	}
	svc := s3.New(s3.Options{})
	sy := &BucketSyncer{BucketCopier: &BucketCopier{source: *src, dest: *dst, svc: svc, destSvc: svc},
		destMap: map[string]objDateSize{}}
	sy.withDelete(-1)
	for _, k := range destKeys {
		sy.destMap[k] = objDateSize{}
	}
	for _, k := range seen {
		sy.sawSource(k)
	}
	return sy
}

// On a case-sensitive file system, a sync to a local folder deletes the same files through the join and the map path
// (--no-merge-join): a file beside the one a source key has exactly, but for case, goes; one that differs only in case
// from a key with no file of its own stays (https://github.com/sethkor/s3kor/issues/146).
func TestSyncDeleteDownloadCase(t *testing.T) {
	for _, noJoin := range []bool{false, true} {
		t.Run(map[bool]string{false: "join", true: "map"}[noJoin], func(t *testing.T) {
			dest := t.TempDir()
			for _, name := range []string{"Report.pdf", "report.pdf", "NEW.txt"} {
				if err := os.WriteFile(filepath.Join(dest, name), []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if entries, err := os.ReadDir(dest); err != nil {
				t.Fatal(err)
			} else if len(entries) != 3 {
				t.Skip("the file system ignores case")
			}
			rec := &recordingReporter{}
			stub := sizedObjectsStub(map[string]int64{"report.pdf": 10, "new.txt": 5})
			sy, err := NewSync(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, stub), uploadTemplate(), "", false)
			if err != nil {
				t.Fatal(err)
			}
			sy.noJoin = noJoin
			sy.withDelete(-1)
			if err := sy.sync(); err != nil {
				t.Fatal(err)
			}
			rec.check(t)
			for name, want := range map[string]bool{"Report.pdf": false, "report.pdf": true, "NEW.txt": true, "new.txt": true} {
				if got := exists(filepath.Join(dest, name)); got != want {
					t.Errorf("%s: there %v, want %v", name, got, want)
				}
			}
		})
	}
}

// A file whose name differs only in case from a key with no file of its own is never deleted, through the join or the map
// path: where the file system ignores case (macOS, Windows), it is the file the download just wrote.
func TestSyncDeleteDownloadKeepsOtherCase(t *testing.T) {
	for _, noJoin := range []bool{false, true} {
		t.Run(map[bool]string{false: "join", true: "map"}[noJoin], func(t *testing.T) {
			dest := t.TempDir()
			if err := os.WriteFile(filepath.Join(dest, "NEW.txt"), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			rec := &recordingReporter{}
			sy, err := NewSync(false, "s3://bucket/", dest, 2, rec,
				offlineSessionWith(t, sizedObjectsStub(map[string]int64{"new.txt": 5})), uploadTemplate(), "", false)
			if err != nil {
				t.Fatal(err)
			}
			sy.noJoin = noJoin
			sy.withDelete(-1)
			if err := sy.sync(); err != nil {
				t.Fatal(err)
			}
			rec.check(t)
			if !exists(filepath.Join(dest, "NEW.txt")) {
				t.Error("NEW.txt: deleted, want kept")
			}
			if info, err := os.Stat(filepath.Join(dest, "new.txt")); err != nil || info.Size() != 5 {
				t.Errorf("new.txt: %v, %v; want the 5 bytes downloaded", info, err)
			}
		})
	}
}

// --delete deletes only within the part of the destination the source maps onto, and only what the source lacks.
func TestDeleteCandidates(t *testing.T) {
	tests := []struct {
		name, source, dest string
		destKeys, seen     []string
		wantScope          string
		want               []string
	}{
		{"S3 to S3, a source folder", "s3://src/orig/", "s3://dest/mirror",
			[]string{"mirror/a", "mirror/b", "mirrored/c", "other/d"}, []string{"mirror/a"},
			"mirror/", []string{"mirror/b"}},
		{"S3 to S3, a source prefix keeps it", "s3://src/orig", "s3://dest/mirror",
			[]string{"mirror/orig/a", "mirror/orig/x", "mirror/y"}, []string{"mirror/orig/a"},
			"mirror/orig", []string{"mirror/orig/x"}},
		{"S3 to S3, whole buckets", "s3://src", "s3://dest",
			[]string{"a", "b"}, []string{"a"}, "", []string{"b"}},
		{"local to S3, a prefix; a folder marker is left", "dir", "s3://dest/p/",
			[]string{"p/a", "p/b", "p/sub/", "pq/c", "x"}, []string{"p/a"},
			"p/", []string{"p/b"}},
		{"local to S3, the whole bucket", "dir", "s3://dest",
			[]string{"a", "x", "y/z"}, []string{"a"}, "", []string{"x", "y/z"}},
		{"S3 to local: the source prefix below the folder; a case-only match is left", "s3://src/from", "out",
			[]string{"from/a", "from/B.txt", "fromage", "other"}, []string{"from/a", "from/b.txt"},
			"from", []string{"fromage"}},
		{"S3 to local: a key with a file of exactly its name keeps no other case", "s3://src", "out",
			[]string{"A", "a", "B"}, []string{"a", "b"}, "", []string{"A"}},
		{"S3 to local, the whole bucket", "s3://src", "out",
			[]string{"a", "b/c"}, []string{"a"}, "", []string{"b/c"}},
	}
	for _, tt := range tests {
		sy := syncerFor(t, tt.source, tt.dest, tt.destKeys, tt.seen)
		if got := sy.deleteScope(); got != tt.wantScope {
			t.Errorf("%s: deleteScope = %q, want %q", tt.name, got, tt.wantScope)
		}
		if got := sy.deleteCandidates(); !slices.Equal(got, tt.want) {
			t.Errorf("%s: deleteCandidates = %q, want %q", tt.name, got, tt.want)
		}
	}
}

// --delete is refused before anything is copied where it could delete the source, or everything but one file.
func TestCheckDelete(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "f")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		source, dest string
		wantErr      bool
	}{
		{"s3://b/src/", "s3://b/", true},               // the destination holds the source
		{"s3://b/", "s3://b/backup/", true},            // the source holds the destination
		{"s3://b/src", "s3://b/", true},                // to src/..., within the source's listing
		{"s3://b/a/", "s3://b/c/", false},              // apart
		{"s3://b/src/", "s3://other/", false},          // another bucket
		{"s3://b/x", "s3://b/y", false},                // x's keys go to y/x...: neither covers the other
		{dir, "s3://b/p", false},                       // a folder
		{file, "s3://b/p", true},                       // a file
		{filepath.Join(dir, "none"), "s3://b/p", true}, // missing
		{"s3://b/p/", dir, false},
	}
	for _, tt := range tests {
		sy := syncerFor(t, tt.source, tt.dest, nil, nil)
		err := sy.checkDelete()
		if (err != nil) != tt.wantErr {
			t.Errorf("sync %s %s --delete: checkDelete = %v, want an error %v", tt.source, tt.dest, err, tt.wantErr)
		}
	}
	sy := syncerFor(t, "s3://b/src/", "s3://b/", nil, nil)
	sy.deleteExtra = false
	if err := sy.checkDelete(); err != nil {
		t.Errorf("without --delete: checkDelete = %v, want nil", err)
	}
}

// https://github.com/sethkor/s3kor/issues/214: with --dest-profile, two buckets of one name overlap only if their
// endpoints could be the same storage. "" is AWS, no custom endpoint.
func TestCheckDeleteSameNameEndpoints(t *testing.T) {
	const one, two = "https://s3.us-west-004.backblazeb2.com", "https://s3.wasabisys.com"
	tests := []struct {
		name, from, to string
		wantErr        bool
	}{
		{"two providers", one, two, false},
		{"a provider to AWS", one, "", false},
		{"AWS to a provider", "", two, false},
		{"a provider to AWS by its URL", one, "https://s3.us-east-1.amazonaws.com", false},
		{"AWS twice", "", "", true},
		{"one endpoint", one, one, true},
		{"one endpoint, written differently", one, "HTTPS://S3.US-WEST-004.BACKBLAZEB2.COM.:443/", true},
		{"one provider's regions", one, "https://s3.eu-central-003.backblazeb2.com", true},
		{"a domain under a two-label suffix", "https://s3.one.com.au", "https://s3.two.com.au", true},
		{"AWS and its own URL", "", "https://s3.us-east-1.amazonaws.com", true},
		{"AWS and a VPC endpoint", "", "https://bucket.vpce-1a2b.s3.us-east-1.vpce.amazonaws.com", true},
		{"AWS and its dual-stack URL", "", "https://s3.us-east-1.api.aws", true},
		{"AWS and its China partition", "", "https://s3.cn-north-1.amazonaws.com.cn", true},
		{"an IPv4 address", one, "http://127.0.0.1:8333", true},
		{"a short IPv4 address", one, "http://127.0.1:8333", true},
		{"an IPv6 address", one, "http://[::1]:8333", true},
		{"two ports of one host", "http://localhost:8333", "http://localhost:5000", true},
		{"a single-label host", one, "http://nas:9000", true},
		{"two private names", "http://nas.lan:9000", "http://s3.lan:9000", true},
		{"a private suffix", one, "http://s3.nas.internal:9000", true},
		{"a Kubernetes service", one, "http://minio.storage.svc:9000", true},
		{"a home network's name", one, "http://s3.nas.home.arpa:9000", true},
		{"a name under no public top-level domain", one, "https://s3.provider.example", true},
		{"AWS and an isolated partition", "", "https://s3.us-iso-east-1.c2s.ic.gov", true},
		{"no scheme", one, "s3.wasabisys.com", true},
		{"not a URL", one, "https://s3.wasabisys.com:port", true},
	}
	client := func(endpoint, modified string) *s3.Client {
		o := listedOptions(stubObject{"k", modified})
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
		return s3.New(o)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, ends := range [][2]string{{tt.from, tt.to}, {tt.to, tt.from}} {
				sy := syncerFor(t, "s3://b/", "s3://b/", nil, nil)
				sy.svc, sy.destSvc = client(ends[0], "2026-01-01T00:00:00.000Z"), client(ends[1], "2026-01-02T00:00:00.000Z")
				if err := sy.checkDelete(); (err != nil) != tt.wantErr {
					t.Errorf("from %q to %q: checkDelete = %v, want an error %v", ends[0], ends[1], err, tt.wantErr)
				}
			}
		})
	}
}

// listedOptions are the options of a client whose every request is a listing of the bucket b, holding objs.
func listedOptions(objs ...stubObject) s3.Options {
	stub := &bucketsStub{buckets: map[string][]stubObject{"b": objs}}
	return s3.Options{
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider("AKID", "SECRET", ""),
		UsePathStyle: true,
		HTTPClient: httpClientFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodGet || r.URL.Query().Get("list-type") != "2" {
				return nil, fmt.Errorf("unexpected %s %s", r.Method, r.URL)
			}
			return okResponse(stub.listing("b", r.URL.Query())), nil
		}),
	}
}

// One bucket behind two public domains, which clearlyDifferentEndpoints can't tell from two, is refused by what the
// two sides list; so is a side that can't be listed.
func TestCheckDeleteOneBucketTwoNames(t *testing.T) {
	const day1, day2 = "2026-01-01T00:00:00.000Z", "2026-01-02T00:00:00.000Z"
	refuse := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		body := s3Error("AccessDenied")
		return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{},
			Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)), Request: r}, nil
	})
	tests := []struct {
		name, source, dest string
		from, to           []stubObject
		denied             string // the side whose listing is refused
		want               string // in the error; "" for none
	}{
		{"the source inside the destination", "s3://b/new/", "s3://b/",
			[]stubObject{{"new/a", day1}, {"old", day1}}, []stubObject{{"new/a", day1}, {"old", day1}}, "", `"new/a"`},
		{"the destination inside the source", "s3://b/", "s3://b/new/",
			[]stubObject{{"new/a", day1}, {"old", day1}}, []stubObject{{"new/a", day1}, {"old", day1}}, "", `"new/a"`},
		{"one bucket, a key overwritten between the listings", "s3://b/", "s3://b/",
			[]stubObject{{"a", day1}, {"c", day1}}, []stubObject{{"a", day2}, {"c", day1}}, "", `"c"`},
		{"two buckets, copied later", "s3://b/", "s3://b/", []stubObject{{"a", day1}}, []stubObject{{"a", day2}}, "", ""},
		{"two buckets, no key in both", "s3://b/", "s3://b/", []stubObject{{"a", day1}}, []stubObject{{"c", day1}}, "", ""},
		{"an empty destination", "s3://b/", "s3://b/", []stubObject{{"a", day1}}, nil, "", ""},
		{"the same key outside the overlap", "s3://b/new/", "s3://b/",
			[]stubObject{{"new/a", day1}, {"old", day1}}, []stubObject{{"old", day1}}, "", ""},
		{"the same key outside the overlap, the other way", "s3://b/", "s3://b/new/",
			[]stubObject{{"new/a", day1}, {"old", day1}}, []stubObject{{"old", day1}}, "", ""},
		{"an empty source folder in one bucket", "s3://b/new/", "s3://b/",
			[]stubObject{{"old", day1}}, []stubObject{{"old", day1}}, "", `"old"`},
		{"an empty source folder, two buckets", "s3://b/new/", "s3://b/",
			[]stubObject{{"old", day1}}, []stubObject{{"old", day2}}, "", ""},
		{"an empty destination folder in one bucket", "s3://b/", "s3://b/new/",
			[]stubObject{{"old", day1}}, []stubObject{{"old", day1}}, "", ""},
		{"the source can't be listed", "s3://b/", "s3://b/", nil, nil, "source", "listing the source"},
		{"the destination can't be listed", "s3://b/", "s3://b/", []stubObject{{"a", day1}}, nil, "destination",
			"listing the destination"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			from, to := listedOptions(tt.from...), listedOptions(tt.to...)
			from.BaseEndpoint, to.BaseEndpoint = aws.String("https://s3.example.com"), aws.String("https://s3.example.net")
			switch tt.denied {
			case "source":
				from.HTTPClient = refuse
			case "destination":
				to.HTTPClient = refuse
			}
			sy := syncerFor(t, tt.source, tt.dest, nil, nil)
			sy.svc, sy.destSvc = s3.New(from), s3.New(to)
			err := sy.checkDelete()
			if (err != nil) != (tt.want != "") || (err != nil && !strings.Contains(err.Error(), tt.want)) {
				t.Errorf("checkDelete = %v, want an error saying %q (none if empty)", err, tt.want)
			}
		})
	}
}

func TestSameListed(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 123e6, time.UTC)
	object := func(etag string, size int64, modified time.Time) types.Object {
		return types.Object{Key: aws.String("k"), ETag: aws.String(etag), Size: aws.Int64(size), LastModified: aws.Time(modified)}
	}
	base := object(`"e"`, 1, at)
	for _, tt := range []struct {
		name  string
		other types.Object
		want  bool
	}{
		{"the same", object(`"e"`, 1, at), true},
		{"no quotes, no fraction of a second", object("e", 1, at.Truncate(time.Second)), true},
		{"another ETag", object(`"f"`, 1, at), false},
		{"another size", object(`"e"`, 2, at), false},
		{"a second later", object(`"e"`, 1, at.Add(time.Second)), false},
	} {
		if got := sameListed(base, tt.other); got != tt.want {
			t.Errorf("%s: sameListed = %v, want %v", tt.name, got, tt.want)
		}
	}
}

// The endpoints checkDelete compares are the ones a real --dest-profile gives: the profile's endpoint_url on the
// destination (its own, or its services section's), or AWS_ENDPOINT_URL_S3 over it, here the same as the source's.
func TestCheckDeleteDestProfileEndpoint(t *testing.T) {
	const one, two = "https://s3.us-west-004.backblazeb2.com", "https://s3.wasabisys.com"
	check := func(t *testing.T, src *awsSession) error {
		t.Helper()
		dest, err := destinationSession(src, "other", false, true)
		if err != nil {
			t.Fatal(err)
		}
		sy := syncerFor(t, "s3://b/", "s3://b/", nil, nil)
		dest.cfg.HTTPClient = listedOptions(stubObject{"k", "2026-01-02T00:00:00.000Z"}).HTTPClient
		sy.svc, sy.destSvc = src.s3Client(), dest.s3Client()
		return sy.checkDelete()
	}
	src := offlineSessionWith(t, listedOptions(stubObject{"k", "2026-01-01T00:00:00.000Z"}).HTTPClient)
	src.endpoint = aws.String(one)
	destProfileEnvWith(t, "region = us-east-1\nservices = s\n\n[services s]\ns3 =\n  endpoint_url = "+one+"\n")
	if err := check(t, src); err == nil {
		t.Error("the source's endpoint in a services section: checkDelete = nil, want refused")
	}
	destProfileEnvWith(t, "region = us-east-1\nendpoint_url = "+two+"\n")
	if err := check(t, src); err != nil {
		t.Errorf("the profile's own endpoint: checkDelete = %v, want nil", err)
	}
	t.Setenv("AWS_ENDPOINT_URL_S3", one)
	if err := check(t, src); err == nil {
		t.Error("AWS_ENDPOINT_URL_S3, the source's endpoint: checkDelete = nil, want refused")
	}
}

// A local source folder given as a symbolic link is refused with --delete: the walk doesn't follow a linked root, so it
// would find nothing and everything in scope would be deleted.
func TestCheckDeleteLinkedSource(t *testing.T) {
	dir := t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	sy := syncerFor(t, link, "s3://b/p", nil, nil)
	if err := sy.checkDelete(); err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Errorf("checkDelete = %v, want refused as a symbolic link", err)
	}
}

// A local delete never follows a symbolic link below the destination folder, and deletes regular files only.
func TestRemovableFile(t *testing.T) {
	dest := t.TempDir()
	outside := t.TempDir()
	write := func(path string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(dest, "sub", "plain"))
	write(filepath.Join(outside, "victim"))
	if err := os.Mkdir(filepath.Join(dest, "folder"), 0o755); err != nil {
		t.Fatal(err)
	}
	sy := syncerFor(t, "s3://b/", dest, nil, nil)

	if path, err := sy.removableFile("sub/plain"); err != nil || path != filepath.Join(dest, "sub", "plain") {
		t.Errorf("sub/plain: %q, %v; want its path", path, err)
	}
	if _, err := sy.removableFile("folder"); err == nil {
		t.Error("a folder: want refused")
	}
	if _, err := sy.removableFile("missing"); err == nil {
		t.Error("a missing file: want an error")
	}

	if err := os.Symlink(outside, filepath.Join(dest, "link")); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	if err := os.Symlink(filepath.Join(outside, "victim"), filepath.Join(dest, "filelink")); err != nil {
		t.Fatal(err)
	}
	if _, err := sy.removableFile("link/victim"); err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Errorf("through a linked folder: %v, want refused as a symbolic link", err)
	}
	if _, err := sy.removableFile("filelink"); err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Errorf("a linked file: %v, want refused as a symbolic link", err)
	}

	// The destination folder itself may be a link.
	linkedDest := filepath.Join(t.TempDir(), "dest-link")
	if err := os.Symlink(dest, linkedDest); err != nil {
		t.Fatal(err)
	}
	sy = syncerFor(t, "s3://b/", linkedDest, nil, nil)
	if _, err := sy.removableFile("sub/plain"); err != nil {
		t.Errorf("below a linked destination folder: %v, want allowed", err)
	}
}

// syncDownloadWithDelete syncs the stub's objects (sizes) into dest with --delete, and returns what was reported.
func syncDownloadWithDelete(t *testing.T, sizes map[string]int64, dest string, maxDelete int, dryRun bool) (*recordingReporter, error) {
	t.Helper()
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, sizedObjectsStub(sizes)),
		uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.dryRun = dryRun
	sy.withDelete(maxDelete)
	err = sy.sync()
	rec.check(t)
	return rec, err
}

// localExtras makes dest with "keep" up to date for the stub's keep object, and two files the bucket doesn't have.
func localExtras(t *testing.T) string {
	t.Helper()
	dest := t.TempDir()
	for _, name := range []string{"keep", "extra", filepath.Join("sub", "extra2")} {
		path := filepath.Join(dest, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, make([]byte, 10), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	future := time.Now().Add(time.Hour) // newer than the listing's (zero) LastModified
	if err := os.Chtimes(filepath.Join(dest, "keep"), future, future); err != nil {
		t.Fatal(err)
	}
	return dest
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// S3 to local with --delete: what the bucket lacks is deleted after the copies, and reported as deletes; a limit
// below the count, a dry run, or a failed copy deletes nothing.
func TestSyncDeleteDownload(t *testing.T) {
	sizes := map[string]int64{"keep": 10, "new": 5}
	extras := []string{"extra", filepath.Join("sub", "extra2")}

	t.Run("deletes", func(t *testing.T) {
		dest := localExtras(t)
		rec, err := syncDownloadWithDelete(t, sizes, dest, -1, false)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range extras {
			if exists(filepath.Join(dest, name)) {
				t.Errorf("%s: still there, want deleted", name)
			}
		}
		if !exists(filepath.Join(dest, "keep")) || !exists(filepath.Join(dest, "new")) {
			t.Error("keep or new: missing, want both")
		}
		var deleted []string
		for _, ev := range rec.events {
			if ev.op == opDelete {
				deleted = append(deleted, ev.src)
			}
		}
		slices.Sort(deleted)
		if want := []string{filepath.Join(dest, "extra"), filepath.Join(dest, "sub", "extra2")}; !slices.Equal(deleted, want) {
			t.Errorf("delete events %q, want %q", deleted, want)
		}
	})

	t.Run("more than --max-delete deletes nothing", func(t *testing.T) {
		dest := localExtras(t)
		rec, err := syncDownloadWithDelete(t, sizes, dest, 1, false)
		if err == nil || !strings.Contains(err.Error(), "--max-delete 1") || failureCount(err) != 1 || len(rec.failures) != 1 {
			t.Errorf("error %v (%d failures reported), want one: more than --max-delete 1", err, len(rec.failures))
		}
		for _, name := range extras {
			if !exists(filepath.Join(dest, name)) {
				t.Errorf("%s: deleted, want kept", name)
			}
		}
		if !exists(filepath.Join(dest, "new")) {
			t.Error("new: not copied; the copies still run")
		}
	})

	t.Run("--max-delete at the count deletes", func(t *testing.T) {
		dest := localExtras(t)
		if _, err := syncDownloadWithDelete(t, sizes, dest, 2, false); err != nil {
			t.Fatal(err)
		}
		if exists(filepath.Join(dest, "extra")) {
			t.Error("extra: still there, want deleted")
		}
	})

	t.Run("dry run changes nothing", func(t *testing.T) {
		dest := localExtras(t)
		rec, err := syncDownloadWithDelete(t, sizes, dest, -1, true)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range extras {
			if !exists(filepath.Join(dest, name)) {
				t.Errorf("%s: deleted by a dry run", name)
			}
		}
		if exists(filepath.Join(dest, "new")) {
			t.Error("new: downloaded by a dry run")
		}
		ops := map[op]int{}
		for _, ev := range rec.events {
			// A skip changes nothing either way, so it carries no dry_run (docs/output.md's dry_run row).
			if ev.dryRun == (ev.op == opSkip) {
				t.Errorf("event %+v: want only a copy or delete marked as a dry run", ev)
			}
			ops[ev.op]++
		}
		if ops[opDelete] != 2 || ops[opDownload] != 1 || ops[opSkip] != 1 {
			t.Errorf("events %v, want 2 deletes, 1 download and 1 skip", ops)
		}
	})

	t.Run("a failed copy deletes nothing", func(t *testing.T) {
		dest := localExtras(t)
		bad := map[string]int64{"keep": 10, "../escape": 3} // a key outside the folder is refused (localPath)
		rec, err := syncDownloadWithDelete(t, bad, dest, -1, false)
		if err == nil {
			t.Fatal("want the refused key's error")
		}
		for _, name := range extras {
			if !exists(filepath.Join(dest, name)) {
				t.Errorf("%s: deleted after a failed copy", name)
			}
		}
		for _, ev := range rec.events {
			if ev.op == opDelete {
				t.Errorf("delete event %+v after a failed copy", ev)
			}
		}
	})
}

// deleteStub is a bucket for a sync to S3: it lists keys, each one byte and newer than any local file, so nothing is
// uploaded, and records each DeleteObjects call's keys.
type deleteStub struct {
	keys    []string
	mu      sync.Mutex
	batches [][]string
}

func (s *deleteStub) client() httpClientFunc {
	return func(r *http.Request) (*http.Response, error) {
		switch {
		case r.URL.Query().Get("list-type") == "2":
			var b strings.Builder
			b.WriteString(`<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>`)
			for _, key := range s.keys {
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>2099-01-01T00:00:00.000Z</LastModified>`+
					`<ETag>"e"</ETag><Size>1</Size></Contents>`, key)
			}
			fmt.Fprintf(&b, "<KeyCount>%d</KeyCount></ListBucketResult>", len(s.keys))
			return okResponse(b.String()), nil
		case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
			var body struct {
				Objects []struct{ Key string } `xml:"Object"`
			}
			data, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			if err := xml.Unmarshal(data, &body); err != nil {
				return nil, err
			}
			var keys []string
			for _, o := range body.Objects {
				keys = append(keys, o.Key)
			}
			s.mu.Lock()
			s.batches = append(s.batches, keys)
			s.mu.Unlock()
			return okResponse(`<DeleteResult></DeleteResult>`), nil
		}
		return nil, fmt.Errorf("unexpected %s %s", r.Method, r.URL)
	}
}

// Local to S3 with --delete: keys under the destination path that no local file has are deleted, in batches of up
// to 1,000; keys outside it, and folder markers, are left.
func TestSyncDeleteUpload(t *testing.T) {
	src := t.TempDir()
	past := time.Now().Add(-time.Hour)
	if err := os.WriteFile(filepath.Join(src, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(src, "a"), past, past); err != nil {
		t.Fatal(err)
	}
	stub := &deleteStub{keys: []string{"p/a", "p/marker/", "pq/other", "top"}}
	var want []string
	for i := range 1500 {
		k := fmt.Sprintf("p/gone-%04d", i)
		stub.keys = append(stub.keys, k)
		want = append(want, k)
	}
	slices.Sort(stub.keys)
	rec := &recordingReporter{}
	sy, err := NewSync(false, src, "s3://bucket/p", 4, rec, offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	waitOrFail(t, func() { err = sy.sync() })
	if err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	var got []string
	sizes := map[int]int{}
	for _, b := range stub.batches {
		got = append(got, b...)
		sizes[len(b)]++
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("deleted %d keys, want the %d p/gone-* keys only", len(got), len(want))
	}
	if sizes[1000] != 1 || sizes[500] != 1 || len(stub.batches) != 2 {
		t.Errorf("batch sizes %v, want one of 1000 and one of 500", sizes)
	}
	deletes := 0
	for _, ev := range rec.events {
		if ev.op == opDelete {
			deletes++
		}
	}
	if deletes != 1500 {
		t.Errorf("%d delete events, want 1500", deletes)
	}
}

// uploadDeleter is a sync --delete from src to s3://bucket/p that has listed keys at the destination and found none of
// their files, ready for deleteMissing: what a test then writes to src appeared after the walk.
func uploadDeleter(t *testing.T, src string, stub *deleteStub, rec *recordingReporter, keys ...string) *BucketSyncer {
	t.Helper()
	sy, err := NewSync(false, src, "s3://bucket/p", 4, rec, offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	for _, k := range keys {
		sy.destMap[k] = objDateSize{}
	}
	return sy
}

func (s *deleteStub) deleted() []string {
	var got []string
	for _, b := range s.batches {
		got = append(got, b...)
	}
	slices.Sort(got)
	return got
}

// A file that reaches the local source after the walk read its folder keeps its key: the walk may have read the folder
// long before the deletes. A folder that has taken a file's name doesn't.
func TestSyncDeleteUploadFileCameBack(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		t.Run(fmt.Sprintf("dryRun=%v", dryRun), func(t *testing.T) {
			src := t.TempDir()
			stub, rec := &deleteStub{}, &recordingReporter{}
			sy := uploadDeleter(t, src, stub, rec, "p/d/moved", "p/d/gone", "p/top", "p/now-a-folder", "p/d//moved",
				"p/"+strings.Repeat("n", 300))
			sy.dryRun = dryRun
			if err := os.MkdirAll(filepath.Join(src, "now-a-folder"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(src, "d"), 0o755); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"top", filepath.Join("d", "moved")} {
				if err := os.WriteFile(filepath.Join(src, name), []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			waitOrFail(t, sy.deleteMissing)
			if len(sy.errorList.errorList) != 0 {
				t.Errorf("failures %v, want none", sy.errorList.errorList)
			}
			want := []string{"p/d//moved", "p/d/gone", "p/" + strings.Repeat("n", 300), "p/now-a-folder"}
			slices.Sort(want)
			var reported []string
			for _, ev := range rec.events {
				if ev.op == opDelete {
					reported = append(reported, strings.TrimPrefix(ev.src, "s3://bucket/"))
				}
			}
			slices.Sort(reported)
			if !slices.Equal(reported, want) {
				t.Errorf("reported as deleted %q, want %q", reported, want)
			}
			if dryRun {
				want = nil
			}
			if got := stub.deleted(); !slices.Equal(got, want) {
				t.Errorf("deleted %q, want %q", got, want)
			}
			if !slices.ContainsFunc(rec.notes, func(n string) bool { return strings.Contains(n, "2 keys not deleted") }) {
				t.Errorf("notes %q, want one for the 2 keys kept", rec.notes)
			}
		})
	}
}

// With every file back, no delete is sent at all: an empty batch would be refused.
func TestSyncDeleteUploadAllCameBack(t *testing.T) {
	src := t.TempDir()
	stub, rec := &deleteStub{}, &recordingReporter{}
	sy := uploadDeleter(t, src, stub, rec, "p/a")
	if err := os.WriteFile(filepath.Join(src, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, sy.deleteMissing)
	if len(stub.batches) != 0 || len(sy.errorList.errorList) != 0 {
		t.Errorf("batches %q, failures %v; want neither", stub.batches, sy.errorList.errorList)
	}
}

// A file or folder renamed only in case has its old key deleted, on a file system that ignores case too, where a lookup
// by the old name still finds it.
func TestSyncDeleteUploadCaseRename(t *testing.T) {
	src := t.TempDir()
	if err := os.Mkdir(filepath.Join(src, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"readme", filepath.Join("dir", "f")} {
		if err := os.WriteFile(filepath.Join(src, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	stub, rec := &deleteStub{}, &recordingReporter{}
	sy := uploadDeleter(t, src, stub, rec, "p/README", "p/Dir/f")
	waitOrFail(t, sy.deleteMissing)
	if got, want := stub.deleted(), []string{"p/Dir/f", "p/README"}; !slices.Equal(got, want) {
		t.Errorf("deleted %q, want %q", got, want)
	}
}

// A file that comes while a batch is being looked up, after another in its folder was found, counts as there.
func TestSourceHasFileComesMidBatch(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	there, errs := sourceHas(root, []string{"a", "b", "c"}, func(path string) (os.FileInfo, error) {
		if filepath.Base(path) == "b" {
			if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return os.Lstat(path)
	})
	if want := []bool{true, true, false}; !slices.Equal(there, want) {
		t.Errorf("there %v, want %v", there, want)
	}
	for i, err := range errs {
		if err != nil {
			t.Errorf("name %d: %v", i, err)
		}
	}
}

// With the whole source folder gone, nothing can be told from its files' absence: nothing is deleted, as a failure.
func TestSyncDeleteUploadSourceGone(t *testing.T) {
	src := filepath.Join(t.TempDir(), "src")
	if err := os.Mkdir(src, 0o755); err != nil {
		t.Fatal(err)
	}
	stub, rec := &deleteStub{}, &recordingReporter{}
	sy := uploadDeleter(t, src, stub, rec, "p/a", "p/b")
	if err := os.Remove(src); err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, sy.deleteMissing)
	if len(stub.batches) != 0 || len(sy.errorList.errorList) != 1 {
		t.Errorf("batches %q, failures %v; want no batch and one failure", stub.batches, sy.errorList.errorList)
	}
}

// To a whole bucket (no destination prefix), over more than one batch: only the file that came back keeps its key.
func TestSyncDeleteUploadCameBackWholeBucket(t *testing.T) {
	src := t.TempDir()
	stub, rec := &deleteStub{}, &recordingReporter{}
	sy, err := NewSync(false, src, "s3://bucket", 4, rec, offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	for i := range 1500 {
		sy.destMap[fmt.Sprintf("d/%04d", i)] = objDateSize{}
	}
	if err := os.Mkdir(filepath.Join(src, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "d", "1200"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitOrFail(t, sy.deleteMissing)
	got := stub.deleted()
	if len(got) != 1499 || slices.Contains(got, "d/1200") || len(sy.errorList.errorList) != 0 {
		t.Errorf("deleted %d keys (d/1200: %v), failures %v; want the other 1499 and none", len(got),
			slices.Contains(got, "d/1200"), sy.errorList.errorList)
	}
}

// A key whose file can't be looked for is kept, as a failure; the others are still deleted.
func TestSyncDeleteUploadCannotLook(t *testing.T) {
	src := t.TempDir()
	locked := filepath.Join(src, "locked")
	if err := os.Mkdir(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) }) // or TempDir's own clean-up fails
	if _, err := os.Lstat(filepath.Join(locked, "f")); !os.IsPermission(err) {
		t.Skip("a folder without permissions can still be read here (root, or Windows)")
	}
	stub, rec := &deleteStub{}, &recordingReporter{}
	sy := uploadDeleter(t, src, stub, rec, "p/gone", "p/locked/f")
	waitOrFail(t, sy.deleteMissing)
	if got, want := stub.deleted(), []string{"p/gone"}; !slices.Equal(got, want) {
		t.Errorf("deleted %q, want %q", got, want)
	}
	if n := len(sy.errorList.errorList); n != 1 {
		t.Errorf("%d failures, want 1: %v", n, sy.errorList.errorList)
	}
}

// https://github.com/sethkor/s3kor/issues/146: local to S3 with --delete, a key a symbolic link in the source names
// (a linked file's), and every key under a linked folder's path, is kept and reported (kept, reason link, a note per
// link), while a key that only shares the link's name as a prefix, and a plain missing one, are still deleted.
func TestSyncDeleteUploadKeepsLinks(t *testing.T) {
	src, outside := t.TempDir(), t.TempDir()
	past := time.Now().Add(-time.Hour)
	if err := os.WriteFile(filepath.Join(src, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(src, "a"), past, past); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "f"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(src, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "f"), filepath.Join(src, "lf")); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(src, "sub", "ld")); err != nil {
		t.Fatal(err)
	}
	stub := &deleteStub{keys: []string{"p/a", "p/gone", "p/lf", "p/lfx", "p/sub/ld/f", "p/sub/ld/g/h", "p/sub/ldx"}}
	rec := &recordingReporter{}
	sy, err := NewSync(false, src, "s3://bucket/p", 4, rec, offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	waitOrFail(t, func() { err = sy.sync() })
	if err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	var deleted []string
	for _, b := range stub.batches {
		deleted = append(deleted, b...)
	}
	slices.Sort(deleted)
	if want := []string{"p/gone", "p/lfx", "p/sub/ldx"}; !slices.Equal(deleted, want) {
		t.Errorf("deleted %q, want %q: nothing a link names", deleted, want)
	}
	kept := map[string]string{}
	for _, ev := range rec.events {
		if ev.op == opKept && ev.reason == reasonLink {
			kept[ev.dst] = ev.src
		}
	}
	want := map[string]string{
		"s3://bucket/p/lf":         filepath.Join(src, "lf"),
		"s3://bucket/p/sub/ld/f":   filepath.Join(src, "sub", "ld"),
		"s3://bucket/p/sub/ld/g/h": filepath.Join(src, "sub", "ld"),
	}
	if !maps.Equal(kept, want) {
		t.Errorf("kept for links %v, want %v", kept, want)
	}
	// Every record is counted in the totals first, these kept ones too, so a progress bar never ends above its total.
	if int64(len(rec.events)) > rec.objects {
		t.Errorf("%d records but %d objects found: a record wasn't counted first", len(rec.events), rec.objects)
	}
	var notes int
	for _, n := range rec.notes {
		if strings.Contains(n, "is a symbolic link") {
			notes++
		}
	}
	if notes != 2 || !slices.ContainsFunc(rec.notes, func(n string) bool {
		return strings.Contains(n, filepath.Join(src, "sub", "ld")) && strings.Contains(n, "2 keys")
	}) {
		t.Errorf("notes %q, want one per link, sub/ld's naming 2 keys", rec.notes)
	}
}

// Keys kept for a link stay kept, and out of --max-delete's count, in a dry run too.
func TestSyncDeleteLinksLimitAndDryRun(t *testing.T) {
	src := t.TempDir()
	if err := os.Symlink(t.TempDir(), filepath.Join(src, "ld")); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	for _, tt := range []struct {
		name      string
		maxDelete int
		dryRun    bool
		wantErr   bool
		deletes   int // reported
		sent      int
	}{
		{"at the limit", 1, false, false, 1, 1},
		{"over the limit", 0, false, true, 0, 0},
		{"dry run", -1, true, false, 1, 0},
		{"dry run at the limit", 1, true, false, 1, 0},
		{"dry run over the limit", 0, true, true, 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stub := &deleteStub{keys: []string{"p/gone", "p/ld/a", "p/ld/b"}}
			rec := &recordingReporter{}
			sy, err := NewSync(false, src, "s3://bucket/p", 4, rec, offlineSessionWith(t, stub.client()), uploadTemplate(), "", false)
			if err != nil {
				t.Fatal(err)
			}
			sy.dryRun = tt.dryRun
			sy.withDelete(tt.maxDelete)
			waitOrFail(t, func() { err = sy.sync() })
			if (err != nil) != tt.wantErr {
				t.Fatalf("sync = %v, want an error %v", err, tt.wantErr)
			}
			var kept, deletes, sent int
			for _, ev := range rec.events {
				switch {
				case ev.op == opKept && ev.reason == reasonLink:
					kept++
				case ev.op == opDelete:
					deletes++
				}
			}
			for _, b := range stub.batches {
				sent += len(b)
			}
			if kept != 2 || deletes != tt.deletes || sent != tt.sent {
				t.Errorf("%d kept for the link, %d deletes reported, %d sent; want 2, %d and %d", kept, deletes, sent,
					tt.deletes, tt.sent)
			}
		})
	}
}

// A kept record for a link counts as linked, not kept, and has its own part of the summary line and JSON summary.
func TestSummaryLinked(t *testing.T) {
	var tl tally
	tl.add(objectEvent{op: opKept, reason: reasonLink, dst: "s3://b/k", bytes: 3})
	tl.add(objectEvent{op: opKept, dst: "s3://b/n", bytes: 3})
	if got := tl.summary(time.Second, false); !strings.Contains(got, ", 1 not overwritten, 1 not deleted (a link in the source)") {
		t.Errorf("summary %q, want 1 not overwritten and 1 not deleted for a link", got)
	}
	var out bytes.Buffer
	j := &jsonReporter{enc: json.NewEncoder(&out), errOut: io.Discard}
	j.done(objectEvent{op: opKept, reason: reasonLink, src: "l", dst: "s3://b/k", bytes: 3})
	j.finish()
	if got := out.String(); !strings.Contains(got, `"op":"kept","src":"l","dst":"s3://b/k","size":3,"reason":"link"`) ||
		!strings.Contains(got, `"kept":0`) || !strings.Contains(got, `"linked":1`) {
		t.Errorf("JSON %s, want a kept record with reason link, and the summary's linked 1, kept 0", got)
	}
}

// stubObject is one key a bucketsStub lists, with its LastModified.
type stubObject struct {
	key      string
	modified string
}

// bucketsStub serves several buckets (virtual-hosted, by the host's first label) for an S3 to S3 sync: listings,
// server-side CopyObject (recorded), and DeleteObjects (recorded).
type bucketsStub struct {
	buckets map[string][]stubObject
	// failPage2 is a bucket whose listings each give their first page (as listing does) and a continuation token,
	// then fail the next page with 403 AccessDenied: a listing that fails part way.
	failPage2 string
	// pageSize, if set, is the most keys and folders a page of a listing holds; the next page's continuation token
	// is the last of them, as S3's names where its listing stopped.
	pageSize int
	// noFolders, by bucket, is a root whose folders' own prefixes (root + name + "/") are refused with 403
	// AccessDenied, as an IAM policy limiting s3:ListBucket to the prefix given (s3:prefix, StringEquals) refuses them.
	noFolders map[string]string
	refused   []string // bucket/prefix of each listing refused by noFolders
	lists     int      // listing requests answered
	ranged    int      // of those, the ones that begin at a start-after
	prefixes  []string // bucket/prefix of each listing answered
	mu        sync.Mutex
	copied    []string // bucket/key written
	deleted   []string // bucket/key deleted
}

func (s *bucketsStub) client() httpClientFunc {
	return func(r *http.Request) (*http.Response, error) {
		bucket, _, _ := strings.Cut(r.URL.Host, ".")
		root, limited := s.noFolders[bucket]
		name, below := strings.CutPrefix(r.URL.Query().Get("prefix"), root)
		folder := limited && below && strings.IndexByte(name, '/') == len(name)-1 && len(name) > 1
		switch {
		case r.URL.Query().Get("list-type") == "2" && folder:
			s.mu.Lock()
			s.refused = append(s.refused, bucket+"/"+r.URL.Query().Get("prefix"))
			s.mu.Unlock()
			body := s3Error("AccessDenied")
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{},
				Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)), Request: r}, nil
		case r.URL.Query().Get("list-type") == "2" && bucket == s.failPage2 && r.URL.Query().Has("continuation-token"):
			body := s3Error("AccessDenied")
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{},
				Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)), Request: r}, nil
		case r.URL.Query().Get("list-type") == "2" && bucket == s.failPage2:
			// The first page as S3 lists it, said to go on: every listing of the bucket fails at its second page.
			return okResponse(strings.Replace(s.listing(bucket, r.URL.Query()), "<IsTruncated>false</IsTruncated>",
				"<IsTruncated>true</IsTruncated><NextContinuationToken>next</NextContinuationToken>", 1)), nil
		case r.URL.Query().Get("list-type") == "2":
			s.mu.Lock()
			s.lists++
			if r.URL.Query().Get("start-after") != "" {
				s.ranged++
			}
			s.prefixes = append(s.prefixes, bucket+"/"+r.URL.Query().Get("prefix"))
			s.mu.Unlock()
			return okResponse(s.listing(bucket, r.URL.Query())), nil
		case r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "":
			s.mu.Lock()
			s.copied = append(s.copied, bucket+"/"+strings.TrimPrefix(r.URL.Path, "/"))
			s.mu.Unlock()
			return okResponse(`<CopyObjectResult><ETag>"e"</ETag></CopyObjectResult>`), nil
		case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
			var body struct {
				Objects []struct{ Key string } `xml:"Object"`
			}
			data, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			if err := xml.Unmarshal(data, &body); err != nil {
				return nil, err
			}
			s.mu.Lock()
			for _, o := range body.Objects {
				s.deleted = append(s.deleted, bucket+"/"+o.Key)
			}
			s.mu.Unlock()
			return okResponse(`<DeleteResult></DeleteResult>`), nil
		}
		return nil, fmt.Errorf("unexpected %s %s", r.Method, r.URL)
	}
}

// listing is one page of bucket's keys as S3 lists them: those under the query's prefix, after its start-after, in
// key order, those with its delimiter after the prefix rolled up into their CommonPrefixes.
func (s *bucketsStub) listing(bucket string, q url.Values) string {
	prefix, delimiter, after := q.Get("prefix"), q.Get("delimiter"), q.Get("start-after")
	token := q.Get("continuation-token") // the last key or folder of the page before
	objects := slices.Clone(s.buckets[bucket])
	slices.SortFunc(objects, func(a, b stubObject) int { return strings.Compare(a.key, b.key) })
	var b strings.Builder
	fmt.Fprintf(&b, `<ListBucketResult><Name>%s</Name><IsTruncated>false</IsTruncated>`, bucket)
	n, lastPrefix, last, truncated := 0, "", "", false
	for _, o := range objects {
		if !strings.HasPrefix(o.key, prefix) || (after != "" && o.key <= after) || (token != "" && o.key <= token) ||
			(token != "" && delimiter != "" && strings.HasSuffix(token, delimiter) && strings.HasPrefix(o.key, token)) {
			continue
		}
		if s.pageSize > 0 && n == s.pageSize {
			truncated = true
			break
		}
		if i := strings.Index(o.key[len(prefix):], delimiter); delimiter != "" && i >= 0 {
			if p := o.key[:len(prefix)+i+len(delimiter)]; p != lastPrefix {
				fmt.Fprintf(&b, `<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>`, p)
				lastPrefix, last = p, p
				n++
			}
			continue
		}
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>%s</LastModified><ETag>"e"</ETag><Size>1</Size></Contents>`,
			o.key, o.modified)
		last = o.key
		n++
	}
	if truncated {
		fmt.Fprintf(&b, `<NextContinuationToken>%s</NextContinuationToken>`, last)
	}
	fmt.Fprintf(&b, "<KeyCount>%d</KeyCount></ListBucketResult>", n)
	return strings.Replace(b.String(), "<IsTruncated>false</IsTruncated>",
		fmt.Sprintf("<IsTruncated>%t</IsTruncated>", truncated), 1)
}

// S3 to S3 with --delete, from start to finish: what the copy writes and what the delete compares are the same keys,
// with and without a trailing / on the source (s3DestKey), so a copied or up-to-date object is never deleted.
func TestSyncDeleteS3ToS3(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	source := []stubObject{{"p/keep", old}, {"p/new", old}}
	tests := []struct {
		name, source string
		dest         []stubObject
		wantCopied   []string
		wantDeleted  []string
	}{
		{"a source folder: its prefix is dropped", "s3://src/p/",
			[]stubObject{{"mirror/keep", newer}, {"mirror/gone", newer}, {"other/x", newer}, {"mirrored", newer}},
			[]string{"dst/mirror/new"}, []string{"dst/mirror/gone"}},
		{"a source prefix: it is kept", "s3://src/p",
			[]stubObject{{"mirror/p/keep", newer}, {"mirror/p/gone", newer}, {"mirror/q", newer}},
			[]string{"dst/mirror/p/new"}, []string{"dst/mirror/p/gone"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &bucketsStub{buckets: map[string][]stubObject{"src": source, "dst": tt.dest}}
			rec := &recordingReporter{}
			sy, err := NewSync(false, tt.source, "s3://dst/mirror", 4, rec, offlineSessionWith(t, stub.client()),
				uploadTemplate(), "", false)
			if err != nil {
				t.Fatal(err)
			}
			sy.withDelete(-1)
			waitOrFail(t, func() { err = sy.sync() })
			if err != nil {
				t.Fatal(err)
			}
			rec.check(t)
			slices.Sort(stub.copied)
			slices.Sort(stub.deleted)
			if !slices.Equal(stub.copied, tt.wantCopied) || !slices.Equal(stub.deleted, tt.wantDeleted) {
				t.Errorf("copied %q, deleted %q; want copied %q, deleted %q", stub.copied, stub.deleted, tt.wantCopied, tt.wantDeleted)
			}
		})
	}
}

// https://github.com/sethkor/s3kor/issues/146: sync --delete --dry-run between buckets, as --output=json writes it.
// The copy and the delete it would do carry dry_run; the skip, which changes nothing either way, doesn't
// (docs/output.md's dry_run row). Nothing is copied or deleted.
func TestSyncDeleteS3ToS3DryRunJSON(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	stub := &bucketsStub{buckets: map[string][]stubObject{
		"src": {{"p/keep", old}, {"p/new", old}},
		"dst": {{"mirror/keep", newer}, {"mirror/gone", newer}},
	}}
	var out strings.Builder
	rep := newReporter(outputJSON, &out, io.Discard, false)
	sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", 4, rep, offlineSessionWith(t, stub.client()),
		uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.dryRun = true
	rep.(dryRunMarker).markDryRun()
	sy.withDelete(-1)
	waitOrFail(t, func() { err = sy.sync() })
	if err != nil {
		t.Fatal(err)
	}
	if len(stub.copied)+len(stub.deleted) != 0 {
		t.Errorf("copied %q, deleted %q by a dry run", stub.copied, stub.deleted)
	}
	records, _ := parseJSONLines(t, out.String())
	ops := map[string]int{}
	for _, rec := range records {
		ops[rec.Op]++
		if rec.DryRun == (rec.Op == "skip") {
			t.Errorf("record %+v: want dry_run on the copy and the delete only", rec)
		}
	}
	if ops["copy"] != 1 || ops["delete"] != 1 || ops["skip"] != 1 {
		t.Errorf("records %v, want 1 copy, 1 delete and 1 skip", ops)
	}
}

// https://github.com/sethkor/s3kor/issues/146: a source listing that fails part way deletes nothing, though its first
// page lists only some of the source, and the sync fails (exit 1).
func TestSyncDeleteSourceListingFails(t *testing.T) {
	const old, newer = "2000-01-01T00:00:00.000Z", "2099-01-01T00:00:00.000Z"
	stub := &bucketsStub{failPage2: "src", buckets: map[string][]stubObject{
		"src": {{"p/keep", old}, {"p/later", old}},
		"dst": {{"mirror/keep", newer}, {"mirror/later", newer}, {"mirror/gone", newer}},
	}}
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", 4, rec, offlineSessionWith(t, stub.client()),
		uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	waitOrFail(t, func() { err = sy.sync() })
	if exitCode(err) != exitFailed {
		t.Fatalf("sync: %v, want a failure (exit 1)", err)
	}
	if len(stub.deleted) != 0 {
		t.Errorf("deleted %q after the source listing failed, want nothing", stub.deleted)
	}
	for _, ev := range rec.events {
		if ev.op == opDelete {
			t.Errorf("delete event %+v after the source listing failed", ev)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/146: S3 to local, a file the walk found under another name than the source
// path that reaches it (HFS+ stores é as e and an accent, and a lookup by either form reaches the one file) is the
// file just downloaded, and is kept. A hard link stands in for the second name, as the real case needs HFS+.
func TestDeleteCandidatesSameFile(t *testing.T) {
	dest := t.TempDir()
	write := func(name string) {
		if err := os.WriteFile(filepath.Join(dest, name), []byte("data"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("stored")
	write("extra")
	if err := os.Link(filepath.Join(dest, "stored"), filepath.Join(dest, "kéy")); err != nil {
		t.Skipf("no hard links here: %v", err)
	}
	// The walk found stored and extra; the source has kéy, which the walk didn't give under that name.
	sy := syncerFor(t, "s3://src", dest, []string{"stored", "extra"}, []string{"kéy", "missing"})
	if got, want := sy.deleteCandidates(), []string{"extra"}; !slices.Equal(got, want) {
		t.Errorf("deleteCandidates = %q, want %q: stored is the same file as kéy", got, want)
	}
	// An ASCII name has no other normalisation form, so it isn't looked up.
	if err := os.Link(filepath.Join(dest, "extra"), filepath.Join(dest, "plain")); err != nil {
		t.Fatal(err)
	}
	sy = syncerFor(t, "s3://src", dest, []string{"stored", "extra"}, []string{"kéy", "plain"})
	if got, want := sy.deleteCandidates(), []string{"extra"}; !slices.Equal(got, want) {
		t.Errorf("deleteCandidates = %q, want %q: plain is ASCII, so not compared", got, want)
	}
}

// https://github.com/sethkor/s3kor/issues/159: S3 to local, a source key the selection leaves out whose download path
// isn't the key (a//b goes to a/b) keeps the local file at that path from --delete.
func TestSyncDeleteDownloadExcludedUncleanKey(t *testing.T) {
	dest := localExtras(t)
	if err := os.MkdirAll(filepath.Join(dest, "a"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dest, "a", "b"), make([]byte, 3), 0o600); err != nil {
		t.Fatal(err)
	}
	sizes := map[string]int64{"keep": 10, "a//b": 3}
	sf := &selectFlags{rules: []filterRule{{pattern: "a//b", glob: mustGlob(t, "a//b", true)}}}
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, sizedObjectsStub(sizes)),
		uploadTemplate(), "", false, withSelection(sf))
	if err != nil {
		t.Fatal(err)
	}
	sy.withDelete(-1)
	if err := sy.sync(); err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	if !exists(filepath.Join(dest, "a", "b")) {
		t.Error("a/b: deleted, want kept: the excluded key a//b maps there")
	}
	for _, name := range []string{"extra", filepath.Join("sub", "extra2")} {
		if exists(filepath.Join(dest, name)) {
			t.Errorf("%s: still there, want deleted", name)
		}
	}
}

// A page can be empty with more to follow (listWholeFolders), so the check goes on to the first page with keys: an
// empty one once let the deletes through.
func TestCheckNotOneBucketEmptyFirstPage(t *testing.T) {
	client := func() *s3.Client {
		o := listedOptions()
		o.HTTPClient = httpClientFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Query().Get("continuation-token") == "" {
				return okResponse(`<ListBucketResult><IsTruncated>true</IsTruncated>` +
					`<NextContinuationToken>t2</NextContinuationToken></ListBucketResult>`), nil
			}
			return okResponse(`<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>new/a</Key><Size>1</Size>` +
				`<ETag>"e"</ETag><LastModified>2026-01-01T00:00:00Z</LastModified></Contents></ListBucketResult>`), nil
		})
		return s3.New(o)
	}
	sy := syncerFor(t, "s3://b/new", "s3://b/new", nil, nil)
	sy.svc, sy.destSvc = client(), client()
	if err := sy.checkNotOneBucket("new", "new"); err == nil || !strings.Contains(err.Error(), `"new/a"`) {
		t.Errorf("checkNotOneBucket = %v, want a refusal naming new/a", err)
	}
}
