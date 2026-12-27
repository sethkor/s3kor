package main

import (
	"debug/buildinfo"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestOptimizedStorageClass(t *testing.T) {
	tests := []struct {
		class string
		size  int64
		want  string
	}{
		{StorageClassOptimizeIA, StorageClassOptimizeIASize, string(types.StorageClassStandard)},
		{StorageClassOptimizeIA, StorageClassOptimizeIASize + 1, string(types.StorageClassStandardIa)},
		{StorageClassOptimizeGlacier, StorageClassOptimizeGlacierSize, string(types.StorageClassStandard)},
		{StorageClassOptimizeGlacier, StorageClassOptimizeGlacierSize + 1, string(types.StorageClassGlacier)},
		{StorageClassOptimizeDeepArchive, StorageClassOptimizeDeepArchiveSize, string(types.StorageClassStandard)},
		{StorageClassOptimizeDeepArchive, StorageClassOptimizeDeepArchiveSize + 1, string(types.StorageClassDeepArchive)},
		{string(types.StorageClassStandard), 1 << 30, string(types.StorageClassStandard)},
	}
	for _, tt := range tests {
		if got := optimizedStorageClass(tt.class, tt.size); got != tt.want {
			t.Errorf("optimizedStorageClass(%q, %d) = %q, want %q", tt.class, tt.size, got, tt.want)
		}
	}
}

// offlineSession has a region and static credentials, so building a copier or syncer makes no AWS calls.
func offlineSession(t *testing.T) *awsSession {
	t.Helper()
	return offlineSessionWith(t, nil)
}

// offlineSessionWith is offlineSession whose clients send their requests to httpClient, if not nil.
func offlineSessionWith(t *testing.T, httpClient aws.HTTPClient) *awsSession {
	t.Helper()
	cfg := aws.Config{
		Region:           "us-east-1",
		Credentials:      credentials.NewStaticCredentialsProvider("AKID", "SECRET", ""),
		RetryMaxAttempts: retryMaxAttempts,
	}
	if httpClient != nil {
		cfg.HTTPClient = httpClient
	}
	return &awsSession{cfg: cfg}
}

func uploadTemplate() transfermanager.UploadObjectInput {
	return transfermanager.UploadObjectInput{
		ACL:                  tmtypes.ObjectCannedACLPrivate,
		StorageClass:         tmtypes.StorageClassStandard,
		ServerSideEncryption: tmtypes.ServerSideEncryptionAes256,
	}
}

func TestNewSyncRejectsLocalToLocal(t *testing.T) {
	dir := t.TempDir()
	if _, err := NewSync(false, dir, dir, 2, nil, offlineSession(t), uploadTemplate(), "", false); err == nil {
		t.Fatal("NewSync with two local paths: want an error, got nil")
	}
}

// Issue 21: syncing a bucket to a local directory that doesn't exist panicked with a nil pointer dereference. The sync
// makes the folder when it starts (not NewSync), so that a --dry-run makes none.
func TestNewSyncCreatesMissingLocalDestination(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		dest := filepath.Join(t.TempDir(), "not", "there", "yet")
		sy, err := NewSync(false, "s3://bucket/prefix", dest, 2, nil, offlineSessionWith(t, sizedObjectsStub(nil)),
			uploadTemplate(), "", false)
		if err != nil {
			t.Fatalf("NewSync: %v", err)
		}
		if sy == nil {
			t.Fatal("NewSync returned a nil syncer")
		}
		sy.dryRun = dryRun
		if err := sy.sync(); err != nil {
			t.Fatalf("dry run %v: sync: %v", dryRun, err)
		}
		info, err := os.Stat(dest)
		if made := err == nil && info.IsDir(); made == dryRun {
			t.Errorf("dry run %v: destination folder made %v (%v), want %v", dryRun, made, err, !dryRun)
		}
	}
}

// sethkor/s3kor#73: cp -r from S3 to a local folder that doesn't exist yet is accepted (copyS3ToFile creates it).
// Without -r, a missing destination names the file to write (https://github.com/sethkor/s3kor/issues/143), and one
// ending in a separator, a folder, is still an error.
func TestNewBucketCopierMissingLocalDestination(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "not", "there")
	if _, err := NewBucketCopier(false, "s3://bucket/prefix", dest, 2, nil, offlineSession(t), uploadTemplate(), "", true, false); err != nil {
		t.Errorf("recursive: %v", err)
	}
	cp, err := NewBucketCopier(false, "s3://bucket/key", dest, 2, nil, offlineSession(t), uploadTemplate(), "", false, false)
	if err != nil || !cp.toName {
		t.Errorf("not recursive, to a file name: %v (toName %v), want accepted as the file's name", err, cp != nil && cp.toName)
	}
	_, err = NewBucketCopier(false, "s3://bucket/key", dest+string(filepath.Separator), 2, nil, offlineSession(t),
		uploadTemplate(), "", false, false)
	if err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Errorf("not recursive, to a folder: %v, want a does not exist error", err)
	}
}

// A key ending in / with content isn't a folder marker: making it a folder would drop its data silently.
func TestIsFolderMarker(t *testing.T) {
	for _, tt := range []struct {
		key  string
		size int64
		want bool
	}{{"apps/", 0, true}, {"apps/", 5, false}, {"apps", 0, false}} {
		if got := isFolderMarker(types.Object{Key: aws.String(tt.key), Size: aws.Int64(tt.size)}); got != tt.want {
			t.Errorf("isFolderMarker(%q, %d) = %v, want %v", tt.key, tt.size, got, tt.want)
		}
	}
}

// sethkor/s3kor#73: cp and sync lower --concurrent to 80% of the open file limit.
func TestNewBucketCopierCapsConcurrent(t *testing.T) {
	saved := openFileLimit
	t.Cleanup(func() { openFileLimit = saved })
	openFileLimit = func() uint64 { return 50 }
	cp, err := NewBucketCopier(false, "s3://bucket/prefix", t.TempDir(), 100, nil, offlineSession(t), uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := cap(cp.threads); got != 40 {
		t.Errorf("workers: %d, want 40", got)
	}
}

// sethkor/s3kor#73: every S3 client leaves out the SDK's line per ranged GET about a checksum it can't validate.
func TestS3ClientQuietChecksumLog(t *testing.T) {
	if !offlineSession(t).s3Client().Options().DisableLogOutputChecksumValidationSkipped {
		t.Error("DisableLogOutputChecksumValidationSkipped is false")
	}
}

// sethkor/s3kor#73: a folder marker downloads as a folder, not a failed file.
func TestDownloadFolderMarker(t *testing.T) {
	dest := t.TempDir()
	cp := &BucketCopier{dest: url.URL{Path: dest}, rep: silentReporter{}, threads: make(semaphore, 1), errors: make(chan copyError, 1)}
	cp.threads.acquire(1)
	cp.downloadObjects()(types.Object{Key: aws.String("apps/conf/"), Size: aws.Int64(0)})
	close(cp.errors)
	for err := range cp.errors {
		t.Errorf("error: %v", err)
	}
	if info, err := os.Stat(filepath.Join(dest, "apps", "conf")); err != nil || !info.IsDir() {
		t.Errorf("apps/conf/: want a folder, got %v", err)
	}
	if len(cp.threads) != 0 {
		t.Errorf("worker slot not released")
	}
}

// sethkor/s3kor#77: a key can't put a download outside the destination folder.
func TestLocalPath(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "dest")
	for _, tt := range []struct {
		key, want string // want "" means refused
	}{
		{"a/b.txt", filepath.Join(dest, "a", "b.txt")},
		{"/a/b.txt", filepath.Join(dest, "a", "b.txt")}, // a leading / stays inside, as it always did
		{"a//b.txt", filepath.Join(dest, "a", "b.txt")},
		{"a/../b.txt", filepath.Join(dest, "b.txt")}, // .. that stays inside is fine
		{"apps/", filepath.Join(dest, "apps")},
		{"..dots/x", filepath.Join(dest, "..dots", "x")},
		{"../x", ""},
		{"a/../../x", ""},
		{"..", ""},
		{"../", ""},
		{"a/../../dest2/x", ""}, // a sibling whose name starts with dest's
	} {
		got, err := localPath(dest, tt.key)
		if tt.want == "" {
			if err == nil {
				t.Errorf("localPath(%q) = %q, want refused", tt.key, got)
			}
			continue
		}
		if err != nil || got != tt.want {
			t.Errorf("localPath(%q) = %q, %v; want %q", tt.key, got, err, tt.want)
		}
	}
}

// sethkor/s3kor#77: a download or folder marker whose key leaves the destination is a failure, and creates nothing.
func TestDownloadRefusesKeyOutsideDestination(t *testing.T) {
	root := t.TempDir()
	dest := filepath.Join(root, "dest")
	if err := os.Mkdir(dest, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"../escaped.txt", "a/../../escaped/"} {
		cp := &BucketCopier{dest: url.URL{Path: dest}, rep: silentReporter{}, threads: make(semaphore, 1), errors: make(chan copyError, 1)}
		cp.threads.acquire(1)
		cp.downloadObjects()(types.Object{Key: aws.String(key), Size: aws.Int64(0)})
		close(cp.errors)
		if n := len(cp.errors); n != 1 {
			t.Errorf("%s: %d errors, want 1", key, n)
		}
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("created outside dest: %v", entries)
	}
}

// A key ending in / with content is a failure, not a file named after its folder (localPath drops the /).
func TestDownloadRefusesSlashKeyWithContent(t *testing.T) {
	dest := t.TempDir()
	cp := &BucketCopier{dest: url.URL{Path: dest}, rep: silentReporter{}, threads: make(semaphore, 1), errors: make(chan copyError, 1)}
	cp.threads.acquire(1)
	cp.downloadObjects()(types.Object{Key: aws.String("apps/"), Size: aws.Int64(5)})
	close(cp.errors)
	if n := len(cp.errors); n != 1 {
		t.Errorf("%d errors, want 1", n)
	}
	if _, err := os.Stat(filepath.Join(dest, "apps")); !os.IsNotExist(err) {
		t.Errorf("apps created (%v)", err)
	}
}

// sethkor/s3kor#76: a key with content must end in a file name, or localPath would make it a file named after a folder.
func TestNamesFile(t *testing.T) {
	for key, want := range map[string]bool{
		"a.txt": true, "apps/a.txt": true, "apps/..x": true, "apps/x.": true,
		"apps/": false, "apps/.": false, "apps/..": false, ".": false, "": false,
	} {
		if got := namesFile(key); got != want {
			t.Errorf("namesFile(%q) = %v, want %v", key, got, want)
		}
	}
	// On Windows a \ separates folders too; elsewhere it is part of a name.
	if got, want := namesFile(`apps\`), runtime.GOOS != "windows"; got != want {
		t.Errorf("namesFile(`apps\\`) = %v, want %v", got, want)
	}
}

func TestNewBucketCopierRejectsMissingLocalSource(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := NewBucketCopier(false, missing, "s3://bucket/key", 2, nil, offlineSession(t), uploadTemplate(), "", false, false); err == nil {
		t.Fatal("NewBucketCopier with a missing local source: want an error, got nil")
	}
}

// kingpin/v2 passes a lone - (aws s3 cp's stdin or stdout) through as an empty argument; v2.2.6 refused it as an
// unknown short flag. An empty location must stay an error, as the lone - was.
func TestParseLocationEmpty(t *testing.T) {
	if u, err := parseLocation(""); err == nil {
		t.Errorf("parseLocation(\"\") = %v, want an error", u)
	}
}

func TestParseLocation(t *testing.T) {
	tests := []struct {
		in, scheme, host, path string
	}{
		{"s3://bucket/some/key", "s3", "bucket", "/some/key"},
		{"S3://bucket", "s3", "bucket", ""},
		{`C:\Users\me\data`, "", "", `C:\Users\me\data`},
		{"/tmp/data dir/file#1?.txt", "", "", "/tmp/data dir/file#1?.txt"},
		{"relative/dir/", "", "", "relative/dir/"},
	}
	for _, tt := range tests {
		u, err := parseLocation(tt.in)
		if err != nil {
			t.Fatalf("parseLocation(%q): %v", tt.in, err)
		}
		if u.Scheme != tt.scheme || u.Host != tt.host || u.Path != tt.path {
			t.Errorf("parseLocation(%q) = scheme %q host %q path %q, want %q %q %q",
				tt.in, u.Scheme, u.Host, u.Path, tt.scheme, tt.host, tt.path)
		}
	}
}

// sethkor/s3kor#46: -h was set on kingpin.CommandLine, not app, so s3kor refused it.
func TestHelpShortFlag(t *testing.T) {
	for _, f := range app.Model().Flags {
		if f.Name == "help" {
			if f.Short != 'h' {
				t.Errorf("--help's short flag is %q, want 'h'", f.Short)
			}
			return
		}
	}
	t.Fatal("no --help flag")
}

// https://github.com/sethkor/s3kor/issues/388: kingpin reads an argument that starts with @ as a file of arguments unless
// told not to: a local folder or pattern named that way failed, or had its lines taken as flags and paths.
func TestAtArgumentTakenAsWritten(t *testing.T) {
	file := filepath.Join(t.TempDir(), "args")
	if err := os.WriteFile(file, []byte("--delete\ns3://other/\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, at := range []string{"@Recycle", "@" + file} { // no such file, and one that is there
		ctx, err := app.ParseContext([]string{"sync", "--exclude", at, at, "s3://b/"}) // parses, and sets no flag's value
		if err != nil {
			t.Errorf("%s: %v", at, err)
			continue
		}
		var got []string
		for _, e := range ctx.Elements {
			if e.Value != nil {
				got = append(got, *e.Value)
			}
		}
		if want := []string{at, at, "s3://b/"}; !slices.Equal(got, want) {
			t.Errorf("%s: parsed as %q, want %q", at, got, want)
		}
	}
}

// sethkor/s3kor#64: cp of a directory without -r copied nothing and exited 0; like aws s3 cp, it's a usage error.
func TestCpDirectoryNeedsRecursive(t *testing.T) {
	dir := t.TempDir()
	_, err := NewBucketCopier(false, dir, "s3://bucket/key", 2, nil, offlineSession(t), uploadTemplate(), "", false, false)
	if err == nil || !strings.Contains(err.Error(), "--recursive") {
		t.Fatalf("NewBucketCopier of a directory without -r: %v, want an error naming --recursive", err)
	}
	if got := exitCode(asSetupError(err)); got != exitUsage {
		t.Errorf("exit code %d, want %d", got, exitUsage)
	}
}

// sethkor/s3kor#64: --accelerate is ignored where it can't help, and s3kor now says so.
func TestAccelerateIgnored(t *testing.T) {
	for _, tt := range []struct {
		srcS3, destS3 bool
		destProfile   string
		want          bool
	}{
		{false, true, "", false},     // upload
		{true, false, "", true},      // download
		{true, true, "", true},       // server-side copy
		{true, true, "other", false}, // downloaded and uploaded again
	} {
		if got := accelerateIgnored(tt.srcS3, tt.destS3, tt.destProfile); got != tt.want {
			t.Errorf("accelerateIgnored(%v, %v, %q) = %v, want %v", tt.srcS3, tt.destS3, tt.destProfile, got, tt.want)
		}
	}
}

// A binary go install or go build made, with no version from GoReleaser's ldflags, gives the one Go recorded in it (issue
// 391).
func TestVersionFromBuildInfo(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "s3kor.exe") // .exe for Windows
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	info, err := buildinfo.ReadFile(bin)
	if err != nil {
		t.Fatal(err)
	}
	want := info.Main.Version
	if want == "" || want == "(devel)" {
		t.Skip("Go recorded no version: not a git checkout")
	}
	out, err := exec.Command(bin, "--version").CombinedOutput() // kingpin writes it to stderr
	if err != nil {
		t.Fatalf("--version: %v\n%s", err, out)
	}
	if got := string(out); !strings.HasPrefix(got, want+" ") || strings.Contains(got, "none") {
		t.Errorf("--version says %q, want version %s and its commit", got, want)
	}
}
