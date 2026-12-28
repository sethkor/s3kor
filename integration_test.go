//go:build integration

// End-to-end tests: every command, run as the built binary against a real S3 API. CI runs them against SeaweedFS and
// moto (ci.yml, job integration-backend); CONTRIBUTING.md says how to run them locally. They need the integration build
// tag and S3KOR_TEST_ENDPOINT, so `go test ./...` stays offline. S3KOR_TEST_BACKEND names the server, so that a test
// it can't run skips itself by name (skipOn).
//
// The binary talks to the server through a recording proxy, so a test can check which requests a command made (a
// repeat sync must transfer nothing). Each top-level test has its own proxy, shared by its subtests (itProxy), and its
// own buckets, so the top-level tests run in parallel; a test's subtests run one at a time. The tests set up and check
// buckets with the aws CLI, not the Go SDK, so they don't change when s3kor's SDK does.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	mathrand "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	itRegion  = "us-east-1"
	itTimeout = 3 * time.Minute // per command: a hang fails the test instead of the whole run
	bigSize   = 12 << 20        // above the 5 MiB part size, so uploads and downloads go in parts
)

// The servers CI runs the tests against, as S3KOR_TEST_BACKEND names them.
const (
	backendSeaweed = "seaweedfs"
	backendMoto    = "moto"
)

var (
	itBackend  string   // which server itEndpoint is, as S3KOR_TEST_BACKEND says: "" runs every test
	itEndpoint string   // the S3 server, which the aws CLI uses directly
	itTarget   *url.URL // itEndpoint parsed, where each proxy sends its requests
	itBinary   string   // the s3kor binary under test
	itBuckets  atomic.Int64

	itProxiesMu sync.Mutex
	itProxies   = map[string]*proxy{} // by top-level test name (itProxy)
)

func TestMain(m *testing.M) {
	itEndpoint = os.Getenv("S3KOR_TEST_ENDPOINT")
	if itEndpoint == "" {
		os.Exit(m.Run()) // each integration test skips itself
	}
	if os.Getenv("AWS_ACCESS_KEY_ID") == "" || os.Getenv("AWS_SECRET_ACCESS_KEY") == "" {
		fmt.Fprintln(os.Stderr, "S3KOR_TEST_ENDPOINT needs AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY for the server")
		os.Exit(2)
	}
	switch itBackend = os.Getenv("S3KOR_TEST_BACKEND"); itBackend {
	case "", backendSeaweed, backendMoto:
	default:
		fmt.Fprintf(os.Stderr, "S3KOR_TEST_BACKEND %q: want %s, %s or unset\n", itBackend, backendSeaweed, backendMoto)
		os.Exit(2)
	}
	code, err := runIntegration(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, "integration setup:", err)
		os.Exit(2)
	}
	os.Exit(code)
}

func runIntegration(m *testing.M) (int, error) {
	dir, err := os.MkdirTemp("", "s3kor-it-*")
	if err != nil {
		return 0, err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	// Built with the race detector, so a data race in a command fails its test (exit code 66).
	itBinary = filepath.Join(dir, "s3kor")
	build := exec.Command("go", "build", "-race", "-o", itBinary, ".")
	build.Stdout, build.Stderr = os.Stderr, os.Stderr
	if err = build.Run(); err != nil {
		return 0, fmt.Errorf("go build: %w", err)
	}

	if itTarget, err = url.Parse(itEndpoint); err != nil {
		return 0, err
	}
	defer func() {
		itProxiesMu.Lock()
		defer itProxiesMu.Unlock()
		for _, p := range itProxies {
			p.server.Close()
		}
	}()
	return m.Run(), nil
}

// proxy is a recording proxy in front of the server, which s3kor uses: one per top-level test.
type proxy struct {
	server *httptest.Server
	url    string
	log    recorder // the requests s3kor made
	// onResponse, when the test sets it, sees each response before s3kor does, so the test can change the server in
	// between (the onResponse func).
	onResponse atomic.Pointer[func(*http.Response)]
}

// itProxy is the recording proxy of t's top-level test, started on first use: a subtest shares its parent's, so a
// profile's endpoint_url written in the parent reaches the same log as --custom-endpoint-url in the subtest.
func itProxy(t *testing.T) *proxy {
	t.Helper()
	top, _, _ := strings.Cut(t.Name(), "/")
	itProxiesMu.Lock()
	defer itProxiesMu.Unlock()
	if p, ok := itProxies[top]; ok {
		return p
	}
	p := &proxy{}
	p.server = httptest.NewServer(&httputil.ReverseProxy{Rewrite: func(pr *httputil.ProxyRequest) {
		p.log.add(pr.In)
		pr.SetURL(itTarget)
		pr.Out.Host = pr.In.Host // the Host header is signed
	}, ModifyResponse: func(resp *http.Response) error {
		if hook := p.onResponse.Load(); hook != nil {
			(*hook)(resp)
		}
		return nil
	}})
	p.url = p.server.URL
	itProxies[top] = p
	return p
}

// recorder keeps the requests s3kor sends through the proxy.
type recorder struct {
	mu   sync.Mutex
	reqs []s3Request
}

type s3Request struct {
	method string
	bucket string
	key    string // "" for a bucket-level request, such as a listing
	query  url.Values
	payer  string // its x-amz-request-payer header
	signed bool   // whether it has an Authorization header
	header http.Header
}

func (s3r s3Request) String() string {
	return s3r.method + " " + s3r.bucket + "/" + s3r.key + "?" + s3r.query.Encode()
}

func (rc *recorder) add(r *http.Request) {
	bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/") // path-style, as --custom-endpoint-url uses
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.reqs = append(rc.reqs, s3Request{method: r.Method, bucket: bucket, key: key, query: r.URL.Query(),
		payer: r.Header.Get("X-Amz-Request-Payer"), signed: r.Header.Get("Authorization") != "",
		header: r.Header.Clone()})
}

func (rc *recorder) take() []s3Request {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	reqs := rc.reqs
	rc.reqs = nil
	return reqs
}

// writes are the requests that create or change an object or a multipart upload.
func writes(reqs []s3Request) []s3Request {
	var out []s3Request
	for _, r := range reqs {
		if r.key != "" && (r.method == http.MethodPut || r.method == http.MethodPost || r.method == http.MethodDelete) {
			out = append(out, r)
		}
	}
	return out
}

// reads are the requests that fetch an object's data.
func reads(reqs []s3Request) []s3Request {
	var out []s3Request
	for _, r := range reqs {
		if r.key != "" && r.method == http.MethodGet {
			out = append(out, r)
		}
	}
	return out
}

func needServer(t *testing.T) {
	t.Helper()
	if itEndpoint == "" {
		t.Skip("S3KOR_TEST_ENDPOINT is not set")
	}
}

// skipOn skips the test on backend, which can't run it, saying why: never silently.
func skipOn(t *testing.T, backend, why string) {
	t.Helper()
	if itBackend == backend {
		t.Skipf("not on %s: %s", backend, why)
	}
}

// isolatedEnv is the environment for s3kor and the aws CLI: the server's credentials from the test's environment, and
// no shared config or credentials files, so a developer's own AWS profiles are never read.
func isolatedEnv(t *testing.T, extra ...string) []string {
	t.Helper()
	home := t.TempDir()
	env := []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + home,
		"TMPDIR=" + os.TempDir(),
		"AWS_ACCESS_KEY_ID=" + os.Getenv("AWS_ACCESS_KEY_ID"),
		"AWS_SECRET_ACCESS_KEY=" + os.Getenv("AWS_SECRET_ACCESS_KEY"),
		"AWS_CONFIG_FILE=" + filepath.Join(home, "no-config"),
		"AWS_SHARED_CREDENTIALS_FILE=" + filepath.Join(home, "no-credentials"),
		"AWS_EC2_METADATA_DISABLED=true",
		"AWS_PAGER=",
		"AWS_REGION=" + itRegion,
	}
	return append(env, extra...)
}

type result struct {
	stdout, stderr string
	code           int
	reqs           []s3Request
}

// runS3kor runs the binary against the server with the given arguments; env adds to the environment.
func runS3kor(t *testing.T, env []string, args ...string) result {
	t.Helper()
	return runS3korIn(t, env, nil, args...)
}

// runS3korIn is runS3kor with stdin as the binary's stdin (none if nil).
func runS3korIn(t *testing.T, env []string, stdin []byte, args ...string) result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), itTimeout)
	defer cancel()
	p := itProxy(t)
	full := append([]string{"--custom-endpoint-url", p.url, "--region", itRegion}, args...)
	cmd := exec.CommandContext(ctx, itBinary, full...)
	cmd.Env = isolatedEnv(t, env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	p.log.take() // drop anything left over from the last command
	err := cmd.Run()
	res := result{stdout: stdout.String(), stderr: stderr.String(), reqs: p.log.take()}
	if ctx.Err() != nil {
		t.Fatalf("s3kor %s: still running after %s (a hang)\nstderr: %s", strings.Join(args, " "), itTimeout, res.stderr)
	}
	if exitErr, ok := err.(*exec.ExitError); ok {
		res.code = exitErr.ExitCode()
	} else if err != nil {
		t.Fatalf("s3kor %s: %v", strings.Join(args, " "), err)
	}
	return res
}

// s3kor runs the binary and fails the test unless it exits 0.
func s3kor(t *testing.T, args ...string) result {
	t.Helper()
	res := runS3kor(t, nil, args...)
	if res.code != 0 {
		t.Fatalf("s3kor %s: exit %d\nstderr: %s", strings.Join(args, " "), res.code, res.stderr)
	}
	return res
}

// awsCLI runs the aws CLI against the server directly (not through the proxy) and returns its output.
func awsCLI(t *testing.T, args ...string) []byte {
	t.Helper()
	return awsCLIEnv(t, nil, args...)
}

// awsCLIEnv is awsCLI with env added to its environment.
func awsCLIEnv(t *testing.T, env []string, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), itTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "aws", append([]string{"--endpoint-url", itEndpoint, "--output", "json"}, args...)...)
	// Checksums only where an API requires them, so a new aws CLI default on the runner can't change what the
	// server is sent for set-up. s3kor itself runs with the SDK's defaults, as its users do.
	cmd.Env = isolatedEnv(t, append([]string{"AWS_REQUEST_CHECKSUM_CALCULATION=when_required"}, env...)...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("aws %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return out
}

func awsJSON(t *testing.T, v any, args ...string) {
	t.Helper()
	out := awsCLI(t, args...)
	if len(bytes.TrimSpace(out)) == 0 {
		return // the CLI prints nothing for an empty listing
	}
	if err := json.Unmarshal(out, v); err != nil {
		t.Fatalf("aws %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

// newBucket creates an empty bucket with a name no other test uses.
func newBucket(t *testing.T, versioned bool) string {
	t.Helper()
	suffix := make([]byte, 4)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("s3kor-it-%d-%s", itBuckets.Add(1), hex.EncodeToString(suffix))
	awsCLI(t, "s3api", "create-bucket", "--bucket", name)
	// Removed, with every version and upload in it, once the test ends: SeaweedFS gives each bucket a collection of
	// volumes, and at about the 85th bucket of a run it logged "failed to find writable volumes" and answered
	// InternalError. s3kor's own rb --force does it, straight to the server, not through the recording proxy. A failure
	// is only logged, since a bucket left behind costs only room, but a data race (exit 66) fails the test.
	env := isolatedEnv(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), itTimeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, itBinary, "--custom-endpoint-url", itEndpoint, "--region", itRegion,
			"rb", "--force", "s3://"+name)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		switch {
		case errors.As(err, &exitErr) && exitErr.ExitCode() == 66:
			t.Errorf("removing bucket %s: a data race\n%s", name, out)
		case err != nil && !bytes.Contains(out, []byte("NoSuchBucket")): // the test removed it itself
			t.Logf("removing bucket %s: %v\n%s", name, err, out)
		}
	})
	if versioned {
		awsCLI(t, "s3api", "put-bucket-versioning", "--bucket", name, "--versioning-configuration", "Status=Enabled")
	}
	return name
}

func putObject(t *testing.T, bucket, key string, body []byte) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "body")
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	awsCLI(t, "s3api", "put-object", "--bucket", bucket, "--key", key, "--body", file)
}

func getObject(t *testing.T, bucket, key string) []byte {
	t.Helper()
	file := filepath.Join(t.TempDir(), "body")
	awsCLI(t, "s3api", "get-object", "--bucket", bucket, "--key", key, file)
	body, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// putObjectWithHeaders puts body with user metadata and a Content-Type and Cache-Control.
func putObjectWithHeaders(t *testing.T, bucket, key string, body []byte) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "body")
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	awsCLI(t, "s3api", "put-object", "--bucket", bucket, "--key", key, "--body", file,
		"--metadata", "owner=s3kor", "--content-type", "image/png", "--cache-control", "max-age=60")
}

// checkHeaders fails unless the object has putObjectWithHeaders' metadata and headers.
func checkHeaders(t *testing.T, bucket, key string) {
	t.Helper()
	var h struct {
		Metadata     map[string]string
		ContentType  string
		CacheControl string
	}
	awsJSON(t, &h, "s3api", "head-object", "--bucket", bucket, "--key", key)
	if h.Metadata["owner"] != "s3kor" || h.ContentType != "image/png" || h.CacheControl != "max-age=60" {
		t.Errorf("%s: metadata %v, Content-Type %q, Cache-Control %q; want owner=s3kor, image/png, max-age=60",
			key, h.Metadata, h.ContentType, h.CacheControl)
	}
}

// putObjectArgs puts body with extra put-object arguments.
func putObjectArgs(t *testing.T, bucket, key string, body []byte, args ...string) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "body")
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	awsCLI(t, append([]string{"s3api", "put-object", "--bucket", bucket, "--key", key, "--body", file}, args...)...)
}

type listedObject struct {
	Key          string
	StorageClass string
}

func listObjects(t *testing.T, bucket, prefix string) []listedObject {
	t.Helper()
	var out struct{ Contents []listedObject }
	awsJSON(t, &out, "s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix)
	return out.Contents
}

// checkStorageClass fails unless every object under prefix, and at least one, has the storage class want.
func checkStorageClass(t *testing.T, bucket, prefix, want string) {
	t.Helper()
	objs := listObjects(t, bucket, prefix)
	if len(objs) == 0 {
		t.Fatalf("no objects under %s", prefix)
	}
	for _, o := range objs {
		if o.StorageClass != want {
			t.Errorf("%s: storage class %q, want %q", o.Key, o.StorageClass, want)
		}
	}
}

// keys lists the bucket's keys under prefix, sorted.
func keys(t *testing.T, bucket, prefix string) []string {
	t.Helper()
	var list []string
	for _, o := range listObjects(t, bucket, prefix) {
		list = append(list, o.Key)
	}
	slices.Sort(list)
	return list
}

type objectVersions struct {
	Versions      []struct{ Key, VersionId string }
	DeleteMarkers []struct{ Key, VersionId string }
}

func versions(t *testing.T, bucket string) objectVersions {
	t.Helper()
	var out objectVersions
	awsJSON(t, &out, "s3api", "list-object-versions", "--bucket", bucket)
	return out
}

// fixture is the local tree the tests copy: nested folders, as a recursive copy must keep them.
var fixture = map[string]string{
	"a.txt":            "alpha\n",
	"sub/b.txt":        "bravo bravo\n",
	"sub/deeper/c.txt": "charlie charlie charlie\n",
}

// fixtureKeys are fixture's names under prefix, as keys, sorted.
func fixtureKeys(prefix string) []string {
	var list []string
	for name := range fixture {
		list = append(list, prefix+name)
	}
	slices.Sort(list)
	return list
}

// localTree writes fixture into a new folder, with modification times an hour ago, so that whatever a sync copies is
// clearly newer than its source.
func localTree(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	past := time.Now().Add(-time.Hour)
	for name, body := range fixture {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, past, past); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// putFixture uploads fixture to the bucket under prefix.
func putFixture(t *testing.T, bucket, prefix string) {
	t.Helper()
	for name, body := range fixture {
		putObject(t, bucket, prefix+name, []byte(body))
	}
}

// checkObjects checks that the bucket holds exactly fixture under prefix, with the right contents. Contents are read
// back rather than trusted from the exit code: a server may report a server-side copy's failure only in the body.
func checkObjects(t *testing.T, bucket, prefix string) {
	t.Helper()
	if got, want := keys(t, bucket, prefix), fixtureKeys(prefix); !slices.Equal(got, want) {
		t.Fatalf("s3://%s/%s: keys %q, want %q", bucket, prefix, got, want)
	}
	for name, body := range fixture {
		if got := string(getObject(t, bucket, prefix+name)); got != body {
			t.Errorf("s3://%s/%s%s: %q, want %q", bucket, prefix, name, got, body)
		}
	}
}

// checkFiles checks that dir holds exactly fixture, with the right contents.
func checkFiles(t *testing.T, dir string) {
	t.Helper()
	var got []string
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		got = append(got, filepath.ToSlash(rel))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if want := fixtureKeys(""); !slices.Equal(got, want) {
		t.Fatalf("%s: files %q, want %q", dir, got, want)
	}
	for name, body := range fixture {
		data, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != body {
			t.Errorf("%s: %q, want %q", name, data, body)
		}
	}
}

func checkNoTransfers(t *testing.T, res result) {
	t.Helper()
	if w := writes(res.reqs); len(w) > 0 {
		t.Errorf("wrote %d objects, want none: %v", len(w), w)
	}
	if r := reads(res.reqs); len(r) > 0 {
		t.Errorf("read %d objects, want none: %v", len(r), r)
	}
}

func TestIntegrationCpUpload(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	src := localTree(t)

	// https://github.com/sethkor/s3kor/issues/143: as aws s3 cp, a key not ending in / names the object.
	t.Run("single file to a key", func(t *testing.T) {
		s3kor(t, "cp", filepath.Join(src, "a.txt"), "s3://"+bucket+"/single")
		if got := keys(t, bucket, "single"); !slices.Equal(got, []string{"single"}) {
			t.Fatalf("keys %q, want [single]", got)
		}
		if got := string(getObject(t, bucket, "single")); got != fixture["a.txt"] {
			t.Errorf("single: %q", got)
		}
	})

	t.Run("single file to a prefix", func(t *testing.T) {
		s3kor(t, "cp", filepath.Join(src, "a.txt"), "s3://"+bucket+"/into/")
		if got := keys(t, bucket, "into"); !slices.Equal(got, []string{"into/a.txt"}) {
			t.Fatalf("keys %q, want [into/a.txt]", got)
		}
	})

	t.Run("single file quietly to the bucket root", func(t *testing.T) {
		// cp -q of a single file used to hang (sethkor/s3kor#55); runS3kor fails the test on a hang.
		s3kor(t, "cp", "-q", filepath.Join(src, "sub", "b.txt"), "s3://"+bucket+"/")
		if got := string(getObject(t, bucket, "b.txt")); got != fixture["sub/b.txt"] {
			t.Errorf("b.txt: %q", got)
		}
	})

	t.Run("recursive keeps nested folders", func(t *testing.T) {
		s3kor(t, "cp", "-r", src, "s3://"+bucket+"/up")
		checkObjects(t, bucket, "up/")
	})

	t.Run("recursive quietly", func(t *testing.T) {
		s3kor(t, "cp", "-r", "-q", src, "s3://"+bucket+"/upq/")
		checkObjects(t, bucket, "upq/")
	})

	t.Run("storage class optimiser", func(t *testing.T) {
		large := filepath.Join(t.TempDir(), "large.bin")
		if err := os.WriteFile(large, make([]byte, StorageClassOptimizeIASize+1), 0o600); err != nil {
			t.Fatal(err)
		}
		s3kor(t, "cp", "--storage-class", StorageClassOptimizeIA, filepath.Join(src, "a.txt"), "s3://"+bucket+"/opt/")
		s3kor(t, "cp", "--storage-class", StorageClassOptimizeIA, large, "s3://"+bucket+"/opt/")
		want := map[string]string{"opt/a.txt": "STANDARD", "opt/large.bin": "STANDARD_IA"}
		objs := listObjects(t, bucket, "opt/")
		if len(objs) != len(want) {
			t.Fatalf("objects %+v, want %v", objs, want)
		}
		for _, o := range objs {
			if o.StorageClass != want[o.Key] {
				t.Errorf("%s: storage class %q, want %q", o.Key, o.StorageClass, want[o.Key])
			}
		}
	})
}

func TestIntegrationCpDownload(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putFixture(t, bucket, "down/")

	// A recursive download puts each object under the destination folder as S3 to S3 does: by its whole key, or from a
	// source that ends in /, by its key below that (https://github.com/sethkor/s3kor/issues/391).
	t.Run("recursive", func(t *testing.T) {
		out := t.TempDir()
		s3kor(t, "cp", "-r", "s3://"+bucket+"/down", out)
		checkFiles(t, filepath.Join(out, "down"))
	})

	t.Run("recursive quietly", func(t *testing.T) {
		out := t.TempDir()
		s3kor(t, "cp", "-r", "-q", "s3://"+bucket+"/down/", out)
		checkFiles(t, out)
	})

	t.Run("there and back", func(t *testing.T) {
		out := t.TempDir()
		s3kor(t, "cp", "-r", "s3://"+bucket+"/down/", out)
		s3kor(t, "cp", "-r", out, "s3://"+bucket+"/back/")
		checkObjects(t, bucket, "back/")
		s3kor(t, "mv", "-r", "s3://"+bucket+"/back/", out)
		checkFiles(t, out)
	})

	// sethkor/s3kor#73: a destination folder that doesn't exist yet is created, folder markers (keys ending in /, as
	// the S3 console's "Create folder" makes) become folders rather than failures, and the SDK logs nothing per object.
	t.Run("recursive to a new folder, with folder markers", func(t *testing.T) {
		putFixture(t, bucket, "marked/")
		putObject(t, bucket, "marked/", nil)
		putObject(t, bucket, "marked/sub/", nil)
		putObject(t, bucket, "marked/empty/", nil)
		out := filepath.Join(t.TempDir(), "not", "there")
		res := s3kor(t, "cp", "-r", "-q", "s3://"+bucket+"/marked/", out)
		checkFiles(t, out)
		if info, err := os.Stat(filepath.Join(out, "empty")); err != nil || !info.IsDir() {
			t.Errorf("marked/empty/: want an empty folder, got %v", err)
		}
		if strings.Contains(res.stderr, "checksum") || strings.Contains(res.stderr, "DEBUG") {
			t.Errorf("stderr: %q, want no SDK log lines", res.stderr)
		}
	})

	// https://github.com/sethkor/s3kor/issues/143: as aws s3 cp, a destination that isn't a folder names the file,
	// its missing folders made; one ending in a separator is a folder, which has to exist.
	t.Run("single object to a new file", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "new", "named.txt")
		s3kor(t, "cp", "-q", "s3://"+bucket+"/down/sub/b.txt", out)
		if data, err := os.ReadFile(out); err != nil || string(data) != fixture["sub/b.txt"] {
			t.Errorf("%s: %q, %v", out, data, err)
		}
	})

	t.Run("single object over a file", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "old.txt")
		if err := os.WriteFile(out, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		if res := s3kor(t, "cp", "--no-clobber", "s3://"+bucket+"/down/sub/b.txt", out); !strings.Contains(res.stdout, "1 not overwritten") {
			t.Errorf("--no-clobber: summary %q, want 1 not overwritten", res.stdout)
		}
		if data, _ := os.ReadFile(out); string(data) != "old" {
			t.Errorf("--no-clobber: %s is %q, want old kept", out, data)
		}
		s3kor(t, "cp", "s3://"+bucket+"/down/sub/b.txt", out)
		if data, err := os.ReadFile(out); err != nil || string(data) != fixture["sub/b.txt"] {
			t.Errorf("%s: %q, %v", out, data, err)
		}
	})

	t.Run("single object to a missing folder ending in a separator fails", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "missing") + string(filepath.Separator)
		if res := runS3kor(t, nil, "cp", "-q", "s3://"+bucket+"/down/sub/b.txt", out); res.code == 0 {
			t.Errorf("exit 0, want an error")
		}
	})

	t.Run("single object into a folder keeps its name", func(t *testing.T) {
		out := t.TempDir()
		s3kor(t, "cp", "s3://"+bucket+"/down/sub/b.txt", out)
		data, err := os.ReadFile(filepath.Join(out, "b.txt"))
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != fixture["sub/b.txt"] {
			t.Errorf("b.txt: %q", data)
		}
	})

	t.Run("single key that doesn't exist, to a file: exit 1", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "x.txt")
		res := runS3kor(t, nil, "cp", "s3://"+bucket+"/down/no-such.txt", out)
		if res.code != exitFailed || !strings.Contains(res.stderr, "no such object") {
			t.Errorf("exit %d, want %d and no such object\nstderr: %s", res.code, exitFailed, res.stderr)
		}
		if _, err := os.Stat(out); !os.IsNotExist(err) {
			t.Errorf("%s: %v, want none", out, err)
		}
	})
}

func TestIntegrationCpS3ToS3(t *testing.T) {
	t.Parallel()
	needServer(t)
	src := newBucket(t, false)
	dest := newBucket(t, false)
	putFixture(t, src, "orig/")

	t.Run("source with a trailing slash copies its contents", func(t *testing.T) {
		s3kor(t, "cp", "-r", "s3://"+src+"/orig/", "s3://"+dest+"/copy")
		checkObjects(t, dest, "copy/")
	})

	t.Run("source without one keeps its prefix", func(t *testing.T) {
		s3kor(t, "cp", "-r", "-q", "s3://"+src+"/orig", "s3://"+dest+"/whole")
		checkObjects(t, dest, "whole/orig/")
	})

	// A source with no path once ignored the destination's path (sethkor/s3kor#58's review).
	t.Run("whole bucket under a prefix", func(t *testing.T) {
		s3kor(t, "cp", "-r", "-q", "s3://"+src, "s3://"+dest+"/all")
		checkObjects(t, dest, "all/orig/")
	})

	// sethkor/s3kor#59: the copy once dropped --storage-class.
	t.Run("storage class", func(t *testing.T) {
		s3kor(t, "cp", "--storage-class", "STANDARD_IA", "s3://"+src+"/orig/a.txt", "s3://"+dest+"/sc/")
		checkStorageClass(t, dest, "sc/", "STANDARD_IA")
	})

	// https://github.com/sethkor/s3kor/issues/143: into a bucket or prefix, one object keeps only its name, as aws s3
	// cp puts it; a key not ending in / names the copy, and only that key is copied, not others it prefixes.
	t.Run("single object to the bucket root", func(t *testing.T) {
		s3kor(t, "cp", "s3://"+src+"/orig/a.txt", "s3://"+dest)
		if got := string(getObject(t, dest, "a.txt")); got != fixture["a.txt"] {
			t.Errorf("a.txt: %q", got)
		}
	})

	t.Run("single object to a key", func(t *testing.T) {
		b := newBucket(t, false)
		putObject(t, b, "x.txt", []byte("x\n"))
		putObject(t, b, "x.txt.bak", []byte("bak\n"))
		s3kor(t, "cp", "s3://"+b+"/x.txt", "s3://"+b+"/y.txt")
		if got, want := keys(t, b, ""), []string{"x.txt", "x.txt.bak", "y.txt"}; !slices.Equal(got, want) {
			t.Errorf("keys %q, want %q", got, want)
		}
		if got := string(getObject(t, b, "y.txt")); got != "x\n" {
			t.Errorf("y.txt: %q", got)
		}
		// Into a folder or prefix too (https://github.com/sethkor/s3kor/issues/391).
		s3kor(t, "cp", "s3://"+b+"/x.txt", "s3://"+b+"/into/")
		if got, want := keys(t, b, "into/"), []string{"into/x.txt"}; !slices.Equal(got, want) {
			t.Errorf("into a prefix: keys %q, want %q", got, want)
		}
		dir := t.TempDir()
		s3kor(t, "cp", "s3://"+b+"/x.txt", dir)
		if names, err := os.ReadDir(dir); err != nil || len(names) != 1 || names[0].Name() != "x.txt" {
			t.Errorf("into a folder: %v (%v), want x.txt alone", names, err)
		}
		if res := runS3kor(t, nil, "cp", "s3://"+b+"/x.t", dir); res.code != 1 || !strings.Contains(res.stderr, "no such object") {
			t.Errorf("a key that isn't there: exit %d, want 1\nstderr: %s", res.code, res.stderr)
		}
	})
}

// TestIntegrationDestProfile copies between buckets with a second profile, which downloads and uploads again.
func TestIntegrationDestProfile(t *testing.T) {
	t.Parallel()
	needServer(t)
	src := newBucket(t, false)
	dest := newBucket(t, false)
	putFixture(t, src, "orig/")
	big := bigBody()
	putObject(t, src, "orig/big.bin", big)
	exact := big[:2*transferPartSize] // a whole number of parts: the last range used to run past the end
	putObject(t, src, "orig/exact.bin", exact)

	config := filepath.Join(t.TempDir(), "config")
	// The dest profile reaches the server through its own endpoint_url: --custom-endpoint-url is the source's only.
	profile := fmt.Sprintf(
		"[profile dest]\naws_access_key_id = %s\naws_secret_access_key = %s\nregion = %s\nendpoint_url = %s\n",
		os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), itRegion, itProxy(t).url)
	if err := os.WriteFile(config, []byte(profile), 0o600); err != nil {
		t.Fatal(err)
	}
	withProfile := func(t *testing.T, args ...string) result {
		t.Helper()
		res := runS3kor(t, []string{"AWS_CONFIG_FILE=" + config}, args...)
		if res.code != 0 {
			t.Fatalf("s3kor %s: exit %d\nstderr: %s", strings.Join(args, " "), res.code, res.stderr)
		}
		return res
	}
	checkBig := func(t *testing.T, prefix string) {
		t.Helper()
		for name, want := range map[string][]byte{"big.bin": big, "exact.bin": exact} {
			if got := getObject(t, dest, prefix+name); !bytes.Equal(got, want) {
				t.Errorf("%s%s: %d bytes, sha256 %s; want %d bytes, sha256 %s",
					prefix, name, len(got), sum(got), len(want), sum(want))
			}
		}
	}

	// The keys match a same-credential copy's (TestIntegrationCpS3ToS3).
	t.Run("source with a trailing slash copies its contents", func(t *testing.T) {
		withProfile(t, "cp", "-r", "--dest-profile", "dest", "s3://"+src+"/orig/", "s3://"+dest+"/viaprofile")
		want := append(fixtureKeys("viaprofile/"), "viaprofile/big.bin", "viaprofile/exact.bin")
		slices.Sort(want)
		if got := keys(t, dest, "viaprofile/"); !slices.Equal(got, want) {
			t.Fatalf("keys %q, want %q", got, want)
		}
		checkBig(t, "viaprofile/")
		if got := string(getObject(t, dest, "viaprofile/sub/b.txt")); got != fixture["sub/b.txt"] {
			t.Errorf("viaprofile/sub/b.txt: %q", got)
		}
	})

	t.Run("whole bucket under a prefix", func(t *testing.T) {
		withProfile(t, "cp", "-r", "-q", "--dest-profile", "dest", "s3://"+src, "s3://"+dest+"/all")
		checkBig(t, "all/orig/")
	})

	// sethkor/s3kor#59: the multipart path once took the source's storage class instead of --storage-class.
	t.Run("storage class, single part and multipart", func(t *testing.T) {
		withProfile(t, "cp", "--storage-class", "STANDARD_IA", "--dest-profile", "dest", "s3://"+src+"/orig/a.txt", "s3://"+dest+"/sc/")
		withProfile(t, "cp", "--storage-class", "STANDARD_IA", "--dest-profile", "dest", "s3://"+src+"/orig/big.bin", "s3://"+dest+"/sc/")
		checkStorageClass(t, dest, "sc/", "STANDARD_IA")
		if n := len(keys(t, dest, "sc/")); n != 2 {
			t.Errorf("%d objects under sc/, want 2", n)
		}
	})

	// https://github.com/sethkor/s3kor/issues/143: a key not ending in / names the copy on this path too, and only
	// that key is copied, not the others it prefixes.
	t.Run("single object to a key", func(t *testing.T) {
		putObject(t, src, "named/x.txt", []byte("x\n"))
		putObject(t, src, "named/x.txt.bak", []byte("bak\n"))
		withProfile(t, "cp", "--dest-profile", "dest", "s3://"+src+"/named/x.txt", "s3://"+dest+"/renamed.txt")
		if got, want := keys(t, dest, "renamed"), []string{"renamed.txt"}; !slices.Equal(got, want) {
			t.Errorf("keys %q, want %q", got, want)
		}
		if got := string(getObject(t, dest, "renamed.txt")); got != "x\n" {
			t.Errorf("renamed.txt: %q", got)
		}
	})

	// sethkor/s3kor#59's review: the s3kor optimise classes once came out STANDARD on both paths.
	t.Run("storage class optimiser", func(t *testing.T) {
		withProfile(t, "cp", "--storage-class", StorageClassOptimizeIA, "--dest-profile", "dest", "s3://"+src+"/orig/a.txt", "s3://"+dest+"/opt/")
		withProfile(t, "cp", "--storage-class", StorageClassOptimizeIA, "--dest-profile", "dest", "s3://"+src+"/orig/big.bin", "s3://"+dest+"/opt/")
		want := map[string]string{"opt/a.txt": "STANDARD", "opt/big.bin": "STANDARD_IA"}
		objs := listObjects(t, dest, "opt/")
		if len(objs) != len(want) {
			t.Fatalf("objects %+v, want %v", objs, want)
		}
		for _, o := range objs {
			if o.StorageClass != want[o.Key] {
				t.Errorf("%s: storage class %q, want %q", o.Key, o.StorageClass, want[o.Key])
			}
		}
	})

	// sethkor/s3kor#64: the new objects once got none of the source's metadata.
	t.Run("metadata, single part and multipart", func(t *testing.T) {
		putObjectWithHeaders(t, src, "meta/small.txt", []byte("small"))
		putObjectWithHeaders(t, src, "meta/big.bin", big)
		withProfile(t, "cp", "-r", "-q", "--dest-profile", "dest", "s3://"+src+"/meta/", "s3://"+dest+"/meta")
		checkHeaders(t, dest, "meta/small.txt")
		checkHeaders(t, dest, "meta/big.bin")
	})

	// sethkor/s3kor#64's follow-ups: tags and Expires reach the new objects, and a gzip body stays gzip, as stored.
	// sethkor/s3kor#70: a tag value with a space reads back with the space.
	t.Run("tags, Expires and Content-Encoding", func(t *testing.T) {
		var gz bytes.Buffer
		zw := gzip.NewWriter(&gz)
		_, _ = zw.Write([]byte("compressed body"))
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		const expires = "Wed, 02 Jan 2030 03:04:05 GMT"
		extra := []string{"--tagging", "team=s3kor&note=two%20words", "--expires", expires}
		putObjectArgs(t, src, "tags/small.txt.gz", gz.Bytes(), append(extra, "--content-encoding", "gzip")...)
		putObjectArgs(t, src, "tags/big.bin", big, extra...)
		withProfile(t, "cp", "-r", "-q", "--dest-profile", "dest", "s3://"+src+"/tags/", "s3://"+dest+"/tags")

		for _, key := range []string{"tags/small.txt.gz", "tags/big.bin"} {
			var tags struct{ TagSet []struct{ Key, Value string } }
			awsJSON(t, &tags, "s3api", "get-object-tagging", "--bucket", dest, "--key", key)
			got := map[string]string{}
			for _, tag := range tags.TagSet {
				got[tag.Key] = tag.Value
			}
			if want := map[string]string{"team": "s3kor", "note": "two words"}; !maps.Equal(got, want) {
				t.Errorf("%s: tags %v, want %v", key, got, want)
			}
			var h struct{ Expires, ExpiresString, ContentEncoding string }
			awsJSON(t, &h, "s3api", "head-object", "--bucket", dest, "--key", key)
			if got, ok := cliTime(h.ExpiresString, h.Expires); !ok || !got.Equal(mustParseTime(t, expires)) {
				t.Errorf("%s: Expires %q%q, want %s", key, h.ExpiresString, h.Expires, expires)
			}
			if key == "tags/small.txt.gz" && h.ContentEncoding != "gzip" {
				t.Errorf("%s: Content-Encoding %q, want gzip", key, h.ContentEncoding)
			}
		}
		if got := getObject(t, dest, "tags/small.txt.gz"); !bytes.Equal(got, gz.Bytes()) {
			t.Errorf("tags/small.txt.gz: %d bytes, want the %d gzip bytes as stored", len(got), gz.Len())
		}
	})

	// https://github.com/sethkor/s3kor/issues/117: a --dest-profile copy, whole (a.txt) or in parts (big.bin), takes
	// the flags' headers and tags with REPLACE.
	t.Run("replace", func(t *testing.T) {
		withProfile(t, "cp", "-r", "-q", "--dest-profile", "dest", "--metadata-directive", "REPLACE",
			"--cache-control", "no-cache", "--metadata", "owner=flag", "--tags", "team=flag",
			"s3://"+src+"/orig/", "s3://"+dest+"/replaced")
		for _, key := range []string{"replaced/a.txt", "replaced/big.bin"} {
			var h struct {
				Metadata     map[string]string
				CacheControl string
			}
			awsJSON(t, &h, "s3api", "head-object", "--bucket", dest, "--key", key)
			if h.CacheControl != "no-cache" || h.Metadata["owner"] != "flag" {
				t.Errorf("%s: %+v; want the flags' headers", key, h)
			}
			var tags struct{ TagSet []struct{ Key, Value string } }
			awsJSON(t, &tags, "s3api", "get-object-tagging", "--bucket", dest, "--key", key)
			if len(tags.TagSet) != 1 || tags.TagSet[0].Key != "team" || tags.TagSet[0].Value != "flag" {
				t.Errorf("%s: tags %v, want team=flag", key, tags.TagSet)
			}
		}
	})

	t.Run("source without one keeps its prefix", func(t *testing.T) {
		withProfile(t, "cp", "-r", "-q", "--dest-profile", "dest", "s3://"+src+"/orig", "s3://"+dest+"/whole")
		checkBig(t, "whole/orig/")
		if got := string(getObject(t, dest, "whole/orig/a.txt")); got != fixture["a.txt"] {
			t.Errorf("whole/orig/a.txt: %q", got)
		}
	})
}

// cliTime is the first of the aws CLI's values that parses: an HTTP date (ExpiresString) or an ISO 8601 time (the
// CLI's own rendering of Expires).
func cliTime(values ...string) (time.Time, bool) {
	for _, v := range values {
		if tm, err := http.ParseTime(v); err == nil {
			return tm, true
		}
		if tm, err := time.Parse(time.RFC3339, v); err == nil {
			return tm, true
		}
	}
	return time.Time{}, false
}

func mustParseTime(t *testing.T, v string) time.Time {
	t.Helper()
	tm, err := http.ParseTime(v)
	if err != nil {
		t.Fatal(err)
	}
	return tm
}

// bigBody is bigSize bytes of fixed pseudo-random data.
func bigBody() []byte {
	r := mathrand.NewChaCha8([32]byte{'s', '3', 'k', 'o', 'r'})
	body := make([]byte, bigSize)
	_, _ = r.Read(body)
	return body
}

func sum(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:8])
}

func TestIntegrationMultipart(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	other := newBucket(t, false)
	big := bigBody()
	file := filepath.Join(t.TempDir(), "big.bin")
	if err := os.WriteFile(file, big, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("upload", func(t *testing.T) {
		res := s3kor(t, "cp", file, "s3://"+bucket+"/mp/")
		var parts int
		for _, r := range writes(res.reqs) {
			if r.query.Has("partNumber") {
				parts++
			}
		}
		if parts < 2 {
			t.Errorf("uploaded in %d parts, want several: %v", parts, res.reqs)
		}
		// Not AWS: the upload keeps the SDK's CRC32 (https://github.com/sethkor/s3kor/issues/368).
		for _, r := range writes(res.reqs) {
			if got := r.header.Get("X-Amz-Checksum-Algorithm"); r.query.Has("uploads") && got != "CRC32" {
				t.Errorf("created with checksum algorithm %q, want CRC32", got)
			}
		}
		if got := getObject(t, bucket, "mp/big.bin"); !bytes.Equal(got, big) {
			t.Fatalf("mp/big.bin: %d bytes, sha256 %s; want %d bytes, sha256 %s", len(got), sum(got), len(big), sum(big))
		}
	})

	t.Run("download", func(t *testing.T) {
		out := t.TempDir()
		res := s3kor(t, "cp", "s3://"+bucket+"/mp/big.bin", out)
		if n := len(reads(res.reqs)); n < 2 {
			t.Errorf("downloaded in %d requests, want several", n)
		}
		got, err := os.ReadFile(filepath.Join(out, "big.bin"))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, big) {
			t.Errorf("downloaded %d bytes, sha256 %s; want %d bytes, sha256 %s", len(got), sum(got), len(big), sum(big))
		}
	})

	// One CopyObject: 12 MiB is far below MaxCopyPartSize (5 GiB), so multicopy.go's part copy isn't covered.
	t.Run("server-side copy", func(t *testing.T) {
		s3kor(t, "cp", "-r", "s3://"+bucket+"/mp/", "s3://"+other+"/mp2")
		var env []string
		if itBackend == backendMoto {
			// moto gives the copy the source's composite part checksum as a full-object one, which the aws CLI
			// rejects: this one read checks no response checksum, and the bytes are compared below.
			t.Log("on moto: reading the copy back without response checksum validation")
			env = []string{"AWS_RESPONSE_CHECKSUM_VALIDATION=when_required"}
		}
		file := filepath.Join(t.TempDir(), "body")
		awsCLIEnv(t, env, "s3api", "get-object", "--bucket", other, "--key", "mp2/big.bin", file)
		got, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, big) {
			t.Errorf("mp2/big.bin: %d bytes, sha256 %s; want %d bytes, sha256 %s", len(got), sum(got), len(big), sum(big))
		}
	})
}

// https://github.com/sethkor/s3kor/issues/121: --no-clobber, --if-size-differ and --if-source-newer keep a
// destination that exists, for uploads, downloads and S3 to S3 copies, and the summary counts what they kept.
func TestIntegrationOverwriteControl(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	dir := t.TempDir()
	file := filepath.Join(dir, "f.txt")
	write := func(body string, mtime time.Time) {
		t.Helper()
		if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(file, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	past, future := time.Now().Add(-48*time.Hour), time.Now().Add(48*time.Hour)
	putObject(t, bucket, "up/f.txt", []byte("old"))
	check := func(t *testing.T, key, want string) {
		t.Helper()
		if got := string(getObject(t, bucket, key)); got != want {
			t.Errorf("%s: %q, want %q", key, got, want)
		}
	}
	kept := func(t *testing.T, res result, n int) {
		t.Helper()
		if want := fmt.Sprintf("%d not overwritten", n); !strings.Contains(res.stdout, want) {
			t.Errorf("summary %q, want %q", res.stdout, want)
		}
	}

	t.Run("upload no-clobber", func(t *testing.T) {
		write("new", future)
		kept(t, s3kor(t, "cp", "--no-clobber", file, "s3://"+bucket+"/up/"), 1)
		check(t, "up/f.txt", "old")
		s3kor(t, "cp", "--no-clobber", file, "s3://"+bucket+"/fresh/")
		check(t, "fresh/f.txt", "new")
	})
	t.Run("upload if-size-differ", func(t *testing.T) {
		write("abc", future) // the same size as "old"
		kept(t, s3kor(t, "cp", "--if-size-differ", file, "s3://"+bucket+"/up/"), 1)
		check(t, "up/f.txt", "old")
		write("longer", future)
		s3kor(t, "cp", "--if-size-differ", file, "s3://"+bucket+"/up/")
		check(t, "up/f.txt", "longer")
	})
	t.Run("upload if-source-newer", func(t *testing.T) {
		write("older!", past)
		kept(t, s3kor(t, "cp", "--if-source-newer", file, "s3://"+bucket+"/up/"), 1)
		check(t, "up/f.txt", "longer")
		write("newer!", future)
		s3kor(t, "cp", "--if-source-newer", file, "s3://"+bucket+"/up/")
		check(t, "up/f.txt", "newer!")
	})
	t.Run("download no-clobber", func(t *testing.T) {
		out := t.TempDir()
		local := filepath.Join(out, "f.txt")
		if err := os.WriteFile(local, []byte("mine"), 0o600); err != nil {
			t.Fatal(err)
		}
		kept(t, s3kor(t, "cp", "-r", "--no-clobber", "s3://"+bucket+"/up/", out), 1)
		if b, _ := os.ReadFile(local); string(b) != "mine" {
			t.Errorf("local file now %q, want it kept", b)
		}
	})
	t.Run("S3 to S3 no-clobber", func(t *testing.T) {
		putObject(t, bucket, "dst/f.txt", []byte("there"))
		kept(t, s3kor(t, "cp", "-r", "--no-clobber", "s3://"+bucket+"/up/", "s3://"+bucket+"/dst"), 1)
		check(t, "dst/f.txt", "there")
	})
}

// https://github.com/sethkor/s3kor/issues/117: uploads set the flags' headers, metadata and tags, in one PutObject or
// a multipart upload alike; an S3 to S3 copy sets them with --metadata-directive REPLACE, and --tags replace the
// source's even without it.
func TestIntegrationObjectProps(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	dir := t.TempDir()
	big := bigBody()
	for name, body := range map[string][]byte{"small.html": []byte("<p>hi</p>"), "big.html": big} {
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	type head struct {
		Metadata                                                       map[string]string
		ContentType, CacheControl, ContentDisposition, ContentEncoding string
		Expires, ExpiresString                                         string
	}
	headOf := func(key string) head {
		var h head
		awsJSON(t, &h, "s3api", "head-object", "--bucket", bucket, "--key", key)
		return h
	}
	tagsOf := func(key string) map[string]string {
		var tags struct{ TagSet []struct{ Key, Value string } }
		awsJSON(t, &tags, "s3api", "get-object-tagging", "--bucket", bucket, "--key", key)
		got := map[string]string{}
		for _, tag := range tags.TagSet {
			got[tag.Key] = tag.Value
		}
		return got
	}
	const expires = "2030-01-02T03:04:05Z"

	s3kor(t, "cp", "-r", "--content-type", "text/x-flag", "--cache-control", "max-age=60", "--content-encoding", "gzip",
		"--content-disposition", "attachment", "--expires", expires, "--metadata", "owner=s3kor,stage=up",
		"--tags", "team=s3kor", "--tags", "note=two words", dir, "s3://"+bucket+"/up")
	for _, key := range []string{"up/small.html", "up/big.html"} {
		h := headOf(key)
		if h.ContentType != "text/x-flag" || h.CacheControl != "max-age=60" || h.ContentDisposition != "attachment" ||
			h.Metadata["owner"] != "s3kor" || h.Metadata["stage"] != "up" || h.ContentEncoding != "gzip" {
			t.Errorf("%s: %+v", key, h)
		}
		if got, ok := cliTime(h.ExpiresString, h.Expires); !ok || !got.Equal(mustParseTime(t, "Wed, 02 Jan 2030 03:04:05 GMT")) {
			t.Errorf("%s: Expires %q%q, want %s", key, h.ExpiresString, h.Expires, expires)
		}
		if got, want := tagsOf(key), map[string]string{"team": "s3kor", "note": "two words"}; !maps.Equal(got, want) {
			t.Errorf("%s: tags %v, want %v", key, got, want)
		}
	}

	// --no-guess-mime-type isn't checked here: SeaweedFS guesses a Content-Type itself for an upload without one.
	// TestUploadNoGuessSendsNoType checks that s3kor sends none, and TestIntegrationComboNoGuessMimeType the result on moto.

	t.Run("S3 to S3", func(t *testing.T) {
		res := runS3kor(t, nil, "cp", "-r", "--cache-control", "no-cache", "s3://"+bucket+"/up/", "s3://"+bucket+"/refused")
		if res.code != exitUsage || !strings.Contains(res.stderr, "REPLACE") {
			t.Errorf("without REPLACE: exit %d, stderr %q; want exit %d asking for REPLACE", res.code, res.stderr, exitUsage)
		}
		s3kor(t, "cp", "-r", "--metadata-directive", "REPLACE", "--cache-control", "no-cache",
			"--metadata", "owner=copy", "--tags", "team=copy", "s3://"+bucket+"/up/", "s3://"+bucket+"/replaced")
		s3kor(t, "cp", "-r", "--tags", "team=kept", "s3://"+bucket+"/up/", "s3://"+bucket+"/kept")
		for _, name := range []string{"small.html", "big.html"} {
			h := headOf("replaced/" + name)
			if h.CacheControl != "no-cache" || h.Metadata["owner"] != "copy" || h.Metadata["stage"] != "" ||
				!strings.HasPrefix(h.ContentType, "text/html") || h.ContentDisposition != "" {
				t.Errorf("REPLACE %s: %+v; want only the flags' headers and a guessed type", name, h)
			}
			if got := tagsOf("replaced/" + name); !maps.Equal(got, map[string]string{"team": "copy"}) {
				t.Errorf("REPLACE %s: tags %v", name, got)
			}
			h = headOf("kept/" + name)
			if h.ContentType != "text/x-flag" || h.Metadata["owner"] != "s3kor" {
				t.Errorf("COPY %s: %+v; want the source's headers", name, h)
			}
			if got := tagsOf("kept/" + name); !maps.Equal(got, map[string]string{"team": "kept"}) {
				t.Errorf("COPY %s: tags %v, want --tags'", name, got)
			}
		}
	})
}

// https://github.com/sethkor/s3kor/issues/123: --part-size and --multipart-threshold set the parts of uploads and
// downloads; --request-payer goes with every request, --no-sign-request signs none, --no-verify-ssl warns.
func TestIntegrationTransferFlags(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	big := bigBody() // 12 MiB
	file := filepath.Join(t.TempDir(), "big.bin")
	if err := os.WriteFile(file, big, 0o600); err != nil {
		t.Fatal(err)
	}
	partNumbers := func(reqs []s3Request) int {
		n := 0
		for _, r := range writes(reqs) {
			if r.query.Has("partNumber") {
				n++
			}
		}
		return n
	}

	t.Run("part size", func(t *testing.T) {
		res := s3kor(t, "cp", "--part-size", "6MiB", file, "s3://"+bucket+"/six/")
		if n := partNumbers(res.reqs); n != 2 {
			t.Errorf("12 MiB in parts of 6 MiB: %d parts, want 2", n)
		}
		if got := getObject(t, bucket, "six/big.bin"); !bytes.Equal(got, big) {
			t.Fatalf("six/big.bin: %d bytes, sha256 %s; want %d bytes, sha256 %s", len(got), sum(got), len(big), sum(big))
		}
		out := t.TempDir()
		res = s3kor(t, "cp", "--part-size", "6MiB", "s3://"+bucket+"/six/big.bin", out)
		if n := len(reads(res.reqs)); n != 2 {
			t.Errorf("downloaded in %d requests, want 2 of 6 MiB: %v", n, reads(res.reqs))
		}
		if got, err := os.ReadFile(filepath.Join(out, "big.bin")); err != nil || !bytes.Equal(got, big) {
			t.Errorf("downloaded %d bytes (%v), want the 12 MiB uploaded", len(got), err)
		}
	})

	t.Run("threshold", func(t *testing.T) {
		res := s3kor(t, "sync", "--multipart-threshold", "16MiB", filepath.Dir(file), "s3://"+bucket+"/whole/")
		if n := partNumbers(res.reqs); n != 0 {
			t.Errorf("12 MiB under a 16 MiB threshold went in %d parts, want one PutObject", n)
		}
		if got := getObject(t, bucket, "whole/big.bin"); !bytes.Equal(got, big) {
			t.Fatalf("whole/big.bin: %d bytes, want the 12 MiB uploaded", len(got))
		}
	})

	t.Run("bad part size", func(t *testing.T) {
		res := runS3kor(t, nil, "cp", "--part-size", "1MiB", file, "s3://"+bucket+"/bad/")
		if res.code != exitUsage || !strings.Contains(res.stderr, "--part-size") || len(res.reqs) != 0 {
			t.Errorf("exit %d, %d requests, stderr %q; want exit %d before any request", res.code, len(res.reqs), res.stderr, exitUsage)
		}
	})

	t.Run("request payer", func(t *testing.T) {
		res := s3kor(t, "cp", "--request-payer", "requester", file, "s3://"+bucket+"/payer/")
		res.reqs = append(res.reqs, s3kor(t, "ls", "--request-payer", "requester", "s3://"+bucket+"/payer/").reqs...)
		for _, r := range res.reqs {
			if r.payer != "requester" {
				t.Errorf("%s: x-amz-request-payer %q, want requester", r, r.payer)
			}
		}
	})

	t.Run("no sign request", func(t *testing.T) {
		res := runS3kor(t, nil, "ls", "--no-sign-request", "s3://"+bucket+"/")
		if len(res.reqs) == 0 {
			t.Fatalf("no requests: %s", res.stderr)
		}
		for _, r := range res.reqs {
			if r.signed {
				t.Errorf("%s: signed with --no-sign-request", r)
			}
		}
	})

	t.Run("no verify ssl", func(t *testing.T) {
		res := s3kor(t, "ls", "--no-verify-ssl", "s3://"+bucket+"/")
		if !strings.Contains(res.stderr, "warning: --no-verify-ssl") {
			t.Errorf("stderr %q, want the warning", res.stderr)
		}
	})
}

// https://github.com/sethkor/s3kor/issues/124: an upload from disk stores each object with its file's Content-Type,
// whether it is one PutObject (page.HTML) or a multipart upload (big.css); sync uploads the same way.
func TestIntegrationUploadContentType(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	src := t.TempDir()
	files := map[string][]byte{"page.HTML": []byte("<p>hi</p>"), "data.json": []byte(`{}`), "big.css": bigBody()}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(src, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want := map[string]string{
		"page.HTML": "text/html; charset=utf-8",
		"data.json": "application/json",
		"big.css":   "text/css; charset=utf-8",
	}
	for _, cmd := range []string{"cp", "sync"} {
		t.Run(cmd, func(t *testing.T) {
			args := []string{"sync", src, "s3://" + bucket + "/" + cmd}
			if cmd == "cp" {
				args = []string{"cp", "-r", src, "s3://" + bucket + "/" + cmd}
			}
			s3kor(t, args...)
			for name, typ := range want {
				var h struct{ ContentType string }
				awsJSON(t, &h, "s3api", "head-object", "--bucket", bucket, "--key", cmd+"/"+name)
				if h.ContentType != typ {
					t.Errorf("%s/%s: Content-Type %q, want %q", cmd, name, h.ContentType, typ)
				}
			}
		})
	}
}

func TestIntegrationSyncUpload(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	src := localTree(t)

	t.Run("to the bucket root", func(t *testing.T) {
		s3kor(t, "sync", src, "s3://"+bucket)
		checkObjects(t, bucket, "")

		t.Run("repeat transfers nothing", func(t *testing.T) {
			checkNoTransfers(t, s3kor(t, "sync", src, "s3://"+bucket))
		})

		t.Run("a changed file is uploaded again, alone", func(t *testing.T) {
			changed := "alpha, changed\n"
			if err := os.WriteFile(filepath.Join(src, "a.txt"), []byte(changed), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.WriteFile(filepath.Join(src, "a.txt"), []byte(fixture["a.txt"]), 0o600) })
			res := s3kor(t, "sync", "-q", src, "s3://"+bucket)
			for _, w := range writes(res.reqs) {
				if w.key != "a.txt" {
					t.Errorf("wrote %s, want only a.txt", w)
				}
			}
			if got := string(getObject(t, bucket, "a.txt")); got != changed {
				t.Errorf("a.txt: %q, want %q", got, changed)
			}
		})
	})

	t.Run("to a prefix", func(t *testing.T) {
		dir := localTree(t)
		s3kor(t, "sync", dir, "s3://"+bucket+"/synced/")
		checkObjects(t, bucket, "synced/")

		t.Run("repeat transfers nothing", func(t *testing.T) {
			checkNoTransfers(t, s3kor(t, "sync", dir, "s3://"+bucket+"/synced/"))
		})
	})
}

func TestIntegrationSyncDownload(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putFixture(t, bucket, "from/")
	out := filepath.Join(t.TempDir(), "made-by-sync")
	time.Sleep(2100 * time.Millisecond) // so that the time of the download can't be taken for the object's

	// Unlike cp, sync keeps each object's whole key under the destination folder, from a source that ends in / too.
	before := time.Now()
	s3kor(t, "sync", "s3://"+bucket+"/from", out)
	checkFiles(t, filepath.Join(out, "from"))

	// https://github.com/sethkor/s3kor/issues/366: each file has its object's time, so an equal time is up to date,
	// synced down again or back up.
	t.Run("files have their objects' time", func(t *testing.T) {
		for name := range fixture {
			info, err := os.Stat(filepath.Join(out, "from", filepath.FromSlash(name)))
			if err != nil {
				t.Fatal(err)
			}
			if !info.ModTime().Before(before.Add(-time.Second)) {
				t.Errorf("%s: modified at %s, want its object's time, before the sync began at %s", name, info.ModTime(), before)
			}
		}
	})
	t.Run("repeat transfers nothing", func(t *testing.T) {
		checkNoTransfers(t, s3kor(t, "sync", "-q", "s3://"+bucket+"/from", out))
		checkNoTransfers(t, s3kor(t, "sync", "--no-merge-join", "s3://"+bucket+"/from", out))
	})
	t.Run("syncing back up transfers nothing", func(t *testing.T) {
		checkNoTransfers(t, s3kor(t, "sync", out, "s3://"+bucket))
		checkNoTransfers(t, s3kor(t, "sync", "--no-merge-join", out, "s3://"+bucket))
	})

	t.Run("a changed object is downloaded again, alone", func(t *testing.T) {
		changed := "bravo, changed and longer\n"
		putObject(t, bucket, "from/sub/b.txt", []byte(changed))
		res := s3kor(t, "sync", "s3://"+bucket+"/from", out)
		for _, r := range reads(res.reqs) {
			if r.key != "from/sub/b.txt" {
				t.Errorf("read %s, want only from/sub/b.txt", r)
			}
		}
		data, err := os.ReadFile(filepath.Join(out, "from", "sub", "b.txt"))
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != changed {
			t.Errorf("b.txt: %q, want %q", data, changed)
		}
	})
}

// sethkor/s3kor#76: folder markers become folders through sync too (it downloads like cp), and a repeat sync leaves
// them alone: the local walk lists only files, so a marker is matched against its folder instead.
func TestIntegrationSyncDownloadFolderMarkers(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putFixture(t, bucket, "marked/")
	putObject(t, bucket, "marked/sub/", nil) // over files
	putObject(t, bucket, "marked/empty/", nil)
	out := filepath.Join(t.TempDir(), "made-by-sync")

	s3kor(t, "sync", "s3://"+bucket+"/marked/", out)
	checkFiles(t, filepath.Join(out, "marked"))
	if info, err := os.Stat(filepath.Join(out, "marked", "empty")); err != nil || !info.IsDir() {
		t.Errorf("marked/empty/: want an empty folder, got %v", err)
	}

	t.Run("repeat transfers nothing", func(t *testing.T) {
		checkNoTransfers(t, s3kor(t, "sync", "-q", "s3://"+bucket+"/marked/", out))
		if info, err := os.Stat(filepath.Join(out, "marked", "empty")); err != nil || !info.IsDir() {
			t.Errorf("marked/empty/: want it kept, got %v", err)
		}
	})
}

func TestIntegrationSyncS3ToS3(t *testing.T) {
	t.Parallel()
	needServer(t)
	src := newBucket(t, false)
	dest := newBucket(t, false)
	putFixture(t, src, "orig/")
	// sync skips an object only if the destination's LastModified is strictly after the source's, and both are
	// whole seconds: copied in the same second as the PUT, a repeat sync would copy it again.
	time.Sleep(1100 * time.Millisecond)

	t.Run("to the bucket root", func(t *testing.T) {
		s3kor(t, "sync", "s3://"+src+"/orig", "s3://"+dest)
		checkObjects(t, dest, "orig/")

		t.Run("repeat transfers nothing", func(t *testing.T) {
			checkNoTransfers(t, s3kor(t, "sync", "-q", "s3://"+src+"/orig", "s3://"+dest))
		})
	})

	t.Run("to a prefix", func(t *testing.T) {
		s3kor(t, "sync", "s3://"+src+"/orig", "s3://"+dest+"/mirror")
		checkObjects(t, dest, "mirror/orig/")

		t.Run("repeat transfers nothing", func(t *testing.T) {
			checkNoTransfers(t, s3kor(t, "sync", "s3://"+src+"/orig", "s3://"+dest+"/mirror"))
		})
	})
}

// deleteCalls are the DeleteObjects requests (a bucket-level POST ?delete, which writes doesn't count).
func deleteCalls(reqs []s3Request) []s3Request {
	var out []s3Request
	for _, r := range reqs {
		if r.method == http.MethodPost && r.query.Has("delete") {
			out = append(out, r)
		}
	}
	return out
}

// https://github.com/sethkor/s3kor/issues/115: sync --delete, --max-delete and --dry-run, both ways.
func TestIntegrationSyncDelete(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	src := localTree(t)
	dest := "s3://" + bucket + "/m/"
	s3kor(t, "sync", src, dest)
	putObject(t, bucket, "m/extra.txt", []byte("extra\n"))
	putObject(t, bucket, "m/sub/extra.txt", []byte("extra\n"))
	putObject(t, bucket, "mx/outside.txt", []byte("outside\n")) // under the listing's prefix "m", outside m/

	t.Run("dry run deletes nothing and says what it would", func(t *testing.T) {
		res := s3kor(t, "--dry-run", "sync", "-v", "--delete", src, dest)
		if d := deleteCalls(res.reqs); len(d) != 0 {
			t.Errorf("DeleteObjects sent by a dry run: %v", d)
		}
		for _, k := range []string{"m/extra.txt", "m/sub/extra.txt"} {
			if !strings.Contains(res.stdout, "(dryrun) delete: s3://"+bucket+"/"+k+"\n") {
				t.Errorf("stdout has no dry run line for %s:\n%s", k, res.stdout)
			}
		}
		if got := keys(t, bucket, "m/"); len(got) != len(fixture)+2 {
			t.Errorf("keys %q after a dry run, want the fixture and both extras", got)
		}
	})

	t.Run("more than --max-delete deletes nothing, exit 1", func(t *testing.T) {
		res := runS3kor(t, nil, "sync", "--delete", "--max-delete", "1", src, dest)
		if res.code != 1 || !strings.Contains(res.stderr, "more than --max-delete 1") {
			t.Errorf("exit %d, stderr %q; want 1 and the limit named", res.code, res.stderr)
		}
		if d := deleteCalls(res.reqs); len(d) != 0 {
			t.Errorf("DeleteObjects sent past the limit: %v", d)
		}
	})

	// A # is part of the key (url.Parse once read s3://bucket/m#x/ as s3://bucket/m): --delete works in m#x/ alone.
	t.Run("a # in the destination: that key's prefix only", func(t *testing.T) {
		putObject(t, bucket, "m#x/extra.txt", []byte("extra\n"))
		s3kor(t, "sync", "--delete", src, "s3://"+bucket+"/m#x/")
		checkObjects(t, bucket, "m#x/")
		if got := keys(t, bucket, "m/"); len(got) != len(fixture)+2 {
			t.Errorf("keys %q, want the fixture and both extras untouched", got)
		}
		if got := keys(t, bucket, "mx/"); !slices.Equal(got, []string{"mx/outside.txt"}) {
			t.Errorf("mx/: %q, want mx/outside.txt kept", got)
		}
	})

	t.Run("--max-delete without --delete is a usage error", func(t *testing.T) {
		if res := runS3kor(t, nil, "sync", "--max-delete", "1", src, dest); res.code != 2 {
			t.Errorf("exit %d, want 2", res.code)
		}
	})

	t.Run("deletes what the source lacks, within the destination", func(t *testing.T) {
		res := s3kor(t, "sync", "--delete", src, dest)
		checkObjects(t, bucket, "m/")
		if got := keys(t, bucket, "mx/"); !slices.Equal(got, []string{"mx/outside.txt"}) {
			t.Errorf("mx/: %q, want mx/outside.txt kept", got)
		}
		if !strings.Contains(res.stdout, ", 2 deleted") && !strings.Contains(res.stdout, "2 objects deleted") {
			t.Errorf("summary %q, want 2 deleted", res.stdout)
		}
	})

	t.Run("S3 to local", func(t *testing.T) {
		out := t.TempDir()
		extra := filepath.Join(out, "m", "local-only.txt")
		if err := os.MkdirAll(filepath.Dir(extra), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(extra, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		other := filepath.Join(out, "elsewhere.txt") // outside the source prefix m/
		if err := os.WriteFile(other, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		s3kor(t, "--dry-run", "sync", "--delete", dest, out)
		if _, err := os.Stat(extra); err != nil {
			t.Errorf("dry run: %v, want the file kept", err)
		}
		s3kor(t, "sync", "--delete", dest, out)
		checkFiles(t, filepath.Join(out, "m"))
		if _, err := os.Stat(other); err != nil {
			t.Errorf("elsewhere.txt: %v, want kept", err)
		}
	})
}

// S3 to S3 sync --delete, with and without a trailing / on the source: what was copied stays, only the extras go.
func TestIntegrationSyncDeleteS3ToS3(t *testing.T) {
	t.Parallel()
	needServer(t)
	src := newBucket(t, false)
	dest := newBucket(t, false)
	putFixture(t, src, "orig/")

	t.Run("a source folder", func(t *testing.T) {
		s3kor(t, "sync", "s3://"+src+"/orig/", "s3://"+dest+"/flat/")
		putObject(t, dest, "flat/extra.txt", []byte("x"))
		s3kor(t, "sync", "--delete", "s3://"+src+"/orig/", "s3://"+dest+"/flat/")
		checkObjects(t, dest, "flat/")
	})

	t.Run("a source prefix", func(t *testing.T) {
		s3kor(t, "sync", "s3://"+src+"/orig", "s3://"+dest+"/kept")
		putObject(t, dest, "kept/orig/extra.txt", []byte("x"))
		putObject(t, dest, "kept/beside.txt", []byte("x")) // outside kept/orig
		s3kor(t, "sync", "--delete", "s3://"+src+"/orig", "s3://"+dest+"/kept")
		checkObjects(t, dest, "kept/orig/")
		if got := keys(t, dest, "kept/beside"); len(got) != 1 {
			t.Errorf("kept/beside.txt: %q, want kept", got)
		}
	})
}

// sync --delete within one bucket that has two names, under unrelated public domains, is refused before anything is
// copied: only what the two sides list says they are one. The recording proxy, as an HTTP proxy, answers for both names,
// which start with localhost because moto takes the first part of any other name as the bucket.
func TestIntegrationSyncDeleteOneBucketTwoNames(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putObject(t, bucket, "new/a.txt", []byte("a"))
	putObject(t, bucket, "old.txt", []byte("old"))
	config := filepath.Join(t.TempDir(), "config")
	var profiles strings.Builder
	for name, host := range map[string]string{"one": "localhost.example.com", "two": "localhost.example.net"} {
		fmt.Fprintf(&profiles, "[profile %s]\naws_access_key_id = %s\naws_secret_access_key = %s\nregion = %s\n"+
			"endpoint_url = http://%s\n", name, os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), itRegion, host)
	}
	if err := os.WriteFile(config, []byte(profiles.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	p := itProxy(t)
	for _, dryRun := range []bool{true, false} {
		args := []string{"--profile", "one", "sync", "--delete", "s3://" + bucket + "/new/", "s3://" + bucket + "/",
			"--dest-profile", "two"}
		if dryRun {
			args = append([]string{"--dry-run"}, args...)
		}
		ctx, cancel := context.WithTimeout(context.Background(), itTimeout)
		cmd := exec.CommandContext(ctx, itBinary, args...)
		cmd.Env = isolatedEnv(t, "AWS_CONFIG_FILE="+config, "HTTP_PROXY="+p.url)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		p.log.take()
		err := cmd.Run()
		cancel()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 || !strings.Contains(stderr.String(), "look like one bucket") {
			t.Errorf("dry run %v: %v, want exit 2 as one bucket\nstderr: %s", dryRun, err, stderr.String())
		}
		if w := writes(p.log.take()); len(w) != 0 {
			t.Errorf("dry run %v: wrote %v", dryRun, w)
		}
	}
	if got, want := keys(t, bucket, ""), []string{"new/a.txt", "old.txt"}; !slices.Equal(got, want) {
		t.Errorf("the bucket has %q, want %q", got, want)
	}
}

// --dry-run copies and deletes nothing, for cp and rm too.
func TestIntegrationDryRun(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	src := localTree(t)

	res := s3kor(t, "--dry-run", "cp", "-r", "-v", src, "s3://"+bucket+"/dry/")
	if got := keys(t, bucket, ""); len(got) != 0 {
		t.Errorf("cp --dry-run wrote %q", got)
	}
	if !strings.Contains(res.stdout, "(dryrun) upload: ") || !strings.Contains(res.stdout, "Dry run: 3 objects") {
		t.Errorf("stdout %q, want (dryrun) lines and a dry run summary", res.stdout)
	}

	putFixture(t, bucket, "keep/")
	checkNoTransfers(t, s3kor(t, "--dry-run", "cp", "-r", "s3://"+bucket+"/keep/", "s3://"+bucket+"/copy/"))
	out := filepath.Join(t.TempDir(), "not-made")
	checkNoTransfers(t, s3kor(t, "--dry-run", "cp", "-r", "s3://"+bucket+"/keep/", out))
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Errorf("cp --dry-run made %s: %v", out, err)
	}

	res = s3kor(t, "--dry-run", "rm", "-r", "s3://"+bucket+"/keep/")
	if d := deleteCalls(res.reqs); len(d) != 0 {
		t.Errorf("rm --dry-run sent %v", d)
	}
	checkObjects(t, bucket, "keep/")
	res = s3kor(t, "--dry-run", "rm", "s3://"+bucket+"/keep/a.txt")
	if w := writes(res.reqs); len(w) != 0 {
		t.Errorf("rm --dry-run of one key sent %v", w)
	}
	checkObjects(t, bucket, "keep/")

	// https://github.com/sethkor/s3kor/issues/146: each command's own dry-run return, one case each.
	file := filepath.Join(src, "a.txt")
	checkNoTransfers(t, s3kor(t, "--dry-run", "cp", file, "s3://"+bucket+"/one/"))
	if got := keys(t, bucket, "one/"); len(got) != 0 {
		t.Errorf("single-file cp --dry-run wrote %q", got)
	}
	into := t.TempDir() // a download into a folder needs it to exist, dry run or not
	checkNoTransfers(t, s3kor(t, "--dry-run", "cp", "s3://"+bucket+"/keep/a.txt", into))
	named := filepath.Join(into, "new", "named.txt") // a download to a file name makes its folder, but not in a dry run
	checkNoTransfers(t, s3kor(t, "--dry-run", "cp", "s3://"+bucket+"/keep/a.txt", named))
	if entries, err := os.ReadDir(into); err != nil || len(entries) != 0 {
		t.Errorf("single-object cp --dry-run wrote into %s: %v %v", into, entries, err)
	}
	other := newBucket(t, false)
	checkNoTransfers(t, s3korEnv(t, itDestProfileEnv(t), "--dry-run", "cp", "-r", "--dest-profile", "dest",
		"s3://"+bucket+"/keep/", "s3://"+other+"/p/"))
	if got := keys(t, other, ""); len(got) != 0 {
		t.Errorf("cp --dest-profile --dry-run wrote %q", got)
	}
	versioned := newBucket(t, true)
	putObject(t, versioned, "v.txt", []byte("1\n"))
	putObject(t, versioned, "v.txt", []byte("2\n"))
	res = s3kor(t, "--dry-run", "rm", "-r", "-v", "--all-versions", "s3://"+versioned+"/")
	if w, d := writes(res.reqs), deleteCalls(res.reqs); len(w) != 0 || len(d) != 0 {
		t.Errorf("rm --all-versions --dry-run sent %v and %v", w, d)
	}
	for _, id := range versionIDs(t, versioned, "v.txt") { // and says what it would delete: both versions
		line := "(dryrun) delete: s3://" + versioned + "/v.txt (version " + id + ")\n"
		if !strings.Contains(res.stdout, line) {
			t.Errorf("rm --all-versions --dry-run stdout has no %q:\n%s", line, res.stdout)
		}
	}
	if v := versions(t, versioned); len(v.Versions) != 2 || len(v.DeleteMarkers) != 0 {
		t.Errorf("after rm --all-versions --dry-run: %+v, want both versions and no delete marker", v)
	}
	awsCLI(t, "s3api", "create-multipart-upload", "--bucket", bucket, "--key", "pending.bin")
	res = s3kor(t, "--dry-run", "rm", "-r", "-v", "--multi-part", "s3://"+bucket+"/")
	if w, d := writes(res.reqs), deleteCalls(res.reqs); len(w) != 0 || len(d) != 0 {
		t.Errorf("rm --multi-part --dry-run sent %v and %v", w, d)
	}
	would := "(dryrun) abort: s3://" + bucket + "/pending.bin (upload ID "
	if strings.Count(res.stdout, would) != 1 || !strings.Contains(res.stdout, "1 multipart upload to abort") {
		t.Errorf("rm --multi-part --dry-run stdout has %q %d times, want once, and in the summary:\n%s", would,
			strings.Count(res.stdout, would), res.stdout)
	}
	var uploads struct{ Uploads []struct{ Key string } }
	awsJSON(t, &uploads, "s3api", "list-multipart-uploads", "--bucket", bucket)
	if len(uploads.Uploads) != 1 {
		t.Errorf("uploads after rm --multi-part --dry-run: %+v, want pending.bin's", uploads.Uploads)
	}
	checkObjects(t, bucket, "keep/")

	if res := runS3kor(t, nil, "--dry-run", "cp", "-r", "s3://"+bucket+"/keep/", "--tar", "-"); res.code != 2 {
		t.Errorf("--dry-run with --tar: exit %d, want 2", res.code)
	}
	if res := runS3kor(t, nil, "--dry-run", "rb", "--force", "s3://"+bucket); res.code != 2 {
		t.Errorf("--dry-run with rb: exit %d, want 2", res.code)
	}
	res = runS3kor(t, nil, "--dry-run", "mv", "-r", "s3://"+bucket+"/keep/", "s3://"+bucket+"/moved/")
	if res.code != 2 || len(writes(res.reqs)) != 0 || len(deleteCalls(res.reqs)) != 0 {
		t.Errorf("--dry-run with mv: exit %d, %d writes, %d DeleteObjects; want 2 and none", res.code,
			len(writes(res.reqs)), len(deleteCalls(res.reqs)))
	}
	checkObjects(t, bucket, "keep/")
}

func TestIntegrationRm(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putFixture(t, bucket, "gone/")
	putObject(t, bucket, "keep.txt", []byte("keep\n"))
	putObject(t, bucket, "single.txt", []byte("single\n"))

	t.Run("single object", func(t *testing.T) {
		s3kor(t, "rm", "s3://"+bucket+"/single.txt")
		if got := keys(t, bucket, "single"); len(got) != 0 {
			t.Errorf("left %q", got)
		}
	})

	t.Run("recursive", func(t *testing.T) {
		s3kor(t, "rm", "-r", "-q", "s3://"+bucket+"/gone")
		if got := keys(t, bucket, ""); !slices.Equal(got, []string{"keep.txt"}) {
			t.Errorf("keys %q, want only keep.txt", got)
		}
	})

	t.Run("multipart uploads aborted", func(t *testing.T) {
		awsCLI(t, "s3api", "create-multipart-upload", "--bucket", bucket, "--key", "pending.bin")
		res := s3kor(t, "ls", "--multi-part", "s3://"+bucket+"/")
		if f := strings.Split(strings.TrimSuffix(res.stdout, "\n"), "\t"); len(f) != 6 || f[2] != "0 parts" || f[5] != "pending.bin" {
			t.Errorf("ls --multi-part printed %q, want pending.bin's upload, with 0 parts", res.stdout)
		}
		res = s3kor(t, "du", "--multi-part", "s3://"+bucket+"/")
		if want := "\nUnfinished Uploads: 1\n        Parts Size: 0\n"; !strings.HasSuffix(res.stdout, want) {
			t.Errorf("du --multi-part printed %q, want it to end %q", res.stdout, want)
		}
		s3kor(t, "rm", "-r", "--multi-part-only", "s3://"+bucket+"/")
		if got := keys(t, bucket, ""); len(got) == 0 {
			t.Error("rm --multi-part-only deleted the objects too")
		}
		if res := s3kor(t, "ls", "--multi-part", "s3://"+bucket+"/"); res.stdout != "" {
			t.Errorf("ls --multi-part after rm --multi-part-only printed %q, want nothing", res.stdout)
		}
		awsCLI(t, "s3api", "create-multipart-upload", "--bucket", bucket, "--key", "pending.bin")
		if res := s3kor(t, "rm", "--multi-part", "s3://"+bucket+"/pending.bin"); !strings.Contains(res.stdout, "1 multipart upload aborted") {
			t.Errorf("rm --multi-part of a key with no object printed %q, want its upload aborted", res.stdout)
		}
		awsCLI(t, "s3api", "create-multipart-upload", "--bucket", bucket, "--key", "pending.bin")
		s3kor(t, "rm", "-r", "--multi-part", "s3://"+bucket+"/")
		if res := s3kor(t, "ls", "--multi-part", "s3://"+bucket+"/"); res.stdout != "" {
			t.Errorf("ls --multi-part after rm printed %q, want nothing", res.stdout)
		}
		var out struct{ Uploads []struct{ Key string } }
		awsJSON(t, &out, "s3api", "list-multipart-uploads", "--bucket", bucket)
		if len(out.Uploads) != 0 {
			t.Errorf("uploads left: %+v", out.Uploads)
		}
		if got := keys(t, bucket, ""); len(got) != 0 {
			t.Errorf("keys left: %q", got)
		}
	})
}

func TestIntegrationRmAllVersions(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, true)
	putObject(t, bucket, "x.txt", []byte("one\n"))
	putObject(t, bucket, "x.txt", []byte("two\n"))
	putObject(t, bucket, "x.txt.bak", []byte("bak\n"))
	putObject(t, bucket, "dir/y.txt", []byte("y\n"))
	awsCLI(t, "s3api", "delete-object", "--bucket", bucket, "--key", "dir/y.txt") // leaves a delete marker

	if v := versions(t, bucket); len(v.Versions) != 4 || len(v.DeleteMarkers) != 1 {
		t.Fatalf("setup: %d versions and %d delete markers, want 4 and 1", len(v.Versions), len(v.DeleteMarkers))
	}

	t.Run("one key, every version", func(t *testing.T) {
		s3kor(t, "rm", "--all-versions", "s3://"+bucket+"/x.txt")
		v := versions(t, bucket)
		var left []string
		for _, o := range v.Versions {
			left = append(left, o.Key)
		}
		slices.Sort(left)
		if want := []string{"dir/y.txt", "x.txt.bak"}; !slices.Equal(left, want) {
			t.Errorf("versions left %q, want %q", left, want)
		}
		if len(v.DeleteMarkers) != 1 {
			t.Errorf("%d delete markers left, want 1", len(v.DeleteMarkers))
		}
	})

	// https://github.com/sethkor/s3kor/issues/390
	t.Run("a key that isn't there, beside a longer one", func(t *testing.T) {
		res := runS3kor(t, nil, "rm", "--all-versions", "s3://"+bucket+"/x.txt")
		if res.code != 0 {
			t.Errorf("exit %d, want 0\nstderr: %s", res.code, res.stderr)
		}
		if slices.ContainsFunc(res.reqs, func(r s3Request) bool { return r.query.Has("delete") }) {
			t.Error("sent a DeleteObjects, want none")
		}
		if v := versions(t, bucket); len(v.Versions) != 2 || len(v.DeleteMarkers) != 1 {
			t.Errorf("%d versions and %d delete markers left, want 2 and 1", len(v.Versions), len(v.DeleteMarkers))
		}
	})

	t.Run("recursive, every version and delete marker", func(t *testing.T) {
		s3kor(t, "rm", "-r", "--all-versions", "s3://"+bucket+"/")
		if v := versions(t, bucket); len(v.Versions)+len(v.DeleteMarkers) != 0 {
			t.Errorf("left %+v", v)
		}
	})
}

func TestIntegrationLs(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putFixture(t, bucket, "")

	lines := func(s string) []string {
		list := strings.Fields(s)
		slices.Sort(list)
		return list
	}

	t.Run("bucket", func(t *testing.T) {
		res := s3kor(t, "ls", "s3://"+bucket+"/")
		if got, want := lines(res.stdout), fixtureKeys(""); !slices.Equal(got, want) {
			t.Errorf("listed %q, want %q", got, want)
		}
	})

	t.Run("prefix", func(t *testing.T) {
		res := s3kor(t, "ls", "s3://"+bucket+"/sub")
		if got, want := lines(res.stdout), []string{"sub/b.txt", "sub/deeper/c.txt"}; !slices.Equal(got, want) {
			t.Errorf("listed %q, want %q", got, want)
		}
	})

	t.Run("buckets", func(t *testing.T) {
		if got := lines(s3kor(t, "ls").stdout); !slices.Contains(got, bucket) {
			t.Errorf("listed buckets %q, want %q among them", got, bucket)
		}
		if res := runS3kor(t, nil, "ls", "--exclude", "a*"); res.code != exitUsage || !strings.Contains(res.stderr, "--exclude") {
			t.Errorf("--exclude without a bucket: exit %d, stderr %q; want %d and the flag named", res.code, res.stderr, exitUsage)
		}
	})

	t.Run("--long", func(t *testing.T) {
		res := s3kor(t, "ls", "-l", "s3://"+bucket+"/sub/")
		var got []string
		for line := range strings.Lines(res.stdout) {
			f := strings.Split(strings.TrimSuffix(line, "\n"), "\t")
			if len(f) != 4 {
				t.Fatalf("line %q, want a date, size, storage class and key, with tabs between", line)
			}
			if _, err := time.Parse(time.RFC3339, f[0]); err != nil {
				t.Errorf("line %q: %v", line, err)
			}
			got = append(got, strings.Join(f[1:], " "))
		}
		if want := []string{"12 STANDARD sub/b.txt", "24 STANDARD sub/deeper/c.txt"}; !slices.Equal(got, want) {
			t.Errorf("listed %q, want %q", got, want)
		}
	})

	t.Run("--long --humanize", func(t *testing.T) {
		if out := s3kor(t, "ls", "-l", "--humanize", "s3://"+bucket+"/sub/b").stdout; !strings.HasSuffix(out, "\t12 B\tSTANDARD\tsub/b.txt\n") {
			t.Errorf("listed %q, want sub/b.txt with its size as 12 B", out)
		}
	})

	t.Run("--long of the buckets", func(t *testing.T) {
		if out := s3kor(t, "ls", "-l").stdout; !strings.Contains(out, "\t"+bucket+"\n") {
			t.Errorf("listed %q, want a line ending in a tab and %s", out, bucket)
		}
	})

	t.Run("--folders", func(t *testing.T) {
		for _, tc := range []struct {
			args []string
			want string
		}{
			{[]string{"s3://" + bucket}, "a.txt\nsub/\n"},
			{[]string{"s3://" + bucket + "/sub"}, "sub/\n"},
			{[]string{"s3://" + bucket + "/sub/"}, "sub/b.txt\nsub/deeper/\n"},
			{[]string{"s3://" + bucket + "/*/"}, "sub/\n"},
			{[]string{"--exclude", "sub/*", "s3://" + bucket}, "a.txt\n"},
			{[]string{"--start-after", "sub/b.txt", "s3://" + bucket}, "sub/\n"},
			{[]string{"--stop-at", "a.txt", "s3://" + bucket}, "a.txt\n"},
		} {
			if res := s3kor(t, append([]string{"ls", "--folders"}, tc.args...)...); res.stdout != tc.want {
				t.Errorf("%q: listed %q, want %q", tc.args, res.stdout, tc.want)
			}
		}
		if res := runS3kor(t, nil, "ls", "--folders", "--all-versions", "s3://"+bucket); res.code != exitUsage || len(res.reqs) != 0 {
			t.Errorf("--all-versions: exit %d after %v, want %d before any request", res.code, res.reqs, exitUsage)
		}
	})

	t.Run("all versions", func(t *testing.T) {
		versioned := newBucket(t, true)
		putObject(t, versioned, "v.txt", []byte("1\n"))
		putObject(t, versioned, "v.txt", []byte("2\n"))
		res := s3kor(t, "ls", "--all-versions", "s3://"+versioned)
		var ids []string
		for _, line := range strings.Split(strings.TrimSpace(res.stdout), "\n") {
			id, key, ok := strings.Cut(line, " ")
			if !ok || key != "v.txt" {
				t.Fatalf("line %q, want \"<version id> v.txt\"", line)
			}
			ids = append(ids, id)
		}
		var want []string
		for _, v := range versions(t, versioned).Versions {
			want = append(want, v.VersionId)
		}
		slices.Sort(ids)
		slices.Sort(want)
		if !slices.Equal(ids, want) {
			t.Errorf("version ids %q, want %q", ids, want)
		}
	})
}

func TestIntegrationErrors(t *testing.T) {
	t.Parallel()
	needServer(t)

	t.Run("missing bucket exits 1", func(t *testing.T) {
		res := runS3kor(t, nil, "ls", "s3://s3kor-it-no-such-bucket/")
		if res.code != exitFailed {
			t.Errorf("exit %d, want %d\nstderr: %s", res.code, exitFailed, res.stderr)
		}
		if !strings.Contains(res.stderr, "NoSuchBucket") {
			t.Errorf("stderr %q, want NoSuchBucket", res.stderr)
		}
	})

	t.Run("missing local source exits 2", func(t *testing.T) {
		bucket := newBucket(t, false)
		res := runS3kor(t, nil, "cp", filepath.Join(t.TempDir(), "missing"), "s3://"+bucket+"/")
		if res.code != exitUsage {
			t.Errorf("exit %d, want %d\nstderr: %s", res.code, exitUsage, res.stderr)
		}
		if w := writes(res.reqs); len(w) > 0 {
			t.Errorf("wrote %v", w)
		}
	})
	t.Run("directory without -r exits 2", func(t *testing.T) {
		bucket := newBucket(t, false)
		res := runS3kor(t, nil, "cp", t.TempDir(), "s3://"+bucket+"/")
		if res.code != exitUsage || !strings.Contains(res.stderr, "--recursive") {
			t.Errorf("exit %d, want %d and a hint to use --recursive\nstderr: %s", res.code, exitUsage, res.stderr)
		}
		if w := writes(res.reqs); len(w) > 0 {
			t.Errorf("wrote %v", w)
		}
	})
}

// https://github.com/sethkor/s3kor/issues/33: the output modes. stdout here is a pipe, so summary is the default.
func TestIntegrationOutput(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket := newBucket(t, false)
	putFixture(t, bucket, "out/")

	// objectLines are stdout's lines but the last, which must be the summary, sorted: the objects finish in any order.
	objectLines := func(t *testing.T, res result, summary string) []string {
		t.Helper()
		all := strings.Split(strings.TrimSuffix(res.stdout, "\n"), "\n")
		last := all[len(all)-1]
		if !strings.HasPrefix(last, summary) {
			t.Errorf("last line %q, want a summary starting %q", last, summary)
		}
		list := slices.Clone(all[:len(all)-1])
		slices.Sort(list)
		return list
	}

	t.Run("only a summary by default when stdout isn't a terminal", func(t *testing.T) {
		for _, args := range [][]string{{"cp", "-r"}, {"--output", "summary", "cp", "-r"}} {
			res := s3kor(t, append(args, "s3://"+bucket+"/out/", t.TempDir())...)
			if got := objectLines(t, res, "Done: 3 objects, 42 B in "); len(got) != 0 {
				t.Errorf("%q: stdout lines %q before the summary, want none", args, got)
			}
		}
	})

	t.Run("-v is chatty", func(t *testing.T) {
		out := t.TempDir()
		res := s3kor(t, "-v", "cp", "-r", "s3://"+bucket+"/out/", out)
		// -v writes no log: no "s3kor: logging to …", no debug lines (notes, such as the custom endpoint's, stay).
		if strings.Contains(res.stderr, "logging to") || strings.Contains(res.stderr, "DEBUG") {
			t.Errorf("stderr = %q, want no log", res.stderr)
		}
		var want []string
		for _, key := range fixtureKeys("") {
			want = append(want, "download: s3://"+bucket+"/out/"+key+" to "+filepath.Join(out, filepath.FromSlash(key)))
		}
		if got := objectLines(t, res, "Done: 3 objects, 42 B in "); !slices.Equal(got, want) {
			t.Errorf("stdout lines %q, want %q", got, want)
		}
		if strings.Contains(res.stdout, "\x1b[") {
			t.Errorf("stdout has escape codes: %q", res.stdout)
		}
	})

	t.Run("--debug logs to stderr", func(t *testing.T) {
		res := s3kor(t, "--debug", "cp", "-r", "-q", "s3://"+bucket+"/out/", t.TempDir())
		if res.stdout != "" || !strings.Contains(res.stderr, "DEBUG") || strings.Contains(res.stderr, "logging to") {
			t.Errorf("stdout %q, stderr %q: want nothing on stdout and the debug log on stderr", res.stdout, res.stderr)
		}
	})

	t.Run("upload, then sync up to date", func(t *testing.T) {
		src := localTree(t)
		res := s3kor(t, "cp", "-r", "--output", "chatty", src, "s3://"+bucket+"/up/")
		var want []string
		for _, name := range fixtureKeys("") {
			want = append(want, "upload: "+filepath.Join(src, filepath.FromSlash(name))+" to s3://"+bucket+"/up/"+name)
		}
		slices.Sort(want)
		if got := objectLines(t, res, "Done: 3 objects"); !slices.Equal(got, want) {
			t.Errorf("stdout lines %q, want %q", got, want)
		}
		res = s3kor(t, "sync", src, "s3://"+bucket+"/up/")
		if got := strings.TrimSpace(res.stdout); !strings.HasPrefix(got, "Done: 0 objects in ") ||
			!strings.HasSuffix(got, ", 3 up to date") {
			t.Errorf("sync stdout %q, want only a summary of 3 up to date", res.stdout)
		}
	})

	t.Run("silent", func(t *testing.T) {
		for _, flag := range []string{"-q", "--output=silent"} {
			res := s3kor(t, "cp", "-r", flag, "s3://"+bucket+"/out/", t.TempDir())
			if res.stdout != "" || res.stderr != "" {
				t.Errorf("%s: stdout %q, stderr %q; want nothing", flag, res.stdout, res.stderr)
			}
		}
	})

	t.Run("pretty", func(t *testing.T) {
		res := s3kor(t, "--output", "pretty", "cp", "-r", "s3://"+bucket+"/out/", t.TempDir())
		if !strings.Contains(res.stdout, "Done: 3 objects, 42 B in ") || strings.Contains(res.stdout, "download: ") {
			t.Errorf("stdout %q, want the bars and a summary, no lines per object", res.stdout)
		}
	})

	t.Run("--output beats -q", func(t *testing.T) {
		res := s3kor(t, "--output", "chatty", "cp", "-r", "-q", "s3://"+bucket+"/out/", t.TempDir())
		if strings.Count(res.stdout, "download: ") != 3 {
			t.Errorf("stdout %q, want 3 download lines", res.stdout)
		}
	})

	t.Run("rm", func(t *testing.T) {
		res := s3kor(t, "--output", "chatty", "rm", "-r", "s3://"+bucket+"/up/")
		var want []string
		for _, name := range fixtureKeys("up/") {
			want = append(want, "delete: s3://"+bucket+"/"+name)
		}
		if got := objectLines(t, res, "Done: 3 objects deleted in "); !slices.Equal(got, want) {
			t.Errorf("stdout lines %q, want %q", got, want)
		}
	})

	t.Run("an unknown mode is a usage error", func(t *testing.T) {
		if res := runS3kor(t, nil, "--output", "loud", "cp", "-r", "s3://"+bucket+"/out/", t.TempDir()); res.code != exitUsage {
			t.Errorf("exit %d, want %d", res.code, exitUsage)
		}
	})
}
