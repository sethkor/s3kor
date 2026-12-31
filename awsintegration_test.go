//go:build awsintegration

// End-to-end tests against real S3, for what the emulators (integration_test.go) can't show: composite checksums on
// objects in parts, conditional writes, archived objects, a server-side copy over 5 GiB, SSE-KMS, Requester Pays,
// Regions. CI runs them in integration-aws.yml, as a role that may use only the test buckets, list the account's bucket
// names, and start the benchmarks' CodeBuild builds; CONTRIBUTING.md says how.
//
// They need the build tag awsintegration and S3KOR_AWS_TEST=1, with credentials for the test account in the
// environment. Eight buckets, named sethkor-s3kor-test-<name>-<account>:
//   - staging: the golden set (internal/stagingset), read-only to the tests.
//   - main: versioned, ap-southeast-2. Each run works under its own prefix, the run ID (S3KOR_AWS_RUN), and starts by
//     copying staging's golden/ there server-side (the reset). Each test works under <run>/<test name>/.
//   - scratch: versioned, ap-southeast-2: TestAWSScratch's S3 to S3 copies, under <run>/TestAWSScratch/.
//   - payer: Requester Pays. xregion: us-east-1.
//   - restore: unversioned, ap-southeast-2, objects expire after 14 days: awsrestore_test.go's real restores.
//   - lock: versioned, ap-southeast-2, with Object Lock: awslock_test.go. Its objects can't be deleted for a day.
//   - kms: versioned, ap-southeast-2, encrypts with SSE-KMS under aws/s3 by default: awskms_test.go.
//
// and two buckets of each run's own, which the tests make and remove: sethkor-s3kor-mb-<run> (us-east-1, mb and rb)
// and sethkor-s3kor-mb-<run>-all (ap-southeast-2, rm of a whole bucket).
//
// One more, awsTwoName (awsproviders_test.go), is made by the first run that needs it and stays: runs share it, each
// under its own prefix.
//
// Each run removes what it made, every version, in TestMain once the tests end, except in lock, where the lifecycle
// rules do; integration-aws.yml's cleanup step does it again (S3KOR_AWS_CLEANUP_ONLY=1) in case the run died. No run
// touches another's prefixes or buckets, so runs may overlap: only sethkor-s3kor-mb-* buckets over a day old,
// awsTwoName apart, which no live run can own, are removed as leftovers, and only by a run in GitHub Actions whose
// staging check passed.
// The tests check results with the aws CLI, not s3kor.
package main

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sethkor/s3kor/internal/stagingset"
)

const (
	awsRegion   = "ap-southeast-2" // every bucket's but xregion's and the mb bucket's
	awsXRegion  = "us-east-1"      // xregion
	awsTimeout  = 10 * time.Minute // per command: the 5.5 GiB copy is the slowest
	awsMultiple = 12 << 20         // over the 5 MiB part size: goes in three parts
)

var (
	awsRun     string // this run's prefix in main, payer, kms and xregion, and part of its mb buckets' names
	awsBinary  string // the s3kor binary under test
	awsAccount string // the test account's ID
	awsStaging string
	awsMain    string
	awsScratch string
	awsPayer   string
	awsXReg    string
	awsMbName  string // this run's mb and rb test bucket, in us-east-1
	awsMbAll   string // this run's bucket for rm of a whole bucket, in ap-southeast-2
)

const (
	awsMbPrefix = "sethkor-s3kor-mb-"
	// awsMbMaxAge: an mb bucket older than this is a leftover of a run that died, never a live run's (a run's job
	// ends within 100 minutes), so any run removes it.
	awsMbMaxAge = 24 * time.Hour
)

var awsRunPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,28}[a-z0-9]$`)

func TestMain(m *testing.M) {
	if os.Getenv("S3KOR_AWS_TEST") != "1" {
		os.Exit(m.Run()) // each test skips itself
	}
	flag.Parse() // runAWS reads -run (benchOnly) before m.Run would parse it
	code, err := runAWS(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, "aws integration:", err)
		os.Exit(2)
	}
	os.Exit(code)
}

// awsRaceBuilt is set when the binary was built with -race, so TestAWSBench doesn't time it.
var awsRaceBuilt bool

// benchOnly reports whether a run times the benchmarks alone, so the binary is built as it ships, without -race:
// S3KOR_AWS_BENCH_FILE set (benchFile) and -run naming TestAWSBench only (run). With the variable exported, a run of
// the whole suite keeps the race detector (https://github.com/sethkor/s3kor/issues/162).
func benchOnly(benchFile, run string) bool {
	return benchFile != "" && run == "^TestAWSBench$"
}

func runAWS(m *testing.M) (code int, err error) {
	if awsRun = os.Getenv("S3KOR_AWS_RUN"); awsRun == "" {
		suffix := make([]byte, 4)
		_, _ = rand.Read(suffix)
		awsRun = "local-" + hex.EncodeToString(suffix)
	}
	if !awsRunPattern.MatchString(awsRun) || strings.HasSuffix(awsRun, "-all") ||
		awsMbPrefix+awsRun == awsTwoName {
		// Not ending in -all: run X's whole-bucket bucket, mb-X-all, would be run X-all's mb bucket. Nor two-providers:
		// its mb bucket would be awsTwoName, which every run shares.
		return 0, fmt.Errorf("S3KOR_AWS_RUN %q: want 2 to 30 lowercase letters, digits and hyphens, not ending in -all, nor two-providers",
			awsRun)
	}
	account, err := awsOut(nil, "sts", "get-caller-identity", "--query", "Account", "--output", "text")
	if err != nil {
		return 0, err
	}
	awsAccount = strings.TrimSpace(string(account))
	bucket := func(name string) string {
		return "sethkor-s3kor-test-" + name + "-" + awsAccount
	}
	awsStaging, awsMain, awsScratch = bucket("staging"), bucket("main"), bucket("scratch")
	awsPayer, awsXReg = bucket("payer"), bucket("xregion")
	awsRestore, awsLock, awsKMS = bucket("restore"), bucket("lock"), bucket("kms")
	awsMbName = awsMbPrefix + awsRun
	awsMbAll = awsMbName + "-all"

	// integration-aws.yml's cleanup step: only remove what the run named S3KOR_AWS_RUN made, in case the tests died
	// before their own cleanup (a -timeout panic skips TestMain's deferred functions).
	// The leftover sweep only in CI, and only in the test account: an account whose staging bucket holds the golden set.
	if os.Getenv("S3KOR_AWS_CLEANUP_ONLY") == "1" {
		sweep := false
		if awsInCI() {
			if err := awsCheckStaging(); err != nil {
				fmt.Fprintf(os.Stderr, "aws integration: warning: no leftover sweep: %v\n", err)
			} else {
				sweep = true
			}
		}
		return 0, awsCleanup(sweep)
	}

	dir, err := os.MkdirTemp("", "s3kor-aws-*")
	if err != nil {
		return 0, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	awsBinary = filepath.Join(dir, "s3kor")
	// With the race detector, except for the benchmarks (awsbench_test.go), which time the binary as it ships.
	flags := []string{"build", "-race", "-o", awsBinary, "."}
	if benchOnly(os.Getenv("S3KOR_AWS_BENCH_FILE"), flag.Lookup("test.run").Value.String()) {
		flags = slices.Delete(flags, 1, 2)
		fmt.Fprintln(os.Stderr, "aws integration: built without -race, for the benchmarks only")
	} else {
		awsRaceBuilt = true
	}
	build := exec.Command("go", flags...)
	build.Stdout, build.Stderr = os.Stderr, os.Stderr
	if err = build.Run(); err != nil {
		return 0, fmt.Errorf("go build: %w", err)
	}

	// Whatever happens, remove what this run made; a failure to is an error, so the job goes red. Sweep other runs'
	// leftovers only in CI, once the staging check has shown these are the test account's credentials: a laptop's
	// S3KOR_AWS_SCRATCH run could otherwise remove a live CI run's mb bucket, or sweep another account.
	staged := false
	defer func() {
		if cerr := awsCleanup(staged && awsInCI()); cerr != nil {
			err = errors.Join(err, fmt.Errorf("cleanup: %w", cerr))
		}
	}()
	// The reset: the golden set copied into this run's prefix of main by server-side copy, with the aws CLI. Only
	// golden/: never the archived object, which S3 refuses to copy (https://github.com/sethkor/s3kor/issues/187), nor
	// the big one, which TestAWSBigCopy and TestAWSKMS copy themselves.
	if err = awsCheckStaging(); err != nil {
		return 0, err
	}
	staged = true
	if _, err = awsOut(nil, "s3", "cp", "--recursive", "--no-progress", "--only-show-errors", "--region", awsRegion,
		"s3://"+awsStaging+"/"+stagingset.GoldenPrefix, "s3://"+awsMain+"/"+awsRun+"/"+stagingset.GoldenPrefix); err != nil {
		return 0, fmt.Errorf("copying the golden set: %w", err)
	}
	return m.Run(), nil
}

// awsInCI reports whether the tests run in GitHub Actions.
func awsInCI() bool { return os.Getenv("GITHUB_ACTIONS") == "true" }

// awsCleanup removes everything this run made: its prefix in main, scratch, payer, kms, xregion and awsTwoName, every
// version and multipart upload, and its mb buckets; and, with sweep, any mb bucket but awsTwoName over awsMbMaxAge old,
// left by a run that died. Never anything in awsLock: S3 refuses to delete a locked version, so every run would fail.
func awsCleanup(sweep bool) error {
	errs := []error{
		awsEmpty(awsMain, awsRun+"/", awsRegion),
		awsEmpty(awsScratch, awsRun+"/", awsRegion),
		awsEmpty(awsPayer, awsRun+"/", awsRegion),
		awsEmpty(awsKMS, awsRun+"/", awsRegion),
		awsEmpty(awsXReg, awsRun+"/", awsXRegion),
	}
	// Shared, and there only once a run with a B2 key has made it. A warning only: a run without the key, such as a
	// release's, mustn't go red over it.
	if err := awsGone(awsEmpty(awsTwoName, awsRun+"/", awsRegion)); err != nil {
		fmt.Fprintf(os.Stderr, "aws integration: warning: emptying %s/%s: %v\n", awsTwoName, awsRun, err)
	}
	// This run's own buckets whether or not they're listed yet (bucket listing is eventually consistent): gone is no
	// error, so a run that never made them, or removed them itself, finds nothing to do.
	for _, b := range []struct{ name, region string }{{awsMbName, awsXRegion}, {awsMbAll, awsRegion}} {
		errs = append(errs, awsRemoveBucket(b.name, b.region))
	}
	if !sweep {
		return errors.Join(errs...)
	}
	// Leftovers of runs that died, over awsMbMaxAge old. A failure to remove one is only a warning: it isn't this
	// run's, and a run that went red over it would block every run, a release's included, until someone removed it.
	out, err := awsOut(nil, "s3api", "list-buckets", "--region", awsRegion, "--prefix", awsMbPrefix)
	var list struct {
		Buckets []struct {
			Name, BucketRegion string
			CreationDate       time.Time
		}
	}
	if err == nil && len(bytes.TrimSpace(out)) > 0 {
		err = json.Unmarshal(out, &list)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "aws integration: warning: listing the mb buckets for leftovers: %v\n", err)
	}
	for _, b := range list.Buckets {
		if b.Name == awsMbName || b.Name == awsMbAll {
			continue // removed above
		}
		if b.Name == awsTwoName {
			continue // kept
		}
		if b.CreationDate.IsZero() || time.Since(b.CreationDate) < awsMbMaxAge {
			continue // another run's, which may still be going, or no age to go by
		}
		if err := awsRemoveBucket(b.Name, b.BucketRegion); err != nil {
			fmt.Fprintf(os.Stderr, "aws integration: warning: removing %s, a leftover: %v\n", b.Name, err)
		}
	}
	return errors.Join(errs...)
}

// awsRemoveBucket empties a bucket, every version and multipart upload, and deletes it. A bucket already gone (just
// removed, but still listed) is no error.
func awsRemoveBucket(bucket, region string) error {
	if region == "" { // the Region not listed
		out, err := awsOut(nil, "s3api", "get-bucket-location", "--region", awsXRegion, "--bucket", bucket)
		if err != nil {
			return awsGone(err)
		}
		var loc struct{ LocationConstraint *string }
		if len(bytes.TrimSpace(out)) > 0 {
			if err = json.Unmarshal(out, &loc); err != nil {
				return err
			}
		}
		region = awsXRegion // what S3 says, as an empty constraint, for us-east-1
		if loc.LocationConstraint != nil && *loc.LocationConstraint != "" {
			region = *loc.LocationConstraint
		}
	}
	if err := awsEmpty(bucket, "", region); err != nil {
		return awsGone(err)
	}
	_, err := awsOut(nil, "s3api", "delete-bucket", "--region", region, "--bucket", bucket)
	return awsGone(err)
}

// awsGone is err, or nil if it says the bucket doesn't exist.
func awsGone(err error) error {
	if awsErrorCode(err) == "NoSuchBucket" {
		return nil
	}
	return err
}

// awsCLIError is a failed aws CLI command: its arguments, how it ended and its stderr.
type awsCLIError struct {
	args   []string
	err    error
	stderr string
}

func (e *awsCLIError) Error() string {
	return fmt.Sprintf("aws %s: %v\n%s", strings.Join(e.args, " "), e.err, e.stderr)
}

func (e *awsCLIError) Unwrap() error { return e.err }

// awsErrorPattern finds the error code in the aws CLI's stderr: "An error occurred (NoSuchBucket) when calling ...",
// or "(404)" for an operation with no body, such as HeadBucket.
var awsErrorPattern = regexp.MustCompile(`An error occurred \(([^)]+)\) when calling`)

// awsErrorCode is the error code of a failed aws CLI command, read from its stderr only (never its arguments, which
// hold bucket names and the run ID), or "" if there's none.
func awsErrorCode(err error) string {
	var e *awsCLIError
	if !errors.As(err, &e) {
		return ""
	}
	if m := awsErrorPattern.FindStringSubmatch(e.stderr); m != nil {
		return m[1]
	}
	return ""
}

// awsCheckStaging fails unless the staging bucket's golden/ holds the golden set's keys and sizes: a bucket not yet
// seeded, or seeded from another manifest, would otherwise fail every test with a puzzling mismatch.
func awsCheckStaging() error {
	out, err := awsOut(nil, "s3api", "list-objects-v2", "--region", awsRegion, "--bucket", awsStaging,
		"--prefix", stagingset.GoldenPrefix)
	if err != nil {
		return err
	}
	var list struct {
		Contents []struct {
			Key  string
			Size int64
		}
	}
	if len(bytes.TrimSpace(out)) > 0 {
		if err = json.Unmarshal(out, &list); err != nil {
			return err
		}
	}
	got := map[string]int64{}
	for _, c := range list.Contents {
		got[c.Key] = c.Size
	}
	want := map[string]int64{}
	for _, o := range stagingset.Golden() {
		want[o.Key] = o.Size
	}
	if !maps.Equal(got, want) {
		return fmt.Errorf("the staging bucket's %s doesn't hold the golden set (%d objects, want %d): seed it "+
			"(CONTRIBUTING.md, \"The staging bucket's golden set\")", stagingset.GoldenPrefix, len(got), len(want))
	}
	return nil
}

// awsEmpty deletes every object version and delete marker under prefix ("" for the whole bucket), and aborts its
// multipart uploads, with the aws CLI.
func awsEmpty(bucket, prefix, region string) error {
	filter := []string{"--bucket", bucket, "--region", region}
	if prefix != "" {
		filter = append(filter, "--prefix", prefix)
	}
	for {
		out, err := awsOut(nil, append([]string{"s3api", "list-object-versions", "--max-items", "500"}, filter...)...)
		if err != nil {
			return err
		}
		var list struct {
			Versions, DeleteMarkers []struct{ Key, VersionId string }
		}
		if len(bytes.TrimSpace(out)) > 0 {
			if err = json.Unmarshal(out, &list); err != nil {
				return err
			}
		}
		objs := append(list.Versions, list.DeleteMarkers...)
		if len(objs) == 0 {
			break
		}
		// --max-items doesn't cap DeleteMarkers, and delete-objects takes at most 1000 keys.
		for batch := range slices.Chunk(objs, 1000) {
			if err = awsDeleteObjects(bucket, region, batch); err != nil {
				return err
			}
		}
	}
	out, err := awsOut(nil, append([]string{"s3api", "list-multipart-uploads"}, filter...)...)
	if err != nil {
		return err
	}
	var uploads struct {
		Uploads []struct{ Key, UploadId string }
	}
	if len(bytes.TrimSpace(out)) > 0 {
		if err = json.Unmarshal(out, &uploads); err != nil {
			return err
		}
	}
	for _, u := range uploads.Uploads {
		if _, err = awsOut(nil, "s3api", "abort-multipart-upload", "--region", region, "--bucket", bucket,
			"--key", u.Key, "--upload-id", u.UploadId); err != nil {
			return err
		}
	}
	return nil
}

// awsDeleteObjects deletes objs, at most 1000, with one delete-objects call.
func awsDeleteObjects(bucket, region string, objs []struct{ Key, VersionId string }) error {
	arg, err := json.Marshal(struct {
		Objects []struct{ Key, VersionId string }
		Quiet   bool
	}{objs, true})
	if err != nil {
		return err
	}
	out, err := awsOut(nil, "s3api", "delete-objects", "--region", region, "--bucket", bucket, "--delete", string(arg))
	if err != nil {
		return err
	}
	var res struct {
		Errors []struct{ Key, Code, Message string }
	}
	if len(bytes.TrimSpace(out)) > 0 {
		if err = json.Unmarshal(out, &res); err != nil {
			return err
		}
	}
	if len(res.Errors) > 0 {
		return fmt.Errorf("deleting from %s: %v", bucket, res.Errors)
	}
	return nil
}

// awsOut runs the aws CLI and returns its stdout.
func awsOut(stdin io.Reader, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), awsTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "aws", append([]string{"--output", "json"}, args...)...)
	cmd.Env = append(os.Environ(), "AWS_PAGER=")
	cmd.Stdin = stdin
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return nil, &awsCLIError{args: args, err: err, stderr: stderr.String()}
	}
	return stdout.Bytes(), nil
}

func needAWS(t *testing.T) {
	t.Helper()
	if os.Getenv("S3KOR_AWS_TEST") != "1" {
		t.Skip("S3KOR_AWS_TEST is not 1")
	}
	t.Parallel()
}

// awsCLI runs the aws CLI, in ap-southeast-2 unless args name a Region, and fails the test if it fails.
func awsCLI(t *testing.T, args ...string) []byte {
	t.Helper()
	if !slices.Contains(args, "--region") {
		args = append([]string{"--region", awsRegion}, args...)
	}
	out, err := awsOut(nil, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func awsJSON(t *testing.T, v any, args ...string) {
	t.Helper()
	out := awsCLI(t, args...)
	if len(bytes.TrimSpace(out)) == 0 {
		return
	}
	if err := json.Unmarshal(out, v); err != nil {
		t.Fatalf("aws %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

type awsResult struct {
	stdout, stderr string
	code           int
	peakMiB        float64 // the most memory it held (peakMemory), 0 if it couldn't be read
}

// runS3korAWS runs the binary with stdin (none if nil), with --region ap-southeast-2 unless args name a Region
// (--detect-region, when given, overrides it). --region "" runs it with no Region set, in the environment or
// the config file either, so its credentials then come from the environment or the credentials file.
func runS3korAWS(t *testing.T, stdin []byte, args ...string) awsResult {
	t.Helper()
	return runBinAWS(t, awsBinary, stdin, args...)
}

// runBinAWS is runS3korAWS with another s3kor binary: the benchmarks' base (awsbench_test.go).
func runBinAWS(t *testing.T, bin string, stdin []byte, args ...string) awsResult {
	t.Helper()
	return runBinAWSEnv(t, bin, nil, stdin, args...)
}

// runBinAWSEnv is runBinAWS in the environment env; nil is this process's.
func runBinAWSEnv(t *testing.T, bin string, env []string, stdin []byte, args ...string) awsResult {
	t.Helper()
	if env == nil {
		env = os.Environ()
	}
	if !slices.Contains(args, "--region") {
		args = append([]string{"--region", awsRegion}, args...)
	}
	ctx, cancel := context.WithTimeout(context.Background(), awsTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = append(slices.Clone(env), "AWS_PAGER=")
	if i := slices.Index(args, "--region"); i+1 < len(args) && args[i+1] == "" {
		// Set here: the tests are parallel, so t.Setenv can't be used.
		cmd.Env = append(cmd.Env, "AWS_REGION=", "AWS_DEFAULT_REGION=", "AWS_CONFIG_FILE="+os.DevNull)
	}
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	var peak func() float64
	err := cmd.Start()
	if err == nil {
		peak = peakMemory(cmd.Process.Pid, filepath.Base(bin))
		err = cmd.Wait()
	}
	res := awsResult{stdout: stdout.String(), stderr: stderr.String()}
	if peak != nil {
		res.peakMiB = peak()
	}
	if ctx.Err() != nil {
		t.Fatalf("s3kor %s: still running after %s\nstderr: %s", strings.Join(args, " "), awsTimeout, res.stderr)
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		res.code = exitErr.ExitCode()
	} else if err != nil {
		t.Fatalf("s3kor %s: %v", strings.Join(args, " "), err)
	}
	return res
}

// s3korAWS runs the binary and fails the test unless it exits 0.
func s3korAWS(t *testing.T, args ...string) awsResult {
	t.Helper()
	res := runS3korAWS(t, nil, args...)
	if res.code != 0 {
		t.Fatalf("s3kor %s: exit %d\nstderr: %s", strings.Join(args, " "), res.code, res.stderr)
	}
	return res
}

// summary is the summary line of a command run with --output json.
func summary(t *testing.T, res awsResult) jsonRecord {
	t.Helper()
	for line := range strings.Lines(res.stdout) {
		var rec jsonRecord
		if json.Unmarshal([]byte(line), &rec) == nil && rec.Op == "summary" {
			return rec
		}
	}
	t.Fatalf("no summary line in:\n%s", res.stdout)
	return jsonRecord{}
}

func count(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

// testPrefix is the test's own prefix in a bucket: <run>/<test name>/.
func testPrefix(t *testing.T) string {
	return awsRun + "/" + strings.ReplaceAll(t.Name(), "/", "-") + "/"
}

func s3uri(bucket, key string) string { return "s3://" + bucket + "/" + key }

// golden is this run's copy of the golden set in main: the key of the object stagingset names key.
func golden(key string) string { return awsRun + "/" + key }

type awsHead struct {
	ContentLength        int64
	ETag                 string
	ContentType          string
	CacheControl         string
	ContentDisposition   string
	Metadata             map[string]string
	StorageClass         string
	ServerSideEncryption string
	SSEKMSKeyId          string
	VersionId            string
	ChecksumCRC64NVME    string
	ChecksumType         string
	LastModified         string // RFC 3339, as the aws CLI gives it
}

func awsHeadObject(t *testing.T, bucket, key string, args ...string) awsHead {
	t.Helper()
	var h awsHead
	awsJSON(t, &h, append([]string{"s3api", "head-object", "--bucket", bucket, "--key", key, "--checksum-mode", "ENABLED"}, args...)...)
	if h.StorageClass == "" {
		h.StorageClass = "STANDARD"
	}
	return h
}

// checkFullChecksum checks that an object s3kor wrote in parts has a full-object CRC64NVME checksum
// (https://github.com/sethkor/s3kor/issues/368).
func checkFullChecksum(t *testing.T, h awsHead) {
	t.Helper()
	if h.ChecksumCRC64NVME == "" || h.ChecksumType != "FULL_OBJECT" || partSuffix(h.ETag) == "" {
		t.Errorf("CRC64NVME %q (%s), ETag %s; want a full-object checksum, in parts", h.ChecksumCRC64NVME, h.ChecksumType, h.ETag)
	}
}

func awsObjectTags(t *testing.T, bucket, key string) map[string]string {
	t.Helper()
	var out struct{ TagSet []struct{ Key, Value string } }
	awsJSON(t, &out, "s3api", "get-object-tagging", "--bucket", bucket, "--key", key)
	tags := map[string]string{}
	for _, kv := range out.TagSet {
		tags[kv.Key] = kv.Value
	}
	return tags
}

// listKeys is the bucket's current keys under prefix, without it, sorted.
func listKeys(t *testing.T, bucket, prefix string, args ...string) []string {
	t.Helper()
	var out struct{ Contents []struct{ Key string } }
	awsJSON(t, &out, append([]string{"s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix}, args...)...)
	var keys []string
	for _, c := range out.Contents {
		keys = append(keys, strings.TrimPrefix(c.Key, prefix))
	}
	slices.Sort(keys)
	return keys
}

// objectSum is the hex SHA-256 of the object, downloaded with the aws CLI.
func objectSum(t *testing.T, bucket, key string, args ...string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "body")
	awsCLI(t, append([]string{"s3api", "get-object", "--bucket", bucket, "--key", key}, append(args, file)...)...)
	return fileSum(t, file)
}

func fileSum(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return bytesSum(b)
}

func bytesSum(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// manifest is the committed manifest by key.
func manifest(t *testing.T) map[string]stagingset.Object {
	t.Helper()
	objs, err := stagingset.Committed()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]stagingset.Object{}
	for _, o := range objs {
		out[o.Key] = o
	}
	return out
}

// goldenUnder is the golden set's keys under prefix (which starts golden/), without it, sorted.
func goldenUnder(prefix string) []string {
	var keys []string
	for _, o := range stagingset.Golden() {
		if rest, ok := strings.CutPrefix(o.Key, prefix); ok {
			keys = append(keys, rest)
		}
	}
	slices.Sort(keys)
	return keys
}

// awsLocalTree writes the golden set's golden/tree/ to a new folder.
func awsLocalTree(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, o := range stagingset.Golden() {
		rest, ok := strings.CutPrefix(o.Key, stagingset.GoldenPrefix+"tree/")
		if !ok {
			continue
		}
		writeContent(t, filepath.Join(dir, filepath.FromSlash(rest)), o)
	}
	return dir
}

func writeContent(t *testing.T, name string, o stagingset.Object) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o750); err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(stagingset.Content(o))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(name, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// awsFiles is the files under dir, as slash paths relative to it, sorted: no folders.
func awsFiles(t *testing.T, dir string) []string {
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
	return got
}

// downloaded is where a sync from S3 into dir puts the objects under keyPrefix: it keeps each key's whole path
// (docs/commands/sync.md, "Deleting with --delete"), where aws s3 sync, and s3kor's cp and mv, drop the source's prefix.
func downloaded(dir, keyPrefix string) string {
	return filepath.Join(dir, filepath.FromSlash(strings.TrimSuffix(keyPrefix, "/")))
}

// checkDir fails unless dir holds exactly the golden set's objects under prefix, each with its manifest SHA-256.
func checkDir(t *testing.T, dir, prefix string) {
	t.Helper()
	m := manifest(t)
	var got []string
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
		rel = filepath.ToSlash(rel)
		got = append(got, rel)
		if sum := fileSum(t, path); sum != m[prefix+rel].SHA256 {
			t.Errorf("%s: SHA-256 %s, want %s", rel, sum, m[prefix+rel].SHA256)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if want := goldenUnder(prefix); !slices.Equal(got, want) {
		t.Errorf("files %q, want %q", got, want)
	}
}

// checkCopies fails unless bucket holds exactly the golden set's objects under srcPrefix at dstPrefix, each with its
// manifest SHA-256.
func checkCopies(t *testing.T, bucket, dstPrefix, srcPrefix string) {
	t.Helper()
	m := manifest(t)
	want := goldenUnder(srcPrefix)
	got := listKeys(t, bucket, dstPrefix)
	if !slices.Equal(got, want) {
		t.Fatalf("keys %q, want %q", got, want)
	}
	for _, k := range got {
		if sum := objectSum(t, bucket, dstPrefix+k); sum != m[srcPrefix+k].SHA256 {
			t.Errorf("%s: SHA-256 %s, want %s", k, sum, m[srcPrefix+k].SHA256)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/162: only a run of the benchmarks alone builds without -race.
func TestAWSRaceOffForBenchmarksOnly(t *testing.T) {
	for _, tt := range []struct {
		benchFile, run string
		want           bool
	}{
		{"b.jsonl", "^TestAWSBench$", true},
		{"b.jsonl", "^TestAWS", false},
		{"b.jsonl", "", false},
		{"", "^TestAWSBench$", false},
	} {
		if got := benchOnly(tt.benchFile, tt.run); got != tt.want {
			t.Errorf("benchOnly(%q, %q) = %v, want %v", tt.benchFile, tt.run, got, tt.want)
		}
	}
}

// TestAWSCopy: cp and mv up, down and S3 to S3 within main, the golden set's awkward keys included.
func TestAWSCopy(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)

	t.Run("upload a tree", func(t *testing.T) {
		s3korAWS(t, "cp", "-r", awsLocalTree(t), s3uri(awsMain, p+"up/"))
		checkCopies(t, awsMain, p+"up/", stagingset.GoldenPrefix+"tree/")
	})
	t.Run("download the golden set", func(t *testing.T) {
		dir := t.TempDir()
		s3korAWS(t, "cp", "-r", s3uri(awsMain, golden(stagingset.GoldenPrefix)), dir)
		checkDir(t, dir, stagingset.GoldenPrefix)
	})
	t.Run("S3 to S3", func(t *testing.T) {
		s3korAWS(t, "cp", "-r", s3uri(awsMain, golden(stagingset.GoldenPrefix)), s3uri(awsMain, p+"copy/"))
		checkCopies(t, awsMain, p+"copy/", stagingset.GoldenPrefix)
	})
	// Each awkward key alone, as one object: down, S3 to S3 and up (--raw: ? would otherwise be a wildcard).
	for _, key := range goldenUnder(stagingset.GoldenPrefix + "names/") {
		t.Run("one object "+key, func(t *testing.T) {
			o := manifest(t)[stagingset.GoldenPrefix+"names/"+key]
			src := golden(o.Key)
			file := filepath.Join(t.TempDir(), "down")
			s3korAWS(t, "cp", "--raw", s3uri(awsMain, src), file)
			if sum := fileSum(t, file); sum != o.SHA256 {
				t.Errorf("download: SHA-256 %s, want %s", sum, o.SHA256)
			}
			s3korAWS(t, "cp", "--raw", s3uri(awsMain, src), s3uri(awsMain, p+"one/s3/"+key))
			s3korAWS(t, "cp", "--raw", file, s3uri(awsMain, p+"one/up/"+key))
			for _, k := range []string{p + "one/s3/" + key, p + "one/up/" + key} {
				if sum := objectSum(t, awsMain, k); sum != o.SHA256 {
					t.Errorf("%s: SHA-256 %s, want %s", k, sum, o.SHA256)
				}
			}
			var h struct{ ContentLength int64 }
			if err := json.Unmarshal([]byte(s3korAWS(t, "head", s3uri(awsMain, src)).stdout), &h); err != nil ||
				h.ContentLength != o.Size {
				t.Errorf("head: size %d (%v), want %d", h.ContentLength, err, o.Size)
			}
		})
	}
	t.Run("mv up, S3 to S3 and down", func(t *testing.T) {
		dir := awsLocalTree(t)
		s3korAWS(t, "mv", "-r", dir, s3uri(awsMain, p+"mv1/"))
		// mv deletes each file it moved; the folders stay, as with the emulator tests.
		if left := awsFiles(t, dir); len(left) != 0 {
			t.Errorf("mv up left %q", left)
		}
		// S3 to S3: copied, checked, then the source deleted with If-Match on its ETag.
		s3korAWS(t, "mv", "-r", s3uri(awsMain, p+"mv1/"), s3uri(awsMain, p+"mv2/"))
		if left := listKeys(t, awsMain, p+"mv1/"); len(left) != 0 {
			t.Errorf("mv S3 to S3 left %q", left)
		}
		checkCopies(t, awsMain, p+"mv2/", stagingset.GoldenPrefix+"tree/")
		down := t.TempDir()
		s3korAWS(t, "mv", "-r", s3uri(awsMain, p+"mv2/"), down)
		checkDir(t, down, stagingset.GoldenPrefix+"tree/")
		if left := listKeys(t, awsMain, p+"mv2/"); len(left) != 0 {
			t.Errorf("mv down left %q", left)
		}
	})
}

// TestAWSMultipart: part sizes and thresholds on upload, and download and cat of an object in parts.
func TestAWSMultipart(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	body := make([]byte, awsMultiple)
	_, _ = rand.Read(body)
	file := filepath.Join(t.TempDir(), "body.bin")
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name  string
		args  []string
		parts string // the ETag's -N suffix, "" for one part
	}{
		{"default 5 MiB parts", nil, "-3"},
		{"6 MiB parts", []string{"--part-size", "6MiB"}, "-2"},
		{"threshold above the size", []string{"--multipart-threshold", "16MiB"}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			key := p + strings.ReplaceAll(c.name, " ", "-")
			s3korAWS(t, append(append([]string{"cp"}, c.args...), file, s3uri(awsMain, key))...)
			h := awsHeadObject(t, awsMain, key)
			if suffix := partSuffix(h.ETag); suffix != c.parts {
				t.Errorf("ETag %s: want parts %q", h.ETag, c.parts)
			}
			if sum := objectSum(t, awsMain, key); sum != bytesSum(body) {
				t.Errorf("SHA-256 %s, want %s", sum, bytesSum(body))
			}
		})
	}
	o := manifest(t)[stagingset.GoldenPrefix+"multipart/12MiB.bin"]
	t.Run("download in parts", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "down")
		s3korAWS(t, "cp", "--part-size", "5MiB", s3uri(awsMain, golden(o.Key)), file)
		if sum := fileSum(t, file); sum != o.SHA256 {
			t.Errorf("SHA-256 %s, want %s", sum, o.SHA256)
		}
	})
	t.Run("cat in ranges", func(t *testing.T) {
		res := s3korAWS(t, "cat", "--part-size", "5MiB", s3uri(awsMain, golden(o.Key)))
		if sum := bytesSum([]byte(res.stdout)); sum != o.SHA256 {
			t.Errorf("SHA-256 %s, want %s", sum, o.SHA256)
		}
	})
}

func partSuffix(etag string) string {
	e := strings.Trim(etag, `"`)
	if i := strings.LastIndex(e, "-"); i >= 0 {
		return e[i:]
	}
	return ""
}

// TestAWSSyncChecksum: sync --checksum against objects in parts, whose CRC64NVME checksum is of the whole object
// whatever their part size; the emulators, on a custom endpoint, get a composite CRC32 instead.
func TestAWSSyncChecksum(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "big.bin")
	body := make([]byte, awsMultiple)
	_, _ = rand.Read(body)
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	s3korAWS(t, "sync", dir, s3uri(awsMain, p))
	h := awsHeadObject(t, awsMain, p+"big.bin")
	checkFullChecksum(t, h)

	// The same content in parts of another size, and in one CopyObject: the ETags differ, the checksum doesn't, so
	// compare can tell that they match.
	s3korAWS(t, "cp", "--part-size", "6MiB", file, s3uri(awsMain, p+"other/"))
	other := awsHeadObject(t, awsMain, p+"other/big.bin")
	checkFullChecksum(t, other)
	if other.ETag == h.ETag || other.ChecksumCRC64NVME != h.ChecksumCRC64NVME {
		t.Errorf("in 6 MiB parts: ETag %s, CRC64NVME %s; in 5 MiB parts: %s, %s; want only the ETags to differ",
			other.ETag, other.ChecksumCRC64NVME, h.ETag, h.ChecksumCRC64NVME)
	}
	s3korAWS(t, "cp", s3uri(awsMain, p+"big.bin"), s3uri(awsMain, p+"one/"))
	s3korAWS(t, "compare", "--checksum", "--strict", dir, s3uri(awsMain, p+"other/"))
	s3korAWS(t, "compare", "--checksum", "--strict", s3uri(awsMain, p+"other/"), s3uri(awsMain, p+"one/"))

	// The golden object in parts has a composite CRC32, as s3kor's uploads had before: a local copy still compares by it.
	parts, down := s3uri(awsStaging, stagingset.GoldenPrefix+"multipart/"), t.TempDir()
	s3korAWS(t, "sync", parts, down)
	s3korAWS(t, "compare", "--checksum", "--strict", parts, down)

	// Touched, not changed: newer than the object, so only the checksum says it's the same.
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(file, later, later); err != nil {
		t.Fatal(err)
	}
	if s := summary(t, s3korAWS(t, "sync", "--checksum", "--output", "json", dir, s3uri(awsMain, p))); count(s.Objects) != 0 {
		t.Errorf("--checksum uploaded %d objects for a touched file, want 0", count(s.Objects))
	}
	// Changed, the same size: --checksum must see it.
	body[len(body)/2] ^= 0xff
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if s := summary(t, s3korAWS(t, "sync", "--checksum", "--output", "json", dir, s3uri(awsMain, p))); count(s.Objects) != 1 {
		t.Errorf("--checksum uploaded %d objects for a changed file, want 1", count(s.Objects))
	}
	if sum := objectSum(t, awsMain, p+"big.bin"); sum != bytesSum(body) {
		t.Errorf("SHA-256 %s, want %s", sum, bytesSum(body))
	}
}

// checkFileTimes fails unless the files in dir are those times names, by their paths below dir, each modified at its time
// (RFC 3339) to the nanosecond: S3's are whole seconds, which the runner's file system keeps.
func checkFileTimes(t *testing.T, dir string, times map[string]string) {
	t.Helper()
	if files, want := awsFiles(t, dir), slices.Sorted(maps.Keys(times)); len(files) == 0 || !slices.Equal(files, want) {
		t.Fatalf("files %q, want %q", files, want)
	}
	for f, listed := range times {
		modified, err := time.Parse(time.RFC3339, listed)
		if err != nil {
			t.Fatal(err)
		}
		if info, err := os.Stat(filepath.Join(dir, filepath.FromSlash(f))); err != nil || !info.ModTime().Equal(modified) {
			t.Errorf("%s: %v, %v; want it modified at its object's Last-Modified, %s", f, info, err, modified)
		}
	}
}

// listTimes is the Last-Modified of each object under prefix, by its key below it, from a listing: the one sync sets.
func listTimes(t *testing.T, bucket, prefix string) map[string]string {
	t.Helper()
	var out struct {
		Contents []struct{ Key, LastModified string }
	}
	awsJSON(t, &out, "s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix)
	times := make(map[string]string)
	for _, o := range out.Contents {
		times[strings.TrimPrefix(o.Key, prefix)] = o.LastModified
	}
	return times
}

// TestAWSSync: up and down, a repeat transferring nothing; a file synced down has its object's time
// (https://github.com/sethkor/s3kor/issues/366), so that syncing it back up transfers nothing either.
func TestAWSSync(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	t.Run("up", func(t *testing.T) {
		dir := awsLocalTree(t)
		s3korAWS(t, "sync", dir, s3uri(awsMain, p+"up/"))
		checkCopies(t, awsMain, p+"up/", stagingset.GoldenPrefix+"tree/")
		if s := summary(t, s3korAWS(t, "sync", "--output", "json", dir, s3uri(awsMain, p+"up/"))); count(s.Objects) != 0 {
			t.Errorf("a repeat sync up copied %d objects, want 0", count(s.Objects))
		}
	})
	t.Run("down", func(t *testing.T) {
		dir := t.TempDir()
		src := s3uri(awsMain, golden(stagingset.GoldenPrefix))
		s3korAWS(t, "sync", src, dir)
		checkDir(t, downloaded(dir, golden(stagingset.GoldenPrefix)), stagingset.GoldenPrefix)
		checkFileTimes(t, downloaded(dir, golden(stagingset.GoldenPrefix)), listTimes(t, awsMain, golden(stagingset.GoldenPrefix)))
		if s := summary(t, s3korAWS(t, "sync", "--output", "json", src, dir)); count(s.Objects) != 0 {
			t.Errorf("a repeat sync down copied %d objects, want 0", count(s.Objects))
		}
	})
	// Under a prefix of its own, not the golden set, which other tests read: a failure here writes the objects again.
	t.Run("down and back up", func(t *testing.T) {
		prefix, dir := p+"trip/", t.TempDir()
		s3korAWS(t, "sync", awsLocalTree(t), s3uri(awsMain, prefix))
		s3korAWS(t, "sync", s3uri(awsMain, prefix), dir)
		synced := downloaded(dir, prefix)
		checkDir(t, synced, stagingset.GoldenPrefix+"tree/")
		// HeadObject's times here, as every object is in one part. One in parts, as the golden set has, might not give the
		// same second there as in a listing, so "down" takes the listing's.
		times := make(map[string]string)
		for _, f := range goldenUnder(stagingset.GoldenPrefix + "tree/") {
			times[f] = awsHeadObject(t, awsMain, prefix+f).LastModified
		}
		checkFileTimes(t, synced, times)
		if s := summary(t, s3korAWS(t, "sync", "--output", "json", s3uri(awsMain, prefix), dir)); count(s.Objects) != 0 {
			t.Errorf("a repeat sync down copied %d objects, want 0", count(s.Objects))
		}
		// An equal time is up to date for an upload too (equalTimeSkips). If that is ever for downloads alone, this
		// becomes the number of files, int64(len(times)).
		wantUp := int64(0)
		if s := summary(t, s3korAWS(t, "sync", "--output", "json", synced, s3uri(awsMain, prefix))); count(s.Objects) != wantUp {
			t.Errorf("syncing back up copied %d objects, want %d", count(s.Objects), wantUp)
		}
	})
}

// TestAWSProps: headers, metadata and tags written on upload, kept or replaced on an S3 to S3 copy; SSE and
// storage class.
func TestAWSProps(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	o := manifest(t)[stagingset.GoldenPrefix+"headers/logo.png"]
	src := s3uri(awsMain, golden(o.Key))

	t.Run("upload", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "report.csv")
		if err := os.WriteFile(file, []byte("a,b\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		s3korAWS(t, "cp", "--content-type", "text/csv", "--cache-control", "no-cache", "--metadata", "k1=v1,k2=v2",
			"--tags", "t1=a", "--sse", "AES256", file, s3uri(awsMain, p+"up/report.csv"))
		h := awsHeadObject(t, awsMain, p+"up/report.csv")
		if h.ContentType != "text/csv" || h.CacheControl != "no-cache" || h.Metadata["k1"] != "v1" ||
			h.Metadata["k2"] != "v2" || h.ServerSideEncryption != "AES256" {
			t.Errorf("head: %+v", h)
		}
		if tags := awsObjectTags(t, awsMain, p+"up/report.csv"); tags["t1"] != "a" || len(tags) != 1 {
			t.Errorf("tags %v, want t1=a", tags)
		}
	})
	t.Run("copy keeps", func(t *testing.T) {
		s3korAWS(t, "cp", src, s3uri(awsMain, p+"copy/logo.png"))
		h := awsHeadObject(t, awsMain, p+"copy/logo.png")
		if h.ContentType != o.ContentType || h.CacheControl != o.CacheControl ||
			h.ContentDisposition != o.ContentDisposition || h.Metadata["owner"] != o.Metadata["owner"] {
			t.Errorf("head: %+v, want the source's headers and metadata", h)
		}
		if tags := awsObjectTags(t, awsMain, p+"copy/logo.png"); tags["team"] != o.Tags["team"] || len(tags) != len(o.Tags) {
			t.Errorf("tags %v, want %v", tags, o.Tags)
		}
	})
	t.Run("REPLACE", func(t *testing.T) {
		s3korAWS(t, "cp", "--metadata-directive", "REPLACE", "--content-type", "text/plain", "--metadata", "new=1",
			"--tags", "t2=b", src, s3uri(awsMain, p+"replace/logo.png"))
		h := awsHeadObject(t, awsMain, p+"replace/logo.png")
		if h.ContentType != "text/plain" || h.CacheControl != "" || h.Metadata["new"] != "1" || h.Metadata["owner"] != "" {
			t.Errorf("head: %+v, want only the flags' headers and metadata", h)
		}
		if tags := awsObjectTags(t, awsMain, p+"replace/logo.png"); tags["t2"] != "b" || len(tags) != 1 {
			t.Errorf("tags %v, want t2=b", tags)
		}
	})
	t.Run("storage class", func(t *testing.T) {
		s3korAWS(t, "cp", "--storage-class", "STANDARD_IA", src, s3uri(awsMain, p+"ia/logo.png"))
		if h := awsHeadObject(t, awsMain, p+"ia/logo.png"); h.StorageClass != "STANDARD_IA" {
			t.Errorf("storage class %s, want STANDARD_IA", h.StorageClass)
		}
		s3korAWS(t, "cp", src, s3uri(awsMain, p+"ia/standard.png"))
		out := s3korAWS(t, "du", "--group-by-storage-class", s3uri(awsMain, p+"ia/")).stdout
		for _, want := range []string{"STANDARD_IA: Objects: 1", "STANDARD: Objects: 1", "Total Objects: 2"} {
			if !strings.Contains(out, want) {
				t.Errorf("du --group-by-storage-class: no %q in\n%s", want, out)
			}
		}
	})
}

// TestAWSOverwrite: --no-clobber's conditional writes (If-None-Match: a 412 means kept), on upload and S3 to S3.
func TestAWSOverwrite(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	o := manifest(t)[stagingset.GoldenPrefix+"tree/a.txt"]
	file := filepath.Join(t.TempDir(), "new.txt")
	if err := os.WriteFile(file, []byte("new\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s3korAWS(t, "cp", s3uri(awsMain, golden(o.Key)), s3uri(awsMain, p+"a.txt"))
	for _, src := range []string{file, s3uri(awsMain, golden(stagingset.GoldenPrefix+"tree/nested/b.txt"))} {
		s := summary(t, s3korAWS(t, "cp", "--no-clobber", "--output", "json", src, s3uri(awsMain, p+"a.txt")))
		if count(s.Kept) != 1 {
			t.Errorf("cp --no-clobber %s: kept %d, want 1", src, count(s.Kept))
		}
		if sum := objectSum(t, awsMain, p+"a.txt"); sum != o.SHA256 {
			t.Errorf("cp --no-clobber %s overwrote the object", src)
		}
	}
	s3korAWS(t, "cp", "--no-clobber", file, s3uri(awsMain, p+"absent.txt"))
	if sum := objectSum(t, awsMain, p+"absent.txt"); sum != bytesSum([]byte("new\n")) {
		t.Errorf("cp --no-clobber to a new key: SHA-256 %s", sum)
	}
}

// TestAWSControlCharacter: S3 lists a key with a character that XML 1.0 can't carry, and s3kor lists, counts and removes
// it as any other (https://github.com/sethkor/s3kor/issues/391).
func TestAWSControlCharacter(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	key := p + "a\x01b"
	for _, k := range []string{key, p + "plus+and space"} {
		runOK(t, runS3korAWS(t, []byte("x"), "cp", "-", s3uri(awsMain, k)))
	}
	for _, args := range [][]string{{"ls"}, {"ls", "--folders"}, {"ls", "--all-versions"}} {
		out := s3korAWS(t, append(args, s3uri(awsMain, p))...).stdout
		if !strings.Contains(out, key+"\n") || !strings.Contains(out, "plus+and space\n") {
			t.Errorf("%q printed %q, want both keys", args, out)
		}
	}
	if out := s3korAWS(t, "du", s3uri(awsMain, p)).stdout; !strings.Contains(out, "Total Objects: 2\n") {
		t.Errorf("du printed %q, want 2 objects", out)
	}
	s3korAWS(t, "rm", "-r", "--all-versions", s3uri(awsMain, p))
	if out := s3korAWS(t, "ls", "--all-versions", s3uri(awsMain, p)).stdout; out != "" {
		t.Errorf("left after rm -r --all-versions: %q", out)
	}
}

// TestAWSVersions: --version-id on cp, cat, head and rm, delete markers, undelete, and rm -r --all-versions.
func TestAWSVersions(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	key := p + "v.txt"
	var ids []string
	for _, body := range []string{"one\n", "two\n"} {
		runOK(t, runS3korAWS(t, []byte(body), "cp", "-", s3uri(awsMain, key)))
		ids = append(ids, awsHeadObject(t, awsMain, key).VersionId)
	}
	file := filepath.Join(t.TempDir(), "v1")
	s3korAWS(t, "cp", "--version-id", ids[0], s3uri(awsMain, key), file)
	if sum := fileSum(t, file); sum != bytesSum([]byte("one\n")) {
		t.Errorf("cp --version-id: got the wrong version")
	}
	if out := s3korAWS(t, "cat", "--version-id", ids[0], s3uri(awsMain, key)).stdout; out != "one\n" {
		t.Errorf("cat --version-id: %q, want %q", out, "one\n")
	}
	if out := s3korAWS(t, "head", "--version-id", ids[0], s3uri(awsMain, key)).stdout; !strings.Contains(out, ids[0]) {
		t.Errorf("head --version-id: no %s in\n%s", ids[0], out)
	}

	// rm adds a delete marker; rm --version-id of the marker brings the newest version back.
	s3korAWS(t, "rm", s3uri(awsMain, key))
	var vers struct {
		Versions      []struct{ Key, VersionId string }
		DeleteMarkers []struct {
			Key, VersionId string
			IsLatest       bool
		}
	}
	awsJSON(t, &vers, "s3api", "list-object-versions", "--bucket", awsMain, "--prefix", key)
	if len(vers.DeleteMarkers) != 1 || !vers.DeleteMarkers[0].IsLatest || len(vers.Versions) != 2 {
		t.Fatalf("after rm: %+v, want two versions under a delete marker", vers)
	}
	s3korAWS(t, "rm", "--version-id", vers.DeleteMarkers[0].VersionId, s3uri(awsMain, key))
	if out := s3korAWS(t, "cat", s3uri(awsMain, key)).stdout; out != "two\n" {
		t.Errorf("after removing the delete marker: %q, want %q", out, "two\n")
	}
	if out := s3korAWS(t, "ls", "--all-versions", s3uri(awsMain, p)).stdout; strings.Count(out, "v.txt") != 2 {
		t.Errorf("ls --all-versions: want 2 versions of v.txt in\n%s", out)
	}

	// undelete removes the two markers above "three", and leaves the one below it.
	s3korAWS(t, "rm", s3uri(awsMain, key))
	runOK(t, runS3korAWS(t, []byte("three\n"), "cp", "-", s3uri(awsMain, key)))
	s3korAWS(t, "rm", s3uri(awsMain, key))
	s3korAWS(t, "rm", s3uri(awsMain, key))
	if out := s3korAWS(t, "undelete", "-r", "-v", s3uri(awsMain, p)).stdout; !strings.Contains(out, "v.txt (2 delete markers)\n") {
		t.Errorf("undelete: want the 2 markers on top removed, printed\n%s", out)
	}
	if out := s3korAWS(t, "cat", s3uri(awsMain, key)).stdout; out != "three\n" {
		t.Errorf("after undelete: %q, want %q", out, "three\n")
	}
	vers.Versions, vers.DeleteMarkers = nil, nil
	awsJSON(t, &vers, "s3api", "list-object-versions", "--bucket", awsMain, "--prefix", key)
	if len(vers.DeleteMarkers) != 1 || len(vers.Versions) != 3 {
		t.Errorf("after undelete: %+v, want three versions and the marker below the newest", vers)
	}

	// A key that isn't there, though v.txt starts with it: nothing to delete, and no failure (issue 390).
	s3korAWS(t, "rm", "--all-versions", s3uri(awsMain, p+"v"))
	vers.Versions, vers.DeleteMarkers = nil, nil
	awsJSON(t, &vers, "s3api", "list-object-versions", "--bucket", awsMain, "--prefix", key)
	if len(vers.DeleteMarkers) != 1 || len(vers.Versions) != 3 {
		t.Errorf("after rm --all-versions of a key that isn't there: %+v, want v.txt's three versions and marker", vers)
	}

	s3korAWS(t, "rm", "-r", "--all-versions", s3uri(awsMain, p))
	vers.Versions, vers.DeleteMarkers = nil, nil
	awsJSON(t, &vers, "s3api", "list-object-versions", "--bucket", awsMain, "--prefix", p)
	if len(vers.Versions)+len(vers.DeleteMarkers) != 0 {
		t.Errorf("after rm -r --all-versions: %+v, want nothing", vers)
	}
}

func runOK(t *testing.T, res awsResult) awsResult {
	t.Helper()
	if res.code != 0 {
		t.Fatalf("exit %d\nstderr: %s", res.code, res.stderr)
	}
	return res
}

// withoutQuery is err with the query cut from a *url.Error's URL: a presigned URL's query holds its credential,
// security token and signature, and the run logs are public.
func withoutQuery(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		u, _, _ := strings.Cut(ue.URL, "?")
		return &url.Error{Op: ue.Op, URL: u, Err: ue.Err}
	}
	return err
}

// TestAWSFilters: include and exclude, --tar, stdin and stdout, presign and head, on the golden set.
func TestAWSFilters(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	m := manifest(t)
	tree := stagingset.GoldenPrefix + "tree/"

	t.Run("include and exclude", func(t *testing.T) {
		dir := t.TempDir()
		s3korAWS(t, "cp", "-r", "--exclude", "*", "--include", "*.txt", s3uri(awsMain, golden(tree)), dir)
		want := []string{"a.txt", "empty.txt", "nested/b.txt", "nested/deeper/c.txt"}
		if got := awsFiles(t, dir); !slices.Equal(got, want) {
			t.Errorf("files %q, want %q", got, want)
		}
	})
	checkTar := func(t *testing.T, archive string) {
		t.Helper()
		tr := tar.NewReader(strings.NewReader(archive))
		var got []string
		for {
			hdr, err := tr.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if hdr.Typeflag != tar.TypeReg {
				continue
			}
			b, err := io.ReadAll(tr)
			if err != nil {
				t.Fatal(err)
			}
			// Named by its whole key, as a download places it; the manifest is the archive's last entry.
			if hdr.Name == "s3kor-manifest.jsonl" {
				continue
			}
			name, ok := strings.CutPrefix(hdr.Name, golden(tree))
			if !ok {
				t.Errorf("archive entry %q isn't named by its key", hdr.Name)
				continue
			}
			got = append(got, name)
			if sum := bytesSum(b); sum != m[tree+name].SHA256 {
				t.Errorf("%s: SHA-256 %s, want %s", name, sum, m[tree+name].SHA256)
			}
		}
		slices.Sort(got)
		if want := goldenUnder(tree); !slices.Equal(got, want) {
			t.Errorf("archive holds %q, want %q", got, want)
		}
	}
	t.Run("tar to stdout", func(t *testing.T) {
		checkTar(t, s3korAWS(t, "cp", "-r", "--tar", "-", s3uri(awsMain, golden(tree))).stdout)
	})
	t.Run("tar to S3", func(t *testing.T) {
		archive, manifest := s3uri(awsMain, p+"tree.tar"), s3uri(awsMain, p+"tree.jsonl")
		s3korAWS(t, "cp", "-r", "--no-clobber", "--tar", archive, "--tar-manifest", manifest, s3uri(awsMain, golden(tree)))
		data := s3korAWS(t, "cat", archive).stdout
		checkTar(t, data)
		if m := s3korAWS(t, "cat", manifest).stdout; m == "" || !strings.Contains(data, m) {
			t.Errorf("the manifest uploaded (%d bytes) isn't the archive's", len(m))
		}
	})
	// Small, so a set of one: more would cost over 1 GiB of transfer out of AWS a run (--tar-split's least size).
	t.Run("tar to S3, split", func(t *testing.T) {
		args := []string{"cp", "-r", "--tar", s3uri(awsMain, p+"split.tar"), "--tar-split", "1GiB", s3uri(awsMain, golden(tree))}
		for range 2 { // the second marks the first's index incomplete, then replaces it
			s3korAWS(t, args...)
		}
		checkTar(t, s3korAWS(t, "cat", s3uri(awsMain, p+"split-00001.tar")).stdout)
		index := s3korAWS(t, "cat", s3uri(awsMain, p+"split-index.json")).stdout
		if !strings.Contains(index, `"complete": true`) || !strings.Contains(index, `"name": "split-00001.tar"`) {
			t.Errorf("index %s, want a complete one of split-00001.tar", index)
		}
	})
	t.Run("stdin and stdout", func(t *testing.T) {
		body := make([]byte, awsMultiple)
		_, _ = rand.Read(body)
		runOK(t, runS3korAWS(t, body, "cp", "-", s3uri(awsMain, p+"stdin.bin")))
		if sum := objectSum(t, awsMain, p+"stdin.bin"); sum != bytesSum(body) {
			t.Errorf("cp from stdin: SHA-256 %s, want %s", sum, bytesSum(body))
		}
		if out := s3korAWS(t, "cp", s3uri(awsMain, p+"stdin.bin"), "-").stdout; bytesSum([]byte(out)) != bytesSum(body) {
			t.Errorf("cp to stdout: wrong content (%d bytes)", len(out))
		}
	})
	t.Run("presign", func(t *testing.T) {
		o := m[tree+"a.txt"]
		get := strings.TrimSpace(s3korAWS(t, "presign", "--expires-in", "300", s3uri(awsMain, golden(o.Key))).stdout)
		resp, err := http.Get(get)
		if err != nil {
			t.Fatal(withoutQuery(err))
		}
		b, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK || bytesSum(b) != o.SHA256 {
			t.Errorf("GET of the presigned URL: %s, SHA-256 %s, want 200 and %s", resp.Status, bytesSum(b), o.SHA256)
		}
		put := strings.TrimSpace(s3korAWS(t, "presign", "--put", "--expires-in", "300", s3uri(awsMain, p+"presigned.txt")).stdout)
		req, err := http.NewRequest(http.MethodPut, put, strings.NewReader("put\n"))
		if err != nil {
			t.Fatal(withoutQuery(err))
		}
		if resp, err = http.DefaultClient.Do(req); err != nil {
			t.Fatal(withoutQuery(err))
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT to the presigned URL: %s", resp.Status)
		}
		if sum := objectSum(t, awsMain, p+"presigned.txt"); sum != bytesSum([]byte("put\n")) {
			t.Errorf("presigned PUT: SHA-256 %s", sum)
		}
	})
	t.Run("head", func(t *testing.T) {
		o := m[stagingset.GoldenPrefix+"headers/logo.png"]
		var h headOutput
		if err := json.Unmarshal([]byte(s3korAWS(t, "head", s3uri(awsMain, golden(o.Key))).stdout), &h); err != nil {
			t.Fatal(err)
		}
		if h.ContentLength != o.Size || h.ContentType != o.ContentType || h.Metadata["owner"] != "s3kor" ||
			len(h.TagSet) != len(o.Tags) {
			t.Errorf("head: %+v, want the manifest's %+v", h, o)
		}
	})
}

// TestAWSArchived: an archived (DEEP_ARCHIVE) source, which S3 won't read until it's restored
// (https://github.com/sethkor/s3kor/issues/187): each command fails it (exit 1, not hanging), naming S3's
// InvalidObjectState and saying it's archived (DEEP_ARCHIVE, from the error's StorageClass) and to restore it first;
// head still works.
func TestAWSArchived(t *testing.T) {
	needAWS(t)
	src := s3uri(awsStaging, stagingset.ArchiveKey)
	var h struct{ StorageClass string }
	if err := json.Unmarshal([]byte(s3korAWS(t, "head", src).stdout), &h); err != nil || h.StorageClass != "DEEP_ARCHIVE" {
		t.Errorf("head: storage class %q (%v), want DEEP_ARCHIVE", h.StorageClass, err)
	}
	dir := t.TempDir()
	for _, args := range [][]string{
		{"cp", src, filepath.Join(dir, "one")},
		{"cp", "-r", s3uri(awsStaging, "archive/"), filepath.Join(dir, "tree")},
		{"cp", src, s3uri(awsMain, testPrefix(t)+"copy.txt")},
		{"cat", src},
	} {
		res := runS3korAWS(t, nil, args...)
		if res.code != exitFailed || !strings.Contains(res.stderr, "InvalidObjectState") ||
			!strings.Contains(res.stderr, "s3kor: 1 object is archived (DEEP_ARCHIVE)") {
			t.Errorf("s3kor %s: exit %d, want 1, naming InvalidObjectState and that 1 object is archived "+
				"(DEEP_ARCHIVE)\nstderr: %s",
				strings.Join(args, " "), res.code, res.stderr)
		}
	}
	// https://github.com/sethkor/s3kor/issues/221: --skip-archived skips it with a note, exit 0, downloaded or copied
	// in S3.
	for _, args := range [][]string{
		{"cp", "-r", "--skip-archived", s3uri(awsStaging, "archive/"), filepath.Join(dir, "skipped")},
		{"cp", "-r", "--skip-archived", s3uri(awsStaging, "archive/"), s3uri(awsMain, testPrefix(t)+"skipped/")},
	} {
		res := runS3korAWS(t, nil, args...)
		if res.code != exitOK || !strings.Contains(res.stderr, src+": skipped: DEEP_ARCHIVE,") {
			t.Errorf("s3kor %s: exit %d, want 0, with a note that %s was skipped as DEEP_ARCHIVE\nstderr: %s",
				strings.Join(args, " "), res.code, src, res.stderr)
		}
	}
	// restore --dry-run plans it as one to restore, from a listing or a HeadObject, without --days (a dry run needs
	// none, and says a restore would), and --status reports it as not started. Only a dry run and --status, which send
	// HeadObjects alone: the object is read-only to the tests, and a real restore costs money and changes its state.
	for _, args := range [][]string{
		{"--dry-run", "restore", "-v", "-r", s3uri(awsStaging, "archive/")},
		{"--dry-run", "restore", "-v", src},
	} {
		res := runS3korAWS(t, nil, args...)
		if res.code != exitOK || !strings.Contains(res.stdout, "(dryrun) restore: "+src+"\n") ||
			!strings.Contains(res.stdout, "DEEP_ARCHIVE: 1 object") ||
			!strings.Contains(res.stdout, "A restore would refuse: --days is required") {
			t.Errorf("s3kor %s: exit %d, want 0, planning %s as one DEEP_ARCHIVE object to restore that needs "+
				"--days\nstdout: %s\nstderr: %s", strings.Join(args, " "), res.code, src, res.stdout, res.stderr)
		}
	}
	for _, args := range [][]string{
		{"restore", "--status", "-v", "-r", s3uri(awsStaging, "archive/")},
		{"restore", "--status", "-v", src},
	} {
		res := runS3korAWS(t, nil, args...)
		if res.code != exitOK || !strings.Contains(res.stdout, "not started: "+src+"\n") {
			t.Errorf("s3kor %s: exit %d, want 0, %s not started\nstdout: %s\nstderr: %s",
				strings.Join(args, " "), res.code, src, res.stdout, res.stderr)
		}
	}
	res := runS3korAWS(t, nil, "restore", "--status", "--output=json", src)
	if res.code != exitOK || !strings.Contains(res.stdout, `"op":"status","src":"`+src+`"`) ||
		!strings.Contains(res.stdout, `"reason":"not_started"`) || !strings.Contains(res.stdout, `"not_started":1`) {
		t.Errorf("restore --status --output=json: exit %d, want 0, a status record for %s, not_started\nstdout: %s"+
			"\nstderr: %s", res.code, src, res.stdout, res.stderr)
	}
}

// TestAWSBigCopy: a server-side copy of the 5.5 GiB object, which S3's CopyObject (5 GiB at most) can't do in one
// request: it must go in parts (UploadPartCopy). In-Region only, and removed at once, every version.
func TestAWSBigCopy(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	big := manifest(t)[stagingset.BigKey]
	s3korAWS(t, "cp", "--part-size", "512MiB", s3uri(awsStaging, stagingset.BigKey), s3uri(awsMain, p+"big.bin"))
	h := awsHeadObject(t, awsMain, p+"big.bin")
	if h.ContentLength != big.Size || partSuffix(h.ETag) == "" {
		t.Errorf("copy: %d bytes, ETag %s; want %d bytes, in parts", h.ContentLength, h.ETag, big.Size)
	}
	checkFullChecksum(t, h)
	s3korAWS(t, "rm", "-r", "--all-versions", s3uri(awsMain, p))
	var vers struct{ Versions, DeleteMarkers []struct{ Key string } }
	awsJSON(t, &vers, "s3api", "list-object-versions", "--bucket", awsMain, "--prefix", p)
	if len(vers.Versions)+len(vers.DeleteMarkers) != 0 {
		t.Errorf("after rm -r --all-versions: %+v, want nothing", vers)
	}
}

// TestAWSScratch: S3 to S3 cp, sync and mv from main and staging into scratch, under the test's own prefix, and
// sync --delete and --max-delete; then rm of a whole bucket of the run's own, every version, delete marker and
// multipart upload left open on purpose, and rb.
func TestAWSScratch(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	t.Run("cp from main", func(t *testing.T) {
		s3korAWS(t, "cp", "-r", s3uri(awsMain, golden(stagingset.GoldenPrefix)), s3uri(awsScratch, p+"copy/"))
		checkCopies(t, awsScratch, p+"copy/", stagingset.GoldenPrefix)
	})
	t.Run("sync from staging", func(t *testing.T) {
		src := s3uri(awsStaging, stagingset.GoldenPrefix)
		s3korAWS(t, "sync", src, s3uri(awsScratch, p+"sync/"))
		checkCopies(t, awsScratch, p+"sync/", stagingset.GoldenPrefix)
		if s := summary(t, s3korAWS(t, "sync", "--output", "json", src, s3uri(awsScratch, p+"sync/"))); count(s.Objects) != 0 {
			t.Errorf("a repeat sync copied %d objects, want 0", count(s.Objects))
		}
	})
	t.Run("mv within scratch", func(t *testing.T) {
		s3korAWS(t, "mv", "-r", s3uri(awsScratch, p+"copy/tree/"), s3uri(awsScratch, p+"moved/"))
		if left := listKeys(t, awsScratch, p+"copy/tree/"); len(left) != 0 {
			t.Errorf("mv left %q", left)
		}
		checkCopies(t, awsScratch, p+"moved/", stagingset.GoldenPrefix+"tree/")
	})
	t.Run("sync --delete", func(t *testing.T) {
		src, dst := s3uri(awsStaging, stagingset.GoldenPrefix+"tree/"), s3uri(awsScratch, p+"sync/tree/")
		for _, k := range []string{"extra1.txt", "extra2.txt"} {
			runOK(t, runS3korAWS(t, []byte("extra\n"), "cp", "-", dst+k))
		}
		if res := runS3korAWS(t, nil, "sync", "--delete", "--max-delete", "1", src, dst); res.code != 1 {
			t.Errorf("--max-delete 1 with 2 to delete: exit %d, want 1\nstderr: %s", res.code, res.stderr)
		}
		if got := listKeys(t, awsScratch, p+"sync/tree/"); !slices.Contains(got, "extra1.txt") {
			t.Errorf("--max-delete deleted anyway: %q", got)
		}
		s3korAWS(t, "sync", "--delete", src, dst)
		if got, want := listKeys(t, awsScratch, p+"sync/tree/"), goldenUnder(stagingset.GoldenPrefix+"tree/"); !slices.Equal(got, want) {
			t.Errorf("after sync --delete: %q, want %q", got, want)
		}
	})
	// In a bucket of the run's own, never a shared one, which another run may be using.
	t.Run("rm a whole bucket", func(t *testing.T) {
		bucket := s3uri(awsMbAll, "")
		s3korAWS(t, "mb", bucket)
		awsCLI(t, "s3api", "put-bucket-versioning", "--bucket", awsMbAll,
			"--versioning-configuration", "Status=Enabled")
		s3korAWS(t, "cp", "-r", s3uri(awsScratch, p+"sync/"), bucket+"sync/")
		// An older version and a delete marker. Versioning just enabled can take a while to take effect, so write
		// again until a key has two versions.
		var vers struct{ Versions, DeleteMarkers []struct{ Key string } }
		for try := 0; ; try++ {
			runOK(t, runS3korAWS(t, []byte(fmt.Sprintf("version %d\n", try)), "cp", "-", bucket+"versions.txt"))
			vers.Versions = nil
			awsJSON(t, &vers, "s3api", "list-object-versions", "--bucket", awsMbAll, "--prefix", "versions.txt")
			if len(vers.Versions) >= 2 {
				break
			}
			if try == 30 {
				t.Fatalf("versioning not in effect after %d writes: %d versions of versions.txt", try+1, len(vers.Versions))
			}
			time.Sleep(4 * time.Second)
		}
		awsCLI(t, "s3api", "delete-object", "--bucket", awsMbAll, "--key", "versions.txt")
		for _, k := range []string{"open/one.bin", "open/two.bin"} {
			awsCLI(t, "s3api", "create-multipart-upload", "--bucket", awsMbAll, "--key", k)
		}
		s3korAWS(t, "rm", "-r", "--all-versions", "--multi-part", bucket)
		vers.Versions, vers.DeleteMarkers = nil, nil
		awsJSON(t, &vers, "s3api", "list-object-versions", "--bucket", awsMbAll)
		var uploads struct{ Uploads []struct{ Key string } }
		awsJSON(t, &uploads, "s3api", "list-multipart-uploads", "--bucket", awsMbAll)
		if len(vers.Versions)+len(vers.DeleteMarkers)+len(uploads.Uploads) != 0 {
			t.Fatalf("left %d versions, %d delete markers and %d uploads", len(vers.Versions), len(vers.DeleteMarkers),
				len(uploads.Uploads))
		}
		s3korAWS(t, "rb", bucket) // without --force: fails unless the bucket is empty
	})
}

// TestAWSRequestPayer: --request-payer requester accepted by every command, on the Requester Pays bucket. The
// account owns the bucket, so S3 doesn't enforce it here; this shows each request carries it without S3 refusing.
func TestAWSRequestPayer(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	rp := []string{"--request-payer", "requester"}
	dir := awsLocalTree(t)
	down := t.TempDir()
	for _, args := range [][]string{
		{"cp", "-r", dir, s3uri(awsPayer, p+"cp/")},
		{"sync", dir, s3uri(awsPayer, p+"sync/")},
		{"cp", "-r", s3uri(awsPayer, p+"cp/"), down},
		{"cp", "-r", s3uri(awsPayer, p+"cp/"), s3uri(awsPayer, p+"copy/")},
		{"mv", "-r", s3uri(awsPayer, p+"copy/"), s3uri(awsPayer, p+"moved/")},
		{"ls", s3uri(awsPayer, p)},
		{"du", s3uri(awsPayer, p)},
		{"head", s3uri(awsPayer, p+"cp/a.txt")},
		{"cat", s3uri(awsPayer, p+"cp/a.txt")},
		{"rm", "-r", s3uri(awsPayer, p)},
	} {
		s3korAWS(t, append(slices.Clone(rp), args...)...)
	}
	checkDir(t, down, stagingset.GoldenPrefix+"tree/")
	if left := listKeys(t, awsPayer, p); len(left) != 0 {
		t.Errorf("rm -r left %q", left)
	}
}

// TestAWSRegions: --detect-region on a bucket in another Region, a copy across Regions, and mb and rb there.
func TestAWSRegions(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	o := manifest(t)[stagingset.GoldenPrefix+"tree/nested/b.txt"]
	t.Run("detect-region", func(t *testing.T) {
		file := filepath.Join(awsLocalTree(t), "a.txt")
		s3korAWS(t, "--detect-region", "cp", file, s3uri(awsXReg, p+"up/a.txt"))
		if out := s3korAWS(t, "--detect-region", "ls", s3uri(awsXReg, p+"up/")).stdout; !strings.Contains(out, "a.txt") {
			t.Errorf("ls --detect-region: no a.txt in\n%s", out)
		}
	})
	// With no Region set anywhere, the bucket's own is looked up, from us-east-1: main's is another.
	t.Run("no Region set", func(t *testing.T) {
		if out := s3korAWS(t, "--region", "", "ls", s3uri(awsMain, golden(o.Key))).stdout; !strings.Contains(out, "b.txt") {
			t.Errorf("ls with no Region set: no b.txt in\n%s", out)
		}
	})
	// ls with no argument gives each bucket's Region, which S3 sends only when asked for pages.
	t.Run("ls of the buckets", func(t *testing.T) {
		records := map[string]jsonRecord{}
		for line := range strings.Lines(s3korAWS(t, "--output", "json", "ls").stdout) {
			var rec jsonRecord
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("not JSON: %v", err) // not the line: the log is public, and it may name a bucket not the tests'
			}
			if rec.Op == "bucket" {
				records[rec.Bucket] = rec
			}
		}
		for bucket, region := range map[string]string{awsMain: awsRegion, awsXReg: awsXRegion} {
			if rec := records[bucket]; rec.Region != region || rec.Created == "" {
				t.Errorf("bucket %s: record %+v, want Region %s and a creation date", bucket, rec, region)
			}
		}
	})
	t.Run("copy across Regions", func(t *testing.T) {
		s3korAWS(t, "--detect-region", "cp", s3uri(awsMain, golden(o.Key)), s3uri(awsXReg, p+"copy/b.txt"))
		if sum := objectSum(t, awsXReg, p+"copy/b.txt", "--region", awsXRegion); sum != o.SHA256 {
			t.Errorf("SHA-256 %s, want %s", sum, o.SHA256)
		}
	})
	// sync lists and compares the destination in its own Region; mv heads the copy there and deletes the source in
	// the source's (sethkor/s3kor#196).
	t.Run("sync and mv across Regions", func(t *testing.T) {
		tree := stagingset.GoldenPrefix + "tree/"
		src, dst := s3uri(awsMain, golden(tree)), s3uri(awsXReg, p+"sync/")
		s3korAWS(t, "--detect-region", "sync", src, dst)
		want := goldenUnder(tree)
		if got := listKeys(t, awsXReg, p+"sync/", "--region", awsXRegion); !slices.Equal(got, want) {
			t.Fatalf("sync: keys %q, want %q", got, want)
		}
		if s := summary(t, s3korAWS(t, "--detect-region", "sync", "--output", "json", src, dst)); count(s.Objects) != 0 {
			t.Errorf("a repeat sync across Regions copied %d objects, want 0", count(s.Objects))
		}
		s3korAWS(t, "--detect-region", "mv", "-r", dst, s3uri(awsMain, p+"back/"))
		if left := listKeys(t, awsXReg, p+"sync/", "--region", awsXRegion); len(left) != 0 {
			t.Errorf("mv left %q in the source", left)
		}
		checkCopies(t, awsMain, p+"back/", tree)
	})
	t.Run("mb and rb", func(t *testing.T) {
		bucket := s3uri(awsMbName, "")
		s3korAWS(t, "--region", awsXRegion, "mb", bucket)
		var loc struct{ LocationConstraint *string }
		awsJSON(t, &loc, "s3api", "get-bucket-location", "--region", awsXRegion, "--bucket", awsMbName)
		if loc.LocationConstraint != nil && *loc.LocationConstraint != "" {
			t.Errorf("mb --region us-east-1 made the bucket in %s", *loc.LocationConstraint)
		}
		runOK(t, runS3korAWS(t, []byte("x\n"), "--region", awsXRegion, "cp", "-", bucket+"x.txt"))
		if res := runS3korAWS(t, nil, "--region", awsXRegion, "rb", bucket); res.code == 0 {
			t.Errorf("rb of a bucket that isn't empty succeeded")
		}
		s3korAWS(t, "--region", awsXRegion, "rb", "--force", bucket)
		var last error
		for range 10 { // a deleted bucket can take a moment to stop answering
			_, last = awsOut(nil, "s3api", "head-bucket", "--region", awsXRegion, "--bucket", awsMbName)
			if code := awsErrorCode(last); code == "404" || code == "NoSuchBucket" {
				return // gone: only a not-found answer counts, not a 403 or a network error
			}
			time.Sleep(2 * time.Second)
		}
		if last != nil {
			t.Errorf("rb --force: the bucket still answers HeadBucket with an error other than not found: %v", last)
		} else {
			t.Errorf("rb --force left the bucket")
		}
	})
}
