package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// transferSizeFlagNames is transferSizeFlagsFor's flags, for TestFlagsUnchanged.
var transferSizeFlagNames = []string{"part-size  ", "multipart-threshold  "}

const mib = 1 << 20

func TestParseSize(t *testing.T) {
	for _, tt := range []struct {
		in   string
		want int64
	}{
		{"8388608", 8 * mib},
		{"64MB", 64 * mib},
		{"64mib", 64 * mib},
		{"64 MiB", 64 * mib},
		{"1GB", 1 << 30},
		{"5G", 5 << 30},
		{"512KB", 512 << 10},
		{"100b", 100},
	} {
		got, err := parseSize(tt.in)
		if err != nil || got != tt.want {
			t.Errorf("parseSize(%q) = %d, %v; want %d", tt.in, got, err, tt.want)
		}
	}
	for _, bad := range []string{"", "MB", "-5MB", "1.5GB", "5XB", "99999999999TB"} {
		if got, err := parseSize(bad); err == nil {
			t.Errorf("parseSize(%q) = %d, want an error", bad, got)
		}
	}
}

func TestTransferSizesValidate(t *testing.T) {
	for _, ok := range []transferSizes{{}, {part: 5 * mib}, {part: 5 << 30}, {part: 64 * mib, threshold: 1}, {threshold: 5 << 30}} {
		if err := ok.validate(); err != nil {
			t.Errorf("%+v: %v", ok, err)
		}
	}
	for _, bad := range []transferSizes{{part: 5*mib - 1}, {part: 5<<30 + 1}, {threshold: 5<<30 + 1}, {threshold: -1}} {
		if err := bad.validate(); err == nil {
			t.Errorf("%+v: no error", bad)
		}
	}
}

// The defaults are what s3kor had before --part-size: 5 MiB parts, over 5 MiB in parts, 28 large uploads, 200
// download parts.
func TestTransferSizesDefaults(t *testing.T) {
	var s transferSizes
	if s.partSize() != transferPartSize || s.multipartThreshold() != transferPartSize {
		t.Errorf("part %d, threshold %d; want %d", s.partSize(), s.multipartThreshold(), transferPartSize)
	}
	if got := s.largeUploadsFor(256); got != 28 {
		t.Errorf("largeUploadsFor(256) = %d, want 28", got)
	}
	if got := s.downloadPartsFor(256); got != maxDownloadParts {
		t.Errorf("downloadPartsFor(256) = %d, want %d", got, maxDownloadParts)
	}
}

// Larger parts keep the memory budgets: fewer large uploads and download parts at once.
func TestTransferSizesBudgets(t *testing.T) {
	s := transferSizes{part: 64 * mib, threshold: 64 * mib}
	if !s.isLargeUpload(64*mib+1) || s.isLargeUpload(64*mib) {
		t.Error("the threshold is 64 MiB: over it goes in parts")
	}
	if !s.isLargeDownload(aws.Int64(64*mib+1)) || s.isLargeDownload(aws.Int64(64*mib)) || !s.isLargeDownload(nil) {
		t.Error("a download over the threshold, or of unknown size, goes in parts")
	}
	// Two uploads of 64 MiB parts hold about 900 MiB, the budget 28 of 5 MiB parts had.
	if got := s.largeUploadsFor(256); got != 2 {
		t.Errorf("largeUploadsFor(256) = %d, want 2", got)
	}
	if got := s.largeUploadsFor(1); got != 1 {
		t.Errorf("largeUploadsFor(1) = %d, want 1", got)
	}
	if got := (transferSizes{part: 5 << 30}).largeUploadsFor(256); got != 1 {
		t.Errorf("5 GiB parts: largeUploadsFor(256) = %d, want 1", got)
	}
	// Download write buffers stop at 8 MiB, so 125 parts of 64 MiB hold what 200 of 5 MiB did.
	if got := s.downloadPartsFor(256); got != 125 {
		t.Errorf("downloadPartsFor(256) = %d, want 125", got)
	}
	if got := s.downloadPartSlots(100 * mib); got != 2 {
		t.Errorf("downloadPartSlots(100 MiB) = %d, want 2", got)
	}
	// A file sent whole that is larger than the small-upload budget takes all of it, rather than waiting forever.
	big := transferSizes{threshold: 1 << 30}
	if got := big.smallUploadSlots(1 << 30); got != smallUploadSlotsTotal {
		t.Errorf("smallUploadSlots(1 GiB) = %d, want %d", got, smallUploadSlotsTotal)
	}
	if !big.covers(600*mib, 1<<30) {
		t.Error("a 600 MiB reservation, all the slots, covers a file grown to 1 GiB")
	}
	if got := s.remotePartSize(100 * mib); got != 64*mib {
		t.Errorf("remotePartSize(100 MiB) = %d, want 64 MiB", got)
	}
}

func TestSizeFlags(t *testing.T) {
	// The values given on these command lines, and the string flag kingpin sets to its default on every parse
	// (--storage-class), cp's and sync's, so no later test sees them. Bools reset to false are harmless.
	cpPart, cpThresh, tarPath, recursive, source, dest := *cpPartSize, *cpThreshold, *cpTar, *cpRecursive, *cpSource, *cpDestination
	syPart, sySource, syDest := *syncPartSize, *syncSource, *syncDestination
	cpC, syC := *cpStorageClass, *syncStorageClass
	t.Cleanup(func() {
		*cpPartSize, *cpThreshold, *cpTar, *cpRecursive, *cpSource, *cpDestination = cpPart, cpThresh, tarPath, recursive, source, dest
		*syncPartSize, *syncSource, *syncDestination = syPart, sySource, syDest
		*cpStorageClass, *syncStorageClass = cpC, syC
	})
	if _, err := app.Parse([]string{"cp", "a", "s3://b", "--part-size", "64MiB", "--multipart-threshold", "1GB"}); err != nil {
		t.Fatal(err)
	}
	if *cpPartSize != 64*mib || *cpThreshold != 1<<30 {
		t.Errorf("--part-size %d, --multipart-threshold %d", *cpPartSize, *cpThreshold)
	}
	for _, bad := range []string{"lots", "0"} {
		if _, err := app.Parse([]string{"sync", "a", "s3://b", "--part-size", bad}); err == nil {
			t.Errorf("--part-size %s: no error", bad)
		}
	}
	if _, err := app.Parse([]string{"cp", "-r", "s3://b", "--tar", "a.tar", "--part-size", "8MiB"}); err == nil ||
		!strings.Contains(err.Error(), "--tar keeps") {
		t.Errorf("--tar with --part-size: %v", err)
	}
	if _, err := app.Parse([]string{"cp", "a", "s3://b", "--request-payer", "someone"}); err == nil {
		t.Error("--request-payer someone: no error")
	}
}

// A part size outside S3's limits is refused before anything is touched.
func TestNewBucketCopierRefusesPartSize(t *testing.T) {
	_, err := NewBucketCopier(false, t.TempDir(), "s3://b/", 1, nil, nil, transfermanager.UploadObjectInput{}, "", true, false,
		withTransferSizes(transferSizes{part: mib}))
	if err == nil || !strings.Contains(err.Error(), "--part-size") {
		t.Errorf("err %v, want --part-size's", err)
	}
}

// headers is a test S3 server that answers 200 to everything and keeps each request's headers.
type headers struct {
	mu  sync.Mutex
	got []http.Header
}

func (h *headers) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	h.got = append(h.got, r.Header.Clone())
	h.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

// sessionFor is a session whose clients send to url, loaded with the --no-verify-ssl and --no-sign-request options.
func sessionFor(t *testing.T, url string, noVerifySSL, noSign, payer bool) *awsSession {
	t.Helper()
	var lo config.LoadOptions
	for _, opt := range accessLoadOptions(noVerifySSL, noSign) {
		if err := opt(&lo); err != nil {
			t.Fatal(err)
		}
	}
	cfg := aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("AKID", "SECRET", ""),
		HTTPClient:  awshttp.NewBuildableClient(),
	}
	if lo.Credentials != nil {
		cfg.Credentials = lo.Credentials
	}
	if lo.HTTPClient != nil {
		cfg.HTTPClient = lo.HTTPClient
	}
	return &awsSession{cfg: cfg, endpoint: aws.String(url), requestPayer: payer, insecure: noVerifySSL}
}

func headBucket(sess *awsSession) error {
	_, err := sess.s3Client(func(o *s3.Options) { o.RetryMaxAttempts = 1 }).
		HeadBucket(context.Background(), &s3.HeadBucketInput{Bucket: aws.String("b")})
	return err
}

func TestRequestPayerAndNoSign(t *testing.T) {
	h := &headers{}
	server := httptest.NewServer(h)
	defer server.Close()

	if err := headBucket(sessionFor(t, server.URL, false, false, false)); err != nil {
		t.Fatal(err)
	}
	if err := headBucket(sessionFor(t, server.URL, false, true, true)); err != nil {
		t.Fatal(err)
	}
	plain, flagged := h.got[0], h.got[1]
	if plain.Get(requestPayerHeader) != "" || plain.Get("Authorization") == "" {
		t.Errorf("without the flags: request payer %q, authorization %q; want none and a signature",
			plain.Get(requestPayerHeader), plain.Get("Authorization"))
	}
	if flagged.Get(requestPayerHeader) != "requester" {
		t.Errorf("--request-payer: header %q, want requester", flagged.Get(requestPayerHeader))
	}
	if flagged.Get("Authorization") != "" {
		t.Errorf("--no-sign-request: signed (%q)", flagged.Get("Authorization"))
	}
}

func TestNoVerifySSL(t *testing.T) {
	server := httptest.NewTLSServer(&headers{}) // a certificate no client trusts
	defer server.Close()

	if err := headBucket(sessionFor(t, server.URL, false, false, false)); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Errorf("without --no-verify-ssl: %v, want the untrusted certificate refused", err)
	}
	if err := headBucket(sessionFor(t, server.URL, true, false, false)); err != nil {
		t.Errorf("--no-verify-ssl: %v", err)
	}
}

// getAwsSession's own path, config.LoadDefaultConfig with the command line's flags, takes --no-verify-ssl: a command's
// session trusts an endpoint's self-signed certificate with the flag, and refuses it without.
func TestGetAwsSessionNoVerifySSL(t *testing.T) {
	server := httptest.NewTLSServer(&headers{}) // a certificate no client trusts
	defer server.Close()
	destProfileEnvWith(t, "") // no config or credentials of the developer's reach the test
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_USE_FIPS_ENDPOINT", "") // either refuses a custom endpoint
	t.Setenv("AWS_USE_DUALSTACK_ENDPOINT", "")
	t.Setenv("AWS_CA_BUNDLE", "")
	endpoint, region, profile, noVerify := *pCustomEndpointURL, *pRegion, *pProfile, *pNoVerifySSL
	defer func() { *pCustomEndpointURL, *pRegion, *pProfile, *pNoVerifySSL = endpoint, region, profile, noVerify }()
	*pCustomEndpointURL, *pRegion, *pProfile = server.URL, "us-east-1", ""

	for _, flag := range []bool{false, true} {
		*pNoVerifySSL = flag
		sess, err := getAwsSession(silentReporter{})
		if err != nil {
			t.Fatalf("--no-verify-ssl %v: %v", flag, err)
		}
		err = headBucket(sess)
		if flag && err != nil {
			t.Errorf("--no-verify-ssl: %v", err)
		}
		if !flag && (err == nil || !strings.Contains(err.Error(), "certificate")) {
			t.Errorf("without --no-verify-ssl: %v, want the untrusted certificate refused", err)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/389: with --custom-endpoint-url, --region comes first, then AWS_REGION, then the
// profile's region, as without it, and customEndpointRegion only when there is none.
func TestCustomEndpointSigningRegion(t *testing.T) {
	const endpoint = "http://127.0.0.1:8333"
	savedEndpoint, savedRegion, savedProfile := *pCustomEndpointURL, *pRegion, *pProfile
	t.Cleanup(func() { *pCustomEndpointURL, *pRegion, *pProfile = savedEndpoint, savedRegion, savedProfile })
	for _, tt := range []struct{ name, flag, env, profileConfig, want string }{
		{"--region", "eu-west-1", "eu-central-1", "region = us-west-2\n", "eu-west-1"},
		{"AWS_REGION", "", "eu-central-1", "region = us-west-2\n", "eu-central-1"},
		{"the profile's region", "", "", "region = us-west-2\n", "us-west-2"},
		{"none", "", "", "", customEndpointRegion},
	} {
		t.Run(tt.name, func(t *testing.T) {
			destProfileEnvWith(t, tt.profileConfig)
			t.Setenv("AWS_REGION", tt.env)
			*pCustomEndpointURL, *pRegion, *pProfile = endpoint, tt.flag, "other"
			rec := &recordingReporter{}
			sess, err := getAwsSession(rec)
			if err != nil {
				t.Fatal(err)
			}
			if want := "using custom endpoint [" + endpoint + "] on region [" + tt.want + "]"; !slices.Contains(rec.notes, want) {
				t.Errorf("notes %q, want %q", rec.notes, want)
			}
			opts := sess.s3Client().Options()
			if got := aws.ToString(opts.BaseEndpoint); got != endpoint {
				t.Errorf("endpoint %q, want %q", got, endpoint)
			}
			if opts.Region != tt.want {
				t.Errorf("signs for region %q, want %q", opts.Region, tt.want)
			}
		})
	}
}

// maxDownloadWriteBuffer copies feature/s3/transfermanager's maxWriteSize, which isn't exported, so the download
// memory bounds hold only for the version it was read from. This fails when go.mod moves to another version or
// replaces it: read maxWriteSize in the new one, update maxDownloadWriteBuffer if it changed, then this test.
func TestTransferManagerWriteBufferVersion(t *testing.T) {
	const module, checked = "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager", "v0.6.9"
	mod, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	// Compare the version exactly: a substring match would pass v0.6.90 or v0.6.9-something.
	required := false
	for _, line := range strings.Split(string(mod), "\n") {
		f := strings.Fields(strings.TrimPrefix(strings.TrimSpace(line), "require "))
		if len(f) >= 2 && f[0] == module && f[1] == checked {
			required = true
		}
	}
	if !required {
		t.Errorf("go.mod no longer requires %s %s: check that version's maxWriteSize against maxDownloadWriteBuffer "+
			"(%d), then update this test", module, checked, maxDownloadWriteBuffer)
	}
	for _, line := range strings.Split(string(mod), "\n") {
		if strings.Contains(line, "feature/s3/transfermanager") && strings.Contains(line, "=>") {
			t.Errorf("go.mod replaces transfermanager (%s): check its maxWriteSize against maxDownloadWriteBuffer",
				strings.TrimSpace(line))
		}
	}
}

// --dest-profile's session keeps --request-payer and --no-verify-ssl, but signs with its own credentials.
func TestDestinationSessionAccessFlags(t *testing.T) {
	h := &headers{}
	server := httptest.NewTLSServer(h)
	defer server.Close()
	destProfileEnvWith(t, "region = us-east-1\nendpoint_url = "+server.URL+"\n")

	dest, err := destinationSession(sessionFor(t, server.URL, true, true, true), "other", false, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := headBucket(dest); err != nil {
		t.Fatalf("the --dest-profile session didn't take --no-verify-ssl: %v", err)
	}
	if got := h.got[0]; got.Get(requestPayerHeader) != "requester" || got.Get("Authorization") == "" {
		t.Errorf("request payer %q, authorization %q; want requester and a signature",
			got.Get(requestPayerHeader), got.Get("Authorization"))
	}
}
