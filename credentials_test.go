package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/ssocreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// expiringS3 is an HTTP client for offlineSessionWith standing in for S3 once credentials expire: it takes the first
// allowed writes, then answers ExpiredToken to every request signed with any key but NEWKEY. Listings give objects, of
// size bytes each, and always succeed. sent counts the requests by what they do: "put", "part", "abort", "get", and
// "put <key>", "part <key> <n>".
type expiringS3 struct {
	allowed int
	objects int
	size    int64

	mu     sync.Mutex
	writes int
	sent   map[string]int
}

func (f *expiringS3) Do(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
	}
	key := strings.TrimPrefix(r.URL.Path, "/")
	q := r.URL.Query()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sent == nil {
		f.sent = map[string]int{}
	}
	what, write := "", true
	switch {
	case r.Method == http.MethodGet && key == "":
		var list strings.Builder
		for i := range f.objects {
			fmt.Fprintf(&list, "<Contents><Key>o%04d</Key><Size>%d</Size><ETag>&quot;e&quot;</ETag></Contents>", i, f.size)
		}
		return okResponse(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` + list.String() + `</ListBucketResult>`), nil
	case r.Method == http.MethodGet:
		what, write = "get", false
	case r.Method == http.MethodPost && q.Has("uploads"):
		what, write = "create", false
	case r.Method == http.MethodPut && q.Has("partNumber"):
		what = "part"
		f.sent["part "+key+" "+q.Get("partNumber")]++
	case r.Method == http.MethodPut:
		what = "put"
		f.sent["put "+key]++
	case r.Method == http.MethodDelete:
		what = "abort"
	default:
		what, write = "other", false
	}
	f.sent[what]++
	if write {
		f.writes++
		if f.writes > f.allowed && !strings.Contains(r.Header.Get("Authorization"), "Credential=NEWKEY/") {
			return &http.Response{StatusCode: http.StatusBadRequest, Header: http.Header{"Content-Type": {"application/xml"}},
				Body: io.NopCloser(strings.NewReader(`<Error><Code>ExpiredToken</Code>` +
					`<Message>The provided token has expired.</Message></Error>`))}, nil
		}
	}
	resp := okResponse("")
	switch what {
	case "create":
		resp = okResponse(`<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>`)
	case "get":
		var first, last int64
		if n, _ := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &first, &last); n != 2 {
			last = f.size - 1
		}
		resp = okResponse(strings.Repeat("x", int(last-first+1)))
		resp.ContentLength = last - first + 1
		resp.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, f.size))
	}
	resp.Header.Set("ETag", `"e"`)
	return resp, nil
}

// count is how many requests did what.
func (f *expiringS3) count(what string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sent[what]
}

// expiringSession is a session with s3kor's own retries and tracked credentials from provider, as getAwsSession makes.
func expiringSession(t *testing.T, server aws.HTTPClient, provider aws.CredentialsProvider, flag, profile string) *awsSession {
	t.Helper()
	sess := offlineSessionWith(t, server)
	sess.cfg.RetryMaxAttempts = 0
	sess.cfg.Retryer = newRetryer
	sess.cfg.Credentials = aws.NewCredentialsCache(provider)
	trackCredentials(&sess.cfg, flag, profile)
	return sess
}

// sessionKeys are temporary credentials that nothing renews, from sources.
func sessionKeys(sources ...aws.CredentialSource) aws.CredentialsProvider {
	return credentials.StaticCredentialsProvider{
		Value:  aws.Credentials{AccessKeyID: "OLDKEY", SecretAccessKey: "SECRET", SessionToken: "TOKEN"},
		Source: sources,
	}
}

// Once the credentials expire, cp -r and sync of many files end soon: no file's upload is retried, the files not
// started by then aren't sent at all, every one counts as failed, and stderr has one error and what to do, not a line
// for each (https://github.com/sethkor/s3kor/issues/306).
func TestExpiredCredentialsStopCopies(t *testing.T) {
	const files, allowed, threads = 200, 20, 4
	content := map[string]string{}
	for i := range files {
		content[fmt.Sprintf("d/f%03d", i)] = "x"
	}
	for name, start := range map[string]func(sess *awsSession, src string) (func() error, error){
		"cp -r": func(sess *awsSession, src string) (func() error, error) {
			cp, err := NewBucketCopier(false, src, "s3://bucket/p", threads, nil, sess, uploadTemplate(), "", true, false)
			if err != nil {
				return nil, err
			}
			return cp.copy, nil
		},
		"sync": func(sess *awsSession, src string) (func() error, error) {
			sy, err := NewSync(false, src, "s3://bucket/p", threads, nil, sess, uploadTemplate(), "", false)
			if err != nil {
				return nil, err
			}
			return sy.sync, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			src := filepath.Join(t.TempDir(), "src")
			writeFiles(t, src, content)
			server := &expiringS3{allowed: allowed}
			run, err := start(expiringSession(t, server, sessionKeys(aws.CredentialSourceSSO), "--profile", "work"), src)
			if err != nil {
				t.Fatal(err)
			}
			waitOrFail(t, func() { err = run() })
			if n := failureCount(err); n != files-allowed {
				t.Errorf("%d failed, want %d", n, files-allowed)
			}
			// One refusal for each upload under way at the time.
			if n := server.count("put"); n > allowed+threads {
				t.Errorf("%d PutObject requests, want at most %d", n, allowed+threads)
			}
			for key := range content {
				if n := server.count("put p/" + key); n > 1 {
					t.Errorf("%s was sent %d times, want no retry", key, n)
				}
			}
			var out strings.Builder
			if code := reportError(&out, err, false); code != exitFailed {
				t.Errorf("exit %d, want %d", code, exitFailed)
			}
			if n := strings.Count(out.String(), "\n"); n != 4 {
				t.Errorf("%d lines on stderr, want 4:\n%s", n, out.String())
			}
			for _, want := range []string{
				"179 more failed as the credentials of --profile work have expired\n",
				"s3kor: 180 failed\n",
				"s3kor: the credentials of --profile work have expired: sign in again with aws sso login --profile work, then run this again\n",
			} {
				if !strings.Contains(out.String(), want) {
					t.Errorf("stderr has no %q:\n%s", want, out.String())
				}
			}
		})
	}
}

// renewed gives OLDKEY, then NEWKEY, as a role's provider does.
type renewed struct{ calls int }

func (r *renewed) Retrieve(context.Context) (aws.Credentials, error) {
	r.calls++
	key := "OLDKEY"
	if r.calls > 1 {
		key = "NEWKEY"
	}
	return aws.Credentials{AccessKeyID: key, SecretAccessKey: "SECRET", SessionToken: key}, nil
}
func (r *renewed) UsesRefreshLifecycle() bool { return true }

// Where the SDK can get new credentials, the request refused with the old ones is sent again with those, and succeeds.
func TestExpiredCredentialsRenewed(t *testing.T) {
	server := &expiringS3{}
	svc := expiringSession(t, server, &renewed{}, "", "").s3Client()
	for range 2 {
		if _, err := svc.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: aws.String("k")}); err != nil {
			t.Fatal(err)
		}
	}
	if n := server.count("put"); n != 3 {
		t.Errorf("%d requests, want 3: one refused, sent again, and the second", n)
	}
	if err := expiredFor(svc); err != nil {
		t.Errorf("expiredFor: %v, want nil", err)
	}
}

// Credentials that renew themselves keep the SDK's retries: the new ones may only be late.
func TestExpiredCredentialsKeepRetriesForRoles(t *testing.T) {
	ctx := context.Background()
	canExpire := credentials.StaticCredentialsProvider{Value: aws.Credentials{AccessKeyID: "K", SecretAccessKey: "S",
		CanExpire: true}, Source: []aws.CredentialSource{aws.CredentialSourceProcess}}
	for name, c := range map[string]struct {
		provider aws.CredentialsProvider
		stop     bool
	}{
		"instance role":               {sessionKeys(aws.CredentialSourceIMDS), false},
		"role assumed from one":       {sessionKeys(aws.CredentialSourceIMDS, aws.CredentialSourceSTSAssumeRole), false},
		"container role":              {sessionKeys(aws.CredentialSourceHTTP), false},
		"process with an expiry":      {canExpire, false},
		"process without one":         {sessionKeys(aws.CredentialSourceProcess), true},
		"environment":                 {sessionKeys(aws.CredentialSourceEnvVars), true},
		"SSO":                         {sessionKeys(aws.CredentialSourceSSO), true},
		"role assumed from a profile": {sessionKeys(aws.CredentialSourceProfileSourceProfile, aws.CredentialSourceProfile), true},
	} {
		cfg := aws.Config{Credentials: c.provider}
		trackCredentials(&cfg, "--profile", "p")
		tracked := cfg.Credentials.(*trackedCredentials)
		creds, err := tracked.Retrieve(ctx)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		tracked.InvalidateCredentials(creds)
		if _, err := tracked.Retrieve(ctx); errors.As(err, new(*expiredCredentials)) != c.stop {
			t.Errorf("%s: error %v once refused, want expired: %t", name, err, c.stop)
		}
	}
}

// failing gives credentials until err is set.
type failing struct{ err error }

func (f *failing) Retrieve(context.Context) (aws.Credentials, error) {
	return aws.Credentials{AccessKeyID: "K", SecretAccessKey: "S"}, f.err
}

// The SDK's failure to get new credentials says they expired only where they had worked, or the SSO sign-in has ended;
// an interrupt's error is its own.
func TestExpiredCredentialsRefreshFails(t *testing.T) {
	expired := func(err error) bool { return errors.As(err, new(*expiredCredentials)) }
	track := func(p aws.CredentialsProvider) aws.CredentialsProvider {
		cfg := aws.Config{Credentials: p}
		trackCredentials(&cfg, "", "")
		return cfg.Credentials
	}
	ctx := context.Background()
	none := errors.New("no credentials found")
	if _, err := track(&failing{none}).Retrieve(ctx); expired(err) || !errors.Is(err, none) {
		t.Errorf("credentials that never worked: %v, want the SDK's error alone", err)
	}
	if _, err := track(&failing{&ssocreds.InvalidTokenError{}}).Retrieve(ctx); !expired(err) {
		t.Errorf("an SSO sign-in that has ended: %v, want expired", err)
	}
	f := &failing{}
	c := track(f)
	if _, err := c.Retrieve(ctx); err != nil {
		t.Fatal(err)
	}
	f.err = none
	if _, err := c.Retrieve(ctx); !expired(err) || !errors.Is(err, none) {
		t.Errorf("credentials that had worked: %v, want expired, with the SDK's error", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.Retrieve(cancelled); expired(err) {
		t.Errorf("interrupted: %v, want the SDK's error alone", err)
	}
	f.err = nil
	if _, err := c.Retrieve(ctx); err != nil {
		t.Errorf("credentials that work again: %v", err)
	}

	cfg := aws.Config{Credentials: aws.AnonymousCredentials{}}
	trackCredentials(&cfg, "", "")
	if _, ok := cfg.Credentials.(*trackedCredentials); ok {
		t.Error("anonymous credentials are tracked: the SDK wouldn't know them")
	}
}

// remoteDest gives cp a destination session of its own, as NewBucketCopier does for a --dest-profile, whose session it
// would load from the config files.
func remoteDest(cp *BucketCopier, sess *awsSession) {
	cp.serverSide = false
	cp.destSvc = sess.s3Client()
	cp.destFlags = sess.rerunFlags(cp.destSvc)
	cp.uploadManager = newTransferManager(cp.destSvc, cp.sizes, cp.putOptions)
}

// A multipart upload whose abort fails too gives the command that aborts it, from a file, a --dest-profile copy, and
// stdin.
func TestExpiredCredentialsLeftoverUpload(t *testing.T) {
	const want = "s3kor rm --multi-part-only --upload-id upload-1 --profile 'my work' --region us-east-1 "
	big := strings.Repeat("x", 6<<20)
	check := func(t *testing.T, server *expiringS3, err error, key string) {
		t.Helper()
		uri := "s3://bucket/" + key
		var out strings.Builder
		reportError(&out, err, false)
		if n := strings.Count(out.String(), want+uri+"\n"); n != 1 {
			t.Errorf("the command %q is there %d times, want once:\n%s", want+uri, n, out.String())
		}
		if a, b := server.count("part "+key+" 1"), server.count("part "+key+" 2"); a > 1 || b > 1 {
			t.Errorf("parts 1 and 2 were sent %d and %d times, want no retry", a, b)
		}
	}
	t.Run("file", func(t *testing.T) {
		src := t.TempDir()
		writeFiles(t, src, map[string]string{"big": big})
		server := &expiringS3{allowed: 1}
		cp, err := NewBucketCopier(false, src, "s3://bucket/p", 2, nil,
			expiringSession(t, server, sessionKeys(), "--profile", "my work"), uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		waitOrFail(t, func() { err = cp.copy() })
		check(t, server, err, "p/big")
	})
	t.Run("dest-profile", func(t *testing.T) {
		source, server := &expiringS3{objects: 1, size: 6 << 20}, &expiringS3{allowed: 1}
		cp, err := NewBucketCopier(false, "s3://src/", "s3://bucket/p", 2, nil,
			expiringSession(t, source, sessionKeys(), "--profile", "from"), uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		remoteDest(cp, expiringSession(t, server, sessionKeys(), "--dest-profile", "my work"))
		waitOrFail(t, func() { err = cp.copy() })
		check(t, server, err, "p/o0000")
	})
	t.Run("stdin", func(t *testing.T) {
		server := &expiringS3{allowed: 1}
		cp, err := NewBucketCopier(false, "-", "s3://bucket/p/big", 2, nil,
			expiringSession(t, server, sessionKeys(), "--profile", "my work"), uploadTemplate(), "", false, false, withStreams())
		if err != nil {
			t.Fatal(err)
		}
		cp.stdin = strings.NewReader(big)
		cp.sizes.part = transferPartSize // two parts: stdin's own default would send it whole
		waitOrFail(t, func() { err = cp.copy() })
		check(t, server, err, "p/big")
	})
}

// A copy through --dest-profile stops reading the source once the destination's credentials have expired.
func TestExpiredCredentialsStopRemoteCopy(t *testing.T) {
	const objects, allowed = 200, 10
	source, dest := &expiringS3{objects: objects, size: 10}, &expiringS3{allowed: allowed}
	cp, err := NewBucketCopier(false, "s3://src/", "s3://dst/", 4, nil,
		expiringSession(t, source, sessionKeys(), "--profile", "from"), uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	remoteDest(cp, expiringSession(t, dest, sessionKeys(), "--dest-profile", "to"))
	waitOrFail(t, func() { err = cp.copy() })
	if n := failureCount(err); n != objects-allowed {
		t.Errorf("%d failed, want %d", n, objects-allowed)
	}
	if n := source.count("get"); n > allowed+2*transferConcurrency {
		t.Errorf("%d objects were downloaded, want few more than the %d uploaded", n, allowed)
	}
	if err == nil || !strings.Contains(err.Error(), "the credentials of --dest-profile to have expired") {
		t.Errorf("error %v, want it to name --dest-profile to", err)
	}
}

func TestExpiredCredentialsWhoAndFix(t *testing.T) {
	for _, tt := range []struct {
		flag, profile, env string
		sources            []aws.CredentialSource
		who, fix           string
	}{
		{"--profile", "a b", "", []aws.CredentialSource{aws.CredentialSourceSSO},
			"the credentials of --profile a b", "sign in again with aws sso login --profile 'a b'"},
		{"--dest-profile", "to", "other", []aws.CredentialSource{aws.CredentialSourceProfileLogin, aws.CredentialSourceLogin},
			"the credentials of --dest-profile to", "sign in again with aws login --profile to"},
		{"--profile", "role", "", []aws.CredentialSource{aws.CredentialSourceProfileSourceProfile, aws.CredentialSourceSSO},
			"the credentials of --profile role", "sign in again with aws sso login --profile and the profile's source_profile"},
		{"", "", "work", []aws.CredentialSource{aws.CredentialSourceSSO},
			"the credentials of profile work (AWS_PROFILE)", "sign in again with aws sso login --profile work"},
		{"", "", "work", []aws.CredentialSource{aws.CredentialSourceEnvVars},
			"the credentials in the environment (AWS_ACCESS_KEY_ID, AWS_SESSION_TOKEN)", "set new ones"},
		{"--profile", "role", "", []aws.CredentialSource{aws.CredentialSourceProfileSourceProfile, aws.CredentialSourceProfile},
			"the credentials of --profile role", "check that the profile's source_profile still works"},
		{"", "", "", []aws.CredentialSource{aws.CredentialSourceSSOLegacy}, "the default credentials", "sign in again with aws sso login"},
		{"--profile", "p", "", []aws.CredentialSource{aws.CredentialSourceProfile}, "the credentials of --profile p", "put new ones in the profile"},
	} {
		t.Setenv("AWS_PROFILE", tt.env)
		t.Setenv("AWS_DEFAULT_PROFILE", "")
		c := &trackedCredentials{CredentialsProvider: sessionKeys(tt.sources...), flag: tt.flag, profile: tt.profile}
		if got := c.who(); got != tt.who {
			t.Errorf("%v: who %q, want %q", tt, got, tt.who)
		}
		if got := c.fix(); got != tt.fix {
			t.Errorf("%v: fix %q, want %q", tt, got, tt.fix)
		}
	}
}

// The error that comes with a list of failures is given too (rb --force), and so is all of an error that wraps several.
func TestErrorLinesKeepsEveryError(t *testing.T) {
	gone := &expiredCredentials{who: "W", refused: true}
	list := deleteErrorList{errorList: []deleteError{{error: gone}, {error: gone}, {error: gone}, {error: errors.New("other")}}}
	got := errorLines(errors.Join(list, errors.New("the bucket is left")))
	want := []string{gone.Error(), "other", "the bucket is left", "2 more failed as W have expired"}
	if !slices.Equal(got, want) {
		t.Errorf("lines %q, want %q", got, want)
	}
	two := fmt.Errorf("both %w and %w", errors.New("a"), errors.New("b"))
	if got := errorLines(two); !slices.Equal(got, []string{"both a and b"}) {
		t.Errorf("lines %q, want the error's own text", got)
	}
}

// A value that starts with - is printed so that the command's own parser takes it for the flag's value, not for a flag.
func TestPrintedFlag(t *testing.T) {
	for _, tt := range []struct{ value, posix, powershell string }{
		{"work", " --profile work", " --profile work"},
		{"my work", " --profile 'my work'", " --profile 'my work'"},
		{"-a.b", " --profile=-a.b", " '--profile=-a.b'"},
		{"-my work", " '--profile=-my work'", " '--profile=-my work'"},
		{"--%", " --profile=--%", " '--profile=--%'"},
	} {
		if got := printedFlag("linux", "--profile", tt.value); got != tt.posix {
			t.Errorf("printedFlag(linux, %q) = %s, want %s", tt.value, got, tt.posix)
		}
		if got := printedFlag("windows", "--profile", tt.value); got != tt.powershell {
			t.Errorf("printedFlag(windows, %q) = %s, want %s", tt.value, got, tt.powershell)
		}
	}
	// As the shell passes them on.
	for args, want := range map[string]bool{"--profile=-a.b": true, "--profile\n-a.b": false} {
		app := kingpin.New("test", "")
		profile := app.Flag("profile", "").String()
		_, err := app.Parse(strings.Split(args, "\n"))
		if got := err == nil && *profile == "-a.b"; got != want {
			t.Errorf("%q: profile %q, error %v; want it read as the value: %v", args, *profile, err, want)
		}
	}
}

func TestShellQuote(t *testing.T) {
	for _, tt := range []struct{ in, posix, powershell string }{
		{"s3://b/a-b_c.tar", "s3://b/a-b_c.tar", "s3://b/a-b_c.tar"},
		{"", "''", "''"},
		{"a b", "'a b'", "'a b'"},
		{"it's", `'it'\''s'`, "'it''s'"},
		{"it’s", "'it’s'", "'it’’s'"},
		{"$(x)", "'$(x)'", "'$(x)'"},
		{"a*", "'a*'", "'a*'"},
		{"~x", "'~x'", "'~x'"},
		{"a,b", "a,b", "'a,b'"},
		{"@x", "@x", "'@x'"},
		{"‘x", "'‘x'", "'‘‘x'"},
		{"x‚y", "'x‚y'", "'x‚‚y'"},
		{"x‛", "'x‛'", "'x‛‛'"},
		{"--%", "--%", "'--%'"},
		{"-a.b", "-a.b", "'-a.b'"},
		{"a-b", "a-b", "a-b"},
	} {
		if got := quoteFor("linux", tt.in); got != tt.posix {
			t.Errorf("quoteFor(linux, %q) = %s, want %s", tt.in, got, tt.posix)
		}
		if got := quoteFor("windows", tt.in); got != tt.powershell {
			t.Errorf("quoteFor(windows, %q) = %s, want %s", tt.in, got, tt.powershell)
		}
		if got, want := shellQuote(tt.in), quoteFor(runtime.GOOS, tt.in); got != want {
			t.Errorf("shellQuote(%q) = %s, want %s", tt.in, got, want)
		}
	}
}
