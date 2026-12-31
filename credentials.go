package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials/ssocreds"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	ssotypes "github.com/aws/aws-sdk-go-v2/service/sso/types"
	"github.com/aws/smithy-go"
)

// trackedCredentials is a session's credentials: the SDK's cache of them, which gets new ones as they expire where it
// can, plus what s3kor adds for when it can't (https://github.com/sethkor/s3kor/issues/306). The SDK retries
// ExpiredToken, since its cache may have new keys by the next attempt. Where all it has is the keys the server refused,
// Retrieve fails instead, so the request ends there rather than after every attempt, and later ones aren't sent at all.
// It asks the SDK each time, so a run carries on if new keys do come.
type trackedCredentials struct {
	aws.CredentialsProvider
	flag, profile string // --profile or --dest-profile and its value; both empty without one

	had      atomic.Bool                     // Retrieve has worked before: a failure since means they ran out
	rejected atomic.Pointer[aws.Credentials] // the last the server refused with ExpiredToken
	expired  atomic.Bool                     // the last Retrieve failed with expiredCredentials
}

// trackCredentials wraps cfg's credentials. Not anonymous ones (--no-sign-request), which the SDK knows by their type.
func trackCredentials(cfg *aws.Config, flag, profile string) {
	if cfg.Credentials == nil || aws.IsCredentialsProvider(cfg.Credentials, (*aws.AnonymousCredentials)(nil)) {
		return
	}
	cfg.Credentials = &trackedCredentials{CredentialsProvider: cfg.Credentials, flag: flag, profile: profile}
}

// expiredCredentials is the failure of a request whose credentials have expired, with no new ones to be had.
type expiredCredentials struct {
	who     string // whose they are, e.g. the credentials of --dest-profile backup
	fix     string // what to do about it, e.g. sign in again with ...
	refused bool   // the server refused them (ExpiredToken), rather than the SDK finding they had run out
	err     error  // the SDK's, or nil if refused
}

func (e *expiredCredentials) Error() string {
	if e.refused {
		return e.who + " have expired (ExpiredToken), and there are no new ones"
	}
	return fmt.Sprintf("%s have expired, and getting new ones failed: %v", e.who, e.err)
}

func (e *expiredCredentials) Unwrap() error { return e.err }

// Retrieve gives the SDK's credentials, or fails with expiredCredentials.
func (c *trackedCredentials) Retrieve(ctx context.Context) (aws.Credentials, error) {
	// Loaded first: keys refused while the SDK is asked may be the ones it gives, with new ones to come next time.
	r := c.rejected.Load()
	creds, err := c.CredentialsProvider.Retrieve(ctx)
	if err != nil {
		if ctx.Err() != nil || !c.had.Load() && !signInEnded(err) {
			return creds, err // an interrupt, or credentials that never worked
		}
		c.expired.Store(true)
		return creds, &expiredCredentials{who: c.who(), fix: c.fix(), err: err}
	}
	if r != nil && r.AccessKeyID == creds.AccessKeyID && r.SessionToken == creds.SessionToken &&
		!c.renewsItself(creds) {
		c.expired.Store(true)
		return aws.Credentials{}, &expiredCredentials{who: c.who(), fix: c.fix(), refused: true}
	}
	c.had.Store(true)
	c.expired.Store(false)
	return creds, nil
}

// InvalidateCredentials is how the SDK tells its cache that the server answered ExpiredToken to a request signed with
// these. The cache then gets new ones, if it can, for the next attempt.
func (c *trackedCredentials) InvalidateCredentials(rejected aws.Credentials) {
	if cache, ok := c.CredentialsProvider.(interface{ InvalidateCredentials(aws.Credentials) }); ok {
		cache.InvalidateCredentials(rejected)
	}
	c.rejected.Store(&rejected) // after the cache knows, so Retrieve never blames it for keys it was yet to replace
}

// ProviderSources is where the credentials come from: the SDK puts it in the User-Agent.
func (c *trackedCredentials) ProviderSources() []aws.CredentialSource {
	if p, ok := c.CredentialsProvider.(aws.CredentialProviderSource); ok {
		return p.ProviderSources()
	}
	return nil
}

// IsCredentialsProvider lets aws.IsCredentialsProvider see the type of the credentials wrapped.
func (c *trackedCredentials) IsCredentialsProvider(target aws.CredentialsProvider) bool {
	return aws.IsCredentialsProvider(c.CredentialsProvider, target)
}

// from reports whether the credentials come from any of sources, at any step.
func (c *trackedCredentials) from(sources ...aws.CredentialSource) bool {
	return slices.ContainsFunc(c.ProviderSources(), func(s aws.CredentialSource) bool { return slices.Contains(sources, s) })
}

// renewsItself reports whether creds come from somewhere that gives new ones with nobody there: an instance's or a
// container's role, web identity, or a credential_process that says when its credentials expire. Those keep the SDK's
// retries, as the new ones may only be late.
func (c *trackedCredentials) renewsItself(creds aws.Credentials) bool {
	return c.from(aws.CredentialSourceIMDS, aws.CredentialSourceHTTP, aws.CredentialSourceEnvVarsSTSWebIDToken,
		aws.CredentialSourceProfileSTSWebIDToken, aws.CredentialSourceSTSAssumeRoleWebID) ||
		creds.CanExpire && c.from(aws.CredentialSourceProcess)
}

// signInEnded reports whether err is an SSO sign-in that has ended, or was never made.
func signInEnded(err error) bool {
	return errors.As(err, new(*ssocreds.InvalidTokenError)) || errors.As(err, new(*ssocreds.TokenExpiredError)) ||
		errors.As(err, new(*ssotypes.UnauthorizedException))
}

// who names the credentials as the user gave them.
func (c *trackedCredentials) who() string {
	switch env := envProfile(); {
	case c.flag != "":
		return "the credentials of " + c.flag + " " + c.profile
	case c.from(aws.CredentialSourceEnvVars):
		return "the credentials in the environment (AWS_ACCESS_KEY_ID, AWS_SESSION_TOKEN)"
	case env != "":
		return "the credentials of profile " + env + " (AWS_PROFILE)"
	}
	return "the default credentials"
}

// envProfile is the profile the environment names, as the SDK reads it.
func envProfile() string {
	if p := os.Getenv("AWS_PROFILE"); p != "" {
		return p
	}
	return os.Getenv("AWS_DEFAULT_PROFILE")
}

// fix is how to get new credentials.
func (c *trackedCredentials) fix() string {
	profile := c.profile
	if profile == "" {
		profile = envProfile()
	}
	login := ""
	switch {
	case c.from(aws.CredentialSourceSSO, aws.CredentialSourceSSOLegacy):
		login = "aws sso login"
	case c.from(aws.CredentialSourceLogin):
		login = "aws login"
	case c.from(aws.CredentialSourceProcess):
		return "check what the profile's credential_process needs"
	case c.from(aws.CredentialSourceEnvVars):
		return "set new ones"
	case c.from(aws.CredentialSourceProfileSourceProfile): // its keys may be fine, and STS out of reach
		return "check that the profile's source_profile still works"
	case c.from(aws.CredentialSourceProfile):
		return "put new ones in the profile"
	default:
		return "get new ones"
	}
	switch {
	case c.from(aws.CredentialSourceProfileSourceProfile): // the profile only names a role: the sign-in is another's
		return "sign in again with " + login + " --profile and the profile's source_profile"
	case profile != "":
		login += printedFlag(runtime.GOOS, "--profile", profile)
	}
	return "sign in again with " + login
}

// expiredFor is the expiredCredentials that any of the clients' next request would fail with, or nil. It costs nothing
// until one has.
func expiredFor(clients ...*s3.Client) error {
	for _, svc := range clients {
		if svc == nil {
			continue
		}
		c, ok := svc.Options().Credentials.(*trackedCredentials)
		if !ok || !c.expired.Load() {
			continue
		}
		if _, err := c.Retrieve(context.Background()); errors.As(err, new(*expiredCredentials)) {
			return err
		}
	}
	return nil
}

// notStarted reports whether the copy of src isn't worth starting, as either side's credentials have expired, and
// reports it as failed: no file is read, and no object downloaded, for an upload that can't happen.
func (cp *BucketCopier) notStarted(src string) bool {
	err := expiredFor(cp.svc, cp.destSvc)
	if err == nil {
		return false
	}
	ce := copyError{error: fmt.Errorf("%s: not copied: %w", src, err)}
	if isS3URI(src) {
		ce.src = src
	}
	cp.errors <- ce
	return true
}

// abortFailed is the failure to abort a multipart upload, whose parts are then still in S3.
type abortFailed struct {
	uploadID string
	err      error
}

func (e *abortFailed) Error() string { return "aborting the upload failed: " + e.err.Error() }
func (e *abortFailed) Unwrap() error { return e.err }

// uploadLeft is the ID of the multipart upload that err says couldn't be aborted, if it says so: abortFailed, or the
// transfer manager's error. An upload S3 no longer has isn't left.
func uploadLeft(err error) (id string, left bool) {
	for _, oe := range operationErrors(err) {
		var ae smithy.APIError
		if oe.OperationName == "AbortMultipartUpload" && (!errors.As(oe.Err, &ae) || ae.ErrorCode() != "NoSuchUpload") {
			left = true
		}
	}
	if !left {
		return "", false
	}
	var af *abortFailed
	var multipart transfermanager.MultipartUploadError
	switch {
	case errors.As(err, &af):
		return af.uploadID, true
	case errors.As(err, &multipart):
		return multipart.UploadID(), true
	}
	return "", false
}

// leftoverUpload is an error that left a multipart upload's parts in S3, with the command that aborts it.
type leftoverUpload struct {
	err     error
	command string
}

func (e *leftoverUpload) Error() string {
	return e.err.Error() + "; S3 may still hold its parts, and bill for them, until the upload is aborted: " + e.command
}
func (e *leftoverUpload) Unwrap() error { return e.err }

// withLeftover adds to err, a failed upload to key, the command that aborts it where s3kor couldn't.
func (cp *BucketCopier) withLeftover(key string, err error) error {
	id, left := uploadLeft(err)
	if !left {
		return err
	}
	return &leftoverUpload{err: err, command: "s3kor rm --multi-part-only" + printedFlag(runtime.GOOS, "--upload-id", id) +
		cp.destFlags + rawFlag(key) + " " + shellQuote(s3URI(cp.dest.Host, key))}
}

// rawFlag is --raw for a key that rm would otherwise read as a pattern.
func rawFlag(key string) string {
	if strings.ContainsAny(key, "*?") {
		return " --raw"
	}
	return ""
}

// rerunFlags are the flags that make another s3kor command reach what svc, one of the session's clients, does.
func (s *awsSession) rerunFlags(svc *s3.Client) string {
	flags := ""
	if c, ok := s.cfg.Credentials.(*trackedCredentials); ok && c.profile != "" {
		flags += printedFlag(runtime.GOOS, "--profile", c.profile)
	}
	if region := svc.Options().Region; region != "" && region != customEndpointRegion {
		flags += printedFlag(runtime.GOOS, "--region", region)
	}
	if s.endpoint != nil {
		flags += printedFlag(runtime.GOOS, "--custom-endpoint-url", *s.endpoint)
	}
	if s.requestPayer {
		flags += " --request-payer requester"
	}
	if aws.IsCredentialsProvider(s.cfg.Credentials, (*aws.AnonymousCredentials)(nil)) {
		flags += " --no-sign-request"
	}
	if s.insecure {
		flags += " --no-verify-ssl"
	}
	return flags
}

// printedFlag is flag name with value, after a space, for a printed command on the platform goos. A value that starts with
// - goes in one argument with its flag: in one of its own it is taken for another flag, however it is quoted.
func printedFlag(goos, name, value string) string {
	if strings.HasPrefix(value, "-") {
		return " " + quoteFor(goos, name+"="+value)
	}
	return " " + name + " " + quoteFor(goos, value)
}

// shellQuote quotes s where it needs it, for the shell a printed command is most likely run in: PowerShell on Windows,
// a POSIX shell elsewhere.
func shellQuote(s string) string { return quoteFor(runtime.GOOS, s) }

// quoteFor is shellQuote for the platform goos. A " can't be quoted for every PowerShell: before 7.3 it passes one inside
// an argument to a program unescaped, and escaping it here would break it from 7.3 on (docs/permissions.md,
// Long runs and expiring credentials).
func quoteFor(goos, s string) string {
	symbols, quote := "-_./:@%+=,", `'\''`
	if goos == "windows" {
		symbols, quote = "-_./:%+=", "''" // PowerShell gives @ and , meanings of their own
	}
	plain := func(r rune) bool {
		return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune(symbols, r)
	}
	// PowerShell parses a bare word that starts with - as a parameter: 5.1 splits -a.b in two, for one.
	dash := goos == "windows" && strings.HasPrefix(s, "-")
	if s != "" && !dash && strings.IndexFunc(s, func(r rune) bool { return !plain(r) }) < 0 {
		return s
	}
	if goos == "windows" { // PowerShell also ends a quoted string at a curly quote, unless that is doubled
		s = strings.NewReplacer("‘", "‘‘", "’", "’’", "‚", "‚‚", "‛", "‛‛").Replace(s)
	}
	return "'" + strings.ReplaceAll(s, "'", quote) + "'"
}

// errorLines is err's text for stderr. In a list of objects' failures, those of expired credentials are all the same, so
// only the first for each side is given, and then how many more there were; one that left an upload behind is always
// given, for its command. The keys of a delete request that failed as a whole are given together (failedBatch).
func errorLines(err error) []string {
	failures := eachFailure(err)
	var lines, order []string
	more := map[string]int{}
	batches := map[*failedBatch]bool{}
	for _, f := range failures {
		text, objects := f.Error(), 1
		var bk batchKey
		if errors.As(f, &bk) {
			if batches[bk.batch] {
				continue
			}
			batches[bk.batch] = true
			text, objects = bk.batch.text(), len(bk.batch.keys)
		}
		var ec *expiredCredentials
		if errors.As(f, &ec) && !errors.As(f, new(*leftoverUpload)) {
			n, seen := more[ec.who]
			if seen {
				more[ec.who] = n + objects
				continue
			}
			more[ec.who] = 0
			order = append(order, ec.who)
		}
		lines = append(lines, strings.Split(strings.TrimRight(text, "\n"), "\n")...)
	}
	for _, who := range order {
		if n := more[who]; n > 0 {
			lines = append(lines, fmt.Sprintf("%d more failed as %s have expired", n, who))
		}
	}
	return lines
}

// eachFailure is the errors that err lists one to a line: a list of objects' failures, or errors.Join's, such as rb
// --force's list and its own error. Any other error is one, whatever it wraps, since its text is its own.
func eachFailure(err error) []error {
	multi, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return []error{err}
	}
	var failures []error
	var texts []string
	for _, e := range multi.Unwrap() {
		failures = append(failures, eachFailure(e)...)
		texts = append(texts, e.Error())
	}
	if strings.Join(texts, "\n") != err.Error() {
		return []error{err}
	}
	return failures
}

// expiredNotes says, for each side whose credentials err says have expired, what to do.
func expiredNotes(err error) []string {
	var notes []string
	var walk func(error)
	walk = func(err error) {
		if ec, ok := err.(*expiredCredentials); ok {
			note := ec.who + " have expired: " + ec.fix + ", then run this again"
			if !slices.Contains(notes, note) {
				notes = append(notes, note)
			}
			return
		}
		switch e := err.(type) {
		case interface{ Unwrap() error }:
			if inner := e.Unwrap(); inner != nil {
				walk(inner)
			}
		case interface{ Unwrap() []error }:
			for _, inner := range e.Unwrap() {
				walk(inner)
			}
		}
	}
	walk(err)
	return notes
}
