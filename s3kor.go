package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/alecthomas/kingpin/v2"
)

// /Command line flags
var (
	app = kingpin.New("s3kor", "s3 tools using golang concurrency. Its docs/ pages: https://github.com/sethkor/s3kor/tree/master/docs")

	pCustomEndpointURL = app.Flag("custom-endpoint-url", "AWS S3 Custom Endpoint URL").String()
	pProfile           = app.Flag("profile", "AWS credentials/config file profile to use").String()
	pRegion            = app.Flag("region", "AWS region").String()
	pDetectRegion      = app.Flag("detect-region", "Auto detect region for the buckets").Default("false").Bool()
	pVerbose           = app.Flag("verbose", "For cp, mv, sync, rm, undelete, restore and rb --force, a line per object (chatty), unless --output or -q is given; for compare, a line for each key that is the same too").Short('v').Default("false").Bool()
	pDebug             = app.Flag("debug", "Write a debug-level log: to --log-file if given, otherwise to stderr").Default("false").Bool()
	pLogFile           = app.Flag("log-file", "Write a log to this file (appended to; debug level with --debug, info level without)").PlaceHolder("PATH").String()
	pRequestPayer      = app.Flag("request-payer", "Agree to pay for requests to a Requester Pays bucket: requester.").PlaceHolder("requester").Enum("requester")
	pNoSignRequest     = app.Flag("no-sign-request", "Send requests unsigned, without credentials, as for a public bucket.").Bool()
	pNoVerifySSL       = app.Flag("no-verify-ssl", "Don't verify S3's TLS certificate, for an S3-compatible endpoint with a self-signed one (warns on stderr).").Bool()
	pOutput            = app.Flag("output", "What cp, mv, sync, rm, undelete, restore, rb --force and cat print (cat prints nothing but errors unless asked): silent (nothing but errors), summary (a summary line; the default when stdout isn't a terminal), pretty (progress bars and a summary; the default on a terminal), chatty (a line per object and a summary) or json (a JSON object per line, for scripts: cp, mv, sync, rm, undelete, restore, ls and compare only). -q is silent, -v chatty.").PlaceHolder("MODE").Enum(outputSilent, outputSummary, outputPretty, outputChatty, outputJSON)
	pDryRun            = app.Flag("dry-run", "For cp (not with - or --tar), sync, rm, undelete and restore, print what would be done (chatty marks each line (dryrun)) and change nothing").Default("false").Bool()
)

// localVersion is version in a binary GoReleaser didn't build.
const localVersion = "dev-local-version"

// version variable which can be overidden at compile time
var (
	version = localVersion
	commit  = "none"
	date    = "unknown"
)

// versionLine is what --version prints. A binary GoReleaser didn't build gives what Go recorded in it: the module's
// version, from go install and from go build in a git checkout, and the checkout's commit and its date.
func versionLine() string {
	v, c, d := version, commit, date
	if info, ok := debug.ReadBuildInfo(); ok && version == localVersion {
		if info.Main.Version != "" && info.Main.Version != "(devel)" {
			v = info.Main.Version
		}
		for _, s := range info.Settings {
			switch s.Key {
			case "vcs.revision":
				c = s.Value
			case "vcs.time":
				d = s.Value
			}
		}
	}
	return v + " " + c + " " + d
}

// newLogger builds the logger. Errors always go to stderr. A log file is written only when logFile names it, at debug
// level with debug and info level without; debug without logFile writes the debug log to stderr instead. Nothing is
// ever written to the temp folder. The returned path is the log file written, or "" when there is none; the returned
// closer closes it.
func newLogger(debug bool, logFile string, stderr io.Writer) (*zap.Logger, string, func(), error) {
	var opts []zap.Option
	if debug {
		opts = append(opts, zap.AddCaller(), zap.AddStacktrace(zapcore.WarnLevel))
	}
	if debug && logFile == "" {
		core := zapcore.NewCore(zapcore.NewConsoleEncoder(zap.NewDevelopmentEncoderConfig()),
			zapcore.Lock(zapcore.AddSync(stderr)), zapcore.DebugLevel)
		return zap.New(core, opts...), "", func() {}, nil
	}

	stderrEncoder := zapcore.NewConsoleEncoder(zapcore.EncoderConfig{
		LevelKey:         "level",
		MessageKey:       "msg",
		EncodeLevel:      zapcore.CapitalLevelEncoder,
		ConsoleSeparator: ": ",
	})
	stderrCore := zapcore.NewCore(stderrEncoder, zapcore.Lock(zapcore.AddSync(stderr)), zapcore.ErrorLevel)
	if logFile == "" {
		return zap.New(stderrCore), "", func() {}, nil
	}

	file, err := os.OpenFile(logFile, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0600) //nolint:gosec // the user names the file
	if err != nil {
		return zap.New(stderrCore), "", func() {}, fmt.Errorf("cannot open the log file: %w", err)
	}
	var fileEncoder zapcore.Encoder
	var level zapcore.Level
	if debug {
		fileEncoder = zapcore.NewConsoleEncoder(zap.NewDevelopmentEncoderConfig())
		level = zapcore.DebugLevel
	} else {
		fileEncoder = zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig())
		level = zapcore.InfoLevel
	}
	fileCore := zapcore.NewCore(fileEncoder, zapcore.AddSync(file), level)
	closer := func() { _ = file.Close() }
	return zap.New(zapcore.NewTee(fileCore, stderrCore), opts...), logFile, closer, nil
}

// setUpLogger also returns the log file's path, or "" when there is none.
func setUpLogger() (*zap.Logger, string, func()) {
	logger, path, closer, err := newLogger(*pDebug, *pLogFile, os.Stderr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "s3kor:", err)
		os.Exit(exitUsage)
	}
	if path != "" {
		fmt.Fprintln(os.Stderr, "s3kor: logging to", path)
	}
	zap.ReplaceGlobals(logger)
	zap.RedirectStdLog(logger)
	logger.Debug("Logging enabled")
	return logger, path, closer
}

// retryMaxAttempts is every client's attempts per request that the server throttles (retryThrottles): 30 retries, as
// with aws-sdk-go v1's MaxRetries 30, backing off up to v1's 300 s. DeleteObjects and mv's
// DeleteObject get deleteMaxAttempts instead.
const retryMaxAttempts = 31

// retryMaxAttemptsOther is the attempts per request for any other retryable error: a 500 InternalError, a 502 or 504,
// a dropped connection. The SDK backs these off from 50 ms, doubling each retry, so 10 attempts back off at most 25.6 s
// in all (about 13 s on average; the attempts' own time comes on top) before the error is reported. The count is the
// request's, throttled attempts included: a request throttled 10 times or more ends at its first other error. With retryMaxAttempts for these too, a request backed off
// up to 300 s before each of its last 17 retries, about 46 minutes in all on average, so a server that failed every
// write (out of space: 500 InternalError) left cp and sync running silently for what looked like ever
// (sethkor/s3kor#161).
const retryMaxAttemptsOther = 10

// withRetries gives every client s3kor's retryer (newRetryer), and its retries' --debug lines the operation's name.
func withRetries() config.LoadOptionsFunc {
	return func(o *config.LoadOptions) error {
		o.Retryer = newRetryer
		o.APIOptions = append(o.APIOptions, nameAttempts)
		return nil
	}
}

// newRetryer is aws-sdk-go v1's retry behaviour for throttling: retryMaxAttempts, backoff up to v1's 300 s, and no
// client-side retry quota. v2's standard retryer has a quota (500 tokens, 5 to 14 a retry) shared by every request of a
// client, so a burst of errors across s3kor's many parallel transfers would leave later requests no retries at all.
// Other retryable errors get retryMaxAttemptsOther attempts. DeleteObjects and mv's
// DeleteObject have their own (deleteRetryer).
func newRetryer() aws.Retryer { return newBoundedRetryer() }

func newBoundedRetryer() boundedRetryer {
	return boundedRetryer{
		Standard: retry.NewStandard(func(o *retry.StandardOptions) {
			o.MaxAttempts = retryMaxAttempts
			o.MaxBackoff = 300 * time.Second
			o.RateLimiter = ratelimit.None
			o.Retryables = append([]retry.IsErrorRetryable{retry.IsErrorRetryableFunc(func(err error) aws.Ternary {
				if noRetry(err) {
					return aws.FalseTernary
				}
				return aws.UnknownTernary
			})}, o.Retryables...)
		}),
		throttle: retryThrottles,
	}
}

// retryThrottles is what gets retryMaxAttempts: the SDK's throttle errors (SlowDown among them), any 503 of S3's
// (sentByS3), which is how it says slow down, but noRetryCodes' (never retried at all), and MinIO's SlowDownWrite and
// SlowDownRead.
var retryThrottles = retry.IsErrorThrottles(append([]retry.IsErrorThrottle{
	retry.IsErrorThrottleFunc(func(err error) aws.Ternary {
		if noRetry(err) {
			return aws.FalseTernary
		}
		return aws.UnknownTernary
	}),
	retry.ThrottleErrorCode{Codes: map[string]struct{}{"SlowDownWrite": {}, "SlowDownRead": {}}},
	retry.IsErrorThrottleFunc(func(err error) aws.Ternary {
		var status interface{ HTTPStatusCode() int }
		if errors.As(err, &status) && status.HTTPStatusCode() == http.StatusServiceUnavailable && sentByS3(err) {
			return aws.TrueTernary
		}
		return aws.UnknownTernary
	}),
}, retry.DefaultThrottles...))

// sentByS3 reports whether err, a 503, is an S3 server's: it has an error code, or, as the answer to a HEAD, no body but
// a request ID. A proxy or load balancer with no server behind it gives neither. For a body with no code the SDK makes one
// up from the status, with the status's text as the message.
func sentByS3(err error) bool {
	var ae smithy.APIError
	if errors.As(err, &ae) && ae.ErrorCode() != "" && ae.ErrorMessage() != http.StatusText(http.StatusServiceUnavailable) {
		return true
	}
	var re *smithyhttp.ResponseError
	return errors.As(err, &re) && re.Response != nil && re.Response.Response != nil &&
		re.Response.Header.Get("X-Amz-Request-Id") != ""
}

// noRetryCodes are errors no retry soon can fix, though S3 sends them with a 503, its slow-down status:
// GlacierExpeditedRetrievalNotAvailable is a restore at tier Expedited when S3 has no Expedited capacity, which
// retrying for up to an hour (retryMaxAttempts) wouldn't make any likelier than trying again later, or another tier.
var noRetryCodes = map[string]struct{}{"GlacierExpeditedRetrievalNotAvailable": {}}

// noRetry reports whether err is one of noRetryCodes: never retried, nor counted as throttling.
func noRetry(err error) bool {
	var ae smithy.APIError
	if !errors.As(err, &ae) {
		return false
	}
	_, ok := noRetryCodes[ae.ErrorCode()]
	return ok
}

// boundedRetryer is retry.Standard that stops retrying an error that isn't throttling after retryMaxAttemptsOther
// attempts. The SDK asks RetryDelay before every retry, with the attempt that failed, and an error from it ends the
// request with that error. Each retry is logged with --debug (logRetry).
type boundedRetryer struct {
	*retry.Standard
	throttle retry.IsErrorThrottle
}

func (r boundedRetryer) RetryDelay(attempt int, err error) (time.Duration, error) {
	delay, delayErr := r.delay(attempt, err)
	if delayErr == nil {
		logRetry(attempt, err, delay)
	}
	return delay, delayErr
}

// delay is RetryDelay without the log line.
func (r boundedRetryer) delay(attempt int, err error) (time.Duration, error) {
	if attempt >= retryMaxAttemptsOther && r.throttle.IsErrorThrottle(err) != aws.TrueTernary {
		return 0, &retry.MaxAttemptsError{Attempt: attempt, Err: err}
	}
	return r.Standard.RetryDelay(attempt, err)
}

// awsSession is what an aws-sdk-go v1 session was to s3kor: the loaded AWS config, plus the S3 client options that
// every client made from it gets. endpoint is --custom-endpoint-url, for the --profile session only; accelerate is
// --accelerate, where it applies (destinationSession); requestPayer is --request-payer and insecure --no-verify-ssl,
// for every session.
type awsSession struct {
	cfg          aws.Config
	endpoint     *string
	accelerate   bool
	requestPayer bool
	insecure     bool
	bandwidth    *bandwidth // --max-bandwidth, shared with --dest-profile's session; nil without it (bandwidth.go)
}

// s3Client makes an S3 client from the session; optFns are applied last. A client with a custom endpoint, from
// --custom-endpoint-url or the profile's own config (endpoint_url), uses path-style addressing.
func (s *awsSession) s3Client(optFns ...func(*s3.Options)) *s3.Client {
	fns := append([]func(*s3.Options){func(o *s3.Options) {
		if s.endpoint != nil {
			o.BaseEndpoint = s.endpoint
		}
		if o.BaseEndpoint != nil {
			o.UsePathStyle = true
		}
		o.UseAccelerate = s.accelerate
		// A whole GetObject (getWhole, copy.go) validates the object's full checksum, but the SDK skips a composite
		// one (an object uploaded in parts, but for a full-object checksum: multipartchecksum.go) and a ranged GET
		// (the transfer manager's parts of a large object, dest.go's chunks), and logs a line to stderr for every
		// response it skips (https://github.com/sethkor/s3kor/issues/73).
		o.DisableLogOutputChecksumValidationSkipped = true
		if aws.IsCredentialsProvider(o.Credentials, (*aws.AnonymousCredentials)(nil)) { // --no-sign-request
			o.ExpressCredentials = noExpressCredentials{}
		}
		if s.requestPayer {
			withRequestPayer(o)
		}
		listWholeFolders(o)
		urlEncodeListings(o)
		traceRequests(o)
		if n := maxConnections(runtime.GOOS, threadLimit()); n > 0 {
			limitConnections(o, n)
		}
		keepIdleConnections(o)
		if s.bandwidth != nil {
			o.HTTPClient = s.bandwidth.client(o.HTTPClient) // last: what's above sets up the SDK's own client
		}
	}}, optFns...)
	return s3.NewFromConfig(s.cfg, fns...)
}

// hasCustomEndpoint reports whether the session's clients use a custom endpoint.
func (s *awsSession) hasCustomEndpoint() bool {
	return s.s3Client().Options().BaseEndpoint != nil
}

// withRegion is an S3 client option that sets the region.
func withRegion(region string) func(*s3.Options) {
	return func(o *s3.Options) { o.Region = region }
}

// getAwsConfig gives the config's load options. Without --region, the region is the SDK's to find (AWS_REGION, the
// profile), with a custom endpoint too (https://github.com/sethkor/s3kor/issues/389).
func getAwsConfig() []func(*config.LoadOptions) error {
	opts := []func(*config.LoadOptions) error{withRetries(), withSDKLog()}

	if pRegion != nil && *pRegion != "" {
		opts = append(opts, config.WithRegion(*pRegion))
	}
	return opts
}

// customEndpointRegion is the region signed for with a custom endpoint when none is given or configured.
const customEndpointRegion = "customendpoint"

// withCustomEndpoint sets --custom-endpoint-url on sess; its clients then use path-style addressing. It changes
// nothing without --custom-endpoint-url. (--region is set by getAwsConfig, customEndpointRegion by withEndpointRegion.)
func withCustomEndpoint(sess *awsSession) {
	if pCustomEndpointURL == nil || *pCustomEndpointURL == "" {
		return
	}
	sess.endpoint = aws.String(*pCustomEndpointURL)
}

// withEndpointRegion gives sess customEndpointRegion when its clients use a custom endpoint and no region is
// configured.
func withEndpointRegion(sess *awsSession) {
	if sess.cfg.Region == "" && sess.hasCustomEndpoint() {
		sess.cfg.Region = customEndpointRegion
	}
}

// getAwsSession is the session of --profile, or of the default credentials; a custom endpoint is noted to rep, with the
// region that requests to it are signed for.
func getAwsSession(rep reporter) (*awsSession, error) {
	opts := append(getAwsConfig(), accessLoadOptions(*pNoVerifySSL, *pNoSignRequest)...)
	warnNoVerifySSL(*pNoVerifySSL)
	if *pProfile != "" {
		opts = append(opts, config.WithSharedConfigProfile(*pProfile))
	}
	cfg, err := config.LoadDefaultConfig(context.Background(), opts...)
	if err != nil {
		return nil, err
	}
	flag := ""
	if *pProfile != "" {
		flag = "--profile"
	}
	trackCredentials(&cfg, flag, *pProfile)
	sess := &awsSession{cfg: cfg, requestPayer: *pRequestPayer != "", insecure: *pNoVerifySSL}
	withCustomEndpoint(sess)
	withEndpointRegion(sess)
	if sess.endpoint != nil {
		rep.note(fmt.Sprintf("using custom endpoint [%s] on region [%s]", *sess.endpoint, sess.cfg.Region))
	}
	return sess, nil
}

// newTransferManager makes the upload and download manager for svc: parts of 5 MiB, 5 at once per object (more where
// a call says so: lendUpload, lendDownload), and one
// PutObject for an object of up to 5 MiB, as aws-sdk-go v1's s3manager did (docs/transfer-flags.md, "Transfer sizes"), or the part size
// and threshold of --part-size and --multipart-threshold (sizes). Downloads use
// ranged GETs of a part's size, as s3manager did, whatever parts the object was uploaded in. It sends checksums as
// svc does (the SDK's default, or AWS_REQUEST_CHECKSUM_CALCULATION), rather than its own default, but for
// uploads in parts on AWS (fullChecksumClient). optFns apply after.
func newTransferManager(svc *s3.Client, sizes transferSizes, optFns ...func(*transfermanager.Options)) *transfermanager.Client {
	return transfermanager.New(svc, append([]func(*transfermanager.Options){func(o *transfermanager.Options) {
		o.PartSizeBytes = sizes.partSize()
		o.MultipartUploadThreshold = sizes.multipartThreshold() + 1 // the transfer manager's is the size that goes in parts
		o.Concurrency = transferConcurrency
		o.GetObjectType = tmtypes.GetObjectRanges
		o.RequestChecksumCalculation = svc.Options().RequestChecksumCalculation
		o.FailTimeout = streamAbortTimeout // an interrupt cancels the upload's own context, which the abort can't use then
		o.S3 = fullChecksumClient{o.S3, svc}
	}}, optFns...)...)
}

// transferConcurrentHelp is cp's and sync's --concurrent help.
const transferConcurrentHelp = "Maximum number of objects or files to copy at once: the main tuning knob for many small objects. " +
	"Capped at 80% of the open file limit (ulimit -n). At the default --part-size, downloads of objects over 5 MiB share at most 5 parts per thread, 200 in all; " +
	"uploads of files over 5 MiB run at most 28 at once, smaller ones share 512 MiB."

// partSizeHelp and multipartThresholdHelp are cp's and sync's --part-size and --multipart-threshold help.
const (
	partSizeHelp = "Size of the parts that uploads and downloads go in: 5MiB (the default) to 5GiB, e.g. 64MiB. " +
		"Larger parts run fewer large uploads at once, to keep their memory the same."
	multipartThresholdHelp = "Files and objects over this size go in parts (default 5MiB, at most 5GiB), e.g. 64MiB."
)

// The default part size and the parts at once per object of uploads and downloads.
const (
	transferPartSize    = 5 * 1024 * 1024
	transferConcurrency = 5
)

// init gives the help flag its short name. It is set on app, not kingpin.CommandLine (which s3kor doesn't parse,
// so -h was once refused), and here rather than in main so the tests see it. It also stops kingpin reading an argument
// that starts with @ as a file of arguments: a file, folder or pattern may be named that way
// (https://github.com/sethkor/s3kor/issues/388).
func init() {
	app.HelpFlag.Short('h')
	kingpin.EnableFileExpansion = false
}

// noJSON reports the commands that refuse --output=json: they print their own result (head's is JSON already), which
// would break json's rule of nothing but its records on stdout. rb --force reports the objects it deletes, but rb
// prints its own line too. Each command's file says so when it registers (command.noJSON).
func noJSON(command string) bool {
	return commands[command].noJSON
}

// switchCommand runs the command. An error found before any object is touched is a setupError (exit 2); any other
// error means some or all objects failed (exit 1).
func switchCommand(command string) (err error) {
	logger := zap.S()
	logger.Debug("func switchCommand(command string) error")
	stdout := reportStdout(command) // stderr with --tar -, cp to - and cat, whose stdout is the archive or object
	terminal := isTerminal(stdout)
	quiet := commands[command].quiet
	mode := outputMode(*pOutput, (quiet != nil && *quiet) || commands[command].silent, *pVerbose, terminal)
	// ansiCapable last: on Windows it changes the console's mode, so only where pretty would colour.
	color := mode == outputPretty && useColor(terminal, os.Getenv) && ansiCapable(stdout)
	if mode == outputJSON && stdout != os.Stdout {
		return asSetupError(errors.New("--output=json writes to stdout, which " + stdoutTakenBy(command)))
	}
	if mode == outputJSON && noJSON(command) {
		return asSetupError(fmt.Errorf("%s has no --output=json: it prints its own result", command))
	}
	rep := newReporter(mode, stdout, os.Stderr, color)
	jsonRep, _ := rep.(*jsonReporter)
	if jsonRep != nil {
		defer func() { // a summary even after a setup error; ls's listing error
			if werr := jsonRep.end(err); werr != nil && err == nil {
				err = fmt.Errorf("writing the output: %w", werr)
			}
		}()
	}
	if *pDryRun {
		// mb, rb and mv change things but have no dry run: refused rather than run for real. (mv's reporter deletes
		// each source when its copy is reported done, so a dry run's events would still delete.)
		if command == mbCmd.FullCommand() || command == rbCmd.FullCommand() || command == mvCmd.FullCommand() {
			return asSetupError(fmt.Errorf("--dry-run can't be used with %s: it works with cp, sync, rm, undelete and restore", command))
		}
		if command == compareCmd.FullCommand() { // it changes nothing anyway
			return asSetupError(errors.New("--dry-run can't be used with compare, which changes nothing"))
		}
		if command == cp.FullCommand() && *cpTar != "" {
			return asSetupError(errors.New("--dry-run can't be used with --tar"))
		}
		// A stream can't be shown without reading or writing it: refused rather than run, or read and dropped.
		if streams(command) {
			return asSetupError(errors.New("--dry-run can't be used with cat, or with - as cp's source or destination"))
		}
		if quiet != nil { // cp, sync, rm, undelete and restore: the commands with a -q have a dry run (mv and rb, which have one too, are refused above)
			rep.note("--dry-run: nothing will be changed")
			if m, ok := rep.(dryRunMarker); ok {
				m.markDryRun()
			}
		}
	}
	sess, err := getAwsSession(rep)
	if err != nil {
		return asSetupError(err)
	}

	c, ok := commands[command]
	if !ok {
		return fmt.Errorf("unhandled command %q", command)
	}
	return c.run(sess, rep)
}

// flagsUploadTemplate is the upload input that cp, mv and sync build from their flags. An acl or sse of "", a flag not
// given, sends no header, so the bucket's own encryption applies and a write needs no s3:PutObjectAcl
// (https://github.com/sethkor/s3kor/issues/364). A KMS key ID means SSE-KMS with that key: S3 wants ServerSideEncryption
// aws:kms and the key in SSEKMSKeyId, whatever --sse says.
func flagsUploadTemplate(acl, storageClass, sse, kmsKeyID string) transfermanager.UploadObjectInput {
	in := transfermanager.UploadObjectInput{
		ACL:                  tmtypes.ObjectCannedACL(acl),
		StorageClass:         tmtypes.StorageClass(storageClass),
		ServerSideEncryption: tmtypes.ServerSideEncryption(sse),
	}
	if kmsKeyID != "" {
		in.ServerSideEncryption = tmtypes.ServerSideEncryptionAwsKms
		in.SSEKMSKeyID = aws.String(kmsKeyID)
	}
	return in
}

func main() {

	//Parse args and flags passed to us
	app.Version(versionLine())
	command, err := app.Parse(os.Args[1:])
	if err != nil {
		app.Errorf("%s, try --help", err)
		os.Exit(exitUsage)
	}
	logger, logPath, closeLog := setUpLogger()

	err = switchCommand(command)
	if err != nil && logPath != "" && !errors.As(err, new(differencesFound)) {
		// reportError prints it on stderr; this keeps it in the log file. Without one (--debug alone logs to stderr) it
		// would print the error twice.
		logger.Warn("command failed", zap.Error(err))
	}
	_ = logger.Sync()
	closeLog()
	os.Exit(reportError(os.Stderr, err, skipArchivedApplies(command)))

}
