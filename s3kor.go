package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/alecthomas/kingpin/v2"
)

// /Command line flags
var (
	app = kingpin.New("s3kor", "s3 tools using golang concurency")

	pCustomEndpointURL = app.Flag("custom-endpoint-url", "AWS S3 Custom Endpoint URL").String()
	pProfile           = app.Flag("profile", "AWS credentials/config file profile to use").String()
	pRegion            = app.Flag("region", "AWS region").String()
	pDetectRegion      = app.Flag("detect-region", "Auto detect region for the buckets").Default("false").Bool()
	pVerbose           = app.Flag("verbose", "For cp, mv, sync, rm and rb --force, a line per object (chatty), unless --output or -q is given").Short('v').Default("false").Bool()
	pDebug             = app.Flag("debug", "Write a debug-level log: to --log-file if given, otherwise to stderr").Default("false").Bool()
	pLogFile           = app.Flag("log-file", "Write a log to this file (appended to; debug level with --debug, info level without)").PlaceHolder("PATH").String()
	pRequestPayer      = app.Flag("request-payer", "Agree to pay for requests to a Requester Pays bucket: requester.").PlaceHolder("requester").Enum("requester")
	pNoSignRequest     = app.Flag("no-sign-request", "Send requests unsigned, without credentials, as for a public bucket.").Bool()
	pNoVerifySSL       = app.Flag("no-verify-ssl", "Don't verify S3's TLS certificate, for an S3-compatible endpoint with a self-signed one (warns on stderr).").Bool()
	pOutput            = app.Flag("output", "What cp, mv, sync, rm and rb --force print: silent (nothing but errors), summary (a summary line; the default when stdout isn't a terminal), pretty (progress bars and a summary; the default on a terminal), chatty (a line per object and a summary) or json (a JSON object per line, for scripts: cp, mv, sync, rm and ls only). -q is silent, -v chatty.").PlaceHolder("MODE").Enum(outputSilent, outputSummary, outputPretty, outputChatty, outputJSON)
	pDryRun            = app.Flag("dry-run", "For cp, sync and rm, print what would be done (chatty marks each line (dryrun)) and change nothing").Default("false").Bool()

	rm            = app.Command("rm", "remove")
	rmQuiet       = rm.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	rmRecursive   = rm.Flag("recursive", "Recurisvley delete").Short('r').Default("false").Bool()
	rmAllVersions = rm.Flag("all-versions", "Delete all versions and delete markers").Default("false").Bool()
	rmMultiParts  = rm.Flag("multi-part", "Abort all inprogress multipart uploads").Default("false").Bool()
	rmConcurrent  = concurrentFlag(rm, DefaultConcurrent, "Maximum number of objects to work on at once.")
	rmPath        = rm.Arg("S3Uri", "S3 URL").Required().String()

	ls            = app.Command("ls", "list")
	lsAllVersions = ls.Flag("all-versions", "List all versions").Default("false").Bool()
	lsConcurrent  = concurrentFlag(ls, DefaultConcurrent, "Maximum number of objects to work on at once.")
	lsPath        = ls.Arg("S3Uri", "S3 URL").Required().String()

	cp            = app.Command("cp", "copy")
	cpSource      = cp.Arg("source", "file or s3 location").Required().String()
	cpDestination = cp.Arg("destination", "file or s3 location (none with --tar)").Default("").String()
	cpQuiet       = cp.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	cpRecursive   = cp.Flag("recursive", "Recursively copy").Short('r').Default("False").Bool()
	cpConcurrent  = concurrentFlag(cp, DefaultTransferConcurrent, transferConcurrentHelp)
	cpSSE         = cp.Flag("sse", "Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms.").Default("AES256").Enum("AES256", "aws:kms")
	cpSSEKMSKeyID = cp.Flag("sse-kms-key-id", "The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.").String()
	cpACL         = cp.Flag("acl", "Object ACL").Default(string(types.ObjectCannedACLPrivate)).Enum(string(types.ObjectCannedACLAuthenticatedRead),
		string(types.ObjectCannedACLAwsExecRead),
		string(types.ObjectCannedACLBucketOwnerFullControl),
		string(types.ObjectCannedACLBucketOwnerRead),
		string(types.ObjectCannedACLPrivate),
		string(types.ObjectCannedACLPublicRead),
		string(types.ObjectCannedACLPublicReadWrite))
	cpStorageClass = cp.Flag("storage-class", "Storage Class").Default(string(types.StorageClassStandard)).Enum(string(types.StorageClassStandard),
		string(types.StorageClassStandardIa),
		string(types.StorageClassDeepArchive),
		string(types.StorageClassGlacier),
		string(types.StorageClassOnezoneIa),
		string(types.StorageClassReducedRedundancy),
		string(types.StorageClassIntelligentTiering),
		StorageClassOptimizeIA,
		StorageClassOptimizeGlacier,
		StorageClassOptimizeDeepArchive,
	)
	cpDestProfile = cp.Flag("dest-profile", "Destination bucket AWS credentials/config file profile to use if different from --profile").String()
	cpAccelerate  = cp.Flag("accelerate", "Upload to the destination bucket through S3 Transfer Acceleration, which the bucket must have enabled").Default("false").Bool()
	cpPartSize    = sizeFlag(cp, "part-size", partSizeHelp)
	cpThreshold   = sizeFlag(cp, "multipart-threshold", multipartThresholdHelp)
	cpProps       = objectPropsFlagsFor(cp)
	cpOverwrite   = overwriteFlagsFor(cp)

	syncOp          = app.Command("sync", "sync")
	syncSource      = syncOp.Arg("source", "file or s3 location").Required().String()
	syncDestination = syncOp.Arg("destination", "file or s3 location").Required().String()
	syncQuiet       = syncOp.Flag("quiet", "Print nothing but errors: --output=silent.").Short('q').Default("false").Bool()
	syncConcurrent  = concurrentFlag(syncOp, DefaultTransferConcurrent, transferConcurrentHelp)
	syncSSE         = syncOp.Flag("sse", "Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms.").Default("AES256").Enum("AES256", "aws:kms")
	syncSSEKMSKeyID = syncOp.Flag("sse-kms-key-id", "The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.").String()
	syncACL         = syncOp.Flag("acl", "Object ACL").Default(string(types.ObjectCannedACLPrivate)).Enum(string(types.ObjectCannedACLAuthenticatedRead),
		string(types.ObjectCannedACLAwsExecRead),
		string(types.ObjectCannedACLBucketOwnerFullControl),
		string(types.ObjectCannedACLBucketOwnerRead),
		string(types.ObjectCannedACLPrivate),
		string(types.ObjectCannedACLPublicRead),
		string(types.ObjectCannedACLPublicReadWrite))
	syncStorageClass = syncOp.Flag("storage-class", "Storage Class").Default(string(types.StorageClassStandard)).Enum(string(types.StorageClassStandard),
		string(types.StorageClassStandardIa),
		string(types.StorageClassDeepArchive),
		string(types.StorageClassGlacier),
		string(types.StorageClassOnezoneIa),
		string(types.StorageClassReducedRedundancy),
		string(types.StorageClassIntelligentTiering))
	syncDestProfile = syncOp.Flag("dest-profile", "Destination bucket AWS credentials/config file profile to use if different from --profile").String()
	syncAccelerate  = syncOp.Flag("accelerate", "Upload to the destination bucket through S3 Transfer Acceleration, which the bucket must have enabled").Default("false").Bool()
	syncPartSize    = sizeFlag(syncOp, "part-size", partSizeHelp)
	syncThreshold   = sizeFlag(syncOp, "multipart-threshold", multipartThresholdHelp)
	syncProps       = objectPropsFlagsFor(syncOp)
	syncDelete      = syncOp.Flag("delete", "Once every copy has succeeded, delete what the destination has and the source doesn't, within the part of the destination the source maps onto (README: Deleting with --delete). Nothing is deleted if anything failed.").Default("false").Bool()
	syncMaxDelete   = syncOp.Flag("max-delete", "With --delete, delete nothing (and exit 1) if there are more than N to delete").PlaceHolder("N").IsSetByUser(&syncMaxDeleteSet).Int()
)

// syncMaxDeleteSet is whether --max-delete was given: 0 is a limit too.
var syncMaxDeleteSet bool

// version variable which can be overidden at compile time
var (
	version = "dev-local-version"
	commit  = "none"
	date    = "unknown"
)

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

// retryMaxAttempts is every client's attempts per request: 30 retries, as with aws-sdk-go v1's MaxRetries 30.
const retryMaxAttempts = 31

// withRetries gives every client aws-sdk-go v1's retry behaviour: retryMaxAttempts, backoff up to v1's 300 s, and no
// client-side retry quota. v2's standard retryer has a quota (500 tokens, 5 to 14 a retry) shared by every request of a
// client, so a burst of errors across s3kor's many parallel transfers would leave later requests no retries at all.
func withRetries() config.LoadOptionsFunc {
	return config.WithRetryer(func() aws.Retryer {
		return retry.NewStandard(func(o *retry.StandardOptions) {
			o.MaxAttempts = retryMaxAttempts
			o.MaxBackoff = 300 * time.Second
			o.RateLimiter = ratelimit.None
		})
	})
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
		// one (an object uploaded in parts) and a ranged GET (the transfer manager's parts of a large object,
		// dest.go's chunks), and logs a line to stderr for every response it skips
		// (https://github.com/sethkor/s3kor/issues/73).
		o.DisableLogOutputChecksumValidationSkipped = true
		if s.requestPayer {
			withRequestPayer(o)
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

// getAwsConfig gives the config's load options; a custom endpoint is noted to rep.
func getAwsConfig(rep reporter) []func(*config.LoadOptions) error {
	opts := []func(*config.LoadOptions) error{withRetries()}

	if pCustomEndpointURL == nil || (pCustomEndpointURL != nil && *pCustomEndpointURL == "") {
		if pRegion != nil && *pRegion != "" {
			opts = append(opts, config.WithRegion(*pRegion))
		}
		return opts
	}

	rep.note(fmt.Sprintf("using custom endpoint [%+v] on region [%+v]", *pCustomEndpointURL, *pRegion))
	region := customEndpointRegion
	if pRegion != nil && *pRegion != "" {
		region = *pRegion
	}
	return append(opts, config.WithRegion(region))
}

// customEndpointRegion is the region signed for with a custom endpoint when none is given or configured.
const customEndpointRegion = "customendpoint"

// withCustomEndpoint sets --custom-endpoint-url on sess; its clients then use path-style addressing. It changes
// nothing without --custom-endpoint-url. (--region, or else customEndpointRegion, is set by getAwsConfig.)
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

func getAwsSession(rep reporter) (*awsSession, error) {
	opts := append(getAwsConfig(rep), accessLoadOptions(*pNoVerifySSL, *pNoSignRequest)...)
	warnNoVerifySSL(*pNoVerifySSL)
	if *pProfile != "" {
		opts = append(opts, config.WithSharedConfigProfile(*pProfile))
	}
	cfg, err := config.LoadDefaultConfig(context.Background(), opts...)
	if err != nil {
		return nil, err
	}
	sess := &awsSession{cfg: cfg, requestPayer: *pRequestPayer != "", insecure: *pNoVerifySSL}
	withCustomEndpoint(sess)
	withEndpointRegion(sess)
	return sess, nil
}

// newTransferManager makes the upload and download manager for svc: parts of 5 MiB, 5 at once per object, and one
// PutObject for an object of up to 5 MiB, as aws-sdk-go v1's s3manager did (README "Multiparts"), or the part size
// and threshold of --part-size and --multipart-threshold (sizes). Downloads use
// ranged GETs of a part's size, as s3manager did, whatever parts the object was uploaded in. It sends checksums as
// svc does (the SDK's default, or AWS_REQUEST_CHECKSUM_CALCULATION), rather than its own default.
func newTransferManager(svc *s3.Client, sizes transferSizes) *transfermanager.Client {
	return transfermanager.New(svc, func(o *transfermanager.Options) {
		o.PartSizeBytes = sizes.partSize()
		o.MultipartUploadThreshold = sizes.multipartThreshold() + 1 // the transfer manager's is the size that goes in parts
		o.Concurrency = transferConcurrency
		o.GetObjectType = tmtypes.GetObjectRanges
		o.RequestChecksumCalculation = svc.Options().RequestChecksumCalculation
	})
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
// so -h was once refused), and here rather than in main so the tests see it.
func init() {
	app.HelpFlag.Short('h')
}

// noJSON reports the commands that refuse --output=json: they print their own result (head's is JSON already), which
// would break json's rule of nothing but its records on stdout. rb --force reports the objects it deletes, but rb
// prints its own line too.
// It's a function, not a map variable, because some of those commands are set up in init functions, which run after
// package variables are initialised.
func noJSON(command string) bool {
	switch command {
	case mbCmd.FullCommand(), rbCmd.FullCommand(), duCmd.FullCommand(), headCmd.FullCommand(), presignCmd.FullCommand():
		return true
	}
	return false
}

// switchCommand runs the command. An error found before any object is touched is a setupError (exit 2); any other
// error means some or all objects failed (exit 1).
func switchCommand(command string) (err error) {
	logger := zap.S()
	logger.Debug("func switchCommand(command string) error")
	stdout := reportStdout(command) // stderr with --tar -, whose stdout is the archive
	terminal := isTerminal(stdout)
	quiet := map[string]bool{rm.FullCommand(): *rmQuiet, cp.FullCommand(): *cpQuiet, syncOp.FullCommand(): *syncQuiet,
		mvCmd.FullCommand(): *mvQuiet}
	mode := outputMode(*pOutput, quiet[command], *pVerbose, terminal)
	// ansiCapable last: on Windows it changes the console's mode, so only where pretty would colour.
	color := mode == outputPretty && useColor(terminal, os.Getenv) && ansiCapable(stdout)
	if mode == outputJSON && stdout != os.Stdout {
		return asSetupError(errors.New("--output=json writes to stdout, which --tar - takes for the archive"))
	}
	if mode == outputJSON && noJSON(command) {
		return asSetupError(fmt.Errorf("%s has no --output=json: it prints its own result", command))
	}
	rep := newReporter(mode, stdout, os.Stderr, color)
	jsonRep, _ := rep.(*jsonReporter)
	if jsonRep != nil {
		defer func() { jsonRep.end(err) }() // a summary even after a setup error; ls's listing error
	}
	if *pDryRun {
		// mb, rb and mv change things but have no dry run: refused rather than run for real. (mv's reporter deletes
		// each source when its copy is reported done, so a dry run's events would still delete.)
		if command == mbCmd.FullCommand() || command == rbCmd.FullCommand() || command == mvCmd.FullCommand() {
			return asSetupError(fmt.Errorf("--dry-run can't be used with %s: it works with cp, sync and rm", command))
		}
		if command == cp.FullCommand() && *cpTar != "" {
			return asSetupError(errors.New("--dry-run can't be used with --tar"))
		}
		if _, changes := quiet[command]; changes { // cp, sync and rm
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

	switch command {
	case rm.FullCommand():
		var deleter *BucketDeleter
		if *rmVersionID != "" {
			_, _, err = versionedObject(*rmPath, *rmRecursive || *rmAllVersions)
		}
		if err == nil {
			deleter, err = NewBucketDeleter(*pDetectRegion, *rmPath, rep, *rmConcurrent, *rmAllVersions, *rmRecursive, *rmMultiParts, sess)
		}
		err = asSetupError(err)
		if err == nil {
			deleter.dryRun = *pDryRun
			deleter.versionID = *rmVersionID
			err = deleter.delete()
		}

	case ls.FullCommand():
		var lister *BucketLister
		lister, err = NewBucketLister(*pDetectRegion, *lsPath, *lsAllVersions, *lsConcurrent, sess)
		err = asSetupError(err)
		if err == nil {
			if jsonRep != nil {
				lister.json = jsonRep
				jsonRep.start(layoutCount)
			}
			err = lister.List(*lsAllVersions)
		}

	case cp.FullCommand():

		inputTemplate := flagsUploadTemplate(*cpACL, *cpStorageClass, *cpSSE, *cpSSEKMSKeyID)
		var copier *BucketCopier
		if err = pinVersion(sess, *cpSource, *cpVersionID, *cpRecursive || *cpTar != ""); err == nil && *cpTar != "" {
			copier, err = NewTarCopier(*pDetectRegion, *cpSource, *cpTar, *cpTarManifest, *cpConcurrent, rep, sess)
		} else if err == nil {
			copier, err = NewBucketCopier(*pDetectRegion, *cpSource, *cpDestination, *cpConcurrent, rep, sess, inputTemplate, *cpDestProfile, *cpRecursive, *cpAccelerate,
				withTransferSizes(transferSizes{part: *cpPartSize, threshold: *cpThreshold}),
				withObjectProps(cpProps),
				withOverwrite(cpOverwrite))
			if err == nil && copier.srcLister != nil {
				copier.srcLister.versionID = *cpVersionID // pinVersion has checked the source is one S3 object
			}
		}
		err = asSetupError(err)
		if err == nil {
			copier.dryRun = *pDryRun
			err = copier.copy()
		}

	case syncOp.FullCommand():

		inputTemplate := flagsUploadTemplate(*syncACL, *syncStorageClass, *syncSSE, *syncSSEKMSKeyID)
		var syncer *BucketSyncer
		maxDelete, limitErr := syncDeleteLimit(*syncDelete, *syncMaxDelete, syncMaxDeleteSet)
		if limitErr != nil {
			return asSetupError(limitErr)
		}

		syncer, err = NewSync(*pDetectRegion, *syncSource, *syncDestination, *syncConcurrent, rep, sess, inputTemplate, *syncDestProfile, *syncAccelerate,
			withTransferSizes(transferSizes{part: *syncPartSize, threshold: *syncThreshold}),
			withObjectProps(syncProps))
		err = asSetupError(err)
		if err == nil {
			syncer.dryRun = *pDryRun
			if *syncDelete {
				syncer.withDelete(maxDelete)
			}
			err = syncer.sync()
		}

	case mvCmd.FullCommand():
		var mover *BucketCopier
		mover, err = newMover(*pDetectRegion, *mvSource, *mvDestination, *mvConcurrent, *mvRecursive, rep, sess,
			flagsUploadTemplate(*mvACL, *mvStorageClass, *mvSSE, *mvSSEKMSKeyID),
			withTransferSizes(transferSizes{part: *mvPartSize, threshold: *mvThreshold}),
			withObjectProps(mvProps))
		err = asSetupError(err)
		if err == nil {
			err = mover.copy()
		}
		if err == nil {
			err = missingKey(mover)
		}

	default:
		err = runObjectCommand(command, sess, rep)
	}
	return err
}

// flagsUploadTemplate is the upload input that cp, mv and sync build from their flags. A KMS key ID means SSE-KMS with that
// key: S3 wants ServerSideEncryption aws:kms and the key in SSEKMSKeyId, whatever --sse says.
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
	app.Version(version + " " + commit + " " + date)
	command, err := app.Parse(os.Args[1:])
	if err != nil {
		app.Errorf("%s, try --help", err)
		os.Exit(exitUsage)
	}
	logger, logPath, closeLog := setUpLogger()

	err = switchCommand(command)
	if err != nil && logPath != "" {
		// reportError prints it on stderr; this keeps it in the log file. Without one (--debug alone logs to stderr) it
		// would print the error twice.
		logger.Warn("command failed", zap.Error(err))
	}
	_ = logger.Sync()
	closeLog()
	os.Exit(reportError(os.Stderr, err))

}
