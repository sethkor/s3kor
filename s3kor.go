package main

import (
	"fmt"
	"io"
	"os"

	"github.com/aws/aws-sdk-go/service/s3/s3manager"

	"github.com/aws/aws-sdk-go/service/s3"

	"github.com/aws/aws-sdk-go/aws"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/alecthomas/kingpin"
	"github.com/aws/aws-sdk-go/aws/session"
)

// /Command line flags
var (
	app = kingpin.New("s3kor", "s3 tools using golang concurency")

	pCustomEndpointURL = app.Flag("custom-endpoint-url", "AWS S3 Custom Endpoint URL").String()
	pProfile           = app.Flag("profile", "AWS credentials/config file profile to use").String()
	pRegion            = app.Flag("region", "AWS region").String()
	pDetectRegion      = app.Flag("detect-region", "Auto detect region for the buckets").Default("false").Bool()
	pVerbose           = app.Flag("verbose", "Verbose logging to a log file (a new one in the temp folder unless --log-file is given)").Default("false").Bool()
	pLogFile           = app.Flag("log-file", "Write a log to this file (appended to; debug level with --verbose, info level without)").PlaceHolder("PATH").String()

	rm            = app.Command("rm", "remove")
	rmQuiet       = rm.Flag("quiet", "Does not display the operations performed from the specified command.").Short('q').Default("false").Bool()
	rmRecursive   = rm.Flag("recursive", "Recurisvley delete").Short('r').Default("false").Bool()
	rmAllVersions = rm.Flag("all-versions", "Delete all versions and delete markers").Default("false").Bool()
	rmMultiParts  = rm.Flag("multi-part", "Abort all inprogress multipart uploads").Default("false").Bool()
	rmConcurrent  = concurrentFlag(rm)
	rmPath        = rm.Arg("S3Uri", "S3 URL").Required().String()

	ls            = app.Command("ls", "list")
	lsAllVersions = ls.Flag("all-versions", "List all versions").Default("false").Bool()
	lsConcurrent  = concurrentFlag(ls)
	lsPath        = ls.Arg("S3Uri", "S3 URL").Required().String()

	cp            = app.Command("cp", "copy")
	cpSource      = cp.Arg("source", "file or s3 location").Required().String()
	cpDestination = cp.Arg("destination", "file or s3 location").Required().String()
	cpQuiet       = cp.Flag("quiet", "Does not display the operations performed from the specified command.").Short('q').Default("false").Bool()
	cpRecursive   = cp.Flag("recursive", "Recursively copy").Short('r').Default("False").Bool()
	cpConcurrent  = concurrentFlag(cp)
	cpSSE         = cp.Flag("sse", "Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms.").Default("AES256").Enum("AES256", "aws:kms")
	cpSSEKMSKeyID = cp.Flag("sse-kms-key-id", "The AWS KMS key ID that should be used to server-side encrypt the object in S3.").String()
	cpACL         = cp.Flag("acl", "Object ACL").Default(s3.ObjectCannedACLPrivate).Enum(s3.ObjectCannedACLAuthenticatedRead,
		s3.ObjectCannedACLAwsExecRead,
		s3.ObjectCannedACLBucketOwnerFullControl,
		s3.ObjectCannedACLBucketOwnerRead,
		s3.ObjectCannedACLPrivate,
		s3.ObjectCannedACLPublicRead,
		s3.ObjectCannedACLPublicReadWrite)
	cpStorageClass = cp.Flag("storage-class", "Storage Class").Default(s3.StorageClassStandard).Enum(s3.StorageClassStandard,
		s3.StorageClassStandardIa,
		s3.StorageClassDeepArchive,
		s3.StorageClassGlacier,
		s3.StorageClassOnezoneIa,
		s3.StorageClassReducedRedundancy,
		s3.StorageClassIntelligentTiering,
		StorageClassOptimizeIA,
		StorageClassOptimizeGlacier,
		StorageClassOptimizeDeepArchive,
	)
	cpDestProfile = cp.Flag("dest-profile", "Destination bucket AWS credentials/config file profile to use if different from --profile").String()
	cpAccelerate  = cp.Flag("accelerate", "Upload to the destination bucket through S3 Transfer Acceleration, which the bucket must have enabled").Default("false").Bool()

	syncOp          = app.Command("sync", "sync")
	syncSource      = syncOp.Arg("source", "file or s3 location").Required().String()
	syncDestination = syncOp.Arg("destination", "file or s3 location").Required().String()
	syncQuiet       = syncOp.Flag("quiet", "Does not display the operations performed from the specified command.").Short('q').Default("false").Bool()
	syncConcurrent  = concurrentFlag(syncOp)
	syncSSE         = syncOp.Flag("sse", "Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms.").Default("AES256").Enum("AES256", "aws:kms")
	syncSSEKMSKeyID = syncOp.Flag("sse-kms-key-id", "The AWS KMS key ID that should be used to server-side encrypt the object in S3.").String()
	syncACL         = syncOp.Flag("acl", "Object ACL").Default(s3.ObjectCannedACLPrivate).Enum(s3.ObjectCannedACLAuthenticatedRead,
		s3.ObjectCannedACLAwsExecRead,
		s3.ObjectCannedACLBucketOwnerFullControl,
		s3.ObjectCannedACLBucketOwnerRead,
		s3.ObjectCannedACLPrivate,
		s3.ObjectCannedACLPublicRead,
		s3.ObjectCannedACLPublicReadWrite)
	syncStorageClass = syncOp.Flag("storage-class", "Storage Class").Default(s3.StorageClassStandard).Enum(s3.StorageClassStandard,
		s3.StorageClassStandardIa,
		s3.StorageClassDeepArchive,
		s3.StorageClassGlacier,
		s3.StorageClassOnezoneIa,
		s3.StorageClassReducedRedundancy,
		s3.StorageClassIntelligentTiering)
	syncDestProfile = syncOp.Flag("dest-profile", "Destination bucket AWS credentials/config file profile to use if different from --profile").String()
	syncAccelerate  = syncOp.Flag("accelerate", "Upload to the destination bucket through S3 Transfer Acceleration, which the bucket must have enabled").Default("false").Bool()
)

// version variable which can be overidden at compile time
var (
	version = "dev-local-version"
	commit  = "none"
	date    = "unknown"
)

// newLogger builds the logger. Errors always go to stderr. A log file is written only when asked for: logFile names
// it, or verbose alone creates a new one in the temp folder. The returned path is the log file written, or "" when
// there is none; the returned closer closes it.
func newLogger(verbose bool, logFile string, stderr io.Writer) (*zap.Logger, string, func(), error) {
	stderrEncoder := zapcore.NewConsoleEncoder(zapcore.EncoderConfig{
		LevelKey:         "level",
		MessageKey:       "msg",
		EncodeLevel:      zapcore.CapitalLevelEncoder,
		ConsoleSeparator: ": ",
	})
	stderrCore := zapcore.NewCore(stderrEncoder, zapcore.Lock(zapcore.AddSync(stderr)), zapcore.ErrorLevel)

	path := logFile
	var file *os.File
	var err error
	switch {
	case path != "":
		file, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0600) //nolint:gosec // the user names the file
	case verbose:
		file, err = os.CreateTemp("", "s3kor-*.log")
		if file != nil {
			path = file.Name()
		}
	}
	if err != nil {
		return zap.New(stderrCore), "", func() {}, fmt.Errorf("cannot open the log file: %w", err)
	}
	if file == nil {
		return zap.New(stderrCore), "", func() {}, nil
	}

	var fileEncoder zapcore.Encoder
	var level zapcore.Level
	if verbose {
		fileEncoder = zapcore.NewConsoleEncoder(zap.NewDevelopmentEncoderConfig())
		level = zapcore.DebugLevel
	} else {
		fileEncoder = zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig())
		level = zapcore.InfoLevel
	}
	fileCore := zapcore.NewCore(fileEncoder, zapcore.AddSync(file), level)
	closer := func() { _ = file.Close() }
	var opts []zap.Option
	if verbose {
		opts = append(opts, zap.AddCaller(), zap.AddStacktrace(zapcore.WarnLevel))
	}
	return zap.New(zapcore.NewTee(fileCore, stderrCore), opts...), path, closer, nil
}

func setUpLogger() (*zap.Logger, func()) {
	logger, path, closer, err := newLogger(*pVerbose, *pLogFile, os.Stderr)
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
	return logger, closer
}

func getAwsConfig() aws.Config {
	config := aws.Config{
		CredentialsChainVerboseErrors: aws.Bool(true),
		MaxRetries:                    aws.Int(30),
	}

	if pCustomEndpointURL == nil || (pCustomEndpointURL != nil && *pCustomEndpointURL == "") {
		if pRegion != nil && *pRegion != "" {
			config.Region = aws.String(*pRegion)
		}
		return config
	}

	fmt.Fprintf(os.Stderr, "Using custom endpoint [%+v] on region [%+v]\n", *pCustomEndpointURL, *pRegion)
	withCustomEndpoint(&config)
	if config.Region == nil {
		config.Region = aws.String(customEndpointRegion)
	}

	return config
}

// customEndpointRegion is the region signed for with --custom-endpoint-url when none is given or configured.
const customEndpointRegion = "customendpoint"

// withCustomEndpoint sets --custom-endpoint-url, with path-style addressing, and --region if given, on config. It
// changes nothing without --custom-endpoint-url.
func withCustomEndpoint(config *aws.Config) {
	if pCustomEndpointURL == nil || *pCustomEndpointURL == "" {
		return
	}
	config.Endpoint = aws.String(*pCustomEndpointURL)
	config.S3ForcePathStyle = aws.Bool(true)
	if pRegion != nil && *pRegion != "" {
		config.Region = aws.String(*pRegion)
	}
}

func getAwsSession() (*session.Session, error) {
	opts := session.Options{
		SharedConfigState: session.SharedConfigEnable,
		Config:            getAwsConfig(),
	}
	if *pProfile != "" {
		opts.Profile = *pProfile
	}
	return session.NewSessionWithOptions(opts)
}

// switchCommand runs the command. An error found before any object is touched is a setupError (exit 2); any other
// error means some or all objects failed (exit 1).
func switchCommand(command string) error {
	logger := zap.S()
	logger.Debug("func switchCommand(command string) error")
	sess, err := getAwsSession()
	if err != nil {
		return asSetupError(err)
	}

	switch command {
	case rm.FullCommand():
		var deleter *BucketDeleter
		deleter, err = NewBucketDeleter(*pDetectRegion, *rmPath, *rmQuiet, *rmConcurrent, *rmAllVersions, *rmRecursive, *rmMultiParts, sess)
		err = asSetupError(err)
		if err == nil {
			err = deleter.delete()
		}

	case ls.FullCommand():
		var lister *BucketLister
		lister, err = NewBucketLister(*pDetectRegion, *lsPath, *lsAllVersions, *lsConcurrent, sess)
		err = asSetupError(err)
		if err == nil {
			err = lister.List(*lsAllVersions)
		}

	case cp.FullCommand():

		inputTemplate := s3manager.UploadInput{
			ACL:                  cpACL,
			StorageClass:         cpStorageClass,
			ServerSideEncryption: cpSSE,
		}

		if *cpSSEKMSKeyID != "" {
			inputTemplate.ServerSideEncryption = cpSSEKMSKeyID
		}
		var copier *BucketCopier
		copier, err = NewBucketCopier(*pDetectRegion, *cpSource, *cpDestination, *cpConcurrent, *cpQuiet, sess, inputTemplate, *cpDestProfile, *cpRecursive, *cpAccelerate)
		err = asSetupError(err)
		if err == nil {
			err = copier.copy()
		}

	case syncOp.FullCommand():

		inputTemplate := s3manager.UploadInput{
			ACL:                  syncACL,
			StorageClass:         syncStorageClass,
			ServerSideEncryption: syncSSE,
		}

		if *syncSSEKMSKeyID != "" {
			inputTemplate.ServerSideEncryption = syncSSEKMSKeyID
		}
		var syncer *BucketSyncer

		syncer, err = NewSync(*pDetectRegion, *syncSource, *syncDestination, *syncConcurrent, *syncQuiet, sess, inputTemplate, *syncDestProfile, *syncAccelerate)
		err = asSetupError(err)
		if err == nil {
			err = syncer.sync()
		}

	}
	return err
}

func main() {

	//Parse args and flags passed to us
	app.Version(version + " " + commit + " " + date)
	kingpin.CommandLine.HelpFlag.Short('h')
	command, err := app.Parse(os.Args[1:])
	if err != nil {
		app.Errorf("%s, try --help", err)
		os.Exit(exitUsage)
	}
	logger, closeLog := setUpLogger()

	err = switchCommand(command)
	if err != nil {
		// reportError prints it on stderr; this keeps it in the log file, if there is one.
		logger.Warn("command failed", zap.Error(err))
	}
	_ = logger.Sync()
	closeLog()
	os.Exit(reportError(os.Stderr, err))

}
