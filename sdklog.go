package main

import (
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/smithy-go/logging"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// sdkLogger sends the AWS SDK's own log lines to s3kor's log. The SDK's default logger writes them to stderr, whatever
// -q says, though they are about requests it goes on with; one that fails gives its error besides
// (https://github.com/sethkor/s3kor/issues/347).
type sdkLogger struct{}

// Logf logs an SDK warning at warn level, so with --log-file or --debug, and anything else at debug level. It leaves
// out the caller and the stack trace that --debug adds: they'd be the SDK's.
func (sdkLogger) Logf(classification logging.Classification, format string, v ...interface{}) {
	level := zapcore.DebugLevel
	if classification == logging.Warn {
		level = zapcore.WarnLevel
	}
	zap.L().WithOptions(zap.WithCaller(false), zap.AddStacktrace(zapcore.FatalLevel)).Sugar().
		Logf(level, "AWS SDK: "+format, v...)
}

// withSDKLog gives every client of a session the sdkLogger.
func withSDKLog() config.LoadOptionsFunc {
	return config.WithLogger(sdkLogger{})
}
