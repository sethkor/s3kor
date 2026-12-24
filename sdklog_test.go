package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/logging"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// sethkor/s3kor#347: the SDK's own warnings went to stderr, even with -q. Both sessions, --profile's and
// --dest-profile's, send them to s3kor's log. The server's bad Date header is what the SDK warns about here.
func TestSDKWarningsGoToTheLog(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Date", "not a date")
	}))
	defer server.Close()
	destProfileEnvWith(t, "region = us-east-1\nendpoint_url = "+server.URL+"\n")
	t.Setenv("AWS_USE_FIPS_ENDPOINT", "") // either refuses a custom endpoint
	t.Setenv("AWS_USE_DUALSTACK_ENDPOINT", "")
	profile := *pProfile
	defer func() { *pProfile = profile }()
	*pProfile = "other"

	source, err := getAwsSession(silentReporter{})
	if err != nil {
		t.Fatal(err)
	}
	dest, err := destinationSession(source, "other", false, true)
	if err != nil {
		t.Fatal(err)
	}
	for name, sess := range map[string]*awsSession{"--profile": source, "--dest-profile": dest} {
		logs := withLog(t, zapcore.InfoLevel, func() {
			if _, err := sess.s3Client().HeadBucket(context.Background(), &s3.HeadBucketInput{Bucket: aws.String("b")}); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		})
		warnings := logs.FilterLevelExact(zapcore.WarnLevel).All()
		if len(warnings) != 1 || !strings.HasPrefix(warnings[0].Message, "AWS SDK: ") || !strings.Contains(warnings[0].Message, "not a date") {
			t.Errorf("%s: logged %v, want the SDK's one warning about the Date header", name, logs.All())
		}
	}
}

// An SDK warning is in the log with --log-file or --debug, and nowhere without either.
func TestSDKWarningShownOnlyInALog(t *testing.T) {
	const line = "AWS SDK: failed to discard 3 bytes"
	for _, tc := range []struct {
		name                 string
		debug, file          bool
		wantStderr, wantFile bool
	}{
		{name: "neither"},
		{name: "--debug", debug: true, wantStderr: true},
		{name: "--log-file", file: true, wantFile: true},
		{name: "--debug --log-file", debug: true, file: true, wantFile: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s3kor.log")
			logFile := ""
			if tc.file {
				logFile = path
			}
			var stderr bytes.Buffer
			logger, _, closer, err := newLogger(tc.debug, logFile, &stderr)
			if err != nil {
				t.Fatal(err)
			}
			undo := zap.ReplaceGlobals(logger)
			sdkLogger{}.Logf(logging.Warn, "failed to discard %d bytes", 3)
			undo()
			closer()

			file, err := os.ReadFile(path)
			if err != nil && tc.file {
				t.Fatal(err)
			}
			check := func(where, got string, want bool) {
				if !want && got != "" {
					t.Errorf("%s = %q, want nothing", where, got)
				}
				if want && (!strings.Contains(got, line) || strings.Count(got, "\n") != 1) {
					t.Errorf("%s = %q, want one line holding %q, with no stack trace", where, got, line)
				}
			}
			check("stderr", stderr.String(), tc.wantStderr)
			check("the log file", string(file), tc.wantFile)
		})
	}
}
