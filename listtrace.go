package main

import (
	"context"
	"crypto/tls"
	"net/http/httptrace"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/middleware"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// traceStart is when the process started, for each traced request's at_ms.
var traceStart = time.Now()

// traceListing logs every ListObjectsV2 request a client makes, at debug level only (--debug), as "list request"
// with its prefix, delimiter, start-after, whether it continued a listing (a continuation token), its keys and
// folders, when it started (at_ms, since the process started), how long it took with any retries (ms), and whether
// its connection was new (and its TLS handshake's ms) or reused. The listing benchmark (tools/benchlisting.sh) reads
// these lines to show where a listing's time goes. Without --debug it costs one level check per request.
func traceListing(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("s3korListTrace", traceListRequest),
			middleware.After)
	})
}

func traceListRequest(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (
	middleware.InitializeOutput, middleware.Metadata, error) {
	input, ok := in.Parameters.(*s3.ListObjectsV2Input)
	if !ok || !zap.L().Core().Enabled(zapcore.DebugLevel) {
		return next.HandleInitialize(ctx, in)
	}
	// The connection of the request's last attempt: new or reused, and a new one's TLS handshake. The callbacks may
	// run on the transport's goroutines.
	var (
		mu        sync.Mutex
		reused    bool
		tlsStart  time.Time
		handshake time.Duration
	)
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(c httptrace.GotConnInfo) {
			mu.Lock()
			reused = c.Reused
			if reused {
				handshake = 0 // an earlier attempt's, or a dial this request lost to a pooled connection
			}
			mu.Unlock()
		},
		TLSHandshakeStart: func() {
			mu.Lock()
			tlsStart = time.Now()
			mu.Unlock()
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, _ error) {
			mu.Lock()
			handshake = time.Since(tlsStart)
			mu.Unlock()
		},
	})
	start := time.Now()
	out, md, err := next.HandleInitialize(ctx, in)
	took := time.Since(start)
	keys, folders := 0, 0
	if page, ok := out.Result.(*s3.ListObjectsV2Output); ok && page != nil {
		keys, folders = len(page.Contents), len(page.CommonPrefixes)
	}
	mu.Lock()
	fields := []zap.Field{
		zap.String("prefix", aws.ToString(input.Prefix)),
		zap.String("delimiter", aws.ToString(input.Delimiter)),
		zap.String("start_after", aws.ToString(input.StartAfter)),
		zap.Bool("continued", aws.ToString(input.ContinuationToken) != ""),
		zap.Int("keys", keys),
		zap.Int("folders", folders),
		zap.Int64("at_ms", start.Sub(traceStart).Milliseconds()),
		zap.Int64("ms", took.Milliseconds()),
		zap.Bool("reused", reused),
		zap.Int64("tls_ms", handshake.Milliseconds()),
	}
	mu.Unlock()
	if err != nil {
		fields = append(fields, zap.Error(err))
	}
	zap.L().Debug("list request", fields...)
	return out, md, err
}
