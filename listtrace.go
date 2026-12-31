package main

import (
	"context"
	"crypto/tls"
	"net/http/httptrace"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/middleware"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// traceStart is when the process started, for each traced request's at_ms.
var traceStart = time.Now()

// traceRequests logs every request a client makes, at debug level only (--debug), with when it started (at_ms, since
// the process started), how long it took with any retries (ms: until the response's headers, so for a GetObject
// without the time its body took to read), and whether its connection was new (and its TLS handshake's ms) or reused:
//   - a ListObjectsV2 as "list request", with its prefix, delimiter, start-after, whether it continued a listing (a
//     continuation token), its keys and folders. The listing benchmark (tools/benchlisting.sh) reads these lines to
//     show where a listing's time goes.
//   - any other as "s3 request", with its operation (GetObject, PutObject, CopyObject, HeadObject, DeleteObject and
//     so on), so a copy's or a move's new connections can be counted against its reused ones
//     (https://github.com/sethkor/s3kor/issues/419). Only one that got a connection: presigning a URL goes through
//     the same middleware and sends nothing, and would count as a new connection. So one whose every attempt failed
//     before it had a connection (the name not found, the connection refused, stopped while waiting for one under
//     the cap) has no line either; its error is reported as any other.
//
// Without --debug it costs one level check per request.
func traceRequests(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("s3korRequestTrace", traceRequest),
			middleware.After)
	})
}

func traceRequest(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (
	middleware.InitializeOutput, middleware.Metadata, error) {
	if !zap.L().Core().Enabled(zapcore.DebugLevel) {
		return next.HandleInitialize(ctx, in)
	}
	input, listing := in.Parameters.(*s3.ListObjectsV2Input)
	// The connection of the request's last attempt: new or reused, and a new one's TLS handshake. The callbacks may
	// run on the transport's goroutines.
	var (
		mu        sync.Mutex
		connected bool // some attempt got a connection
		reused    bool
		tlsStart  time.Time
		handshake time.Duration
	)
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(c httptrace.GotConnInfo) {
			mu.Lock()
			connected, reused = true, c.Reused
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
	var fields []zap.Field
	msg := "s3 request"
	if listing {
		msg = "list request"
		keys, folders := 0, 0
		if page, ok := out.Result.(*s3.ListObjectsV2Output); ok && page != nil {
			keys, folders = len(page.Contents), len(page.CommonPrefixes)
		}
		fields = []zap.Field{
			zap.String("prefix", aws.ToString(input.Prefix)),
			zap.String("delimiter", aws.ToString(input.Delimiter)),
			zap.String("start_after", aws.ToString(input.StartAfter)),
			zap.Bool("continued", aws.ToString(input.ContinuationToken) != ""),
			zap.Int("keys", keys),
			zap.Int("folders", folders),
		}
	} else {
		fields = []zap.Field{zap.String("operation", awsmiddleware.GetOperationName(ctx))}
	}
	mu.Lock()
	if !listing && !connected {
		mu.Unlock()
		return out, md, err
	}
	fields = append(fields,
		zap.Int64("at_ms", start.Sub(traceStart).Milliseconds()),
		zap.Int64("ms", took.Milliseconds()),
		zap.Bool("reused", reused),
		zap.Int64("tls_ms", handshake.Milliseconds()),
	)
	mu.Unlock()
	if err != nil {
		fields = append(fields, zap.Error(err))
	}
	zap.L().Debug(msg, fields...)
	return out, md, err
}
