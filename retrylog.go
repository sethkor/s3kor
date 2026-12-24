package main

import (
	"context"
	"errors"
	"time"

	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// attemptError is an attempt's error with the operation it was for, which the SDK doesn't tell a retryer. It reads as
// the error it wraps.
type attemptError struct {
	operation string
	err       error
}

func (e *attemptError) Error() string { return e.err.Error() }
func (e *attemptError) Unwrap() error { return e.err }

// nameAttempts wraps each failed attempt's error in an attemptError, for logRetry, at debug level only. It goes just
// inside the SDK's retry loop.
func nameAttempts(stack *middleware.Stack) error {
	const loop = "Retry"
	if _, ok := stack.Finalize.Get(loop); !ok {
		return nil // an operation that isn't retried
	}
	return stack.Finalize.Insert(middleware.FinalizeMiddlewareFunc("s3korNameAttempts",
		func(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (
			middleware.FinalizeOutput, middleware.Metadata, error) {
			out, md, err := next.HandleFinalize(ctx, in)
			if err != nil && zap.L().Core().Enabled(zapcore.DebugLevel) {
				err = &attemptError{operation: awsmiddleware.GetOperationName(ctx), err: err}
			}
			return out, md, err
		}), loop, middleware.After)
}

// logRetry logs, at debug level only (--debug), that attempt failed with err and is tried again after wait, as "retry"
// with the operation, the error's code (or, for one without, such as a dropped connection, its text) and the attempt
// that failed. A server's X-Amz-Retry-After, which the SDK applies later, can make the real wait up to 5 s longer.
func logRetry(attempt int, err error, wait time.Duration) {
	if !zap.L().Core().Enabled(zapcore.DebugLevel) {
		return
	}
	operation := ""
	var ae *attemptError
	if errors.As(err, &ae) {
		operation = ae.operation
	}
	code := err.Error()
	var api smithy.APIError
	if errors.As(err, &api) {
		code = api.ErrorCode()
	}
	zap.L().Debug("retry", zap.String("operation", operation), zap.String("code", code), zap.Int("attempt", attempt),
		zap.Int64("wait_ms", wait.Milliseconds()))
}
