package main

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"syscall"
)

// Exit codes. Only main exits; everything else returns an error.
const (
	exitOK     = 0 // success
	exitFailed = 1 // the command ran, but some (or all) objects failed
	exitUsage  = 2 // usage or setup error: bad arguments, credentials, a bucket that can't be found
)

// setupError marks an error found before any object was touched, such as a bad argument or a missing bucket.
type setupError struct {
	err error
}

func (se setupError) Error() string { return se.err.Error() }
func (se setupError) Unwrap() error { return se.err }

func asSetupError(err error) error {
	if err == nil {
		return nil
	}
	return setupError{err: err}
}

func (ce copyError) Unwrap() error { return ce.error }

func (cel copyErrorList) Unwrap() []error {
	errs := make([]error, len(cel.errorList))
	for i, e := range cel.errorList {
		errs[i] = e
	}
	return errs
}

func (de deleteError) Unwrap() error { return de.error }

func (del deleteErrorList) Unwrap() []error {
	errs := make([]error, len(del.errorList))
	for i, e := range del.errorList {
		errs[i] = e
	}
	return errs
}

// exitCode picks the exit code for a command's result.
func exitCode(err error) int {
	if err == nil {
		return exitOK
	}
	var se setupError
	if errors.As(err, &se) {
		return exitUsage
	}
	return exitFailed
}

// isTooManyOpenFiles reports whether err is, or holds, "too many open files" (EMFILE). The directory walker
// (github.com/iafan/cwalk) doesn't let its errors be unwrapped, so its text is checked too. Windows reports the
// limit as ERROR_TOO_MANY_OPEN_FILES, which this doesn't match.
func isTooManyOpenFiles(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.EMFILE) || strings.Contains(err.Error(), syscall.EMFILE.Error())
}

// failureCount is the number of objects in a list of per-object errors, or 0 for any other error.
func failureCount(err error) int {
	var cel copyErrorList
	if errors.As(err, &cel) {
		return len(cel.errorList)
	}
	var del deleteErrorList
	if errors.As(err, &del) {
		return len(del.errorList)
	}
	return 0
}

// reportError writes a command's error to w (stderr in main) and returns the exit code to use.
func reportError(w io.Writer, err error) int {
	if err == nil {
		return exitOK
	}
	for _, line := range strings.Split(strings.TrimRight(err.Error(), "\n"), "\n") {
		_, _ = fmt.Fprintln(w, "s3kor: error:", line)
	}
	if n := failureCount(err); n > 0 {
		_, _ = fmt.Fprintf(w, "s3kor: %d failed\n", n)
	}
	if isTooManyOpenFiles(err) {
		_, _ = fmt.Fprintln(w, "s3kor: hit the open files limit: lower --concurrent or raise the limit (ulimit -n)")
	}
	return exitCode(err)
}
