package main

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/aws/smithy-go"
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

// differencesFound is compare's result when the two sides differ: exit 1, with nothing more on stderr, as compare
// has listed the differences already. Any failure exits 2 instead (compare).
type differencesFound struct{ n int64 }

func (d differencesFound) Error() string { return fmt.Sprintf("%d differences", d.n) }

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

// isTooManyOpenFiles reports whether err is, or holds, "too many open files": EMFILE, or ERROR_TOO_MANY_OPEN_FILES
// on Windows (errTooManyOpenFiles). The directory walker (github.com/iafan/cwalk) doesn't let its errors be
// unwrapped, so its text is checked too.
func isTooManyOpenFiles(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, errTooManyOpenFiles) || strings.Contains(err.Error(), errTooManyOpenFiles.Error())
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

// archivedCount is how many of the objects in err failed because S3 won't read them until they're restored:
// InvalidObjectState, from GetObject or CopyObject on a GLACIER or DEEP_ARCHIVE object, or one in an
// Intelligent-Tiering archive tier (https://github.com/sethkor/s3kor/issues/187). A list of per-object errors counts
// each object once.
func archivedCount(err error) int {
	for err != nil {
		if multi, ok := err.(interface{ Unwrap() []error }); ok {
			n := 0
			for _, e := range multi.Unwrap() {
				n += archivedCount(e)
			}
			return n
		}
		// Checked one link at a time rather than with errors.As, which would look past a list without counting it.
		if ae, ok := err.(smithy.APIError); ok && ae.ErrorCode() == "InvalidObjectState" {
			return 1
		}
		err = errors.Unwrap(err)
	}
	return 0
}

// reportError writes a command's error to w (stderr in main) and returns the exit code to use.
func reportError(w io.Writer, err error) int {
	if err == nil {
		return exitOK
	}
	if errors.As(err, new(differencesFound)) {
		return exitFailed
	}
	for _, line := range strings.Split(strings.TrimRight(err.Error(), "\n"), "\n") {
		_, _ = fmt.Fprintln(w, "s3kor: error:", line)
	}
	if n := failureCount(err); n > 0 {
		_, _ = fmt.Fprintf(w, "s3kor: %d failed\n", n)
	}
	if n := archivedCount(err); n > 0 {
		what, it := fmt.Sprintf("%d objects are", n), "them"
		if n == 1 {
			what, it = "1 object is", "it"
		}
		_, _ = fmt.Fprintf(w, "s3kor: %s archived (GLACIER, DEEP_ARCHIVE or an Intelligent-Tiering archive tier) and "+
			"can't be read until restored: restore %s first (aws s3api restore-object; it takes hours), then run this "+
			"again, or skip %s with --skip-archived (cp, mv and sync)\n", what, it, it)
	}
	if isTooManyOpenFiles(err) {
		_, _ = fmt.Fprintln(w, "s3kor: hit the open files limit: lower --concurrent, or raise the hard limit (ulimit -Hn on Linux; kern.maxfilesperproc on macOS)")
	}
	return exitCode(err)
}
