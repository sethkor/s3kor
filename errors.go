package main

import (
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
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
	return len(archivedClasses(err))
}

// archivedClasses gives, for each object archivedCount counts, its storage class as archivedClass names it, or "" where
// the error doesn't say.
func archivedClasses(err error) []string {
	for err != nil {
		if multi, ok := err.(interface{ Unwrap() []error }); ok {
			var classes []string
			for _, e := range multi.Unwrap() {
				classes = append(classes, archivedClasses(e)...)
			}
			return classes
		}
		// An object whose tar entry had started when its read failed is archived as zeros, not refused (tar.go).
		if _, ok := err.(entryStartedError); ok {
			return nil
		}
		// Checked one link at a time rather than with errors.As, which would look past a list without counting it.
		if ae, ok := err.(smithy.APIError); ok && ae.ErrorCode() == "InvalidObjectState" {
			return []string{archivedClass(ae)}
		}
		err = errors.Unwrap(err)
	}
	return nil
}

// archivedClass names the storage class in S3's InvalidObjectState error, as archivedTier gives it: e.g. DEEP_ARCHIVE,
// or INTELLIGENT_TIERING (ARCHIVE_ACCESS). "" where the error gives none.
func archivedClass(err error) string {
	class, tier := archivedTier(err)
	if tier != "" {
		class += " (" + tier + ")"
	}
	return class
}

// archivedTier is the storage class and, for Intelligent-Tiering, the access tier in S3's InvalidObjectState error
// (its body's StorageClass and AccessTier), so no HeadObject is needed to say which. Every S3 operation's
// InvalidObjectState comes back as types.InvalidObjectState: the SDK looks the error code up in the whole service's
// registry, not the operation's errors. Both are "" where the error gives none: an S3-compatible store may send only
// the code.
func archivedTier(err error) (class, tier string) {
	var ios *types.InvalidObjectState
	if !errors.As(err, &ios) {
		return "", ""
	}
	class, tier = string(ios.StorageClass), string(ios.AccessTier)
	if class == "" && tier != "" {
		class = string(types.StorageClassIntelligentTiering)
	}
	return class, tier
}

// archivedSummary is reportError's count of archived objects by class, e.g. "(DEEP_ARCHIVE: 1, GLACIER: 1)", or
// "(DEEP_ARCHIVE)" for one object; with no class known, the classes that can be archived.
func archivedSummary(classes []string) string {
	counts := map[string]int{}
	known := false
	for _, c := range classes {
		if c == "" {
			c = "class not given"
		} else {
			known = true
		}
		counts[c]++
	}
	if !known {
		return "(GLACIER, DEEP_ARCHIVE or an Intelligent-Tiering archive tier)"
	}
	if len(classes) == 1 {
		return "(" + classes[0] + ")"
	}
	names := make([]string, 0, len(counts))
	for c := range counts {
		names = append(names, c)
	}
	sort.Strings(names)
	for i, c := range names {
		names[i] = fmt.Sprintf("%s: %d", c, counts[c])
	}
	return "(" + strings.Join(names, ", ") + ")"
}

// reportError writes a command's error to w (stderr in main) and returns the exit code to use. canSkipArchived is
// whether the command takes --skip-archived (skipArchivedApplies), which the note on archived objects then offers.
func reportError(w io.Writer, err error, canSkipArchived bool) int {
	if err == nil {
		return exitOK
	}
	if errors.As(err, new(differencesFound)) {
		return exitFailed
	}
	for _, line := range errorLines(err) {
		_, _ = fmt.Fprintln(w, "s3kor: error:", line)
	}
	if n := failureCount(err); n > 0 {
		_, _ = fmt.Fprintf(w, "s3kor: %d failed\n", n)
	}
	if classes := archivedClasses(err); len(classes) > 0 {
		n := len(classes)
		what, it := fmt.Sprintf("%d objects are", n), "them"
		if n == 1 {
			what, it = "1 object is", "it"
		}
		skip := ""
		if canSkipArchived {
			skip = fmt.Sprintf(", or skip %s with --skip-archived", it)
		}
		_, _ = fmt.Fprintf(w, "s3kor: %s archived %s and "+
			"can't be read until restored: restore %s first (s3kor restore; it takes hours), then run this "+
			"again%s\n", what, archivedSummary(classes), it, skip)
	}
	for _, note := range expiredNotes(err) {
		_, _ = fmt.Fprintln(w, "s3kor:", note)
	}
	if isTooManyOpenFiles(err) {
		_, _ = fmt.Fprintln(w, "s3kor: hit the open files limit: lower --concurrent, or raise the hard limit (ulimit -Hn on Linux; kern.maxfilesperproc on macOS)")
	}
	return exitCode(err)
}
