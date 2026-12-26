package main

import (
	"net/http"
	"slices"
	"strings"
	"testing"
)

func init() {
	wantFlags["cp"] = slices.Concat([]string{"recursive r False", "tar  ", "tar-manifest  ", "tar-split  ", "version-id  ", "expected-size  ", "parallel-listing  true"}, uploadFlags,
		transferSizeFlagNames, objectPropsFlagNames, overwriteFlagNames, []string{"skip-archived  ", "follow-symlinks  false",
			"max-bandwidth  "}, selectFlagNames, keyListFlagNames)
}

// https://github.com/sethkor/s3kor/issues/159: cp without -r lists every key its source prefixes, so runCp refuses
// filters on a source that is a bare prefix (exit 2), before any request, as -r does; a folder, a wildcard, the whole
// bucket, a local source and --version-id (one exact key) aren't refused by it. A destination naming the copy is
// refused the same way, though only that key would be listed: the rule doesn't depend on the destination.
func TestCpFiltersNeedFolder(t *testing.T) {
	src, dst, rec, vid, tar, rules, conc := *cpSource, *cpDestination, *cpRecursive, *cpVersionID, *cpTar, cpSelect.rules,
		*cpConcurrent
	defer func() {
		*cpSource, *cpDestination, *cpRecursive, *cpVersionID, *cpTar, cpSelect.rules, *cpConcurrent = src, dst, rec, vid,
			tar, rules, conc
	}()
	folder := t.TempDir()
	*cpRecursive, *cpTar, *cpConcurrent = false, "", 4
	cpSelect.rules = []filterRule{{pattern: "secret/*", glob: mustGlob(t, "secret/*", true)}}
	for _, tc := range []struct {
		source, versionID string
		refused           bool
		dest              string // "" for a local folder
	}{
		{"s3://b/x.txt", "", true, "s3://c/y.txt"}, // naming the copy: refused too, whatever the destination
		{"s3://b/logs", "", true, ""},
		{"s3://b/a/report.csv", "", true, ""},
		{"s3://b/logs", "v1", false, ""},
		{"s3://b/logs/", "", false, ""},
		{"s3://b/logs/*.gz", "", false, ""},
		{"s3://b", "", false, ""},
		{"s3://b/", "", false, ""},
	} {
		*cpSource, *cpVersionID, *cpDestination = tc.source, tc.versionID, tc.dest
		if tc.dest == "" {
			*cpDestination = folder
		}
		fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 403, nil, s3Error("AccessDenied") }}
		var err error
		waitOrFail(t, func() { err = runCp(offlineSessionWith(t, fake), nil) })
		refused := err != nil &&
			strings.Contains(err.Error(), "cp without -r takes --include and --exclude only with a source ending in /")
		if refused != tc.refused || (refused && (exitCode(err) != exitUsage || len(fake.calls) != 0)) {
			t.Errorf("cp %s (--version-id %q) with a filter: %v, %d requests; want refused before any request: %v",
				tc.source, tc.versionID, err, len(fake.calls), tc.refused)
		}
	}
	// A stream destination gets the stream's own refusal, not this one, whose advice (a folder or a wildcard) the
	// stream would refuse in turn.
	savedTerminal := stdoutTerminal
	defer func() { stdoutTerminal = savedTerminal }()
	stdoutTerminal = func() bool { return false }
	*cpSource, *cpVersionID, *cpDestination = "s3://b/logs", "", stdio
	fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 403, nil, s3Error("AccessDenied") }}
	var err error
	waitOrFail(t, func() { err = runCp(offlineSessionWith(t, fake), nil) })
	if err == nil || !strings.Contains(err.Error(), "the size and date filters, --start-after and --stop-at have no use with it") ||
		exitCode(err) != exitUsage || len(fake.calls) != 0 {
		t.Errorf("cp s3://b/logs - with a filter: %v, %d requests; want the stream's refusal before any request", err,
			len(fake.calls))
	}
	if err := cpFiltersNeedFolder("s3://b/logs", nil, false); err != nil {
		t.Errorf("no filters: %v", err)
	}
	if err := cpFiltersNeedFolder("/tmp/logs", &selectFlags{rules: cpSelect.rules}, false); err != nil {
		t.Errorf("a local source: %v", err)
	}
}
