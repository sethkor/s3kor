//go:build awsintegration

package main

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestAWSFilesFrom: --files-from (https://github.com/sethkor/s3kor/issues/371) where it relies on what real S3 answers
// for a key that isn't there: a 404 to a HeadObject, which fails cp's key alone, and success to a DeleteObjects, which
// in this versioned bucket leaves a delete marker. Keys with *, a space and a newline are taken as they are.
func TestAWSFilesFrom(t *testing.T) {
	needAWS(t)
	p := testPrefix(t)
	uri := s3uri(awsMain, p)
	names := []string{"a", "k*", "one\ntwo", "sp ace"}
	control := "c\x01d"
	for _, n := range append(slices.Clone(names), "kept") {
		runOK(t, runS3korAWS(t, []byte(n), "cp", "--raw", "-", uri+n))
	}
	list := []byte(strings.Join(append(slices.Clone(names), "gone"), "\x00"))

	dst := p + "copy/"
	res := runS3korAWS(t, list, "cp", "--from0", "--files-from", "-", uri, s3uri(awsMain, dst))
	if res.code != exitFailed || !strings.Contains(res.stderr, uri+"gone: no such object") ||
		!strings.Contains(res.stderr, "s3kor: 1 failed") {
		t.Errorf("cp: exit %d, stderr %q; want 1, for the missing key alone", res.code, res.stderr)
	}
	if got := listKeys(t, awsMain, dst); !slices.Equal(got, names) {
		t.Errorf("copied %q, want %q", got, names)
	}
	res = runS3korAWS(t, []byte("a\n../a\n"), "cp", "--files-from", "-", uri, filepath.Join(t.TempDir(), "new"))
	if res.code != exitFailed || !strings.Contains(res.stderr, "s3kor: 1 failed") {
		t.Errorf("download: exit %d, stderr %q; want 1, for ../a alone", res.code, res.stderr)
	}

	// A key that a DeleteObjects can't carry goes too, on its own (https://github.com/sethkor/s3kor/issues/391).
	// Its versions go here: the run's cleanup, with the aws CLI's DeleteObjects, can't name them, and fails.
	t.Cleanup(func() { s3korAWS(t, "rm", "--all-versions", uri+control) })
	runOK(t, runS3korAWS(t, []byte("x"), "cp", "-", uri+control))
	runOK(t, runS3korAWS(t, append(list, "\x00"+control...), "rm", "--from0", "--files-from", "-", uri))
	if out := s3korAWS(t, "ls", uri).stdout; strings.Contains(out, control) {
		t.Errorf("after rm: %q, want %q gone", out, control)
	}
	if got := listKeys(t, awsMain, p); !slices.Contains(got, "kept") || slices.ContainsFunc(names, func(n string) bool {
		return slices.Contains(got, n)
	}) {
		t.Errorf("after rm: %q, want kept and the copies", got)
	}
}
