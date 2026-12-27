package main

import (
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sethkor/s3kor/internal/checksum"
)

// https://github.com/sethkor/s3kor/issues/116: --size-only and --checksum are one choice each, not both.
func TestSyncCompareMode(t *testing.T) {
	tests := []struct {
		sizeOnly, checksum bool
		want               compareMode
		wantErr            bool
	}{
		{false, false, compareTimeAndSize, false},
		{true, false, compareSizeOnly, false},
		{false, true, compareChecksum, false},
		{true, true, 0, true},
	}
	for _, tt := range tests {
		got, err := syncCompareMode(tt.sizeOnly, tt.checksum)
		if (err != nil) != tt.wantErr || (err == nil && got != tt.want) {
			t.Errorf("syncCompareMode(%v, %v) = %v, %v; want %v, error %v", tt.sizeOnly, tt.checksum, got, err, tt.want, tt.wantErr)
		}
	}
}

// What each mode decides from the listings alone, for a destination that exists.
func TestQuickVerdict(t *testing.T) {
	now := time.Now()
	older, newer := now.Add(-time.Hour), now.Add(time.Hour)
	dest := newObjDateSize
	tests := []struct {
		name        string
		mode        compareMode
		dest        objDateSize
		srcModified time.Time
		srcSize     int64
		want        verdict
	}{
		{"default: destination newer, same size", compareTimeAndSize, dest(now, 5), older, 5, verdictSkip},
		{"default: source newer (a touch)", compareTimeAndSize, dest(now, 5), newer, 5, verdictCopy},
		{"default: same time", compareTimeAndSize, dest(now, 5), now, 5, verdictSkip},
		{"default: same time, size differs", compareTimeAndSize, dest(now, 6), now, 5, verdictCopy},
		{"default: neither has a time", compareTimeAndSize, dest(time.Time{}, 5), time.Time{}, 5, verdictCopy},
		{"default: both past what UnixNano holds", compareTimeAndSize, dest(time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC), 5),
			time.Date(2600, 1, 1, 0, 0, 0, 0, time.UTC), 5, verdictCopy},
		// UnixNano wraps outside about 1678 to 2262: a destination dated before that is still older, and one after it
		// still newer.
		{"default: destination in 1500", compareTimeAndSize, dest(time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC), 5), now, 5, verdictCopy},
		{"default: destination in 2500", compareTimeAndSize, dest(time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC), 5), now, 5, verdictSkip},
		{"default: source in 2500", compareTimeAndSize, dest(now, 5), time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC), 5, verdictCopy},
		{"default: size differs", compareTimeAndSize, dest(now, 6), older, 5, verdictCopy},
		{"size-only: same size, source newer", compareSizeOnly, dest(now, 5), newer, 5, verdictSkip},
		{"size-only: same size, destination newer", compareSizeOnly, dest(now, 5), older, 5, verdictSkip},
		{"size-only: size differs", compareSizeOnly, dest(now, 6), older, 5, verdictCopy},
		{"checksum: same size, source newer", compareChecksum, dest(now, 5), newer, 5, verdictCheck},
		{"checksum: same size, destination newer", compareChecksum, dest(now, 5), older, 5, verdictCheck},
		{"checksum: size differs", compareChecksum, dest(now, 6), older, 5, verdictCopy},
	}
	for _, tt := range tests {
		if got := tt.mode.quick(tt.dest, tt.srcModified, tt.srcSize, true); got != tt.want {
			t.Errorf("%s: quick = %v, want %v", tt.name, got, tt.want)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/366: a same-sized pair with the same time is up to date when one side is
// local, and copied from S3 to S3, where a copy always has a time of its own.
func TestEqualTimeSkips(t *testing.T) {
	now := time.Now()
	for _, tt := range []struct {
		name, source, dest string
		want               string
	}{
		{"download", "s3", "", "skip"},
		{"upload", "", "s3", "skip"},
		{"S3 to S3", "s3", "s3", "copy"},
	} {
		// --checksum's fallback, for a pair it can't compare by content, follows the same rule as the default mode.
		for _, mode := range []compareMode{compareTimeAndSize, compareChecksum} {
			sy := &BucketSyncer{BucketCopier: &BucketCopier{source: url.URL{Scheme: tt.source}, dest: url.URL{Scheme: tt.dest},
				threads: make(semaphore, 1), rep: &recordingReporter{}}}
			sy.withCompare(mode)
			var got string
			sy.decide(true, newObjDateSize(now, 5), now, 5, "k", func() string { return "dst/k" },
				func() (checksum.Result, string) { return checksum.Unknown, "a reason" },
				func() { got = "copy" }, func() { got = "skip" })
			sy.checker.wait()
			if got != tt.want {
				t.Errorf("%s, mode %d: %s, want %s", tt.name, mode, got, tt.want)
			}
		}
	}
}

// https://github.com/sethkor/s3kor/issues/116: --checksum decides same-sized pairs by content, copies or skips the
// rest from the listings, and falls back to the default rule, warning once, where content can't be compared.
func TestDecideChecksum(t *testing.T) {
	now := time.Now()
	size := int64(5)
	destNewer := newObjDateSize(now.Add(time.Hour), size)
	destOlder := newObjDateSize(now.Add(-time.Hour), size)
	rep := &recordingReporter{}
	sy := &BucketSyncer{BucketCopier: &BucketCopier{threads: make(semaphore, 4), rep: rep}}
	sy.withCompare(compareChecksum)

	var mu sync.Mutex
	got := map[string]string{}
	compared := 0
	run := func(name string, found bool, dest objDateSize, srcSize int64, result checksum.Result) {
		sy.decide(found, dest, now, srcSize, name, func() string { return "dst/" + name }, func() (checksum.Result, string) {
			mu.Lock()
			compared++
			mu.Unlock()
			return result, "a reason"
		}, func() {
			mu.Lock()
			defer mu.Unlock()
			got[name] = "copy"
		}, func() {
			mu.Lock()
			defer mu.Unlock()
			got[name] = "skip"
		})
	}
	run("new", false, objDateSize{}, 5, checksum.Same)
	run("resized", true, destNewer, 6, checksum.Same)
	run("same content, source touched", true, destOlder, 5, checksum.Same)
	run("edited, destination newer", true, destNewer, 5, checksum.Differs)
	run("unknown, destination newer", true, destNewer, 5, checksum.Unknown)
	run("unknown, source newer", true, destOlder, 5, checksum.Unknown)
	run("unproven, destination newer", true, destNewer, 5, checksum.Unproven)
	sy.checker.wait()

	want := map[string]string{
		"new": "copy", "resized": "copy", "same content, source touched": "skip", "edited, destination newer": "copy",
		"unknown, destination newer": "skip", "unknown, source newer": "copy",
		"unproven, destination newer": "copy",
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s: %s, want %s", name, got[name], w)
		}
	}
	if compared != 5 {
		t.Errorf("compared %d pairs, want only the 5 of the same size", compared)
	}
	if len(rep.notes) != 1 || !strings.Contains(rep.notes[0], "a reason") || !strings.Contains(rep.notes[0], "unknown") {
		t.Errorf("notes %q, want one warning naming the first pair and why", rep.notes)
	}
}

// Without --checksum nothing is read: the listings decide, and there is no checker to wait for.
func TestDecideWithoutChecksum(t *testing.T) {
	now := time.Now()
	size := int64(5)
	destOlder := newObjDateSize(now.Add(-time.Hour), size)
	for _, mode := range []compareMode{compareTimeAndSize, compareSizeOnly} {
		sy := &BucketSyncer{BucketCopier: &BucketCopier{threads: make(semaphore, 4), rep: &recordingReporter{}}}
		sy.withCompare(mode)
		var got string
		sy.decide(true, destOlder, now, 5, "f", func() string { return "dst/f" }, func() (checksum.Result, string) {
			t.Errorf("mode %v compared content", mode)
			return checksum.Unknown, ""
		}, func() { got = "copy" }, func() { got = "skip" })
		sy.checker.wait()
		want := map[compareMode]string{compareTimeAndSize: "copy", compareSizeOnly: "skip"}[mode]
		if got != want {
			t.Errorf("mode %v, source newer and same size: %s, want %s", mode, got, want)
		}
	}
}

// An entry gives back the time it was made with (syncdelete's --newer-than and --older-than read it), the zero time
// for none, and the end of the range for a time UnixNano can't hold.
func TestObjDateSizeModTime(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name    string
		in, out time.Time
	}{
		{"a time", now, now},
		{"none", time.Time{}, time.Time{}},
		{"before 1678", time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC), minNanoTime},
		{"after 2262", time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC), maxNanoTime},
	}
	for _, tt := range tests {
		if got := newObjDateSize(tt.in, 5).modTime(); !got.Equal(tt.out) {
			t.Errorf("%s: modTime() = %v, want %v", tt.name, got, tt.out)
		}
	}
}
