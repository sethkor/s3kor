package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// discardPretty is a pretty reporter that draws to nowhere.
func discardPretty() reporter {
	return &prettyReporter{out: io.Discard, errOut: io.Discard}
}

// testReporter is what -q picks in a test: silent, or else pretty drawing to nowhere.
func testReporter(quiet bool) reporter {
	if quiet {
		return silentReporter{}
	}
	return discardPretty()
}

// recordingReporter records every event, for tests of what the commands report.
type recordingReporter struct {
	mu                sync.Mutex
	layout            layout
	started, finished int
	objects, bytes    int64 // the totals found
	progressed        int64
	events            []objectEvent
	failures          []error
	notes             []string
	eventsAfterFinish int
	foundAfterFinish  int
	eventsBeforeStart int
	notArchived       int64 // restore's objects counted as not archived, without an event each (addNotArchived)
}

func (r *recordingReporter) markRestore() {}

func (r *recordingReporter) addNotArchived(n int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notArchived += n
}

func (r *recordingReporter) start(l layout) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.layout = l
	r.started++
}

func (r *recordingReporter) found(objects, bytes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished > 0 {
		r.foundAfterFinish++
	}
	r.objects += objects
	r.bytes += bytes
}

func (r *recordingReporter) progress(bytes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.progressed += bytes
}

func (r *recordingReporter) done(ev objectEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started == 0 {
		r.eventsBeforeStart++
	}
	if r.finished > 0 {
		r.eventsAfterFinish++
	}
	r.events = append(r.events, ev)
}

func (r *recordingReporter) failed(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = append(r.failures, err)
}

func (r *recordingReporter) note(msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notes = append(r.notes, msg)
}

func (r *recordingReporter) finish() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.finished++
}

// check fails the test unless start and finish came once each, with every event between them.
func (r *recordingReporter) check(t *testing.T) {
	t.Helper()
	if r.started != 1 || r.finished != 1 || r.eventsBeforeStart > 0 || r.eventsAfterFinish > 0 || r.foundAfterFinish > 0 {
		t.Errorf("start %d, finish %d, events before start %d, after finish %d, totals after finish %d; want start "+
			"and finish once, every event between them", r.started, r.finished, r.eventsBeforeStart,
			r.eventsAfterFinish, r.foundAfterFinish)
	}
}

func TestOutputMode(t *testing.T) {
	tests := []struct {
		output                   string
		quiet, verbose, terminal bool
		want                     string
	}{
		{"", false, false, true, outputPretty},
		{"", false, false, false, outputSummary}, // a pipe, a file, a cron or CI log
		{"", true, false, true, outputSilent},
		{"", true, true, false, outputSilent}, // -q beats -v
		{"", false, true, true, outputChatty},
		{outputPretty, true, false, false, outputPretty}, // --output beats both shortcuts
		{outputSilent, false, true, true, outputSilent},
		{outputChatty, false, false, true, outputChatty},
		{outputJSON, true, true, true, outputJSON},
	}
	for _, tt := range tests {
		if got := outputMode(tt.output, tt.quiet, tt.verbose, tt.terminal); got != tt.want {
			t.Errorf("outputMode(%q, quiet %v, verbose %v, terminal %v) = %q, want %q", tt.output, tt.quiet,
				tt.verbose, tt.terminal, got, tt.want)
		}
	}
}

func TestNewReporter(t *testing.T) {
	if _, ok := newReporter(outputSilent, io.Discard, io.Discard, false).(silentReporter); !ok {
		t.Error("silent: not a silentReporter")
	}
	if _, ok := newReporter(outputPretty, io.Discard, io.Discard, false).(*prettyReporter); !ok {
		t.Error("pretty: not a prettyReporter")
	}
	if r, ok := newReporter(outputChatty, io.Discard, io.Discard, false).(*chattyReporter); !ok || r.summaryOnly {
		t.Error("chatty: not a chattyReporter with lines per object")
	}
	if r, ok := newReporter(outputSummary, io.Discard, io.Discard, false).(*chattyReporter); !ok || !r.summaryOnly {
		t.Error("summary: not a summary-only chattyReporter")
	}
	if _, ok := newReporter(outputJSON, io.Discard, io.Discard, false).(*jsonReporter); !ok {
		t.Error("json: not a jsonReporter")
	}
}

func TestUseColor(t *testing.T) {
	env := func(vars map[string]string) func(string) string {
		return func(k string) string { return vars[k] }
	}
	tests := []struct {
		terminal bool
		vars     map[string]string
		want     bool
	}{
		{true, nil, true},
		{false, nil, false},
		{true, map[string]string{"NO_COLOR": "1"}, false},
		{true, map[string]string{"NO_COLOR": ""}, true}, // https://no-color.org: set and not empty
		{true, map[string]string{"TERM": "dumb"}, false},
	}
	for _, tt := range tests {
		if got := useColor(tt.terminal, env(tt.vars)); got != tt.want {
			t.Errorf("useColor(%v, %v) = %v, want %v", tt.terminal, tt.vars, got, tt.want)
		}
	}
}

func TestHumanBytes(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1024: "1.0 KiB", 1536: "1.5 KiB",
		5 * 1024 * 1024: "5.0 MiB", 3 << 30: "3.0 GiB", 2 << 40: "2.0 TiB"} {
		if got := humanBytes(n); got != want {
			t.Errorf("humanBytes(%d) = %q, want %q", n, got, want)
		}
	}
}

func TestSummary(t *testing.T) {
	var tl tally
	tl.add(objectEvent{op: opUpload, bytes: 1024})
	tl.add(objectEvent{op: opUpload, bytes: 1024})
	tl.add(objectEvent{op: opSkip, bytes: 99})
	if got, want := tl.summary(2*time.Second, false), "Done: 2 objects, 2.0 KiB in 2s (1.0 KiB/s), 1 up to date"; got != want {
		t.Errorf("summary = %q, want %q", got, want)
	}
	tl.failures.Add(3)
	got := tl.summary(2*time.Second, true)
	if !strings.Contains(got, "\x1b[32mDone\x1b[0m") || !strings.HasSuffix(got, ", \x1b[31m3 failed\x1b[0m") {
		t.Errorf("coloured summary = %q, want Done in green and 3 failed in red", got)
	}

	var deletes tally // rm: no bytes, so no size or speed
	deletes.add(objectEvent{op: opDelete, src: "s3://b/k"})
	if got, want := deletes.summary(1500*time.Millisecond, false), "Done: 1 object deleted in 1.5s"; got != want {
		t.Errorf("summary = %q, want %q", got, want)
	}

	var mirror tally // sync --delete: copies, deletes and skips counted apart
	mirror.add(objectEvent{op: opUpload, bytes: 1024})
	mirror.add(objectEvent{op: opDelete})
	mirror.add(objectEvent{op: opDelete})
	mirror.add(objectEvent{op: opSkip, bytes: 5})
	if got, want := mirror.summary(time.Second, false), "Done: 1 object, 1.0 KiB in 1s (1.0 KiB/s), 2 deleted, 1 up to date"; got != want {
		t.Errorf("summary = %q, want %q", got, want)
	}

	var dry tally // --dry-run: no speed, as nothing moved
	dry.add(objectEvent{op: opUpload, bytes: 1024, dryRun: true})
	dry.add(objectEvent{op: opDelete, dryRun: true})
	if got, want := dry.summary(time.Second, false), "Dry run: 1 object, 1.0 KiB in 1s, 1 to delete"; got != want {
		t.Errorf("summary = %q, want %q", got, want)
	}
}

// A dry run with nothing to do still says so: switchCommand marks the reporter up front.
func TestDryRunMarkedUpFront(t *testing.T) {
	var out strings.Builder
	c := &chattyReporter{out: &out, errOut: io.Discard, summaryOnly: true}
	var rep reporter = c
	m, ok := rep.(dryRunMarker)
	if !ok {
		t.Fatal("chattyReporter is not a dryRunMarker")
	}
	c.start(layoutCount)
	m.markDryRun()
	c.done(objectEvent{op: opSkip})
	c.finish()
	if got := out.String(); !strings.HasPrefix(got, "Dry run: 0 objects in ") {
		t.Errorf("summary %q, want it to start Dry run", got)
	}
	if _, ok := reporter(discardPretty()).(dryRunMarker); !ok {
		t.Error("prettyReporter is not a dryRunMarker")
	}
}

// json: a dry run's records and summary say so, and a refused --max-delete is an error record.
func TestJSONDryRunAndDeletes(t *testing.T) {
	var out strings.Builder
	rep := newReporter(outputJSON, &out, io.Discard, false)
	rep.start(layoutCount)
	rep.(dryRunMarker).markDryRun()
	rep.done(objectEvent{op: opDelete, src: "s3://b/k", dryRun: true})
	rep.done(objectEvent{op: opUpload, src: "a", dst: "s3://b/a", bytes: 1, dryRun: true})
	rep.failed(copyError{error: errors.New("--delete: 9 to delete, more than --max-delete 1: nothing deleted")})
	rep.finish()
	want := []string{
		`{"schema":2,"op":"delete","src":"s3://b/k","dry_run":true}`,
		`{"schema":2,"op":"upload","src":"a","dst":"s3://b/a","size":1,"dry_run":true}`,
		`{"schema":2,"op":"error","error":"--delete: 9 to delete, more than --max-delete 1: nothing deleted"}`,
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != len(want)+1 || !slices.Equal(lines[:len(want)], want) {
		t.Fatalf("stdout lines\n%s\nwant\n%s\nthen the summary", strings.Join(lines, "\n"), strings.Join(want, "\n"))
	}
	_, summary := parseJSONLines(t, out.String())
	if !summary.DryRun || summary.Deleted == nil || *summary.Deleted != 1 || *summary.Objects != 1 || *summary.Failed != 1 {
		t.Errorf("summary %+v, want a dry run: 1 object, 1 deleted, 1 failed", summary)
	}
}

// --dry-run's lines are marked as the aws CLI marks them.
func TestChattyDryRun(t *testing.T) {
	var out strings.Builder
	c := &chattyReporter{out: &out, errOut: io.Discard}
	c.start(layoutCount)
	c.done(objectEvent{op: opDelete, src: "s3://b/k", dryRun: true})
	c.done(objectEvent{op: opUpload, src: "a", dst: "s3://b/a", bytes: 1, dryRun: true})
	c.finish()
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 || lines[0] != "(dryrun) delete: s3://b/k" || lines[1] != "(dryrun) upload: a to s3://b/a" ||
		!strings.HasPrefix(lines[2], "Dry run: 1 object, 1 B in ") || !strings.HasSuffix(lines[2], ", 1 to delete") {
		t.Errorf("output %q, want two (dryrun) lines and a dry run summary", lines)
	}
}

// fakeTransfer plays one of each kind of event, as a copy, a sync and an rm would send them.
func fakeTransfer(r reporter) {
	r.start(layoutCountAndBytes)
	r.found(4, 30)
	r.done(objectEvent{op: opUpload, src: filepath.Join("src", "a.txt"), dst: "s3://b/a.txt", bytes: 10})
	r.progress(6) // two parts of c.bin
	r.progress(4)
	r.done(objectEvent{op: opCopy, src: "s3://b/c.bin", dst: "s3://d/c.bin", bytes: 10, reported: 10})
	r.done(objectEvent{op: opDownload, src: "s3://b/d.txt", dst: filepath.Join("dst", "d.txt"), bytes: 10})
	r.done(objectEvent{op: opSkip, src: "s3://b/e.txt", bytes: 5})
	r.done(objectEvent{op: opDelete, src: "s3://b/f.txt"})
	r.failed(errors.New("g.txt: AccessDenied"))
	r.note("a note")
	r.finish()
}

func TestChattyReporter(t *testing.T) {
	var out, errOut bytes.Buffer
	fakeTransfer(newReporter(outputChatty, &out, &errOut, true))

	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	want := []string{
		"upload: " + filepath.Join("src", "a.txt") + " to s3://b/a.txt",
		"copy: s3://b/c.bin to s3://d/c.bin",
		"download: s3://b/d.txt to " + filepath.Join("dst", "d.txt"),
		"delete: s3://b/f.txt",
	}
	if len(lines) != len(want)+1 || !slices.Equal(lines[:len(want)], want) {
		t.Fatalf("stdout lines %q, want %q then the summary", lines, want)
	}
	summary := lines[len(want)]
	if !strings.HasPrefix(summary, "Done: 3 objects, 30 B in ") || !strings.HasSuffix(summary, ", 1 deleted, 1 up to date, 1 failed") {
		t.Errorf("summary %q", summary)
	}
	if strings.Contains(out.String(), "\x1b[") {
		t.Errorf("chatty stdout has colour codes: %q", out.String())
	}
	if got := errOut.String(); got != "s3kor: a note\n" {
		t.Errorf("stderr %q, want only the note", got)
	}
}

// summary prints the summary line alone on stdout, and notes on stderr.
func TestSummaryReporter(t *testing.T) {
	var out, errOut bytes.Buffer
	fakeTransfer(newReporter(outputSummary, &out, &errOut, true))
	got := out.String()
	if strings.Count(got, "\n") != 1 || !strings.HasPrefix(got, "Done: 3 objects, 30 B in ") ||
		!strings.HasSuffix(got, ", 1 up to date, 1 failed\n") {
		t.Errorf("stdout %q, want only the summary line", got)
	}
	if strings.Contains(got, "\x1b[") {
		t.Errorf("summary has colour codes: %q", got)
	}
	if errOut.String() != "s3kor: a note\n" {
		t.Errorf("stderr %q, want only the note", errOut.String())
	}
}

// parseJSONLines parses json output: every line a JSON object of the current schema, the last the summary. It returns
// the others in order, and the summary.
func parseJSONLines(t *testing.T, out string) ([]jsonRecord, jsonRecord) {
	t.Helper()
	var records []jsonRecord
	for _, line := range strings.Split(strings.TrimSuffix(out, "\n"), "\n") {
		var rec jsonRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("line %q is not JSON: %v", line, err)
		}
		if rec.Schema != jsonSchema {
			t.Errorf("line %q: schema %d, want %d", line, rec.Schema, jsonSchema)
		}
		records = append(records, rec)
	}
	last := records[len(records)-1]
	if last.Op != "summary" || last.Objects == nil || last.Bytes == nil || last.Skipped == nil || last.Kept == nil ||
		last.Failed == nil || last.Seconds == nil {
		t.Fatalf("last line %+v, want the summary with all its fields", last)
	}
	return records[:len(records)-1], last
}

// json prints a JSON object per object and failure, then the summary, on stdout, and the note alone on stderr.
func TestJSONReporter(t *testing.T) {
	var out, errOut bytes.Buffer
	fakeTransfer(newReporter(outputJSON, &out, &errOut, true))

	want := []string{
		`{"schema":2,"op":"upload","src":` + jsonString(filepath.Join("src", "a.txt")) + `,"dst":"s3://b/a.txt","size":10}`,
		`{"schema":2,"op":"copy","src":"s3://b/c.bin","dst":"s3://d/c.bin","size":10}`,
		`{"schema":2,"op":"download","src":"s3://b/d.txt","dst":` + jsonString(filepath.Join("dst", "d.txt")) + `,"size":10}`,
		`{"schema":2,"op":"skip","src":"s3://b/e.txt","size":5}`,
		`{"schema":2,"op":"delete","src":"s3://b/f.txt"}`,
		`{"schema":2,"op":"error","error":"g.txt: AccessDenied"}`,
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != len(want)+1 || !slices.Equal(lines[:len(want)], want) {
		t.Fatalf("stdout lines\n%s\nwant\n%s\nthen the summary", strings.Join(lines, "\n"), strings.Join(want, "\n"))
	}
	_, summary := parseJSONLines(t, out.String())
	if *summary.Objects != 3 || *summary.Bytes != 30 || *summary.Skipped != 1 || summary.Deleted == nil ||
		*summary.Deleted != 1 || *summary.Failed != 1 || summary.DryRun {
		t.Errorf("summary %+v, want 3 objects, 30 bytes, 1 skipped, 1 deleted, 1 failed, not a dry run", summary)
	}
	if strings.Contains(out.String(), "\x1b[") {
		t.Errorf("json stdout has colour codes: %q", out.String())
	}
	if got := errOut.String(); got != "s3kor: a note\n" {
		t.Errorf("stderr %q, want only the note", got)
	}
}

func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// end closes the stream with a summary when the command stopped before finishing (a setup error, ls), reporting its
// error first, and adds nothing to a stream already finished. A key with & or < prints as it is.
func TestJSONReporterEnd(t *testing.T) {
	var out bytes.Buffer
	j := newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	j.end(errors.New("no such file: a&b<c"))
	records, summary := parseJSONLines(t, out.String())
	if len(records) != 1 || records[0] != (jsonRecord{Schema: jsonSchema, Op: "error", Error: "no such file: a&b<c"}) {
		t.Errorf("records %+v, want the one error", records)
	}
	if *summary.Failed != 1 || *summary.Objects != 0 || *summary.Seconds != 0 {
		t.Errorf("summary %+v, want 1 failed, nothing done, 0 s (never started)", summary)
	}
	if !strings.Contains(out.String(), "a&b<c") {
		t.Errorf("stdout %q: & and < escaped", out.String())
	}

	out.Reset()
	j = newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	j.start(layoutCount)
	j.failed(errors.New("k: AccessDenied"))
	j.finish()
	j.end(errors.New("k: AccessDenied"))
	j.end(nil)
	if records, summary := parseJSONLines(t, out.String()); len(records) != 1 || *summary.Failed != 1 {
		t.Errorf("records %+v, summary %+v: want the error once and one summary", records, summary)
	}

	out.Reset()
	j = newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	j.start(layoutCount)
	j.end(nil)
	if records, summary := parseJSONLines(t, out.String()); len(records) != 0 || *summary.Failed != 0 {
		t.Errorf("records %+v, summary %+v: want the summary alone", records, summary)
	}
}

// A kept object (cp --no-clobber, --if-*) is a kept record with its size, and counts under kept, not objects.
func TestJSONReporterKept(t *testing.T) {
	var out bytes.Buffer
	r := newReporter(outputJSON, &out, io.Discard, false)
	r.start(layoutCountAndBytes)
	r.done(objectEvent{op: opKept, src: "s3://b/k", dst: "s3://d/k", bytes: 4})
	r.finish()
	records, summary := parseJSONLines(t, out.String())
	four := int64(4)
	if len(records) != 1 || records[0].Op != "kept" || records[0].Src != "s3://b/k" || records[0].Dst != "s3://d/k" ||
		records[0].Size == nil || *records[0].Size != four {
		t.Errorf("records %+v, want one kept record of 4 bytes", records)
	}
	if summary.Kept == nil || *summary.Kept != 1 || *summary.Objects != 0 || *summary.Bytes != 0 {
		t.Errorf("summary %+v, want 1 kept, no objects", summary)
	}
}

// An error about one object names it: src for the S3 object read or the object a delete refused (with its version),
// dst for the S3 object written. Any other error has the message alone.
func TestJSONErrorNamesObject(t *testing.T) {
	cause := errors.New("AccessDenied")
	tests := []struct {
		err                 error
		src, dst, versionID string
	}{
		{copyError{error: cause, download: &transfermanager.DownloadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")}},
			"s3://b/k", "", ""},
		{copyError{error: cause, upload: &transfermanager.UploadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")}},
			"", "s3://b/k", ""},
		{copyError{error: cause, multi: &MultiCopyInput{Bucket: aws.String("a"), Key: aws.String("x"),
			Input: &s3.CopyObjectInput{Bucket: aws.String("b"), Key: aws.String("y")}}}, "s3://a/x", "s3://b/y", ""},
		{deleteError{error: keyFailed{uri: "s3://b/k", versionID: "v1", code: "AccessDenied", message: "no"}},
			"s3://b/k", "", "v1"},
		{objectError{err: cause, src: "s3://b/k", versionID: "v1"}, "s3://b/k", "", "v1"},
		{copyError{error: cause}, "", "", ""},
		{cause, "", "", ""},
	}
	for _, tt := range tests {
		var out bytes.Buffer
		j := newReporter(outputJSON, &out, io.Discard, false)
		j.start(layoutCount)
		j.failed(tt.err)
		j.finish()
		records, _ := parseJSONLines(t, out.String())
		want := jsonRecord{Schema: jsonSchema, Op: "error", Error: tt.err.Error(), Src: tt.src, Dst: tt.dst,
			VersionID: tt.versionID}
		if len(records) != 1 || records[0] != want {
			t.Errorf("%v: records %+v, want %+v", tt.err, records, want)
		}
	}
}

func TestSilentReporter(t *testing.T) {
	var out, errOut bytes.Buffer
	fakeTransfer(newReporter(outputSilent, &out, &errOut, true))
	if out.Len() > 0 || errOut.Len() > 0 {
		t.Errorf("stdout %q, stderr %q; want nothing", out.String(), errOut.String())
	}
}

func TestPrettyReporter(t *testing.T) {
	var out, errOut bytes.Buffer
	p := newReporter(outputPretty, &out, &errOut, false).(*prettyReporter)
	fakeTransfer(p)

	// The parts of c.bin moved the size bar; its done event mustn't count them again.
	if got := p.count.Current(); got != 5 {
		t.Errorf("Files bar %d, want 5 (the skipped object counts: the sync totals include it)", got)
	}
	if got := p.size.Current(); got != 30 {
		t.Errorf("Size bar %d, want 30", got)
	}
	if !p.count.Completed() || !p.size.Completed() {
		t.Error("bars not completed by finish")
	}
	if !strings.Contains(out.String(), "Done: 3 objects, 30 B in ") || !strings.Contains(out.String(), ", 1 failed\n") {
		t.Errorf("stdout has no summary: %q", out.String())
	}
	if got := errOut.String(); got != "s3kor: a note\n" {
		t.Errorf("stderr %q, want only the note", got)
	}
}

// An archived skip's size counts on the size bar, which is then full without finish, and not in the summary; a skip of an
// object up to date counts nothing (https://github.com/sethkor/s3kor/issues/225).
func TestPrettyArchivedSkipFillsSizeBar(t *testing.T) {
	var out bytes.Buffer
	p := newReporter(outputPretty, &out, io.Discard, false).(*prettyReporter)
	p.start(layoutCountAndBytes)
	p.found(2, 30)
	p.done(objectEvent{op: opDownload, bytes: 10})
	p.done(objectEvent{op: opSkip, reason: reasonArchived, bytes: 20})
	p.done(objectEvent{op: opSkip, bytes: 5})
	if got := p.size.Current(); got != 30 {
		t.Errorf("Size bar %d, want 30", got)
	}
	p.finish()
	if got := out.String(); !strings.Contains(got, "Done: 1 object, 10 B in ") ||
		!strings.Contains(got, ", 1 skipped (archived)") {
		t.Errorf("summary %q, want 1 object of 10 B and 1 skipped (archived)", got)
	}
}

// restore's not-archived count reaches the pretty summary without an event each (restoreMarker).
func TestPrettyRestoreNotArchived(t *testing.T) {
	var out bytes.Buffer
	p := newReporter(outputPretty, &out, io.Discard, false).(*prettyReporter)
	p.markRestore()
	p.start(layoutCount)
	p.addNotArchived(5)
	p.finish()
	if !strings.Contains(out.String(), "Done: 0 objects restore requested in ") ||
		!strings.Contains(out.String(), ", 5 not archived") {
		t.Errorf("summary %q, want restore's, with 5 not archived", out.String())
	}
}

// A count-only layout (sync, rm) has no size bar.
func TestPrettyReporterCountOnly(t *testing.T) {
	p := discardPretty().(*prettyReporter)
	p.start(layoutCount)
	p.found(1, 100)
	p.progress(50)
	p.done(objectEvent{op: opDownload, bytes: 100})
	p.finish()
	if p.size != nil {
		t.Error("count-only layout has a size bar")
	}
	if got := p.count.Current(); got != 1 {
		t.Errorf("Files bar %d, want 1", got)
	}
}

// https://github.com/sethkor/s3kor/issues/89: an object done before the listing's first total, then the listing, then
// more objects. The bars must count them all and not complete before finish.
func TestPrettyBarsCountDoneBeforeListing(t *testing.T) {
	for _, l := range []layout{layoutCount, layoutCountAndBytes} {
		p := discardPretty().(*prettyReporter)
		p.start(l)
		p.done(objectEvent{op: opDownload, bytes: 10}) // a download beats the listing
		p.found(3, 30)
		p.done(objectEvent{op: opDownload, bytes: 10})
		p.done(objectEvent{op: opDownload, bytes: 10})
		if p.count.Completed() {
			t.Errorf("layout %d: Files bar completed before finish", l)
		}
		if got := p.count.Current(); got != 3 {
			t.Errorf("layout %d: Files bar %d, want 3", l, got)
		}
		if p.size != nil && p.size.Current() != 30 {
			t.Errorf("layout %d: Size bar %d, want 30", l, p.size.Current())
		}
		p.finish()
	}
}

// Many goroutines report at once, as the copy's threads do: every event counts (run with -race).
func TestReportersConcurrent(t *testing.T) {
	for _, mode := range []string{outputSilent, outputSummary, outputPretty, outputChatty, outputJSON} {
		var out bytes.Buffer
		var mu sync.Mutex
		r := newReporter(mode, lockedWriter{&mu, &out}, io.Discard, false)
		r.start(layoutCountAndBytes)
		var wg sync.WaitGroup
		for i := range 50 {
			wg.Go(func() {
				r.found(1, 2)
				r.progress(1)
				r.done(objectEvent{op: opUpload, src: strconv.Itoa(i), dst: "s3://b/" + strconv.Itoa(i), bytes: 2, reported: 1})
			})
		}
		wg.Wait()
		r.finish()
		if mode == outputSilent {
			continue
		}
		mu.Lock()
		got := out.String()
		mu.Unlock()
		if mode == outputJSON {
			records, summary := parseJSONLines(t, got)
			if len(records) != 50 || *summary.Objects != 50 || *summary.Bytes != 100 {
				t.Errorf("json: %d records, summary %+v; want 50 records of 100 B in all", len(records), summary)
			}
			continue
		}
		if !strings.Contains(got, "Done: 50 objects, 100 B in ") {
			t.Errorf("%s: no summary of 50 objects in %q", mode, got)
		}
		if mode == outputChatty && strings.Count(got, "upload: ") != 50 {
			t.Errorf("chatty: %d upload lines, want 50", strings.Count(got, "upload: "))
		}
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (l lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// A download reports each object done with its size and where it went, the listing's totals before the end, and
// start and finish once.
func TestCopyReportsDownloads(t *testing.T) {
	sizes := map[string]int64{"a": 100, "b": 200, "big": transferPartSize + 1}
	dest := t.TempDir()
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, sizedObjectsStub(sizes)),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.copy(); err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	if rec.layout != layoutCountAndBytes {
		t.Errorf("layout %d, want count and bytes", rec.layout)
	}
	if rec.objects != 3 || rec.bytes != 300+transferPartSize+1 {
		t.Errorf("totals %d objects, %d bytes; want 3 and %d", rec.objects, rec.bytes, 300+transferPartSize+1)
	}
	got := map[string]objectEvent{}
	for _, ev := range rec.events {
		got[ev.src] = ev
	}
	for key, size := range sizes {
		ev, ok := got["s3://bucket/"+key]
		if !ok || ev.op != opDownload || ev.dst != filepath.Join(dest, key) || ev.bytes != size {
			t.Errorf("%s: event %+v (found %v), want a download of %d bytes to %s", key, ev, ok, size,
				filepath.Join(dest, key))
		}
	}
	if len(rec.events) != len(sizes) || len(rec.failures) > 0 {
		t.Errorf("%d events, failures %v; want %d events, no failures", len(rec.events), rec.failures, len(sizes))
	}
}

// A failed object is reported failed, not done, and counts in the copy's error.
func TestCopyReportsFailures(t *testing.T) {
	stub := sizedObjectsStub(map[string]int64{"a": 100, "gone": 50})
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/gone") { // listed, then deleted before its download: not retried
			resp := okResponse("<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>")
			resp.StatusCode = http.StatusNotFound
			return resp, nil
		}
		return stub(r)
	})
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, "s3://bucket/", t.TempDir(), 2, rec, offlineSessionWith(t, client),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	err = cp.copy()
	rec.check(t)
	if failureCount(err) != 1 || len(rec.failures) != 1 {
		t.Fatalf("copy error %v, reported failures %v; want one each", err, rec.failures)
	}
	if len(rec.events) != 1 || rec.events[0].src != "s3://bucket/a" {
		t.Errorf("events %+v, want only a done", rec.events)
	}
}

// An rm reports every key it deletes, as the batches finish at once (run with -race), and none it couldn't: S3
// lists those in DeleteObjects' result.
func TestDeleteReportsEachKey(t *testing.T) {
	const limit, batches = 4, 50
	svc := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "<Key>7</Key>") {
			return okResponse("<DeleteResult><Error><Key>7</Key><Code>AccessDenied</Code><Message>Access Denied" +
				"</Message></Error></DeleteResult>"), nil
		}
		return okResponse("<DeleteResult></DeleteResult>"), nil
	})).s3Client()

	rec := &recordingReporter{}
	bd := &BucketDeleter{
		source:  url.URL{Scheme: "s3", Host: "bucket"},
		rep:     rec,
		objects: make(chan []types.Object),
		svc:     svc,
		errors:  make(chan deleteError, limit),
		threads: make(semaphore, limit),
	}
	go func() {
		for i := 0; i < batches; i++ {
			bd.objects <- []types.Object{{Key: aws.String(strconv.Itoa(i))}}
		}
		close(bd.objects)
	}()
	bd.ewg.Add(1)
	go bd.collectErrors()
	bd.deleteAllObjects(false)
	bd.ewg.Wait()

	if len(bd.errorList.errorList) != 1 || !strings.Contains(bd.errorList.Error(), "s3://bucket/7: AccessDenied: Access Denied") {
		t.Errorf("errors %v, want key 7's AccessDenied", bd.errorList)
	}
	if len(rec.failures) != 1 {
		t.Errorf("reported failures %v, want 1", rec.failures)
	}
	if rec.objects != batches {
		t.Errorf("found %d, want %d", rec.objects, batches)
	}
	var keys []string
	for _, ev := range rec.events {
		if ev.op != opDelete {
			t.Errorf("event %+v, want a delete", ev)
		}
		keys = append(keys, ev.src)
	}
	slices.Sort(keys)
	var want []string
	for i := 0; i < batches; i++ {
		if i != 7 {
			want = append(want, fmt.Sprintf("s3://bucket/%d", i))
		}
	}
	slices.Sort(want)
	if !slices.Equal(keys, want) {
		t.Errorf("deleted %q, want every key but 7", keys)
	}
}

// A deleted version is named with its version ID: chatty after the URI, json in version_id.
func TestDeletedVersion(t *testing.T) {
	bd := &BucketDeleter{source: url.URL{Scheme: "s3", Host: "b"}}
	if got := bd.deleted("k", ""); got != (objectEvent{op: opDelete, src: "s3://b/k"}) {
		t.Errorf("got %+v", got)
	}
	ev := bd.deleted("k", "v1")
	if ev != (objectEvent{op: opDelete, src: "s3://b/k", versionID: "v1"}) {
		t.Errorf("got %+v", ev)
	}

	var chatty bytes.Buffer
	r := newReporter(outputChatty, &chatty, io.Discard, false)
	r.start(layoutCount)
	r.done(ev)
	if line, _, _ := strings.Cut(chatty.String(), "\n"); line != "delete: s3://b/k (version v1)" {
		t.Errorf("chatty line %q", line)
	}

	var js bytes.Buffer
	r = newReporter(outputJSON, &js, io.Discard, false)
	r.start(layoutCount)
	r.done(ev)
	r.finish()
	if line, _, _ := strings.Cut(js.String(), "\n"); line != `{"schema":2,"op":"delete","src":"s3://b/k","version_id":"v1"}` {
		t.Errorf("json line %q", line)
	}
}

// A transfer manager's progress events carry the object's running total, and its parts' goroutines can deliver them
// out of order: partProgress reports each byte once.
func TestPartProgress(t *testing.T) {
	rec := &recordingReporter{}
	p := &partProgress{rep: rec}
	for _, total := range []int64{5, 15, 10, 15, 30, 20} {
		p.OnObjectBytesTransferred(context.Background(), &transfermanager.ObjectBytesTransferredEvent{BytesTransferred: total})
	}
	if rec.progressed != 30 || p.reported.Load() != 30 {
		t.Errorf("progressed %d, reported %d; want 30 each", rec.progressed, p.reported.Load())
	}

	var wg sync.WaitGroup // and at once (run with -race)
	p = &partProgress{rep: rec}
	rec.progressed = 0
	for i := range 100 {
		wg.Go(func() {
			p.OnObjectBytesTransferred(context.Background(), &transfermanager.ObjectBytesTransferredEvent{BytesTransferred: int64(i + 1)})
		})
	}
	wg.Wait()
	if rec.progressed != 100 {
		t.Errorf("progressed %d, want 100", rec.progressed)
	}
}

// A large download moves the bar part by part, and its done event says so, so the bytes aren't counted twice.
func TestCopyReportsDownloadParts(t *testing.T) {
	const big = 3*transferPartSize + 7 // four parts
	sizes := map[string]int64{"small": 100, "big": big}
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, "s3://bucket/", t.TempDir(), 2, rec, offlineSessionWith(t, sizedObjectsStub(sizes)),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.copy(); err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	if rec.progressed != big {
		t.Errorf("progress %d bytes, want %d: the large download's parts", rec.progressed, big)
	}
	for _, ev := range rec.events {
		want := int64(0) // a small object downloads in one GetObject, reported when done
		if ev.src == "s3://bucket/big" {
			want = big
		}
		if ev.reported != want {
			t.Errorf("%s: reported %d, want %d", ev.src, ev.reported, want)
		}
	}
}

// An upload through the transfer manager reports its bytes as they go too: a single PutObject's all at once.
func TestCopyReportsUploadBytes(t *testing.T) {
	src := nestedTree(t)
	httpClient, _ := stubS3(t)
	rec := &recordingReporter{}
	cp, err := NewBucketCopier(false, src, "s3://bucket/prefix", 2, rec, offlineSessionWith(t, httpClient), uploadTemplate(),
		"", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := within(t, "cp -r", cp.copy); err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	var total int64
	for _, ev := range rec.events {
		if ev.op != opUpload || ev.reported != ev.bytes {
			t.Errorf("event %+v, want an upload with every byte reported", ev)
		}
		total += ev.bytes
	}
	if len(rec.events) != len(nestedTreeKeys) || rec.progressed != total {
		t.Errorf("%d events, progress %d; want %d events, progress %d", len(rec.events), rec.progressed,
			len(nestedTreeKeys), total)
	}
}

// A server-side multipart copy calls PartCopied with each part's size.
func TestMultipartCopyReportsParts(t *testing.T) {
	const part = MinCopyPartSize + 1
	stub := &stubCopyClient{size: 2*part + 3}
	in := copyObjectTemplate(kmsTemplate(), "dest")
	in.Key = aws.String("copy/big.bin")
	var mu sync.Mutex
	var parts []int64
	c := NewCopyerWithClient(stub, func(c *Copyer) { c.PartSize = part })
	_, err := c.Copy(&MultiCopyInput{Input: &in, Bucket: aws.String("src"), Key: aws.String("orig/big.bin")},
		func(c *Copyer) {
			c.PartCopied = func(bytes int64) {
				mu.Lock()
				defer mu.Unlock()
				parts = append(parts, bytes)
			}
		})
	if err != nil {
		t.Fatalf("Copy: %v", err)
	}
	slices.Sort(parts)
	if want := []int64{3, part, part}; !slices.Equal(parts, want) {
		t.Errorf("parts %v, want %v", parts, want)
	}
}

// An error without a version ID fails every version of its key in the batch: none of them is reported deleted.
func TestDeleteErrorWithoutVersion(t *testing.T) {
	svc := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
		return okResponse("<DeleteResult><Error><Key>k</Key><Code>AccessDenied</Code><Message>no</Message></Error>" +
			"</DeleteResult>"), nil
	})).s3Client()
	rec := &recordingReporter{}
	bd := &BucketDeleter{
		source:   url.URL{Scheme: "s3", Host: "bucket"},
		rep:      rec,
		versions: make(chan []types.ObjectIdentifier, 1),
		svc:      svc,
		errors:   make(chan deleteError, 2),
		threads:  make(semaphore, 1),
	}
	bd.versions <- []types.ObjectIdentifier{{Key: aws.String("k"), VersionId: aws.String("v1")},
		{Key: aws.String("other"), VersionId: aws.String("v1")}}
	close(bd.versions)
	bd.ewg.Add(1)
	go bd.collectErrors()
	bd.deleteAllObjects(true)
	bd.ewg.Wait()
	if len(rec.events) != 1 || rec.events[0] != (objectEvent{op: opDelete, src: "s3://bucket/other", versionID: "v1"}) {
		t.Errorf("events %+v, want only other's version deleted", rec.events)
	}
	if len(bd.errorList.errorList) != 1 {
		t.Errorf("errors %v, want k's", bd.errorList)
	}
}

// rm's listing failure is one of its failures: the summary and main's count agree.
func TestDeleteListingFailureCounted(t *testing.T) {
	svc := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
		resp := okResponse("<Error><Code>AccessDenied</Code><Message>no</Message></Error>")
		resp.StatusCode = http.StatusForbidden
		return resp, nil
	})).s3Client()
	rec := &recordingReporter{}
	bd := &BucketDeleter{
		source:    url.URL{Scheme: "s3", Host: "bucket", Path: "/p"},
		rep:       rec,
		recursive: true,
		objects:   make(chan []types.Object, 1),
		svc:       svc,
		errors:    make(chan deleteError, 1),
		threads:   make(semaphore, 1),
	}
	var err error
	bd.lister, err = listerFor("s3://bucket/p", false, 1, svc)
	if err != nil {
		t.Fatal(err)
	}
	bd.lister.objects = bd.objects
	err = bd.delete()
	rec.check(t)
	if failureCount(err) != 1 || len(rec.failures) != 1 || exitCode(err) != exitFailed {
		t.Errorf("error %v (%d failed), reported %d failures; want 1 each, exit 1", err, failureCount(err),
			len(rec.failures))
	}
}

// sync reports up-to-date objects as skipped and the rest as downloads, between one start and one finish.
func TestSyncReportsSkips(t *testing.T) {
	sizes := map[string]int64{"old": 10, "new": 20}
	dest := t.TempDir()
	if err := os.WriteFile(filepath.Join(dest, "old"), make([]byte, 10), 0o600); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(time.Hour) // newer than the listing's (zero) LastModified
	if err := os.Chtimes(filepath.Join(dest, "old"), future, future); err != nil {
		t.Fatal(err)
	}
	rec := &recordingReporter{}
	sy, err := NewSync(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, sizedObjectsStub(sizes)),
		uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := sy.sync(); err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	if rec.layout != layoutCount || rec.objects != 2 {
		t.Errorf("layout %d, %d found; want count only, 2", rec.layout, rec.objects)
	}
	got := map[string]op{}
	for _, ev := range rec.events {
		got[ev.src] = ev.op
	}
	if got["s3://bucket/old"] != opSkip || got["s3://bucket/new"] != opDownload || len(rec.events) != 2 {
		t.Errorf("events %+v, want old skipped and new downloaded", rec.events)
	}
}

// A key is printed as it is: one that really starts with "/" keeps it.
func TestS3URI(t *testing.T) {
	for key, want := range map[string]string{"k": "s3://b/k", "a/k": "s3://b/a/k", "/k": "s3://b//k", "": "s3://b/"} {
		if got := s3URI("b", key); got != want {
			t.Errorf("s3URI(%q) = %q, want %q", key, got, want)
		}
	}
}

// A --dest-profile multipart copy moves the bar part by part, and its done event says so, so the bytes are counted
// once.
func TestDestProfileMultipartReportsParts(t *testing.T) {
	const size = 2*transferPartSize + 7 // three parts
	gets := sizedObjectsStub(map[string]int64{"big": size})
	var mu sync.Mutex
	var errs []string
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if r.Body != nil {
			_, _ = io.Copy(io.Discard, r.Body)
		}
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodHead:
			return objectResponse(int(size), strings.NewReader("")), nil
		case r.Method == http.MethodGet:
			return gets(r)
		case r.Method == http.MethodPost && q.Has("uploads"):
			return okResponse(`<InitiateMultipartUploadResult><Bucket>dst</Bucket><Key>big</Key>` +
				`<UploadId>up</UploadId></InitiateMultipartUploadResult>`), nil
		case r.Method == http.MethodPut && q.Has("partNumber"):
			resp := okResponse("")
			resp.Header.Set("ETag", `"p`+q.Get("partNumber")+`"`)
			return resp, nil
		case r.Method == http.MethodPost && q.Has("uploadId"):
			return okResponse(`<CompleteMultipartUploadResult><Bucket>dst</Bucket><Key>big</Key><ETag>"e"</ETag>` +
				`</CompleteMultipartUploadResult>`), nil
		}
		mu.Lock()
		defer mu.Unlock()
		errs = append(errs, "unexpected "+r.Method+" "+r.URL.String())
		return nil, errors.New("unexpected request")
	})
	rec := &recordingReporter{}
	template := uploadTemplate()
	template.Bucket = aws.String("dst")
	cp := &BucketCopier{
		source:   url.URL{Scheme: "s3", Host: "src", Path: "/"},
		dest:     url.URL{Scheme: "s3", Host: "dst", Path: "/"},
		rep:      rec,
		svc:      offlineSessionWith(t, client).s3Client(),
		destSvc:  offlineSessionWith(t, client).s3Client(), // another client: the --dest-profile path
		template: template,
		threads:  make(semaphore, 1),
		errors:   make(chan copyError, 10),
	}
	cp.threads.acquire(1) // remoteCopyObject gives back its thread
	newRemoteCopier(cp).remoteCopyObject(types.Object{Key: aws.String("big"), Size: aws.Int64(size), ETag: aws.String(`"e"`)})

	select {
	case err := <-cp.errors:
		t.Fatal(err)
	default:
	}
	mu.Lock()
	for _, e := range errs {
		t.Error(e)
	}
	mu.Unlock()
	if rec.progressed != size {
		t.Errorf("progress %d bytes, want %d: every part", rec.progressed, size)
	}
	if len(rec.events) != 1 || rec.events[0].bytes != size || rec.events[0].reported != size {
		t.Errorf("events %+v, want one copy of %d bytes, all of them reported", rec.events, size)
	}
}

// A quiet S3 to S3 copy whose listing has more pages than --concurrent finishes: the listing's page sizes are read
// even with no bar to show them, or the listing blocks sending them and the copy never ends.
func TestQuietCopyManyPages(t *testing.T) {
	const pages = 5
	var mu sync.Mutex
	var errs []string
	var copies int
	client := httpClientFunc(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		switch {
		case q.Get("list-type") == "2":
			page := 0
			if tok := q.Get("continuation-token"); tok != "" {
				page, _ = strconv.Atoi(tok)
			}
			next := ""
			if page < pages-1 {
				next = fmt.Sprintf("<IsTruncated>true</IsTruncated><NextContinuationToken>%d</NextContinuationToken>", page+1)
			}
			return okResponse(fmt.Sprintf(`<ListBucketResult><Name>bucket</Name>%s<Contents><Key>k%d</Key>`+
				`<ETag>"e"</ETag><Size>1</Size></Contents><KeyCount>1</KeyCount></ListBucketResult>`, next, page)), nil
		case r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "":
			mu.Lock()
			copies++
			mu.Unlock()
			return okResponse(`<CopyObjectResult><ETag>"e"</ETag></CopyObjectResult>`), nil
		}
		mu.Lock()
		defer mu.Unlock()
		errs = append(errs, "unexpected "+r.Method+" "+r.URL.String())
		return nil, errors.New("unexpected request")
	})
	cp, err := NewBucketCopier(false, "s3://bucket/", "s3://dest/", 1, silentReporter{}, offlineSessionWith(t, client),
		uploadTemplate(), "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := within(t, "a quiet cp of 5 pages with -c 1", cp.copy); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, e := range errs {
		t.Error(e)
	}
	if copies != pages {
		t.Errorf("%d copies, want %d", copies, pages)
	}
}

// The commands that print their own result refuse --output=json; cp, mv, sync, rm and ls take it.
func TestNoJSON(t *testing.T) {
	for _, c := range []string{"mb", "rb", "du", "head", "presign"} {
		if !noJSON(c) {
			t.Errorf("%s takes --output=json, want it refused", c)
		}
	}
	for _, c := range []string{"cp", "mv", "sync", "rm", "ls"} {
		if noJSON(c) {
			t.Errorf("%s refuses --output=json", c)
		}
	}
}

// https://github.com/sethkor/s3kor/issues/143: cp --version-id names the version copied, as rm names the one deleted,
// in the chatty line and the JSON record; a local source gets none.
func TestVersionReporter(t *testing.T) {
	var out bytes.Buffer
	v := versionReporter{reporter: &chattyReporter{out: &out, errOut: io.Discard}, versionID: "V1"}
	v.done(objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 1})
	v.done(objectEvent{op: opDownload, src: "s3://b/k", dst: "k", bytes: 1})
	v.done(objectEvent{op: opUpload, src: "k", dst: "s3://c/k", bytes: 1})
	want := "copy: s3://b/k (version V1) to s3://c/k\ndownload: s3://b/k (version V1) to k\nupload: k to s3://c/k\n"
	if out.String() != want {
		t.Errorf("chatty printed %q, want %q", out.String(), want)
	}

	var js bytes.Buffer
	j := versionReporter{reporter: &jsonReporter{enc: json.NewEncoder(&js), errOut: io.Discard}, versionID: "V1"}
	j.done(objectEvent{op: opCopy, src: "s3://b/k", dst: "s3://c/k", bytes: 1})
	if !strings.Contains(js.String(), `"version_id":"V1"`) {
		t.Errorf("json wrote %q, want version_id V1", js.String())
	}
}
