package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
)

func init() {
	wantFlags["restore"] = append([]string{"quiet q false", "recursive r false", "days  7", "tier  Standard",
		"concurrent c 30", "version-id  "}, selectFlagNames...)
}

// restoreStub is an S3 for restore's tests: a listing of objects (key to storage class, "" leaving the class out, as
// S3 does for STANDARD), a HeadObject of each, and RestoreObject answered by answer (nil: 202 Accepted). It records
// each RestoreObject's key, version and body.
type restoreStub struct {
	classes map[string]string
	answer  func(key string) (int, string)
	// listCode, when set, is the error code a listing fails with (403).
	listCode string

	mu       sync.Mutex
	restores map[string]string // key to the request's body
	versions map[string]string // key to the versionId a RestoreObject or HeadObject gave
}

func (s *restoreStub) client() *fakeS3 {
	s.restores, s.versions = map[string]string{}, map[string]string{}
	return &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		q := r.URL.Query()
		key := path.Base(r.URL.Path)
		switch {
		case q.Get("list-type") == "2" && s.listCode != "":
			return 403, nil, s3Error(s.listCode)
		case q.Get("list-type") == "2":
			var b strings.Builder
			b.WriteString(`<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>`)
			for _, k := range slices.Sorted(maps.Keys(s.classes)) {
				if !strings.HasPrefix(k, q.Get("prefix")) {
					continue
				}
				class := ""
				if c := s.classes[k]; c != "" {
					class = "<StorageClass>" + c + "</StorageClass>"
				}
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>"e"</ETag><Size>64</Size>%s</Contents>`, k, class)
			}
			b.WriteString(`</ListBucketResult>`)
			return 200, nil, b.String()
		case r.Method == http.MethodHead && key != "" && key != "/" && key != ".":
			class, ok := s.classes[key]
			if !ok {
				return 404, nil, ""
			}
			s.mu.Lock()
			s.versions[key] = q.Get("versionId")
			s.mu.Unlock()
			h := http.Header{"Content-Length": {"64"}, "Last-Modified": {"Mon, 01 Dec 2025 00:00:00 GMT"}}
			if class != "" {
				h.Set("X-Amz-Storage-Class", class)
			}
			return 200, h, ""
		case r.Method == http.MethodPost && q.Has("restore"):
			body, _ := io.ReadAll(r.Body)
			s.mu.Lock()
			s.restores[key] = string(body)
			s.versions[key] = q.Get("versionId")
			s.mu.Unlock()
			if s.answer != nil {
				status, code := s.answer(key)
				if code != "" {
					return status, nil, s3Error(code)
				}
				return status, nil, ""
			}
			return 202, nil, ""
		}
		return 204, nil, "" // HeadBucket, from checkBucket
	}}
}

// restored returns the keys RestoreObject was called for, sorted.
func (s *restoreStub) restored() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for k := range s.restores {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// runRestoreStub runs restore of uri against the stub, reporting to rep, and returns its error.
func runRestoreStub(t *testing.T, s *restoreStub, rep reporter, uri string, recursive, dryRun bool, versionID string,
	days int32, tier string) error {
	t.Helper()
	return runRestoreSelect(t, s, rep, uri, recursive, dryRun, versionID, days, tier, nil)
}

// runRestoreSelect is runRestoreStub with restore's wildcards and filters, sf.
func runRestoreSelect(t *testing.T, s *restoreStub, rep reporter, uri string, recursive, dryRun bool, versionID string,
	days int32, tier string, sf *selectFlags) error {
	t.Helper()
	r, err := newRestorer(offlineSessionWith(t, s.client()), false, uri, recursive, versionID, days, tier, 4, sf)
	if err != nil {
		t.Fatalf("newRestorer: %v", err)
	}
	r.rep, r.dryRun = rep, dryRun
	return r.run()
}

// eventsByKey is the events recorded, by the key of their source.
func eventsByKey(rec *recordingReporter) map[string]objectEvent {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	m := map[string]objectEvent{}
	for _, ev := range rec.events {
		m[path.Base(ev.src)] = ev
	}
	return m
}

// https://github.com/sethkor/s3kor/issues/221: restore -r asks for GLACIER, DEEP_ARCHIVE and INTELLIGENT_TIERING
// objects only, with Days and the tier, but no Days for Intelligent-Tiering; every other class is not archived.
func TestRestoreRequests(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER", "d": "DEEP_ARCHIVE", "it": "INTELLIGENT_TIERING",
		"std": "", "ia": "STANDARD_IA", "ir": "GLACIER_IR"}}
	rec := &recordingReporter{}
	if err := runRestoreStub(t, s, rec, "s3://bucket/", true, false, "", 3, "Bulk"); err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	if got, want := s.restored(), []string{"d", "g", "it"}; !slices.Equal(got, want) {
		t.Fatalf("RestoreObject for %v, want %v", got, want)
	}
	for _, k := range []string{"g", "d"} {
		if b := s.restores[k]; !strings.Contains(b, "<Days>3</Days>") || !strings.Contains(b, "<Tier>Bulk</Tier>") {
			t.Errorf("%s's request %q, want Days 3 and Tier Bulk", k, b)
		}
	}
	if b := s.restores["it"]; strings.Contains(b, "<Days>") || !strings.Contains(b, "<Tier>Bulk</Tier>") {
		t.Errorf("Intelligent-Tiering's request %q, want Tier Bulk and no Days", b)
	}
	evs := eventsByKey(rec)
	for k, want := range map[string]objectEvent{
		"g":   {op: opRestore, storageClass: "GLACIER"},
		"d":   {op: opRestore, storageClass: "DEEP_ARCHIVE"},
		"it":  {op: opRestore, storageClass: "INTELLIGENT_TIERING"},
		"std": {op: opSkip, reason: reasonNotArchived, storageClass: "STANDARD"},
		"ia":  {op: opSkip, reason: reasonNotArchived, storageClass: "STANDARD_IA"},
		"ir":  {op: opSkip, reason: reasonNotArchived, storageClass: "GLACIER_IR"},
	} {
		ev := evs[k]
		if ev.op != want.op || ev.reason != want.reason || ev.storageClass != want.storageClass || ev.src != "s3://bucket/"+k {
			t.Errorf("%s: event %+v, want op %s, reason %q, class %s", k, ev, want.op, want.reason, want.storageClass)
		}
	}
	if len(rec.failures) != 0 {
		t.Errorf("failures %v", rec.failures)
	}
}

// S3's answers: 202 a restore requested, 200 one already restored (its expiry extended), 409 one in progress, an
// Intelligent-Tiering object not in an archive tier not archived, and any other error a failure: exit 1.
func TestRestoreResponses(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"new": "GLACIER", "done": "GLACIER", "busy": "DEEP_ARCHIVE",
		"warm": "INTELLIGENT_TIERING", "cool": "INTELLIGENT_TIERING", "denied": "GLACIER"},
		answer: func(key string) (int, string) {
			switch key {
			case "done":
				return 200, ""
			case "busy":
				return 409, "RestoreAlreadyInProgress"
			case "warm":
				return 403, "ObjectAlreadyInActiveTierError"
			case "cool":
				return 403, "InvalidObjectState"
			case "denied":
				return 403, "AccessDenied"
			}
			return 202, ""
		}}
	rec := &recordingReporter{}
	err := runRestoreStub(t, s, rec, "s3://bucket/", true, false, "", 7, "Standard")
	if failureCount(err) != 1 || exitCode(err) != exitFailed {
		t.Fatalf("err %v: %d failures, exit %d; want 1 failure, exit %d", err, failureCount(err), exitCode(err), exitFailed)
	}
	rec.check(t)
	if len(rec.failures) != 1 || !strings.Contains(rec.failures[0].Error(), "s3://bucket/denied") ||
		!strings.Contains(rec.failures[0].Error(), "AccessDenied") {
		t.Errorf("failures %v, want denied's AccessDenied", rec.failures)
	}
	if src, _, _ := failedObject(rec.failures[0]); src != "s3://bucket/denied" {
		t.Errorf("the failure names %q, want s3://bucket/denied", src)
	}
	evs := eventsByKey(rec)
	for k, want := range map[string]objectEvent{
		"new":  {op: opRestore},
		"done": {op: opRestore, reason: reasonAlreadyRestored},
		"busy": {op: opRestore, reason: reasonInProgress},
		"warm": {op: opSkip, reason: reasonNotArchived},
		"cool": {op: opSkip, reason: reasonNotArchived},
	} {
		if ev := evs[k]; ev.op != want.op || ev.reason != want.reason {
			t.Errorf("%s: event %+v, want op %s, reason %q", k, ev, want.op, want.reason)
		}
	}
	if _, ok := evs["denied"]; ok {
		t.Errorf("a failed object has an event too: %+v", evs["denied"])
	}
}

// A dry run sends no RestoreObject, and reports what it would restore.
func TestRestoreDryRun(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER", "std": ""}}
	rec := &recordingReporter{}
	if err := runRestoreStub(t, s, rec, "s3://bucket/", true, true, "", 7, "Standard"); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); len(got) != 0 {
		t.Fatalf("a dry run sent RestoreObject for %v", got)
	}
	evs := eventsByKey(rec)
	if ev := evs["g"]; ev.op != opRestore || !ev.dryRun {
		t.Errorf("g: event %+v, want a dry run restore", ev)
	}
	if ev := evs["std"]; ev.op != opSkip || ev.reason != reasonNotArchived {
		t.Errorf("std: event %+v, want not archived", ev)
	}
}

// Expedited isn't available for DEEP_ARCHIVE: the object fails without a request, and the others are restored.
func TestRestoreExpeditedDeepArchive(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER", "d": "DEEP_ARCHIVE"}}
	rec := &recordingReporter{}
	err := runRestoreStub(t, s, rec, "s3://bucket/", true, false, "", 7, "Expedited")
	if failureCount(err) != 1 {
		t.Fatalf("err %v, want 1 failure", err)
	}
	if got := s.restored(); !slices.Equal(got, []string{"g"}) {
		t.Errorf("RestoreObject for %v, want g only", got)
	}
	if len(rec.failures) != 1 || !strings.Contains(rec.failures[0].Error(), "Expedited") {
		t.Errorf("failures %v, want one about Expedited", rec.failures)
	}
}

// Without -r, restore heads the one key for its class, and --version-id goes to both requests.
func TestRestoreOneVersion(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"cold": "DEEP_ARCHIVE", "warm": ""}}
	rec := &recordingReporter{}
	if err := runRestoreStub(t, s, rec, "s3://bucket/cold", false, false, "v1", 7, "Standard"); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); !slices.Equal(got, []string{"cold"}) || s.versions["cold"] != "v1" {
		t.Fatalf("RestoreObject for %v at version %q, want cold at v1", got, s.versions["cold"])
	}
	if ev := eventsByKey(rec)["cold"]; ev.op != opRestore || ev.versionID != "v1" || ev.storageClass != "DEEP_ARCHIVE" {
		t.Errorf("event %+v, want a restore of version v1, DEEP_ARCHIVE", ev)
	}

	rec = &recordingReporter{}
	if err := runRestoreStub(t, s, rec, "s3://bucket/warm", false, false, "", 7, "Standard"); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); len(got) != 0 {
		t.Errorf("RestoreObject for %v, want none: warm is STANDARD", got)
	}
	if ev := eventsByKey(rec)["warm"]; ev.op != opSkip || ev.reason != reasonNotArchived {
		t.Errorf("event %+v, want not archived", ev)
	}
}

// restore's argument checks are setup errors.
func TestRestoreArguments(t *testing.T) {
	sess := offlineSessionWith(t, (&restoreStub{}).client())
	for _, tc := range []struct {
		uri       string
		recursive bool
		versionID string
		days      int32
		want      string
	}{
		{"s3://bucket/", false, "", 7, "not just the bucket name"},
		{"s3://bucket/dir/", false, "", 7, "not just the bucket name"},
		{"s3://bucket/k", true, "v1", 7, "--version-id"},
		{"s3://bucket/k", false, "", 0, "--days"},
		{"local/file", false, "", 7, "S3 object"},
	} {
		_, err := newRestorer(sess, false, tc.uri, tc.recursive, tc.versionID, tc.days, "Standard", 4, nil)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s -r=%v --version-id=%q --days=%d: %v, want an error with %q", tc.uri, tc.recursive,
				tc.versionID, tc.days, err, tc.want)
		}
	}
}

// --output=json: a restore record per object with its class (and reason where S3 had one already), a skip record for
// one not archived, an error record, and a summary with restore's counts.
func TestRestoreJSON(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"new": "GLACIER", "done": "GLACIER", "busy": "DEEP_ARCHIVE",
		"std": "", "denied": "GLACIER"},
		answer: func(key string) (int, string) {
			switch key {
			case "done":
				return 200, ""
			case "busy":
				return 409, "RestoreAlreadyInProgress"
			case "denied":
				return 403, "AccessDenied"
			}
			return 202, ""
		}}
	var out bytes.Buffer
	rep := newReporter(outputJSON, &out, io.Discard, false)
	if err := runRestoreStub(t, s, rep, "s3://bucket/", true, false, "", 7, "Standard"); failureCount(err) != 1 {
		t.Fatalf("err %v, want 1 failure", err)
	}
	recs := map[string]jsonRecord{}
	var summary jsonRecord
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var rec jsonRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
		if rec.Op == "summary" {
			summary = rec
			continue
		}
		recs[path.Base(rec.Src)] = rec
	}
	for k, want := range map[string]jsonRecord{
		"new":    {Op: "restore", StorageClass: "GLACIER"},
		"done":   {Op: "restore", StorageClass: "GLACIER", Reason: "already_restored"},
		"busy":   {Op: "restore", StorageClass: "DEEP_ARCHIVE", Reason: "in_progress"},
		"std":    {Op: "skip", StorageClass: "STANDARD", Reason: "not_archived"},
		"denied": {Op: "error"},
	} {
		got := recs[k]
		if got.Op != want.Op || got.StorageClass != want.StorageClass || got.Reason != want.Reason {
			t.Errorf("%s: record %+v, want op %s, class %s, reason %q", k, got, want.Op, want.StorageClass, want.Reason)
		}
	}
	if r := recs["new"]; r.Size == nil || *r.Size != 64 {
		t.Errorf("new's record has size %v, want 64", r.Size)
	}
	one := func(p *int64) bool { return p != nil && *p == 1 }
	if !one(summary.Objects) {
		t.Errorf("summary objects %v, want 1: the restore requested", summary.Objects)
	}
	if !one(summary.Requested) || !one(summary.AlreadyRestored) || !one(summary.InProgress) ||
		!one(summary.NotArchived) || !one(summary.Failed) || summary.Bytes == nil || *summary.Bytes != 64 {
		t.Errorf("summary %+v, want 1 each of requested, already_restored, in_progress, not_archived and failed, "+
			"and 64 bytes", summary)
	}
}

// The chatty lines and the summary say what restore did.
func TestRestoreChattySummary(t *testing.T) {
	var out bytes.Buffer
	c := &chattyReporter{out: &out, errOut: io.Discard}
	c.start(layoutCount)
	c.done(objectEvent{op: opRestore, src: "s3://b/a", bytes: 1024})
	c.done(objectEvent{op: opRestore, src: "s3://b/b", reason: reasonAlreadyRestored})
	c.done(objectEvent{op: opRestore, src: "s3://b/c", reason: reasonInProgress})
	c.done(objectEvent{op: opSkip, src: "s3://b/d", reason: reasonNotArchived})
	c.failed(errors.New("e"))
	c.finish()
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	want := []string{"restore: s3://b/a", "restore: s3://b/b (already restored: expiry extended)",
		"restore: s3://b/c (already in progress)"}
	if len(lines) != 4 || !slices.Equal(lines[:3], want) {
		t.Fatalf("lines %q, want %q then the summary", lines, want)
	}
	sum := lines[3]
	for _, w := range []string{"Done: 1 object restore requested, 1.0 KiB in ", ", 1 already restored (expiry extended)",
		", 1 already in progress", ", 1 not archived", ", 1 failed"} {
		if !strings.Contains(sum, w) {
			t.Errorf("summary %q, want %q in it", sum, w)
		}
	}

	var dry tally
	dry.dryRun.Store(true)
	dry.add(objectEvent{op: opRestore, dryRun: true})
	if s := dry.summary(0, false); !strings.HasPrefix(s, "Dry run: 1 object to restore") {
		t.Errorf("dry run summary %q", s)
	}
}

// Without -r: a key the filters leave out gets a note and no request, a wildcard lists and restores only the keys it
// matches, and a key that isn't there fails, naming it.
func TestRestoreOneKeySelection(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"a.gz": "GLACIER", "b.txt": "GLACIER"}}
	rec := &recordingReporter{}
	sf := &selectFlags{attrs: attrFilter{minSize: 1024, hasMin: true}}
	if err := runRestoreSelect(t, s, rec, "s3://bucket/a.gz", false, false, "", 7, "Standard", sf); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); len(got) != 0 || len(rec.notes) != 1 || !strings.Contains(rec.notes[0], "a.gz") {
		t.Errorf("--min-size 1KB on a 64-byte object: RestoreObject for %v, notes %q; want none, and a note", got,
			rec.notes)
	}

	rec = &recordingReporter{}
	if err := runRestoreSelect(t, s, rec, "s3://bucket/*.gz", false, false, "", 7, "Standard", &selectFlags{}); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); !slices.Equal(got, []string{"a.gz"}) {
		t.Errorf("*.gz: RestoreObject for %v, want a.gz", got)
	}

	rec = &recordingReporter{}
	err := runRestoreStub(t, s, rec, "s3://bucket/missing", false, false, "", 7, "Standard")
	if failureCount(err) != 1 || len(rec.failures) != 1 || !strings.Contains(rec.failures[0].Error(), "s3://bucket/missing") {
		t.Errorf("a missing key: err %v, failures %v; want 1 failure naming it", err, rec.failures)
	}
}

// A listing that fails is a failure (exit 1), first in the list, and nothing is restored.
func TestRestoreListingFails(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER"}, listCode: "AccessDenied"}
	rec := &recordingReporter{}
	err := runRestoreStub(t, s, rec, "s3://bucket/", true, false, "", 7, "Standard")
	if failureCount(err) != 1 || exitCode(err) != exitFailed || !strings.Contains(err.Error(), "listing s3://bucket") {
		t.Fatalf("err %v, want the listing's failure, exit 1", err)
	}
	if got := s.restored(); len(got) != 0 {
		t.Errorf("RestoreObject for %v after a failed listing", got)
	}
}

// A restore with nothing to restore, or only failures, still closes with restore's summary (markRestore).
func TestRestoreSummaryMarked(t *testing.T) {
	var out bytes.Buffer
	c := &chattyReporter{out: &out, errOut: io.Discard}
	c.markRestore()
	c.start(layoutCount)
	c.failed(errors.New("e"))
	c.finish()
	if got := strings.TrimSpace(out.String()); !strings.HasPrefix(got, "Done: 0 objects restore requested in ") ||
		!strings.HasSuffix(got, ", 1 failed") {
		t.Errorf("summary %q, want restore's, with 1 failed", got)
	}
}
