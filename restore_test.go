package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func init() {
	wantFlags["restore"] = append([]string{"quiet q false", "recursive r false", "days  ", "tier  Standard",
		"yes  false", "status  false", "estimate  false", "concurrent c 30", "version-id  ", "parallel-listing  true"}, slices.Concat(selectFlagNames, keyListFlagNames)...)
}

// restoreStub is an S3 for restore's tests: a listing of objects (key to storage class, "" leaving the class out, as
// S3 does for STANDARD), a HeadObject of each, with its Restore and ArchiveStatus fields where given, and
// RestoreObject answered by answer (nil: 202 Accepted). It records each RestoreObject's key, version and body.
type restoreStub struct {
	classes map[string]string
	// restoreField and archive are a HeadObject's x-amz-restore and x-amz-archive-status, by key.
	restoreField, archive map[string]string
	// headFails are keys whose HeadObject fails (403).
	headFails map[string]bool
	// reclassed is the class a HeadObject gives, by key, once a RestoreObject for the key was sent: an object
	// overwritten or moved to another class between the plan and its restore. It's then 128 bytes, not 64.
	reclassed map[string]string
	answer    func(key string) (int, string)
	// listCode, when set, is the error code a listing fails with (403); with listLater, only its second page does,
	// after a first page of every object, marked truncated.
	listCode  string
	listLater bool

	mu       sync.Mutex
	heads    int
	restores map[string]string // key to the request's body
	versions map[string]string // key to the versionId a RestoreObject or HeadObject gave
}

func (s *restoreStub) client() *fakeS3 {
	s.restores, s.versions = map[string]string{}, map[string]string{}
	return &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		q := r.URL.Query()
		key := path.Base(r.URL.Path)
		switch {
		case q.Get("list-type") == "2" && s.listCode != "" && (!s.listLater || q.Get("continuation-token") != ""):
			return 403, nil, s3Error(s.listCode)
		case q.Get("list-type") == "2":
			var b strings.Builder
			if s.listLater {
				b.WriteString(`<ListBucketResult><Name>bucket</Name><IsTruncated>true</IsTruncated>` +
					`<NextContinuationToken>2</NextContinuationToken>`)
			} else {
				b.WriteString(`<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>`)
			}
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
			s.heads++
			s.versions[key] = q.Get("versionId")
			size := "64"
			if c, ok := s.reclassed[key]; ok {
				if _, sent := s.restores[key]; sent {
					class, size = c, "128"
				}
			}
			s.mu.Unlock()
			if s.headFails[key] {
				return 403, nil, ""
			}
			h := http.Header{"Content-Length": {size}, "Last-Modified": {"Mon, 01 Dec 2025 00:00:00 GMT"}}
			if class != "" {
				h.Set("X-Amz-Storage-Class", class)
			}
			if v := s.restoreField[key]; v != "" {
				h.Set("X-Amz-Restore", v)
			}
			if v := s.archive[key]; v != "" {
				h.Set("X-Amz-Archive-Status", v)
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
	return slices.Sorted(maps.Keys(s.restores))
}

// testRestorer is a restorer of uri on the stub with the options (4 at once and tier Standard, unless o gives them),
// reporting to rep and answering yes to its question.
func testRestorer(t *testing.T, s *restoreStub, rep reporter, uri string, o restoreOptions) *restorer {
	t.Helper()
	if o.threads == 0 {
		o.threads = 4
	}
	if o.tier == "" {
		o.tier = "Standard"
	}
	r, err := newRestorer(offlineSessionWith(t, s.client()), false, uri, o)
	if err != nil {
		t.Fatalf("newRestorer: %v", err)
	}
	r.rep = rep
	r.ask = func(string) (bool, error) { return true, nil }
	return r
}

// runRestoreStub runs restore of uri against the stub with the options, reporting to rep, and returns its error.
func runRestoreStub(t *testing.T, s *restoreStub, rep reporter, uri string, o restoreOptions) error {
	t.Helper()
	return testRestorer(t, s, rep, uri, o).run()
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

// https://github.com/sethkor/s3kor/issues/220: an object's state from its HeadObject.
func TestRestoreState(t *testing.T) {
	expiry := time.Date(2012, 12, 21, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		class, archive, restore string
		want                    string
		expiry                  time.Time
	}{
		{"STANDARD", "", "", reasonNotArchived, time.Time{}},
		{"GLACIER_IR", "", "", reasonNotArchived, time.Time{}},
		{"STANDARD_IA", "", "", reasonNotArchived, time.Time{}},
		{"GLACIER", "", "", "", time.Time{}},
		{"DEEP_ARCHIVE", "", "", "", time.Time{}},
		{"GLACIER", "", `ongoing-request="true"`, reasonInProgress, time.Time{}},
		{"DEEP_ARCHIVE", "", `ongoing-request="false", expiry-date="Fri, 21 Dec 2012 00:00:00 GMT"`,
			reasonAlreadyRestored, expiry},
		{"INTELLIGENT_TIERING", "", "", reasonNotArchived, time.Time{}},
		{"INTELLIGENT_TIERING", "ARCHIVE_ACCESS", "", "", time.Time{}},
		{"INTELLIGENT_TIERING", "DEEP_ARCHIVE_ACCESS", `ongoing-request="true"`, reasonInProgress, time.Time{}},
		{"INTELLIGENT_TIERING", "", `ongoing-request="false"`, reasonAlreadyRestored, time.Time{}},
		// Archived again after an earlier restore: the archive status says it's in an archive tier now.
		{"INTELLIGENT_TIERING", "ARCHIVE_ACCESS", `ongoing-request="false"`, "", time.Time{}},
	} {
		got, exp := restoreState(tc.class, tc.archive, tc.restore)
		if got != tc.want || !exp.Equal(tc.expiry) {
			t.Errorf("restoreState(%s, %q, %q) = %q, %v; want %q, %v", tc.class, tc.archive, tc.restore, got, exp,
				tc.want, tc.expiry)
		}
	}
}

// restore -r --yes asks for GLACIER, DEEP_ARCHIVE and archived Intelligent-Tiering objects only, with Days and the
// tier, but no Days for Intelligent-Tiering; every other class, and Intelligent-Tiering not in an archive tier, is not
// archived, and only counted: no event each. Only the archived classes are headed.
func TestRestoreRequests(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER", "d": "DEEP_ARCHIVE", "it": "INTELLIGENT_TIERING",
		"warm": "INTELLIGENT_TIERING", "std": "", "ia": "STANDARD_IA", "ir": "GLACIER_IR"},
		archive: map[string]string{"it": "ARCHIVE_ACCESS"}}
	rec := &recordingReporter{}
	if err := runRestoreStub(t, s, rec, "s3://bucket/", restoreOptions{recursive: true, days: 3, tier: "Bulk",
		yes: true}); err != nil {
		t.Fatal(err)
	}
	rec.check(t)
	if got, want := s.restored(), []string{"d", "g", "it"}; !slices.Equal(got, want) {
		t.Fatalf("RestoreObject for %v, want %v", got, want)
	}
	if s.heads != 4 {
		t.Errorf("%d HeadObjects, want 4: the archived classes' only", s.heads)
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
		"g":  {op: opRestore, storageClass: "GLACIER"},
		"d":  {op: opRestore, storageClass: "DEEP_ARCHIVE"},
		"it": {op: opRestore, storageClass: "INTELLIGENT_TIERING"},
	} {
		ev := evs[k]
		if ev.op != want.op || ev.reason != want.reason || ev.storageClass != want.storageClass || ev.src != "s3://bucket/"+k {
			t.Errorf("%s: event %+v, want op %s, reason %q, class %s", k, ev, want.op, want.reason, want.storageClass)
		}
	}
	if len(evs) != 3 || rec.notArchived != 4 || rec.objects != 3 {
		t.Errorf("events %+v, %d counted not archived, %d found; want the 3 restores' events, 4 counted, 3 found", evs,
			rec.notArchived, rec.objects)
	}
	if len(rec.failures) != 0 {
		t.Errorf("failures %v", rec.failures)
	}
}

// The plan keeps an item for each archived object only, and counts the rest, so its memory grows with the archived
// objects, not with every key listed.
func TestRestorePlanKeepsArchivedOnly(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER", "busy": "DEEP_ARCHIVE", "warm": "INTELLIGENT_TIERING",
		"std": "", "ia": "STANDARD_IA", "ir": "GLACIER_IR"},
		restoreField: map[string]string{"busy": `ongoing-request="true"`}}
	r := testRestorer(t, s, &recordingReporter{}, "s3://bucket/", restoreOptions{recursive: true, days: 7})
	p, err := r.plan()
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, it := range p.items {
		keys = append(keys, it.key)
	}
	if !slices.Equal(keys, []string{"busy", "g"}) || p.notArchived != 4 {
		t.Errorf("plan items %v, %d not archived; want busy and g, 4 not archived", keys, p.notArchived)
	}
	if c := p.counts(); c.notArchived != 4 || c.inProgress != 1 || c.toRestore.objects != 1 {
		t.Errorf("counts %+v, want 4 not archived, 1 in progress, 1 to restore", c)
	}
}

// The plan skips what its HeadObject shows needs no restore: one already restored and one in progress get no
// RestoreObject, so a re-run is safe.
func TestRestorePlanSkips(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"new": "GLACIER", "done": "GLACIER", "busy": "DEEP_ARCHIVE"},
		restoreField: map[string]string{"done": `ongoing-request="false", expiry-date="Fri, 21 Dec 2012 00:00:00 GMT"`,
			"busy": `ongoing-request="true"`}}
	rec := &recordingReporter{}
	if err := runRestoreStub(t, s, rec, "s3://bucket/", restoreOptions{recursive: true, days: 7, yes: true}); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); !slices.Equal(got, []string{"new"}) {
		t.Fatalf("RestoreObject for %v, want new only", got)
	}
	evs := eventsByKey(rec)
	for k, want := range map[string]objectEvent{
		"new":  {op: opRestore},
		"done": {op: opSkip, reason: reasonAlreadyRestored},
		"busy": {op: opSkip, reason: reasonInProgress},
	} {
		if ev := evs[k]; ev.op != want.op || ev.reason != want.reason {
			t.Errorf("%s: event %+v, want op %s, reason %q", k, ev, want.op, want.reason)
		}
	}
}

// S3's answers to a RestoreObject the plan sent: 202 a restore requested; 200 one restored since the plan (its expiry
// moved: expiry_extended), and 409 one started since, both skipped; an Intelligent-Tiering object that left its
// archive tier, or a GLACIER one a fresh HeadObject finds in another class, not archived (with its class now); and any
// other error a failure, an InvalidObjectState for a GLACIER object that's still GLACIER included: exit 1.
func TestRestoreResponses(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"new": "GLACIER", "done": "GLACIER", "busy": "DEEP_ARCHIVE",
		"warm": "INTELLIGENT_TIERING", "cool": "INTELLIGENT_TIERING", "denied": "GLACIER", "moved": "GLACIER",
		"stuck": "GLACIER"},
		reclassed: map[string]string{"moved": "STANDARD"},
		archive:   map[string]string{"warm": "ARCHIVE_ACCESS", "cool": "ARCHIVE_ACCESS"},
		answer: func(key string) (int, string) {
			switch key {
			case "done":
				return 200, ""
			case "busy":
				return 409, "RestoreAlreadyInProgress"
			case "warm":
				return 403, "ObjectAlreadyInActiveTierError"
			case "cool", "moved", "stuck":
				return 403, "InvalidObjectState"
			case "denied":
				return 403, "AccessDenied"
			}
			return 202, ""
		}}
	rec := &recordingReporter{}
	err := runRestoreStub(t, s, rec, "s3://bucket/", restoreOptions{recursive: true, days: 7, yes: true})
	if failureCount(err) != 2 || exitCode(err) != exitFailed {
		t.Fatalf("err %v: %d failures, exit %d; want 2 failures, exit %d", err, failureCount(err), exitCode(err), exitFailed)
	}
	rec.check(t)
	failed := map[string]string{}
	for _, f := range rec.failures {
		src, _, _ := failedObject(f)
		failed[src] = f.Error()
	}
	for src, code := range map[string]string{"s3://bucket/denied": "AccessDenied",
		"s3://bucket/stuck": "InvalidObjectState"} {
		if !strings.Contains(failed[src], code) {
			t.Errorf("failures %v, want %s's %s", rec.failures, src, code)
		}
	}
	evs := eventsByKey(rec)
	for k, want := range map[string]objectEvent{
		"new":   {op: opRestore},
		"done":  {op: opSkip, reason: reasonExpiryExtended},
		"busy":  {op: opSkip, reason: reasonInProgress},
		"warm":  {op: opSkip, reason: reasonNotArchived},
		"cool":  {op: opSkip, reason: reasonNotArchived},
		"moved": {op: opSkip, reason: reasonNotArchived, storageClass: "STANDARD", bytes: 128},
	} {
		if ev := evs[k]; ev.op != want.op || ev.reason != want.reason ||
			want.storageClass != "" && (ev.storageClass != want.storageClass || ev.bytes != want.bytes) {
			t.Errorf("%s: event %+v, want op %s, reason %q, class %q, %d bytes", k, ev, want.op, want.reason,
				want.storageClass, want.bytes)
		}
	}
	for _, k := range []string{"denied", "stuck"} {
		if _, ok := evs[k]; ok {
			t.Errorf("a failed object has an event too: %+v", evs[k])
		}
	}
}

// A dry run sends no RestoreObject and asks nothing; it needs no --days, and its plan says a restore would.
func TestRestoreDryRun(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER", "std": ""}}
	var out bytes.Buffer
	r := testRestorer(t, s, &chattyReporter{out: &out, errOut: io.Discard}, "s3://bucket/",
		restoreOptions{recursive: true, dryRun: true})
	r.ask = func(string) (bool, error) { t.Error("a dry run asked"); return false, nil }
	if err := r.run(); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); len(got) != 0 {
		t.Fatalf("a dry run sent RestoreObject for %v", got)
	}
	for _, w := range []string{"Plan: 1 object to restore, 64 B, at tier Standard, --days not given\n",
		"  A restore would refuse: --days is required for the 1 object in GLACIER or DEEP_ARCHIVE",
		"(dryrun) restore: s3://bucket/g\n"} {
		if !strings.Contains(out.String(), w) {
			t.Errorf("output\n%s\nwant %q in it", out.String(), w)
		}
	}

	rec := &recordingReporter{}
	if err := runRestoreStub(t, s, rec, "s3://bucket/", restoreOptions{recursive: true, dryRun: true}); err != nil {
		t.Fatal(err)
	}
	evs := eventsByKey(rec)
	if ev := evs["g"]; ev.op != opRestore || !ev.dryRun {
		t.Errorf("g: event %+v, want a dry run restore", ev)
	}
	if ev, ok := evs["std"]; ok || rec.notArchived != 1 {
		t.Errorf("std: event %+v, %d counted not archived; want no event, 1 counted", ev, rec.notArchived)
	}
}

// --days has no default: a restore of GLACIER or DEEP_ARCHIVE objects without it is refused after the plan, before
// the question, naming how many need it (exit 2). Intelligent-Tiering alone needs none.
func TestRestoreNeedsDays(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER", "d": "DEEP_ARCHIVE"}}
	r := testRestorer(t, s, &recordingReporter{}, "s3://bucket/", restoreOptions{recursive: true})
	r.ask = func(string) (bool, error) { t.Error("asked before refusing"); return true, nil }
	err := r.run()
	if exitCode(err) != exitUsage || err == nil || !strings.Contains(err.Error(), "--days is required for the 2 objects") {
		t.Errorf("err %v, want exit 2: --days is required for 2 objects", err)
	}
	if got := s.restored(); len(got) != 0 {
		t.Errorf("RestoreObject for %v without --days", got)
	}

	it := &restoreStub{classes: map[string]string{"it": "INTELLIGENT_TIERING"},
		archive: map[string]string{"it": "DEEP_ARCHIVE_ACCESS"}}
	if err := runRestoreStub(t, it, &recordingReporter{}, "s3://bucket/it", restoreOptions{}); err != nil {
		t.Fatalf("Intelligent-Tiering without --days: %v", err)
	}
	if got := it.restored(); !slices.Equal(got, []string{"it"}) || strings.Contains(it.restores["it"], "<Days>") {
		t.Errorf("RestoreObject for %v (%q), want it, without Days", got, it.restores["it"])
	}
}

// Expedited isn't there for DEEP_ARCHIVE or Intelligent-Tiering's Deep Archive Access tier: the plan's restore is
// refused before anything is sent (exit 2), naming how many; GLACIER alone takes it.
func TestRestoreExpedited(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER", "d": "DEEP_ARCHIVE", "it": "INTELLIGENT_TIERING"},
		archive: map[string]string{"it": "DEEP_ARCHIVE_ACCESS"}}
	err := runRestoreStub(t, s, &recordingReporter{}, "s3://bucket/", restoreOptions{recursive: true, days: 7,
		tier: "Expedited", yes: true})
	if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "--tier Expedited can't restore the 2 objects") {
		t.Errorf("err %v, want exit 2 naming 2 objects", err)
	}
	if got := s.restored(); len(got) != 0 {
		t.Errorf("RestoreObject for %v", got)
	}
	if err := runRestoreStub(t, s, &recordingReporter{}, "s3://bucket/g", restoreOptions{days: 1,
		tier: "Expedited", yes: true}); err != nil {
		t.Errorf("GLACIER at Expedited: %v", err)
	}
	if b := s.restores["g"]; !strings.Contains(b, "<Tier>Expedited</Tier>") {
		t.Errorf("g's request %q, want Tier Expedited", b)
	}
}

// The question: asked once, after the plan, with the count, size and tier; yes restores, anything else restores
// nothing (exit 2), as does stdin that isn't a terminal without --yes. With nothing to restore, nothing is asked.
func TestRestoreConfirm(t *testing.T) {
	classes := map[string]string{"a": "GLACIER", "b": "GLACIER", "std": ""}
	for _, tc := range []struct {
		name    string
		answer  bool
		askErr  error
		want    int
		restore bool
	}{
		{"yes", true, nil, exitOK, true},
		{"no", false, nil, exitUsage, false},
		{"not a terminal", false, errNoTerminal, exitUsage, false},
	} {
		s := &restoreStub{classes: classes}
		var out bytes.Buffer
		r := testRestorer(t, s, &chattyReporter{out: &out, errOut: io.Discard}, "s3://bucket/",
			restoreOptions{recursive: true, days: 2, tier: "Bulk"})
		var asked []string
		r.ask = func(q string) (bool, error) {
			asked = append(asked, q)
			if !strings.Contains(out.String(), "Plan: 2 objects to restore") {
				t.Errorf("%s: asked before the plan was printed: %q", tc.name, out.String())
			}
			return tc.answer, tc.askErr
		}
		err := r.run()
		if exitCode(err) != tc.want {
			t.Errorf("%s: err %v, want exit %d", tc.name, err, tc.want)
		}
		if want := []string{"Restore 2 objects (128 B) at tier Bulk?"}; !slices.Equal(asked, want) {
			t.Errorf("%s: asked %q, want %q", tc.name, asked, want)
		}
		if got := s.restored(); (len(got) == 2) != tc.restore {
			t.Errorf("%s: RestoreObject for %v", tc.name, got)
		}
		if tc.askErr != nil && (err == nil || !strings.Contains(err.Error(), "--yes")) {
			t.Errorf("%s: err %v, want it to say --yes", tc.name, err)
		}
	}

	s := &restoreStub{classes: map[string]string{"std": ""}}
	r := testRestorer(t, s, &recordingReporter{}, "s3://bucket/", restoreOptions{recursive: true})
	r.ask = func(string) (bool, error) { return false, errNoTerminal }
	if err := r.run(); err != nil {
		t.Errorf("nothing to restore, no terminal: %v, want exit 0 without asking", err)
	}
}

// terminalAsker reads one line: y or yes is yes, anything else (or nothing) no; without a terminal it can't ask.
func TestTerminalAsker(t *testing.T) {
	for in, want := range map[string]bool{"y\n": true, "YES\n": true, " yes \n": true, "\n": false, "n\n": false,
		"": false, "yes please\n": false, "y": true} {
		var out bytes.Buffer
		got, err := terminalAsker(strings.NewReader(in), &out, true)("Restore 1 object (1.0 GiB) at tier Bulk?")
		if err != nil || got != want {
			t.Errorf("%q: %v, %v; want %v", in, got, err, want)
		}
		if !strings.HasPrefix(out.String(), "Restore 1 object (1.0 GiB) at tier Bulk? [y/N] ") {
			t.Errorf("%q: asked %q", in, out.String())
		}
	}
	var out bytes.Buffer
	if _, err := terminalAsker(strings.NewReader("y\n"), &out, false)("q?"); !errors.Is(err, errNoTerminal) ||
		out.Len() != 0 {
		t.Errorf("not a terminal: %v, printed %q; want errNoTerminal, nothing printed", err, out.String())
	}
}

// Without -r, restore heads the one key, and --version-id goes to both requests.
func TestRestoreOneVersion(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"cold": "DEEP_ARCHIVE", "warm": ""}}
	rec := &recordingReporter{}
	if err := runRestoreStub(t, s, rec, "s3://bucket/cold", restoreOptions{versionID: "v1", days: 7,
		yes: true}); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); !slices.Equal(got, []string{"cold"}) || s.versions["cold"] != "v1" {
		t.Fatalf("RestoreObject for %v at version %q, want cold at v1", got, s.versions["cold"])
	}
	if ev := eventsByKey(rec)["cold"]; ev.op != opRestore || ev.versionID != "v1" || ev.storageClass != "DEEP_ARCHIVE" {
		t.Errorf("event %+v, want a restore of version v1, DEEP_ARCHIVE", ev)
	}

	rec = &recordingReporter{}
	if err := runRestoreStub(t, s, rec, "s3://bucket/warm", restoreOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); len(got) != 0 {
		t.Errorf("RestoreObject for %v, want none: warm is STANDARD", got)
	}
	if evs := eventsByKey(rec); len(evs) != 0 || rec.notArchived != 1 {
		t.Errorf("events %+v, %d counted not archived; want none, 1 counted", evs, rec.notArchived)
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
		{"s3://bucket/k", false, "", -1, "--days"},
		{"local/file", false, "", 7, "S3 object"},
	} {
		_, err := newRestorer(sess, false, tc.uri, restoreOptions{recursive: tc.recursive, versionID: tc.versionID,
			days: tc.days, tier: "Standard", threads: 4})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s -r=%v --version-id=%q --days=%d: %v, want an error with %q", tc.uri, tc.recursive,
				tc.versionID, tc.days, err, tc.want)
		}
	}
}

// The plan as printed: the objects to restore by class (Intelligent-Tiering's by archive tier, with the note that it
// takes no --days), the tier and days, the skipped by reason with the earliest expiry, and the objects that couldn't
// be read; those are failures, and the rest are still restored.
func TestRestorePlanText(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g1": "GLACIER", "g2": "GLACIER", "d": "DEEP_ARCHIVE",
		"it": "INTELLIGENT_TIERING", "done": "GLACIER", "later": "GLACIER", "busy": "GLACIER", "std": "", "bad": "GLACIER"},
		archive: map[string]string{"it": "ARCHIVE_ACCESS"},
		restoreField: map[string]string{
			"done":  `ongoing-request="false", expiry-date="Sat, 26 Dec 2026 00:00:00 GMT"`,
			"later": `ongoing-request="false", expiry-date="Sun, 27 Dec 2026 00:00:00 GMT"`,
			"busy":  `ongoing-request="true"`},
		headFails: map[string]bool{"bad": true}}
	var out bytes.Buffer
	err := runRestoreStub(t, s, &chattyReporter{out: &out, errOut: io.Discard}, "s3://bucket/",
		restoreOptions{recursive: true, days: 7, tier: "Bulk", yes: true})
	if failureCount(err) != 1 {
		t.Errorf("err %v, want bad's HeadObject failure", err)
	}
	want := "Plan: 4 objects to restore, 256 B, at tier Bulk for 7 days\n" +
		"  DEEP_ARCHIVE: 1 object, 64 B\n" +
		"  GLACIER: 2 objects, 128 B\n" +
		"  INTELLIGENT_TIERING (ARCHIVE_ACCESS): 1 object, 64 B\n" +
		"  Intelligent-Tiering takes no --days: its objects move back to its Frequent Access tier and stay there\n" +
		"  Skipped: 1 not archived, 2 already restored (earliest expiry 2026-12-26 00:00 UTC), 1 in progress\n" +
		"  1 object couldn't be read: the errors are listed at the end\n"
	if !strings.HasPrefix(out.String(), want) {
		t.Errorf("output\n%s\nwant it to start\n%s", out.String(), want)
	}
	if got := s.restored(); !slices.Equal(got, []string{"d", "g1", "g2", "it"}) {
		t.Errorf("RestoreObject for %v", got)
	}
}

// --output=json: a plan record, then a restore record per object requested, a skip record with its reason for the
// archived rest, an error record, and a summary with restore's counts; an object not archived has no record, only its
// count.
func TestRestoreJSON(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"new": "GLACIER", "done": "GLACIER", "busy": "DEEP_ARCHIVE",
		"std": "", "denied": "GLACIER"},
		restoreField: map[string]string{"done": `ongoing-request="false", expiry-date="Sat, 26 Dec 2026 00:00:00 GMT"`,
			"busy": `ongoing-request="true"`},
		answer: func(key string) (int, string) {
			if key == "denied" {
				return 403, "AccessDenied"
			}
			return 202, ""
		}}
	var out bytes.Buffer
	rep := newReporter(outputJSON, &out, io.Discard, false)
	if err := runRestoreStub(t, s, rep, "s3://bucket/", restoreOptions{recursive: true, days: 7,
		yes: true}); failureCount(err) != 1 {
		t.Fatalf("err %v, want 1 failure", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var plan jsonRecord
	if err := json.Unmarshal([]byte(lines[0]), &plan); err != nil || plan.Op != "plan" {
		t.Fatalf("first line %q (%v), want the plan", lines[0], err)
	}
	one := func(p *int64) bool { return p != nil && *p == 1 }
	if plan.Objects == nil || *plan.Objects != 2 || plan.Bytes == nil || *plan.Bytes != 128 || plan.Tier != "Standard" ||
		plan.Days == nil || *plan.Days != 7 || !one(plan.AlreadyRestored) || !one(plan.InProgress) ||
		!one(plan.NotArchived) || plan.EarliestExpiry != "2026-12-26T00:00:00Z" || plan.DaysNeeded == nil ||
		*plan.DaysNeeded != 2 || plan.Classes == nil ||
		!slices.Equal(*plan.Classes, []jsonClass{{StorageClass: "GLACIER", Objects: 2, Bytes: 128}}) {
		t.Errorf("plan %s", lines[0])
	}
	recs := map[string]jsonRecord{}
	var summary jsonRecord
	for _, line := range lines[1:] {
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
		"done":   {Op: "skip", StorageClass: "GLACIER", Reason: "already_restored"},
		"busy":   {Op: "skip", StorageClass: "DEEP_ARCHIVE", Reason: "in_progress"},
		"denied": {Op: "error"},
	} {
		got := recs[k]
		if got.Op != want.Op || got.StorageClass != want.StorageClass || got.Reason != want.Reason {
			t.Errorf("%s: record %+v, want op %s, class %s, reason %q", k, got, want.Op, want.StorageClass, want.Reason)
		}
	}
	if r, ok := recs["std"]; ok {
		t.Errorf("std, not archived, has a record: %+v", r)
	}
	if r := recs["new"]; r.Size == nil || *r.Size != 64 {
		t.Errorf("new's record has size %v, want 64", r.Size)
	}
	if !one(summary.Objects) || !one(summary.Requested) || !one(summary.AlreadyRestored) || !one(summary.InProgress) ||
		!one(summary.NotArchived) || !one(summary.Failed) || summary.Bytes == nil || *summary.Bytes != 64 {
		t.Errorf("summary %+v, want 1 each of objects, requested, already_restored, in_progress, not_archived and "+
			"failed, and 64 bytes", summary)
	}
}

// The chatty lines and the summary say what restore did; what needed no restore has no line, only its count.
func TestRestoreChattySummary(t *testing.T) {
	var out bytes.Buffer
	c := &chattyReporter{out: &out, errOut: io.Discard}
	c.start(layoutCount)
	c.done(objectEvent{op: opRestore, src: "s3://b/a", bytes: 1024})
	c.done(objectEvent{op: opSkip, src: "s3://b/b", reason: reasonAlreadyRestored})
	c.done(objectEvent{op: opSkip, src: "s3://b/c", reason: reasonInProgress})
	c.done(objectEvent{op: opSkip, src: "s3://b/d", reason: reasonNotArchived})
	c.addNotArchived(2)
	c.done(objectEvent{op: opSkip, src: "s3://b/e", reason: reasonExpiryExtended})
	c.failed(errors.New("e"))
	c.finish()
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || lines[0] != "restore: s3://b/a" {
		t.Fatalf("lines %q, want a's then the summary", lines)
	}
	for _, w := range []string{"Done: 1 object restore requested, 1.0 KiB in ", ", 1 already restored,",
		", 1 expiry extended,", ", 1 in progress", ", 3 not archived", ", 1 failed"} {
		if !strings.Contains(lines[1], w) {
			t.Errorf("summary %q, want %q in it", lines[1], w)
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
	if err := runRestoreStub(t, s, rec, "s3://bucket/a.gz", restoreOptions{days: 7, yes: true,
		selFlags: &selectFlags{attrs: attrFilter{minSize: 1024, hasMin: true}}}); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); len(got) != 0 || len(rec.notes) != 1 || !strings.Contains(rec.notes[0], "a.gz") {
		t.Errorf("--min-size 1KB on a 64-byte object: RestoreObject for %v, notes %q; want none, and a note", got,
			rec.notes)
	}

	rec = &recordingReporter{}
	if err := runRestoreStub(t, s, rec, "s3://bucket/*.gz", restoreOptions{days: 7, yes: true,
		selFlags: &selectFlags{}}); err != nil {
		t.Fatal(err)
	}
	if got := s.restored(); !slices.Equal(got, []string{"a.gz"}) {
		t.Errorf("*.gz: RestoreObject for %v, want a.gz", got)
	}

	rec = &recordingReporter{}
	err := runRestoreStub(t, s, rec, "s3://bucket/missing", restoreOptions{days: 7, yes: true})
	if failureCount(err) != 1 || len(rec.failures) != 1 || !strings.Contains(rec.failures[0].Error(), "s3://bucket/missing") {
		t.Errorf("a missing key: err %v, failures %v; want 1 failure naming it", err, rec.failures)
	}
}

// A listing that fails is a failure (exit 1), first in the list, and nothing is asked or restored.
func TestRestoreListingFails(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER"}, listCode: "AccessDenied"}
	rec := &recordingReporter{}
	r := testRestorer(t, s, rec, "s3://bucket/", restoreOptions{recursive: true, days: 7})
	r.ask = func(string) (bool, error) { t.Error("asked after a failed listing"); return true, nil }
	err := r.run()
	if failureCount(err) != 1 || exitCode(err) != exitFailed || !strings.Contains(err.Error(), "listing s3://bucket") {
		t.Fatalf("err %v, want the listing's failure, exit 1", err)
	}
	rec.check(t)
	if got := s.restored(); len(got) != 0 {
		t.Errorf("RestoreObject for %v after a failed listing", got)
	}
}

// A listing that fails after its first page gets no estimate: it would price part of a plan that isn't restored, and
// the lookup can take up to estimateTimeout. Its summary counts nothing of the partial plan, not archived included.
func TestRestoreListingFailsNoEstimate(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"g": "GLACIER", "std": ""}, listCode: "AccessDenied", listLater: true}
	var out bytes.Buffer
	r := testRestorer(t, s, &chattyReporter{out: &out, errOut: io.Discard}, "s3://bucket/",
		restoreOptions{recursive: true, days: 7, estimate: true})
	prices := &fakePrices{}
	r.prices = prices
	r.ask = func(string) (bool, error) { t.Error("asked after a failed listing"); return true, nil }
	if err := r.run(); failureCount(err) != 1 || exitCode(err) != exitFailed {
		t.Fatalf("err %v, want the listing's failure, exit 1", err)
	}
	if !strings.Contains(out.String(), "Plan: 1 object to restore") {
		t.Errorf("output\n%s\nwant the plan of the first page's object", out.String())
	}
	if i := strings.Index(out.String(), "Done:"); i < 0 || strings.Contains(out.String()[i:], "not archived") {
		t.Errorf("output\n%s\nwant a summary without the partial plan's not archived", out.String())
	}
	if prices.calls != 0 || strings.Contains(out.String(), "Estimate") {
		t.Errorf("%d Price List calls, output\n%s\nwant no estimate after a failed listing", prices.calls, out.String())
	}
	if got := s.restored(); len(got) != 0 {
		t.Errorf("RestoreObject for %v after a failed listing", got)
	}
}

// Without --yes, restore refuses at once, naming --yes, when stdin is the null device (as under cron or systemd),
// though /dev/null is a character device: nothing is listed or headed.
func TestRestoreRefusesNullStdin(t *testing.T) {
	null, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = null.Close() }()
	stdin, yes, status, dryRun, daysSet := os.Stdin, *restoreYes, *restoreStatus, *pDryRun, restoreDaysSet
	t.Cleanup(func() {
		os.Stdin, *restoreYes, *restoreStatus, *pDryRun, restoreDaysSet = stdin, yes, status, dryRun, daysSet
	})
	os.Stdin, *restoreYes, *restoreStatus, *pDryRun, restoreDaysSet = null, false, false, false, false
	sess := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
		t.Errorf("%s %s before the refusal", r.Method, r.URL)
		return nil, errors.New("no request expected")
	}))
	err = runRestore(sess, &recordingReporter{})
	if exitCode(err) != exitUsage || !errors.Is(err, errNoTerminalYes) || !strings.Contains(err.Error(), "--yes") {
		t.Errorf("stdin on %s: %v, want the refusal naming --yes (exit 2)", os.DevNull, err)
	}
}

// --estimate with -q (--output=silent) is refused at once (exit 2): the estimate is part of the plan, which the silent
// reporter doesn't print. Nothing is listed or headed.
func TestRestoreEstimateQuiet(t *testing.T) {
	estimate, yes := *restoreEstimateFlag, *restoreYes
	t.Cleanup(func() { *restoreEstimateFlag, *restoreYes = estimate, yes })
	*restoreEstimateFlag, *restoreYes = true, true
	sess := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
		t.Errorf("%s %s before the refusal", r.Method, r.URL)
		return nil, errors.New("no request expected")
	}))
	err := runRestore(sess, silentReporter{})
	if exitCode(err) != exitUsage || err == nil || !strings.Contains(err.Error(), "--estimate") {
		t.Errorf("--estimate with -q: %v, want a refusal naming --estimate (exit 2)", err)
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

// statusStub is a bucket with one object in each state, and one that can't be headed.
func statusStub() *restoreStub {
	return &restoreStub{classes: map[string]string{"done": "GLACIER", "later": "DEEP_ARCHIVE", "busy": "GLACIER",
		"cold": "DEEP_ARCHIVE", "std": "", "bad": "GLACIER"},
		restoreField: map[string]string{
			"done":  `ongoing-request="false", expiry-date="Sat, 26 Dec 2026 00:00:00 GMT"`,
			"later": `ongoing-request="false", expiry-date="Sun, 27 Dec 2026 00:00:00 GMT"`,
			"busy":  `ongoing-request="true"`},
		headFails: map[string]bool{"bad": true}}
}

// --status reports each archived object's state and how many are in each, sends no RestoreObject and asks nothing;
// an object it can't read is a failure (exit 1).
func TestRestoreStatus(t *testing.T) {
	s := statusStub()
	var out bytes.Buffer
	r := testRestorer(t, s, &chattyReporter{out: &out, errOut: io.Discard}, "s3://bucket/",
		restoreOptions{recursive: true, status: true})
	r.ask = func(string) (bool, error) { t.Error("--status asked"); return true, nil }
	err := r.run()
	if failureCount(err) != 1 || exitCode(err) != exitFailed {
		t.Errorf("err %v, want bad's failure, exit 1", err)
	}
	if got := s.restored(); len(got) != 0 {
		t.Errorf("--status sent RestoreObject for %v", got)
	}
	want := "in progress: s3://bucket/busy\n" +
		"not started: s3://bucket/cold\n" +
		"restored until 2026-12-26 00:00 UTC: s3://bucket/done\n" +
		"restored until 2026-12-27 00:00 UTC: s3://bucket/later\n" +
		"Status: 2 restored (earliest expiry 2026-12-26 00:00 UTC), 1 in progress, 1 not started, 1 not archived, " +
		"1 failed\n"
	if out.String() != want {
		t.Errorf("output\n%s\nwant\n%s", out.String(), want)
	}

	out.Reset()
	if err := runRestoreStub(t, statusStub(), &chattyReporter{out: &out, errOut: io.Discard, summaryOnly: true},
		"s3://bucket/cold", restoreOptions{status: true}); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); got != "Status: 0 restored, 0 in progress, 1 not started, 0 not archived\n" {
		t.Errorf("summary mode, one key: %q", got)
	}
}

// --status --output=json: a status record per archived object, with its state as the reason, then a summary of the
// states; an object not archived has no record, only its count.
func TestRestoreStatusJSON(t *testing.T) {
	var out bytes.Buffer
	rep := newReporter(outputJSON, &out, io.Discard, false)
	err := runRestoreStub(t, statusStub(), rep, "s3://bucket/", restoreOptions{recursive: true, status: true})
	if failureCount(err) != 1 {
		t.Fatalf("err %v, want 1 failure", err)
	}
	if j, ok := rep.(*jsonReporter); ok {
		_ = j.end(err) // as switchCommand does: the summary is there already, so it adds nothing
	}
	recs := map[string]jsonRecord{}
	var summaries []jsonRecord
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var rec jsonRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
		if rec.Op == "summary" {
			summaries = append(summaries, rec)
			continue
		}
		recs[path.Base(rec.Src)] = rec
	}
	for k, want := range map[string]jsonRecord{
		"done":  {Op: "status", Reason: "already_restored", Expiry: "2026-12-26T00:00:00Z", StorageClass: "GLACIER"},
		"later": {Op: "status", Reason: "already_restored", Expiry: "2026-12-27T00:00:00Z", StorageClass: "DEEP_ARCHIVE"},
		"busy":  {Op: "status", Reason: "in_progress", StorageClass: "GLACIER"},
		"cold":  {Op: "status", Reason: "not_started", StorageClass: "DEEP_ARCHIVE"},
		"bad":   {Op: "error"},
	} {
		got := recs[k]
		if got.Op != want.Op || got.Reason != want.Reason || got.Expiry != want.Expiry || got.StorageClass != want.StorageClass {
			t.Errorf("%s: record %+v, want %+v", k, got, want)
		}
	}
	if r, ok := recs["std"]; ok {
		t.Errorf("std, not archived, has a record: %+v", r)
	}
	n := func(p *int64, want int64) bool { return p != nil && *p == want }
	if len(summaries) != 1 {
		t.Fatalf("%d summaries, want 1", len(summaries))
	}
	sum := summaries[0]
	if !n(sum.AlreadyRestored, 2) || !n(sum.InProgress, 1) || !n(sum.NotStarted, 1) || !n(sum.NotArchived, 1) ||
		!n(sum.Failed, 1) || sum.EarliestExpiry != "2026-12-26T00:00:00Z" || sum.Seconds == nil {
		t.Errorf("summary %+v", sum)
	}
}

// --output=json: a 200 from RestoreObject is a skip record with reason expiry_extended, counted in the summary's
// expiry_extended, apart from already_restored; objects not archived count in not_archived without a record each.
func TestRestoreJSONExpiryExtended(t *testing.T) {
	var out bytes.Buffer
	j, ok := newReporter(outputJSON, &out, io.Discard, false).(*jsonReporter)
	if !ok {
		t.Fatal("not a *jsonReporter")
	}
	j.start(layoutCount)
	j.addNotArchived(3)
	j.done(objectEvent{op: opSkip, src: "s3://b/e", reason: reasonExpiryExtended, storageClass: "GLACIER"})
	j.finish()
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines %q, want e's record and the summary", lines)
	}
	var rec, sum jsonRecord
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil || rec.Op != "skip" || rec.Reason != "expiry_extended" {
		t.Errorf("record %q (%v), want a skip with reason expiry_extended", lines[0], err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &sum); err != nil || sum.ExpiryExtended == nil || *sum.ExpiryExtended != 1 ||
		sum.AlreadyRestored != nil || sum.NotArchived == nil || *sum.NotArchived != 3 {
		t.Errorf("summary %q (%v), want expiry_extended 1, no already_restored, not_archived 3", lines[1], err)
	}
}
