package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"
)

// The output modes (--output). See newReporter and docs/output.md.
const (
	outputSilent  = "silent"  // nothing on stdout; errors on stderr
	outputSummary = "summary" // the summary line only; the default when stdout isn't a terminal
	outputPretty  = "pretty"  // progress bars and a summary; the default on a terminal
	outputChatty  = "chatty"  // a line per object and a summary
	outputJSON    = "json"    // a JSON object per line: one per object and error, then a summary (jsonReporter)
)

// op is what happened to one object, named as the chatty output and the aws CLI name it.
type op string

const (
	opUpload   op = "upload"
	opDownload op = "download"
	opCopy     op = "copy"
	opDelete   op = "delete"
	opAbort    op = "abort" // rm --multi-part: a multipart upload in progress
	opMove     op = "move"  // mv: copied, checked and the source deleted
	opSkip     op = "skip"  // sync: the destination is already up to date; with reason, why else it was skipped
	opKept     op = "kept"  // cp: the destination exists, and --no-clobber or --if-* kept it
	opList     op = "list"  // ls, in the json output only
	// opRestore is restore's: a restore requested (restore.go). What needed none is an opSkip with a reason.
	opRestore op = "restore"
	// opUndelete is undelete's: a key's delete markers removed, so its newest version is current again (undelete.go).
	opUndelete op = "undelete"

	// compare's (compare.go): a key only one side has, a pair that differs, and a pair that is the same.
	opOnlySource op = "only_source"
	opOnlyDest   op = "only_dest"
	opDiffers    op = "differs"
	opSame       op = "same"
)

// objectEvent is one object done: copied, deleted or skipped.
type objectEvent struct {
	op    op
	src   string // a local path or s3://bucket/key: what was copied, deleted or skipped
	dst   string // where it went; empty for a delete or a skip
	bytes int64  // the object's size; an archived skip's too, for the size bar alone
	// reported is how much of bytes was already reported through progress, part by part, so it isn't counted twice.
	reported int64
	// dryRun marks what --dry-run would have done: nothing was changed.
	dryRun bool
	// versionID is the version deleted, where rm named one (--all-versions, --version-id), or the S3 source's version
	// that cp --version-id copied (versionReporter); src is then the object's URI alone.
	versionID string
	// modTime is an uploaded file's modification time when it was opened, so mv can tell an edit made during the upload
	// that kept the size (removeSource), or an S3 to S3 copy's source's LastModified as listed, so mv can tell the copy
	// overwrote its own source (checkNotSource); zero otherwise.
	modTime time.Time
	// destVersion is the version ID an S3 to S3 copy created at the destination, in a versioned bucket; empty
	// otherwise. mv compares it with the source's (checkNotSource).
	destVersion string
	// etag is the ETag of the S3 source's version that a download or S3 to S3 copy read, so mv deletes the source only
	// while it is still that version (removeSource's If-Match); empty otherwise, or when the source had none.
	etag string
	// dstBytes is the destination's size, in compare's differs event.
	dstBytes int64
	// reason is why an opSkip skipped an object other than being up to date: reasonArchived, or restore's
	// reasonNotArchived, reasonAlreadyRestored, reasonExpiryExtended or reasonInProgress, or undelete's reasonNoVersion.
	// Empty otherwise.
	reason string
	// storageClass is an archived skip's storage class (archivedTier's, without the access tier), where S3's error
	// gave it, or the object's storage class in restore's events; empty otherwise.
	storageClass string
	// uploadID is the upload an opAbort aborted. parts is how many parts it had, in bytes, which only a dry run asks for.
	uploadID string
	parts    int64
	counted  bool // parts and bytes are known, even if 0
	// markers is how many delete markers an opUndelete removed.
	markers int64
}

// reasonArchived is a skip's reason under --skip-archived: S3 refused to read the source because it's archived
// (skipIfArchived).
const reasonArchived = "archived"

// reasonNoVersion is a skip's reason in undelete: the key has a delete marker, but no version left to bring back.
const reasonNoVersion = "no_version"

// reasonLink is a kept record's reason when sync --delete keeps a destination key because a symbolic link in the
// local source that wasn't followed (--follow-symlinks) names it, or a folder it is under (linkedKept).
const reasonLink = "link"

// layout is what the progress bars show: an object count, and a byte count where the totals are known.
type layout int

const (
	layoutCount layout = iota
	layoutCountAndBytes
)

// reporter is how cp, mv, sync, rm, undelete and rb --force say what they do: one interface, with an implementation per --output mode. Every
// method but start and finish may be called from many goroutines at once. A command calls start once before any other
// event and finish once after the last one. ls reports only in json mode, through jsonReporter's listed, and its
// stream is closed by jsonReporter.end, as is that of a command stopped by a setup error.
type reporter interface {
	start(l layout)
	// found adds objects and bytes still to do, as the listing or walk finds them, to the totals.
	found(objects, bytes int64)
	// progress reports bytes of an object still in flight: a part of a multipart transfer.
	progress(bytes int64)
	// done reports one object finished.
	done(ev objectEvent)
	// failed reports a failure: an object, a listing or a walk. main prints the errors themselves (reportError).
	failed(err error)
	// note is a remark for the user, such as a flag that has no effect; silent drops it.
	note(msg string)
	// finish completes the bars, if any, and prints the summary.
	finish()
}

// outputMode picks the --output mode: output when given, else -q (silent), else -v (chatty), else pretty on a
// terminal and summary otherwise (a pipe, a file, a cron or CI log): a line per object there could be millions of
// lines.
func outputMode(output string, quiet, verbose, terminal bool) string {
	switch {
	case output != "":
		return output
	case quiet:
		return outputSilent
	case verbose:
		return outputChatty
	case terminal:
		return outputPretty
	default:
		return outputSummary
	}
}

// newReporter makes the reporter for mode, writing to stdout and stderr. color adds colour to the pretty summary.
func newReporter(mode string, stdout, stderr io.Writer, color bool) reporter {
	switch mode {
	case outputSilent:
		return silentReporter{}
	case outputPretty:
		return &prettyReporter{out: stdout, errOut: stderr, color: color}
	case outputSummary:
		return &chattyReporter{out: stdout, errOut: stderr, summaryOnly: true}
	case outputJSON:
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false) // keys print as they are: no \u0026 for &
		return &jsonReporter{out: stdout, enc: enc, errOut: stderr}
	default:
		return &chattyReporter{out: stdout, errOut: stderr}
	}
}

// isTerminal reports whether f is a terminal (a character device), not a pipe or a file.
func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

// useColor reports whether output may be coloured: a terminal, and no NO_COLOR (https://no-color.org: set to
// anything but empty) or TERM=dumb.
func useColor(terminal bool, getenv func(string) string) bool {
	return terminal && getenv("NO_COLOR") == "" && getenv("TERM") != "dumb"
}

// silentReporter reports nothing.
type silentReporter struct{}

func (silentReporter) start(layout)       {}
func (silentReporter) found(int64, int64) {}
func (silentReporter) progress(int64)     {}
func (silentReporter) done(objectEvent)   {}
func (silentReporter) failed(error)       {}
func (silentReporter) note(string)        {}
func (silentReporter) finish()            {}

// tally counts what the summary reports. Its counters are atomic: events come from many goroutines.
type tally struct {
	started                    time.Time
	objects                    atomic.Int64
	bytes                      atomic.Int64
	skipped                    atomic.Int64
	deleted                    atomic.Int64 // counted apart from objects: sync --delete's summary gives copies and deletes separately
	aborted                    atomic.Int64 // multipart uploads (rm --multi-part), with their parts and bytes in a dry run
	abortedParts, abortedBytes atomic.Int64
	kept                       atomic.Int64
	archived                   atomic.Int64 // skipped by --skip-archived; not in skipped, which counts objects up to date
	linked                     atomic.Int64 // kept by sync --delete for a symbolic link in the source; not in kept (--no-clobber, --if-*)
	// restore's (restore.go): restores requested, and the objects that needed none: already restored, a restore in
	// progress, not archived; and the restores S3 answered by moving an existing copy's expiry. None of them is in
	// objects.
	restoreRequested, alreadyRestored, inProgress, notArchived, expiryExtended atomic.Int64
	failures                                                                   atomic.Int64
	dryRun                                                                     atomic.Bool // set by a --dry-run event, or up front (markDryRun)
	restore                                                                    atomic.Bool // restore's run, set up front (markRestore)
	// undelete's (undelete.go): keys brought back, the delete markers that took, and keys with no version left. None of
	// them is in objects.
	undeleted, markers, noVersion atomic.Int64
	undelete                      atomic.Bool // undelete's run, set up front (markUndelete)
}

func (t *tally) begin() { t.started = time.Now() }

func (t *tally) add(ev objectEvent) {
	if ev.dryRun {
		t.dryRun.Store(true)
	}
	switch ev.op {
	case opRestore:
		t.restoreRequested.Add(1)
		t.bytes.Add(ev.bytes)
		return
	case opUndelete:
		t.undeleted.Add(1)
		t.markers.Add(ev.markers)
		return
	case opSkip:
		switch ev.reason {
		case reasonNoVersion:
			t.noVersion.Add(1)
		case reasonArchived:
			t.archived.Add(1)
		case reasonNotArchived:
			t.notArchived.Add(1)
		case reasonAlreadyRestored:
			t.alreadyRestored.Add(1)
		case reasonInProgress:
			t.inProgress.Add(1)
		case reasonExpiryExtended:
			t.expiryExtended.Add(1)
		default:
			t.skipped.Add(1)
		}
		return
	case opDelete:
		t.deleted.Add(1)
		return
	case opAbort:
		t.aborted.Add(1)
		t.abortedParts.Add(ev.parts)
		t.abortedBytes.Add(ev.bytes)
		return
	case opKept:
		if ev.reason == reasonLink {
			t.linked.Add(1)
		} else {
			t.kept.Add(1)
		}
		return
	}
	t.objects.Add(1)
	t.bytes.Add(ev.bytes)
}

// restoring reports whether the events were restore's.
func (t *tally) restoring() bool {
	return t.restore.Load() ||
		t.restoreRequested.Load()+t.alreadyRestored.Load()+t.inProgress.Load()+t.notArchived.Load()+
			t.expiryExtended.Load() > 0
}

// restoreSummary is restore's closing line: "Done: 2 objects restore requested, 1.5 GiB in 1.2s, 1 already restored,
// 1 expiry extended, 1 in progress, 3 not archived", with "Dry run" and "to restore" under --dry-run.
func (t *tally) restoreSummary(done string, elapsed time.Duration) string {
	what := " restore requested"
	if t.dryRun.Load() {
		what = " to restore"
	}
	s := done + ": " + plural(t.restoreRequested.Load(), "object") + what
	if b := t.bytes.Load(); b > 0 {
		s += ", " + humanBytes(b)
	}
	s += " in " + elapsed.Round(10*time.Millisecond).String()
	if n := t.alreadyRestored.Load(); n > 0 {
		s += fmt.Sprintf(", %d already restored", n)
	}
	if n := t.expiryExtended.Load(); n > 0 {
		s += fmt.Sprintf(", %d expiry extended", n)
	}
	if n := t.inProgress.Load(); n > 0 {
		s += fmt.Sprintf(", %d in progress", n)
	}
	if n := t.notArchived.Load(); n > 0 {
		s += fmt.Sprintf(", %d not archived", n)
	}
	return s
}

// undeleteSummary is undelete's closing line: "Done: 12 objects undeleted in 1.2s (14 delete markers removed), 3 skipped
// (no version left)", with "Dry run" and "to undelete" under --dry-run.
func (t *tally) undeleteSummary(done string, elapsed time.Duration) string {
	what, removed := " undeleted", " removed"
	if t.dryRun.Load() {
		what, removed = " to undelete", " to remove"
	}
	s := done + ": " + plural(t.undeleted.Load(), "object") + what + " in " + elapsed.Round(10*time.Millisecond).String()
	if n := t.markers.Load(); n > 0 {
		s += " (" + plural(n, "delete marker") + removed + ")"
	}
	if n := t.noVersion.Load(); n > 0 {
		s += fmt.Sprintf(", %d skipped (no version left)", n)
	}
	return s
}

// summary is the closing line: objects and bytes done, the time taken and the average speed, then what was deleted,
// up to date, not overwritten, skipped as archived and failed, where there were any. Deletes alone (rm) are "N objects
// deleted", and aborted uploads alone "N multipart uploads aborted". A --dry-run says "Dry run" for "Done" and "to delete" for "deleted", and gives no speed: nothing moved.
// failed is coloured red and Done green when color is set.
func (t *tally) summary(elapsed time.Duration, color bool) string {
	done := "Done"
	if t.dryRun.Load() {
		done = "Dry run"
	}
	if color {
		done = "\x1b[32m" + done + "\x1b[0m"
	}
	objects, bytes, deleted := t.objects.Load(), t.bytes.Load(), t.deleted.Load()
	if t.restoring() {
		return t.withFailures(t.restoreSummary(done, elapsed), color)
	}
	if t.undelete.Load() {
		return t.withFailures(t.undeleteSummary(done, elapsed), color)
	}
	onlyDeletes := objects == 0 && deleted > 0
	onlyAborts := objects == 0 && deleted == 0 && t.aborted.Load() > 0
	deletedWord := "deleted"
	if t.dryRun.Load() {
		deletedWord = "to delete" // nothing was
	}
	var s string
	if onlyDeletes {
		s = done + ": " + plural(deleted, "object") + " " + deletedWord
	} else if onlyAborts {
		s = done + ": " + t.abortedText()
	} else {
		s = done + ": " + plural(objects, "object")
	}
	if bytes > 0 {
		s += ", " + humanBytes(bytes)
	}
	s += " in " + elapsed.Round(10*time.Millisecond).String()
	if secs := elapsed.Seconds(); bytes > 0 && secs > 0 && !t.dryRun.Load() {
		s += fmt.Sprintf(" (%s/s)", humanBytes(int64(float64(bytes)/secs)))
	}
	if !onlyDeletes && deleted > 0 {
		s += fmt.Sprintf(", %d %s", deleted, deletedWord)
	}
	if !onlyAborts && t.aborted.Load() > 0 {
		s += ", " + t.abortedText()
	}
	if n := t.skipped.Load(); n > 0 {
		s += fmt.Sprintf(", %d up to date", n)
	}
	if n := t.kept.Load(); n > 0 {
		s += fmt.Sprintf(", %d not overwritten", n)
	}
	if n := t.archived.Load(); n > 0 {
		s += fmt.Sprintf(", %d skipped (archived)", n)
	}
	if n := t.linked.Load(); n > 0 {
		s += fmt.Sprintf(", %d not deleted (a link in the source)", n)
	}
	return t.withFailures(s, color)
}

// abortedText is the summary's "2 multipart uploads aborted", or under --dry-run "2 multipart uploads to abort (240
// parts, 1.2 GiB)".
func (t *tally) abortedText() string {
	s := plural(t.aborted.Load(), "multipart upload")
	if !t.dryRun.Load() {
		return s + " aborted"
	}
	s += " to abort"
	if n := t.abortedParts.Load(); n > 0 {
		s += fmt.Sprintf(" (%s, %s)", plural(n, "part"), humanBytes(t.abortedBytes.Load()))
	}
	return s
}

// withFailures ends a summary with the failures, if any, coloured red when color is set.
func (t *tally) withFailures(s string, color bool) string {
	if n := t.failures.Load(); n > 0 {
		f := fmt.Sprintf("%d failed", n)
		if color {
			f = "\x1b[31m" + f + "\x1b[0m"
		}
		s += ", " + f
	}
	return s
}

func plural(n int64, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// humanBytes gives n in binary units: 512 B, 1.5 KiB, 3.2 GiB.
func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit && exp < 5; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// chattyReporter prints a line per object, as the aws CLI does ("upload: ./a to s3://b/a", "delete: s3://b/a"),
// then the summary. Skipped objects print nothing. With summaryOnly (the summary mode) it prints the summary alone.
type chattyReporter struct {
	out, errOut io.Writer
	summaryOnly bool
	mu          sync.Mutex // one line at a time
	t           tally
}

func (c *chattyReporter) start(layout)       { c.t.begin() }
func (c *chattyReporter) found(int64, int64) {}
func (c *chattyReporter) progress(int64)     {}
func (c *chattyReporter) failed(error)       { c.t.failures.Add(1) }

func (c *chattyReporter) done(ev objectEvent) {
	c.t.add(ev)
	if ev.op == opSkip || ev.op == opKept || c.summaryOnly {
		return
	}
	line := string(ev.op) + ": " + ev.src
	if ev.versionID != "" {
		line += " (version " + ev.versionID + ")"
	}
	if ev.uploadID != "" {
		line += " (upload ID " + ev.uploadID + ")"
	}
	if ev.markers > 1 {
		line += " (" + plural(ev.markers, "delete marker") + ")"
	}
	if ev.dryRun {
		line = "(dryrun) " + line // as the aws CLI marks it
	}
	if ev.dst != "" {
		line += " to " + ev.dst
	}
	c.println(c.out, line)
}

// info prints restore's plan or status text (infoReporter): a detail line only in the chatty mode.
func (c *chattyReporter) info(text string, detail bool, _ *jsonRecord) {
	if text == "" || detail && c.summaryOnly {
		return
	}
	c.println(c.out, text)
}

// markDryRun makes the summary a dry run's, whatever the events (dryRunMarker).
func (c *chattyReporter) markDryRun() { c.t.dryRun.Store(true) }

// markRestore makes the summary restore's, whatever the events (restoreMarker).
func (c *chattyReporter) markRestore() { c.t.restore.Store(true) }

// addNotArchived counts n objects that needed no restore, without an event each (restoreMarker).
func (c *chattyReporter) addNotArchived(n int64) { c.t.notArchived.Add(n) }

// markUndelete makes the summary undelete's, whatever the events (undeleteReporter).
func (c *chattyReporter) markUndelete() { c.t.undelete.Store(true) }

func (c *chattyReporter) note(msg string) { c.println(c.errOut, "s3kor: "+msg) }

func (c *chattyReporter) finish() { c.println(c.out, c.t.summary(time.Since(c.t.started), false)) }

func (c *chattyReporter) println(w io.Writer, line string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, _ = fmt.Fprintln(w, line)
}

// prettyReporter draws progress bars, an object count and, where the layout has it, a byte count with the average
// speed, then prints the summary.
type prettyReporter struct {
	out, errOut io.Writer
	color       bool
	t           tally

	progressBars *mpb.Progress
	count, size  *mpb.Bar
	mu           sync.Mutex // the totals, so SetTotal never sees them out of order
	totalObjects int64
	totalBytes   int64
}

// counterWidth is the counters' fixed width, so the two bars line up without mpb's DSyncWidth (in mpb v5, a synced
// column started a goroutine on every render that could wait forever: https://github.com/sethkor/s3kor/issues/85).
var counterWidth = decor.WC{W: 24}

func (p *prettyReporter) start(l layout) {
	p.t.begin()
	p.progressBars = mpb.New(mpb.WithOutput(p.out))
	p.count = p.progressBars.AddBar(0,
		mpb.PrependDecorators(
			decor.Name("Files", decor.WC{W: 6}),
			decor.CountersNoUnit(" %d / %d", counterWidth),
		),
		mpb.AppendDecorators(decor.OnComplete(decor.Name(""), "Done!")),
	)
	if l == layoutCountAndBytes {
		p.size = p.progressBars.AddBar(0,
			mpb.PrependDecorators(
				decor.Name("Size ", decor.WC{W: 6}),
				decor.Counters(decor.SizeB1024(0), "% .1f / % .1f", counterWidth),
			),
			mpb.AppendDecorators(
				decor.Percentage(),
				decor.Name(" "),
				decor.AverageSpeed(decor.SizeB1024(0), "% .1f"),
				decor.OnComplete(decor.Name(""), " Done!"),
			),
		)
	}
	// A bar made with a total of 0, whose totals are then only set with SetTotal(n, false), never completes on its
	// own: an object can be done before the listing's first total, and a bar that completed then dropped every later
	// increment (https://github.com/sethkor/s3kor/issues/89). finish completes the bars.
}

func (p *prettyReporter) found(objects, bytes int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.totalObjects += objects
	p.totalBytes += bytes
	p.count.SetTotal(p.totalObjects, false)
	if p.size != nil {
		p.size.SetTotal(p.totalBytes, false)
	}
}

func (p *prettyReporter) progress(bytes int64) {
	if p.size != nil {
		p.size.IncrInt64(bytes)
	}
}

func (p *prettyReporter) done(ev objectEvent) {
	p.t.add(ev)
	p.count.IncrInt64(1)
	// A skipped or kept object moved no bytes. An archived one's are counted all the same: they are in the bar's total,
	// which it would otherwise stop short of (https://github.com/sethkor/s3kor/issues/225). The summary leaves them out.
	moved := (ev.op != opSkip && ev.op != opKept) || ev.reason == reasonArchived
	if p.size != nil && moved && ev.bytes > ev.reported {
		p.size.IncrInt64(ev.bytes - ev.reported)
	}
}

func (p *prettyReporter) failed(error) { p.t.failures.Add(1) }

// markDryRun makes the summary a dry run's, whatever the events (dryRunMarker).
func (p *prettyReporter) markDryRun() { p.t.dryRun.Store(true) }

// markRestore makes the summary restore's, whatever the events (restoreMarker).
func (p *prettyReporter) markRestore() { p.t.restore.Store(true) }

// addNotArchived counts n objects that needed no restore, without an event each (restoreMarker).
func (p *prettyReporter) addNotArchived(n int64) { p.t.notArchived.Add(n) }

// markUndelete makes the summary undelete's, whatever the events (undeleteReporter).
func (p *prettyReporter) markUndelete() { p.t.undelete.Store(true) }

// info prints restore's plan or status text, but no detail lines (infoReporter). restore prints it before start, or
// without one, so it doesn't run into the bars.
func (p *prettyReporter) info(text string, detail bool, _ *jsonRecord) {
	if text == "" || detail {
		return
	}
	_, _ = fmt.Fprintln(p.out, text)
}

// dryRunMarker is a reporter whose summary can be marked as a dry run's up front (--dry-run), so a dry run with
// nothing to do still says so.
type dryRunMarker interface{ markDryRun() }

func (p *prettyReporter) note(msg string) { _, _ = fmt.Fprintln(p.errOut, "s3kor: "+msg) }

func (p *prettyReporter) finish() {
	p.count.SetTotal(-1, true) // -1: the current count
	if p.size != nil {
		p.size.SetTotal(-1, true)
	}
	p.progressBars.Wait()
	_, _ = fmt.Fprintln(p.out, p.t.summary(time.Since(p.t.started), p.color))
}

// jsonSchema is the version of --output=json's schema, in every line's "schema" field. It goes up whenever a script
// reading the old output could now get a wrong answer: a field or op removed, a field's meaning or a count's scope
// changed, a case moved to another reason, or a kind of record no longer written. New fields, ops and reasons for
// cases not reported before keep it (docs/output.md, "JSON output").
// 2: restore's records (v0.15.0 and PR 247, https://github.com/sethkor/s3kor/pull/247); every other command's output
// is unchanged from 1 (docs/output.md, "Upgrading: schema 2").
// 3: the summary of ls --all-versions, whose objects no longer counts delete markers, and failed, which counts each key of
// a DeleteObjects that failed as a whole (docs/output.md, "Upgrading: schema 3").
const jsonSchema = 3

// jsonRecord is one line of --output=json: an object done (op is the objectEvent's), an object listed (op list), an
// error (op error) or the summary (op summary, with the summary's fields). Fields that don't apply are left out.
type jsonRecord struct {
	Schema int    `json:"schema"`
	Op     string `json:"op"`
	Src    string `json:"src,omitempty"`
	Dst    string `json:"dst,omitempty"`
	// Key is the object's key, in a list record, or the folder's: src's key without the bucket.
	Key          string `json:"key,omitempty"`
	VersionID    string `json:"version_id,omitempty"`
	Size         *int64 `json:"size,omitempty"`     // bytes; left out for a delete and a delete marker
	DstSize      *int64 `json:"dst_size,omitempty"` // compare's differs: the destination's size (size is the source's)
	Mtime        string `json:"mtime,omitempty"`    // RFC 3339, UTC
	ETag         string `json:"etag,omitempty"`     // without S3's quotes
	StorageClass string `json:"storage_class,omitempty"`
	// Bucket, Created (RFC 3339, UTC) and Region are a bucket record's: ls with no argument.
	Bucket  string `json:"bucket,omitempty"`
	Created string `json:"created,omitempty"`
	Region  string `json:"region,omitempty"`
	// UploadID, Started (RFC 3339, UTC) and Parts are a multipart_upload record's: ls --multi-part. An abort record
	// (rm --multi-part) has UploadID, and in a dry run Parts.
	UploadID string `json:"upload_id,omitempty"`
	Started  string `json:"started,omitempty"`
	Parts    *int64 `json:"parts,omitempty"`
	// IsLatest and DeleteMarker are ls --all-versions': whether this is the key's current version, and a delete marker.
	IsLatest     *bool  `json:"is_latest,omitempty"`
	DeleteMarker bool   `json:"delete_marker,omitempty"`
	Error        string `json:"error,omitempty"`
	// Reason is why a skip record's object was skipped, where it wasn't up to date: "archived" (--skip-archived), or
	// restore's reasons; why a kept record's key was kept, "link" (sync --delete, reasonLink); on restore --status's
	// status record, the object's state.
	Reason string `json:"reason,omitempty"`
	// restore's: an archived Intelligent-Tiering object's tier, and a restored copy's expiry (RFC 3339, UTC).
	ArchiveStatus string `json:"archive_status,omitempty"`
	Expiry        string `json:"expiry,omitempty"`
	// Markers is an undelete record's: the delete markers removed; and, in undelete's summary, all of them. In the summary
	// of ls --all-versions, the delete markers listed.
	Markers *int64 `json:"markers,omitempty"`
	DryRun  bool   `json:"dry_run,omitempty"` // --dry-run: an object event that would happen, and the summary

	// The summary's.
	Objects *int64 `json:"objects,omitempty"`
	Buckets *int64 `json:"buckets,omitempty"` // ls with no argument: the buckets listed
	Folders *int64 `json:"folders,omitempty"` // ls --folders: the folders listed; objects are those beside them
	Uploads *int64 `json:"uploads,omitempty"` // ls --multi-part: the uploads listed; bytes is their parts'
	Bytes   *int64 `json:"bytes,omitempty"`
	Skipped *int64 `json:"skipped,omitempty"`
	Kept    *int64 `json:"kept,omitempty"`
	// Archived is the objects --skip-archived skipped: given only where there were any, as the flag is new.
	Archived *int64 `json:"archived,omitempty"`
	// Linked is the keys sync --delete kept for a symbolic link in the local source, given only where there were any.
	Linked  *int64 `json:"linked,omitempty"`
	Deleted *int64 `json:"deleted,omitempty"`
	// Aborted is the multipart uploads rm --multi-part aborted, given only where there were any.
	Aborted *int64 `json:"aborted,omitempty"`
	// undelete's: the keys brought back (to bring back, with dry_run), and, where there were any, those with no version left.
	Undeleted *int64 `json:"undeleted,omitempty"`
	NoVersion *int64 `json:"no_version,omitempty"`
	// restore's: restores requested (to request, with dry_run), and the objects that needed none: already restored, a
	// restore in progress, not archived; with --status, those archived and not started; and the restores whose 200
	// moved an existing copy's expiry. Each is given only where there were any, but in --status's summary, which gives
	// every one but expiry_extended.
	Requested       *int64   `json:"requested,omitempty"`
	AlreadyRestored *int64   `json:"already_restored,omitempty"`
	ExpiryExtended  *int64   `json:"expiry_extended,omitempty"`
	InProgress      *int64   `json:"in_progress,omitempty"`
	NotArchived     *int64   `json:"not_archived,omitempty"`
	NotStarted      *int64   `json:"not_started,omitempty"`
	Failed          *int64   `json:"failed,omitempty"`
	Seconds         *float64 `json:"seconds,omitempty"`
	// restore's plan record, and --status's summary: the earliest expiry of the restored copies (RFC 3339, UTC).
	EarliestExpiry string `json:"earliest_expiry,omitempty"`
	// restore's plan record: the tier and --days a restore uses (days left out when not given), how many objects need
	// --days, and the objects to restore by storage class.
	Tier       string       `json:"tier,omitempty"`
	Days       *int32       `json:"days,omitempty"`
	DaysNeeded *int64       `json:"days_needed,omitempty"`
	Classes    *[]jsonClass `json:"classes,omitempty"` // a pointer, so jsonRecord stays comparable
	// restore --estimate's, in the plan record (estimate.go).
	Estimate *jsonEstimate `json:"estimate,omitempty"`

	// compare's summary: how many keys, and their bytes, were the same, differed or were only on one side (a pair's
	// bytes are the source's).
	Same            *int64 `json:"same,omitempty"`
	Differs         *int64 `json:"differs,omitempty"`
	OnlySource      *int64 `json:"only_source,omitempty"`
	OnlyDest        *int64 `json:"only_dest,omitempty"`
	SameBytes       *int64 `json:"same_bytes,omitempty"`
	DiffersBytes    *int64 `json:"differs_bytes,omitempty"`
	OnlySourceBytes *int64 `json:"only_source_bytes,omitempty"`
	OnlyDestBytes   *int64 `json:"only_dest_bytes,omitempty"`
}

// jsonClass is one storage class's share of the objects a restore plans to restore: Intelligent-Tiering's by archive
// tier.
type jsonClass struct {
	StorageClass  string `json:"storage_class"`
	ArchiveStatus string `json:"archive_status,omitempty"`
	Objects       int64  `json:"objects"`
	Bytes         int64  `json:"bytes"`
}

// jsonReporter is --output=json: a JSON object per line on stdout for every object done, skipped or listed and every
// failure, then a summary object, and nothing else on stdout (no bars, no colour). Notes go to stderr; main prints the
// errors on stderr too (reportError), so they show the same as in the other modes. ls uses it as well (listed).
type jsonReporter struct {
	out      io.Writer
	enc      *json.Encoder // onto out
	errOut   io.Writer
	mu       sync.Mutex // one line at a time
	t        tally
	finished bool
	writeErr error // the first line that couldn't be written, which fails the run (end)
}

func (j *jsonReporter) start(layout)       { j.t.begin() }
func (j *jsonReporter) found(int64, int64) {}
func (j *jsonReporter) progress(int64)     {}

func (j *jsonReporter) done(ev objectEvent) {
	j.t.add(ev)
	rec := jsonRecord{Op: string(ev.op), Src: ev.src, Dst: ev.dst, VersionID: ev.versionID, DryRun: ev.dryRun,
		Reason: ev.reason, StorageClass: ev.storageClass, UploadID: ev.uploadID}
	if ev.counted {
		rec.Parts = &ev.parts
	}
	if ev.op == opUndelete {
		rec.Markers = &ev.markers
	}
	// A delete doesn't know the size (a kept object's is the source's), nor does undelete, its skips included, and an
	// archived skip's is for the size bar only. An abort knows it only with its parts.
	if ev.op != opDelete && ev.op != opUndelete && ev.reason != reasonNoVersion && ev.reason != reasonArchived &&
		(ev.op != opAbort || ev.counted) {
		rec.Size = &ev.bytes
	}
	_ = j.write(rec)
}

// record adds rec to the page as encode writes one.
func (p *lsPage) record(rec jsonRecord) {
	rec.Schema = jsonSchema
	buf := bytes.NewBuffer(p.text)
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false) // as newReporter's
	_ = enc.Encode(rec)      // a buffer takes every write, and a jsonRecord always encodes
	p.text = buf.Bytes()
}

// listed adds an object, version or delete marker that ls lists. A marker isn't an object: it is counted apart.
func (p *lsPage) listed(rec jsonRecord) {
	rec.Op = string(opList)
	if rec.DeleteMarker {
		p.markers++
	} else {
		p.objects++
		p.bytes += aws.ToInt64(rec.Size)
	}
	p.record(rec)
}

// listedPage writes a page of ls's records at once, and counts it. It gives the write's error, for ls to stop at.
func (j *jsonReporter) listedPage(p lsPage) error {
	j.t.markers.Add(p.markers)
	j.t.objects.Add(p.objects)
	j.t.bytes.Add(p.bytes)
	j.mu.Lock()
	defer j.mu.Unlock()
	_, err := j.out.Write(p.text)
	if j.writeErr == nil {
		j.writeErr = err
	}
	return err
}

func (j *jsonReporter) failed(err error) {
	j.t.failures.Add(1)
	rec := jsonRecord{Op: "error", Error: err.Error()}
	rec.Src, rec.Dst, rec.VersionID = failedObject(err)
	_ = j.write(rec)
}

// objectError is a failure of the one object src (at versionID, if given) that the error itself doesn't name in a
// form failedObject reads: rm's single DeleteObject. Its text is err's, unchanged.
type objectError struct {
	err            error
	src, versionID string
}

func (oe objectError) Error() string { return oe.err.Error() }
func (oe objectError) Unwrap() error { return oe.err }

// failedObject names the object an error is about, where it is one object's and s3kor knows which: the S3 object a
// download read (src), the S3 object an upload or copy wrote (dst), or the object, and version, a delete refused (src,
// version_id). A local path isn't kept with the error, so an upload's src and a download's dst stay empty.
func failedObject(err error) (src, dst, versionID string) {
	var oe objectError
	if errors.As(err, &oe) {
		return oe.src, "", oe.versionID
	}
	var kf keyFailed
	if errors.As(err, &kf) {
		return kf.uri, "", kf.versionID
	}
	var bk batchKey
	if errors.As(err, &bk) {
		return bk.uri, "", bk.versionID
	}
	var ce copyError
	if !errors.As(err, &ce) {
		return "", "", ""
	}
	switch {
	case ce.download != nil:
		return s3URI(aws.ToString(ce.download.Bucket), aws.ToString(ce.download.Key)), "", ""
	case ce.upload != nil:
		return "", s3URI(aws.ToString(ce.upload.Bucket), aws.ToString(ce.upload.Key)), ""
	case ce.copy != nil:
		return "", s3URI(aws.ToString(ce.copy.Bucket), aws.ToString(ce.copy.Key)), ""
	case ce.multi != nil:
		return s3URI(aws.ToString(ce.multi.Bucket), aws.ToString(ce.multi.Key)),
			s3URI(aws.ToString(ce.multi.Input.Bucket), aws.ToString(ce.multi.Input.Key)), ""
	}
	return "", "", ""
}

// markDryRun makes the summary a dry run's, whatever the events (dryRunMarker).
func (j *jsonReporter) markDryRun() { j.t.dryRun.Store(true) }

// markRestore makes the summary restore's: its objects are the restores requested (restoreMarker).
func (j *jsonReporter) markRestore() { j.t.restore.Store(true) }

// markUndelete makes the summary undelete's (undeleteReporter).
func (j *jsonReporter) markUndelete() { j.t.undelete.Store(true) }

// addNotArchived counts n objects that needed no restore, without a record each (restoreMarker).
func (j *jsonReporter) addNotArchived(n int64) { j.t.notArchived.Add(n) }

// info writes restore's plan or status record (infoReporter); one whose op is summary closes the stream.
func (j *jsonReporter) info(_ string, _ bool, rec *jsonRecord) {
	switch {
	case rec == nil:
	case rec.Op == "summary":
		j.finishWith(*rec)
	default:
		_ = j.write(*rec)
	}
}

func (j *jsonReporter) note(msg string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	_, _ = fmt.Fprintln(j.errOut, "s3kor: "+msg)
}

func (j *jsonReporter) finish() {
	objects, bytes, skipped, kept, deleted, failed := j.t.objects.Load(), j.t.bytes.Load(), j.t.skipped.Load(),
		j.t.kept.Load(), j.t.deleted.Load(), j.t.failures.Load()
	if j.t.restoring() {
		objects = j.t.restoreRequested.Load() // with bytes, their size
	}
	var undeleted *int64
	if j.t.undelete.Load() {
		n := j.t.undeleted.Load()
		undeleted = &n
	}
	j.finishWith(jsonRecord{Objects: &objects, Bytes: &bytes, Skipped: &skipped, Kept: &kept, Deleted: &deleted,
		Undeleted: undeleted, Markers: nonZero(j.t.markers.Load()), NoVersion: nonZero(j.t.noVersion.Load()),
		Archived: nonZero(j.t.archived.Load()), Linked: nonZero(j.t.linked.Load()), Aborted: nonZero(j.t.aborted.Load()), Failed: &failed, DryRun: j.t.dryRun.Load(),
		Requested: nonZero(j.t.restoreRequested.Load()), AlreadyRestored: nonZero(j.t.alreadyRestored.Load()),
		InProgress: nonZero(j.t.inProgress.Load()), NotArchived: nonZero(j.t.notArchived.Load()),
		ExpiryExtended: nonZero(j.t.expiryExtended.Load())})
}

// nonZero is n, or nil for 0: a summary field left out when there's nothing to count.
func nonZero(n int64) *int64 {
	if n == 0 {
		return nil
	}
	return &n
}

// finishWith writes rec, with the time taken (unless rec gives it), as the summary line, unless there is one already:
// finish's, or compare's or restore --status's own.
func (j *jsonReporter) finishWith(rec jsonRecord) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.finished {
		return
	}
	j.finished = true
	if rec.Seconds == nil {
		var seconds float64
		if !j.t.started.IsZero() {
			seconds = time.Since(j.t.started).Round(time.Millisecond).Seconds()
		}
		rec.Seconds = &seconds
	}
	rec.Op = "summary"
	_ = j.encode(rec) // end gives the error
}

// end closes the stream for a command that returned err, so it always ends with a summary: a command stopped before
// it started reporting (a setup error, exit 2), or ls, whose listing error comes back here, has its error reported
// first. A command that has finished already reported its errors as they came. It gives the error of the first line that
// couldn't be written, if any: the stream is short.
func (j *jsonReporter) end(err error) error {
	j.mu.Lock()
	finished := j.finished
	j.mu.Unlock()
	if !finished {
		if err != nil {
			j.failed(err)
		}
		j.finish()
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.writeErr
}

func (j *jsonReporter) write(rec jsonRecord) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.encode(rec)
}

// encode writes a line. j.mu is held.
func (j *jsonReporter) encode(rec jsonRecord) error {
	rec.Schema = jsonSchema
	err := j.enc.Encode(rec)
	if j.writeErr == nil {
		j.writeErr = err
	}
	return err
}

// s3URI is the s3://bucket/key form of an object, as the chatty output names it. The key is printed as it is: one
// that really starts with "/" shows as s3://bucket//key.
func s3URI(bucket, key string) string {
	return "s3://" + bucket + "/" + key
}

// versionReporter is cp --version-id's reporter: each event about the S3 source names the version copied, so the
// chatty line reads "copy: s3://b/k (version V) to ..." as rm's does, and the JSON record carries version_id.
type versionReporter struct {
	reporter
	versionID string
}

func (v versionReporter) done(ev objectEvent) {
	if strings.HasPrefix(ev.src, "s3://") && ev.versionID == "" {
		ev.versionID = v.versionID
	}
	v.reporter.done(ev)
}
