package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
)

// compare: what differs between two locations, copying nothing (https://github.com/sethkor/s3kor/issues/189). It is
// sync with every copy and skip turned into a report: the same listings, the same mapping of source keys onto the
// destination, and the same comparison as sync --size-only, or with --checksum as sync --checksum. What only the
// destination has is what sync --delete would delete. The command is made in the command table (commands.go).
var (
	compareSource          = compareCmd.Arg("source", "file or s3 location").Required().String()
	compareDestination     = compareCmd.Arg("destination", "file or s3 location").Required().String()
	compareQuiet           = compareCmd.Flag("quiet", "Print nothing but errors: --output=silent. The exit code still says whether they match.").Short('q').Default("false").Bool()
	compareConcurrent      = concurrentFlag(compareCmd, DefaultConcurrent, "Maximum number of objects to work on at once; --checksum compares at most 16 at once.")
	compareParallelListing = parallelListingFlag(compareCmd)
	compareDestProfile     = compareCmd.Flag("dest-profile", "Destination bucket AWS credentials/config file profile to use if different from --profile").String()
	compareChecksumOn      = compareCmd.Flag("checksum", "Compare same-sized pairs by content (an S3 checksum or ETag, reading local files), as sync --checksum does; without it, pairs are compared by size alone").Default("false").Bool()
	compareStrict          = compareCmd.Flag("strict", "With --checksum, a same-sized pair that can't be compared by content (docs/commands/sync.md, Comparing with --checksum) is a failure, exit 2, rather than the same by size alone").Default("false").Bool()
	compareMergeJoin       = compareCmd.Flag("merge-join", "Compare the two sides as they are listed, in key order; --no-merge-join holds the destination's whole listing in memory instead, for a store that doesn't list keys in order (docs/commands/sync.md, Memory and key order)").Default("true").Bool()
	compareFollowSymlinks  = followSymlinksFlag(compareCmd)
	compareSelect          = selectFlagsFor(compareCmd)
)

func init() {
	addCommand(compareCmd, command{run: runCompare, quiet: compareQuiet})
}

// runCompare is compare: exit 0 when the two sides match, 1 when they differ (differencesFound), 2 on any failure, output
// that can't be written included.
func runCompare(sess *awsSession, rep reporter) error {
	mode := compareSizeOnly
	if *compareChecksumOn {
		mode = compareChecksum
	}
	out := newCompareReporter(rep, os.Stdout, os.Stderr, *pVerbose)
	if err := checkStrict(*compareStrict, *compareChecksumOn); err != nil {
		return out.setupFailed(err)
	}
	if err := compareLocations(*compareSource, *compareDestination); err != nil {
		return out.setupFailed(err)
	}
	sy, err := NewSync(*pDetectRegion, *compareSource, *compareDestination, *compareConcurrent, out, sess,
		transfermanager.UploadObjectInput{}, *compareDestProfile, false,
		withParallelListing(*compareParallelListing), withFollowSymlinks(*compareFollowSymlinks),
		withSelection(compareSelect))
	if err != nil {
		return out.setupFailed(err)
	}
	sy.withCompare(mode)
	sy.strict = *compareStrict
	sy.noJoin = !*compareMergeJoin
	return sy.compare()
}

// checkStrict refuses --strict without --checksum, where it would have nothing to do: pairs are compared by size alone.
func checkStrict(strict, checksum bool) error {
	if strict && !checksum {
		return errors.New("compare: --strict needs --checksum: without it, pairs are compared by size alone")
	}
	return nil
}

// compareLocations refuses two local folders, which NewSync would refuse with sync's usage line.
func compareLocations(source, dest string) error {
	src, err := parseLocation(source)
	if err != nil {
		return err
	}
	dst, err := parseLocation(dest)
	if err != nil {
		return err
	}
	if src.Scheme != "s3" && dst.Scheme != "s3" {
		return errors.New("usage: s3kor compare <LocalPath> <S3Uri> or <S3Uri> <LocalPath> or <S3Uri> <S3Uri>")
	}
	return nil
}

// compare reports every key as the same, differing, or only on one side, then returns differencesFound if any
// differ. A failure (a listing, a walk, or with --checksum a HeadObject or a local file that can't be read) returns
// the failures, which exit 2, and then nothing is reported as only in the destination: an incomplete source would
// make that list wrong. A key a download would refuse (S3 to a local folder) is such a failure too. With --strict, a
// pair that can't be compared by content is a failure as well, but one that leaves the list right, so it is still
// reported.
func (sy *BucketSyncer) compare() error {
	if err := sy.checkCompareSource(); err != nil {
		if c, ok := sy.rep.(*compareReporter); ok {
			return c.setupFailed(err)
		}
		return asSetupError(err)
	}
	sy.reportOnly = true
	sy.dryRun = true // nothing is changed: a local destination folder that isn't there is compared as empty
	sy.trackSource()

	sy.wg.Add(1)
	sy.rep.start(layoutCount)
	go sy.collectErrors()
	switch {
	case sy.source.Scheme == "s3" && sy.dest.Scheme == "s3":
		sy.syncS3ToS3()
	case sy.source.Scheme != "s3":
		sy.syncFileToS3()
	default:
		sy.syncS3ToFile()
	}
	sy.wg.Wait()
	sy.ewg.Wait()

	// A pair --strict couldn't compare (uncomparable) leaves the listings complete: only other failures stop it.
	if int64(len(sy.errorList.errorList)) > sy.uncomparable.Load() || len(listingErrors(sy.srcLister, sy.destLister)) > 0 {
		sy.rep.note("compare: what only the destination has isn't reported, as there were failures")
	} else {
		for _, k := range sy.deleteCandidates() {
			sy.rep.done(objectEvent{op: opOnlyDest, dst: sy.destName(k), bytes: sy.destMap[k].size})
		}
	}
	if err := sy.finish(sy.srcLister, sy.destLister); err != nil {
		return asSetupError(err)
	}
	if c, ok := sy.rep.(*compareReporter); ok {
		// Exit 2, not 1: a script takes 1 for differences, and a short list of them mustn't pass for the whole.
		if err := c.outputFailed(); err != nil {
			return asSetupError(fmt.Errorf("writing the output: %w", err))
		}
		if n := c.differences(); n > 0 {
			return differencesFound{n}
		}
	}
	return nil
}

// checkCompareSource refuses a local source that isn't a folder, before anything is listed: everything else under
// the destination would be reported as only there. A symbolic link to a folder is refused too, as sync --delete
// refuses it: without --follow-symlinks the walk doesn't follow a linked root, so it would find no files.
func (sy *BucketSyncer) checkCompareSource() error {
	if sy.source.Scheme == "s3" {
		return nil
	}
	info, err := sy.sourceInfo()
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("compare: %s is a symbolic link: give the folder it points to, or --follow-symlinks",
			sy.source.Path)
	}
	if !info.IsDir() {
		return fmt.Errorf("compare: %s is not a folder", sy.source.Path)
	}
	return nil
}

// verdicts are compare's report for a source src (size bytes) against its destination dst (destSize bytes, if
// found): differs reports it only in the source, or, found, as differing; same reports it as the same. decide calls
// one of them in place of copying or skipping.
func (sy *BucketSyncer) verdicts(found bool, src, dst string, size, destSize int64) (differs, same func()) {
	differs = func() {
		if !found {
			sy.rep.done(objectEvent{op: opOnlySource, src: src, bytes: size})
			return
		}
		sy.rep.done(objectEvent{op: opDiffers, src: src, dst: dst, bytes: size, dstBytes: destSize})
	}
	same = func() { sy.rep.done(objectEvent{op: opSame, src: src, dst: dst, bytes: size}) }
	return differs, same
}

// downloadPath is where a key's download goes below the local destination folder. compare reports a key a download
// refuses (localPath) as a failure before asking, so the key itself, returned then, is only a fallback.
func (sy *BucketSyncer) downloadPath(key string) string {
	if path, err := localPath(sy.dest.Path, key); err == nil {
		return path
	}
	return key
}

// destName is how compare names k, a key of destMap: an S3 URI, or a path below the local destination folder.
func (sy *BucketSyncer) destName(k string) string {
	if sy.dest.Scheme == "s3" {
		return s3URI(sy.dest.Host, k)
	}
	return filepath.Join(sy.dest.Path, filepath.FromSlash(k))
}

// compareCount is a count of keys and their bytes.
type compareCount struct {
	keys, bytes atomic.Int64
}

func (c *compareCount) add(bytes int64) {
	c.keys.Add(1)
	c.bytes.Add(bytes)
}

// compareReporter is compare's output, whatever --output is: a line for each difference (and with -v each key that
// is the same), then a summary of the counts. With --output=json those are JSON records on the command's
// jsonReporter; with -q (silent) there is nothing on stdout, but notes (such as --checksum's fallback warning) still
// go to stderr, since they say what the exit code rests on. sync's progress bars aren't shown: the lines are what
// compare prints.
type compareReporter struct {
	json        *jsonReporter // --output=json, or nil
	out, errOut io.Writer     // the text output: nil for silent
	verbose     bool
	mu          sync.Mutex // one line at a time
	writeErr    error      // the first line of out that couldn't be written (outputFailed)
	started     time.Time

	same, differs, onlySource, onlyDest compareCount
	failures                            atomic.Int64
}

// newCompareReporter makes compare's reporter from the one switchCommand made for --output, -q and -v.
func newCompareReporter(base reporter, out, errOut io.Writer, verbose bool) *compareReporter {
	c := &compareReporter{verbose: verbose}
	switch r := base.(type) {
	case *jsonReporter:
		c.json = r
	case silentReporter:
		c.errOut = errOut
	default:
		c.out, c.errOut = out, errOut
	}
	return c
}

func (c *compareReporter) start(layout) {
	c.started = time.Now()
	if c.json != nil {
		c.json.start(layoutCount)
	}
}

// setupFailed ends the report for a setup error (exit 2), found before anything was listed: with --output=json, the
// error's record and compare's summary, so the stream has compare's shape; nothing in the other modes, as for the
// other commands.
func (c *compareReporter) setupFailed(err error) error {
	if c.json != nil {
		c.start(layoutCount)
		c.failed(err)
		c.finish()
	}
	return asSetupError(err)
}

func (c *compareReporter) found(int64, int64) {}
func (c *compareReporter) progress(int64)     {}

// differences is how many keys differ or are on one side only.
func (c *compareReporter) differences() int64 {
	return c.differs.keys.Load() + c.onlySource.keys.Load() + c.onlyDest.keys.Load()
}

func (c *compareReporter) done(ev objectEvent) {
	var line string
	switch ev.op {
	case opSame:
		c.same.add(ev.bytes)
		if !c.verbose {
			return
		}
		line = "same: " + ev.src
	case opDiffers:
		c.differs.add(ev.bytes)
		why := "content"
		if ev.bytes != ev.dstBytes {
			why = fmt.Sprintf("size %d, %d", ev.bytes, ev.dstBytes)
		}
		line = fmt.Sprintf("differs: %s and %s (%s)", ev.src, ev.dst, why)
	case opOnlySource:
		c.onlySource.add(ev.bytes)
		line = "only in source: " + ev.src
	case opOnlyDest:
		c.onlyDest.add(ev.bytes)
		line = "only in destination: " + ev.dst
	default:
		return
	}
	if c.json != nil {
		rec := jsonRecord{Op: string(ev.op), Src: ev.src, Dst: ev.dst, Size: &ev.bytes}
		if ev.op == opDiffers {
			rec.DstSize = &ev.dstBytes
		}
		_ = c.json.write(rec)
		return
	}
	c.println(c.out, line)
}

func (c *compareReporter) failed(err error) {
	c.failures.Add(1)
	if c.json != nil {
		c.json.failed(err)
	}
}

func (c *compareReporter) note(msg string) {
	if c.json != nil {
		c.json.note(msg)
		return
	}
	c.println(c.errOut, "s3kor: "+msg)
}

func (c *compareReporter) finish() {
	if c.json != nil {
		// The fields every summary has, then compare's own: objects and bytes are every key's, and compare skips,
		// keeps and deletes nothing.
		failed, zero := c.failures.Load(), int64(0)
		total := c.same.keys.Load() + c.differences()
		bytes := c.same.bytes.Load() + c.differs.bytes.Load() + c.onlySource.bytes.Load() + c.onlyDest.bytes.Load()
		n := func(v *atomic.Int64) *int64 { x := v.Load(); return &x }
		c.json.finishWith(jsonRecord{Objects: &total, Bytes: &bytes, Skipped: &zero, Kept: &zero, Deleted: &zero,
			Failed: &failed,
			Same:   n(&c.same.keys), Differs: n(&c.differs.keys), OnlySource: n(&c.onlySource.keys),
			OnlyDest: n(&c.onlyDest.keys), SameBytes: n(&c.same.bytes), DiffersBytes: n(&c.differs.bytes),
			OnlySourceBytes: n(&c.onlySource.bytes), OnlyDestBytes: n(&c.onlyDest.bytes)})
		return
	}
	c.println(c.out, c.summary(time.Since(c.started)))
}

// summary is the closing line: "Compared 120 keys in 1.2s: 114 the same, 3 differ (1.5 MiB), 2 only in source
// (300 B), 1 only in destination (2.0 KiB)", then any failures. A count of 0 is left out, but for the same.
func (c *compareReporter) summary(elapsed time.Duration) string {
	part := func(n *compareCount, what string) string {
		keys := n.keys.Load()
		if keys == 0 {
			return ""
		}
		return fmt.Sprintf(", %d %s (%s)", keys, what, humanBytes(n.bytes.Load()))
	}
	s := fmt.Sprintf("Compared %s in %s: %d the same", plural(c.same.keys.Load()+c.differences(), "key"),
		elapsed.Round(10*time.Millisecond), c.same.keys.Load())
	s += part(&c.differs, "differ") + part(&c.onlySource, "only in source") + part(&c.onlyDest, "only in destination")
	if n := c.failures.Load(); n > 0 {
		s += fmt.Sprintf(", %d failed", n)
	}
	return s
}

// outputFailed is the error of the first line, or JSON record, that couldn't be written to stdout; nil for none.
func (c *compareReporter) outputFailed() error {
	if c.json != nil {
		c.json.mu.Lock()
		defer c.json.mu.Unlock()
		return c.json.writeErr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writeErr
}

// println writes line to w, if there is one (silent has none).
func (c *compareReporter) println(w io.Writer, line string) {
	if w == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, err := fmt.Fprintln(w, line); err != nil && w == c.out && c.writeErr == nil {
		c.writeErr = err
	}
}
