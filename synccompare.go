package main

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/sethkor/s3kor/internal/checksum"
)

// compareMode is how sync decides whether a source differs from its destination (README: Choosing what sync copies,
// https://github.com/sethkor/s3kor/issues/116).
type compareMode int

const (
	compareTimeAndSize compareMode = iota // the default: copy unless the destination is up to date (upToDate)
	compareSizeOnly                       // --size-only: copy only when the sizes differ
	compareChecksum                       // --checksum: compare same-sized pairs by content
)

// syncCompareMode is the mode sync's flags choose.
func syncCompareMode(sizeOnly, checksum bool) (compareMode, error) {
	switch {
	case sizeOnly && checksum:
		return 0, errors.New("--size-only and --checksum can't be given together")
	case sizeOnly:
		return compareSizeOnly, nil
	case checksum:
		return compareChecksum, nil
	}
	return compareTimeAndSize, nil
}

// verdict is what the listing alone says about a source whose destination exists.
type verdict int

const (
	verdictCopy  verdict = iota
	verdictSkip          // up to date
	verdictCheck         // the same size: --checksum reads both sides to decide
)

// upToDate is the default rule's skip: the destination is the same size as the source and newer or, with equalSkips,
// as old (equalTimeSkips).
func upToDate(dest objDateSize, srcModified time.Time, srcSize int64, equalSkips bool) bool {
	src := modifiedNanos(srcModified)
	return dest.size == srcSize && (dest.modified > src || equalSkips && sameTime(dest.modified, src))
}

// sameTime reports whether two of modifiedNanos's values are the same known time: not two missing ones, nor two it
// clamped to an end of its range, which needn't be the same.
func sameTime(a, b int64) bool {
	return a == b && a > math.MinInt64+1 && a < math.MaxInt64
}

// equalTimeSkips reports whether a destination as old as its source, and the same size, is up to date
// (https://github.com/sethkor/s3kor/issues/366). It is when one side is local: a sync gives a file it downloads its
// object's time, so an equal time is what an unchanged pair has, whether synced down again or back up. S3 to S3 copies
// it, as a copy is always given a time of its own: an equal one, S3's being whole seconds, can be a source written
// again in the second it was copied.
func (sy *BucketSyncer) equalTimeSkips() bool {
	return sy.source.Scheme != "s3" || sy.dest.Scheme != "s3"
}

// quick is the verdict the listings give for a source against its destination, in mode m; equalSkips is upToDate's.
func (m compareMode) quick(dest objDateSize, srcModified time.Time, srcSize int64, equalSkips bool) verdict {
	switch m {
	case compareSizeOnly:
		if dest.size == srcSize {
			return verdictSkip
		}
	case compareChecksum:
		if dest.size == srcSize {
			return verdictCheck
		}
	default:
		if upToDate(dest, srcModified, srcSize, equalSkips) {
			return verdictSkip
		}
	}
	return verdictCopy
}

// checksumConcurrency is the most --checksum comparisons at once (each a HeadObject or two and perhaps a local file
// read), below --concurrent when that is lower. They run beside the transfers, each holding a file or a connection.
const checksumConcurrency = 16

// contentChecker runs --checksum's comparisons, at most cap(slots) at once, and warns once per run about anything
// it can't compare.
type contentChecker struct {
	slots semaphore
	wg    sync.WaitGroup
	warn  sync.Once
	rep   reporter
}

func newContentChecker(threads int, rep reporter) *contentChecker {
	return &contentChecker{slots: make(semaphore, max(1, min(threads, checksumConcurrency))), rep: rep}
}

// run runs f in a goroutine of its own once a slot is free.
func (c *contentChecker) run(f func()) {
	c.slots.acquire(1)
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer c.slots.release(1)
		f()
	}()
}

// wait waits for every comparison run started. A nil checker (no --checksum) has none.
func (c *contentChecker) wait() {
	if c != nil {
		c.wg.Wait()
	}
}

// fellBack says, once per run, that name (and perhaps others) couldn't be compared by content, and why, and what
// they are compared by instead: size and modification time (sync), or size alone (compare, sizeOnly).
func (c *contentChecker) fellBack(name, why string, sizeOnly bool) {
	instead := "size and modification time"
	if sizeOnly {
		instead = "size alone"
	}
	c.warn.Do(func() {
		c.rep.note(fmt.Sprintf("--checksum: %s can't be compared by content (%s); it and any others like it are "+
			"compared by %s instead (README: Comparing with --checksum)", name, why, instead))
	})
}

// decide copies or skips one source against its destination (found says whether there is one): from the listings
// where the mode allows, else, for --checksum's same-sized pairs, once compare has read both sides, in a checker
// goroutine. A pair compare can't tell apart falls back to the default rule. name is the source, for the warning;
// dst gives its destination, which compare reports (reportOnly) in place of copying or skipping.
func (sy *BucketSyncer) decide(found bool, dest objDateSize, srcModified time.Time, srcSize int64, name string,
	dst func() string, compare func() (checksum.Result, string), copyIt, skip func()) {
	if sy.reportOnly {
		copyIt, skip = sy.verdicts(found, name, dst(), srcSize, dest.size)
	}
	if !found {
		copyIt()
		return
	}
	switch sy.mode.quick(dest, srcModified, srcSize, sy.equalTimeSkips()) {
	case verdictSkip:
		skip()
		return
	case verdictCopy:
		copyIt()
		return
	}
	sy.checker.run(func() {
		same, why := compare()
		if same == checksum.Failed {
			if sy.reportOnly {
				sy.errors <- copyError{error: fmt.Errorf("--checksum: %s can't be compared: %s", name, why)}
				return
			}
			same = checksum.Unknown
		}
		if same == checksum.Unproven {
			// A copy that wasn't needed costs less than a change that is never copied; compare can only say it can't tell.
			same = checksum.Differs
			if sy.reportOnly {
				same = checksum.Unknown
			}
		}
		if same == checksum.Unknown && sy.strict {
			sy.uncomparable.Add(1)
			sy.errors <- copyError{error: fmt.Errorf("--checksum --strict: %s can't be compared by content: %s", name, why)}
			return
		}
		if same == checksum.Unknown {
			// compare (reportOnly) never compares times: a pair it can't compare by content, the same size, is
			// the same.
			sy.checker.fellBack(name, why, sy.reportOnly)
			same = checksum.Differs
			if sy.reportOnly || upToDate(dest, srcModified, srcSize, sy.equalTimeSkips()) {
				same = checksum.Same
			}
		}
		if same == checksum.Same {
			skip()
		} else {
			copyIt()
		}
	})
}

// withCompare sets how sync compares, and with --checksum makes its checker.
func (sy *BucketSyncer) withCompare(mode compareMode) {
	sy.mode = mode
	if mode == compareChecksum {
		sy.checker = newContentChecker(cap(sy.threads), sy.rep)
	}
}
