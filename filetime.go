package main

import (
	"fmt"
	"os"
	"sync"
	"time"
)

// objectTimes gives the files sync downloads their objects' modification time, as aws s3 sync does
// (https://github.com/sethkor/s3kor/issues/366), so that a synced folder says when its files changed rather than when
// they were downloaded, and can be synced back up without copying them all. cp and mv have none (nil): their files keep
// the time of the download.
type objectTimes struct {
	rep     reporter
	warn    sync.Once
	chtimes func(name string, atime, mtime time.Time) error // os.Chtimes, but for tests
}

// newObjectTimes is sync's objectTimes, noting to rep what it can't set.
func newObjectTimes(rep reporter) *objectTimes {
	return &objectTimes{rep: rep, chtimes: os.Chtimes}
}

// set gives the file at path, complete and closed (a later write would change the time again), the modification time
// its object was listed with. name is the file's own, for the note: path may be a temporary one (destFile). The listed time and not the download's own answer: it is what the next sync compares
// with, and an object replaced between the two is then newer than its file, so it is downloaded again.
//
// A failure is a note, once per run, not a failed download: the file is complete, and its time is the download's,
// newer than the object's unless this machine's clock is behind, so it still counts as up to date.
func (o *objectTimes) set(path, name string, modified *time.Time) {
	if o == nil || modified == nil || modified.IsZero() {
		return
	}
	if err := o.apply(path, *modified); err != nil {
		o.warn.Do(func() {
			o.rep.note(fmt.Sprintf("%s keeps the time it was downloaded, as its modification time couldn't be set to its "+
				"object's (%v); any others like it do too", name, err))
		})
	}
}

// apply sets path's modification time, leaving its access time alone. A file system may keep less than it is given (a
// whole second on HFS+ and ext3, an even one on FAT), rounding down, and a file older than its object would be
// downloaded by every sync: then the time is rounded up to what it can keep.
func (o *objectTimes) apply(path string, modified time.Time) error {
	err := fmt.Errorf("the file system doesn't keep %s", modified.UTC().Format(time.RFC3339Nano))
	for _, t := range []time.Time{modified, roundUp(modified, time.Second), roundUp(modified, 2*time.Second)} {
		if setErr := o.chtimes(path, time.Time{}, t); setErr != nil {
			err = setErr
			break
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			err = statErr
			break
		}
		if !info.ModTime().Before(modified) {
			return nil
		}
	}
	// Back to the time it had, near enough, in case one tried above was kept as an earlier one. Where no time could be set,
	// this can't be either, and it has its own still.
	_ = o.chtimes(path, time.Time{}, time.Now())
	return err
}

// roundUp is t rounded up to a multiple of d since the Unix epoch, d being whole seconds.
func roundUp(t time.Time, d time.Duration) time.Time {
	step := int64(d / time.Second)
	s := t.Unix()
	if t.Nanosecond() > 0 {
		s++
	}
	if r := s % step; r != 0 {
		s += step - (r+step)%step
	}
	return time.Unix(s, 0)
}
