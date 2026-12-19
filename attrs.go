package main

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/alecthomas/kingpin/v2"
)

// The size and date filters (https://github.com/sethkor/s3kor/issues/191): --min-size, --max-size, --newer-than and
// --older-than select by an object's size and LastModified (a local file's size and modification time), after
// --include and --exclude have selected by key. They need no extra requests: a listing already gives both.

// attrFilter is a command's size and date filters; the zero value keeps everything.
type attrFilter struct {
	minSize, maxSize int64 // bytes, inclusive; used only when hasMin, hasMax
	hasMin, hasMax   bool
	newer, older     time.Time // strictly after newer and strictly before older; zero when not given
}

// set reports whether any size or date filter was given.
func (a attrFilter) set() bool {
	return a.hasMin || a.hasMax || !a.newer.IsZero() || !a.older.IsZero()
}

// hasSize reports whether --min-size or --max-size was given.
func (a attrFilter) hasSize() bool {
	return a.hasMin || a.hasMax
}

// keep reports whether an object or file of size bytes, last modified at mtime, passes the filters.
func (a attrFilter) keep(size int64, mtime time.Time) bool {
	if a.hasMin && size < a.minSize {
		return false
	}
	if a.hasMax && size > a.maxSize {
		return false
	}
	if !a.newer.IsZero() && !mtime.After(a.newer) {
		return false
	}
	if !a.older.IsZero() && !mtime.Before(a.older) {
		return false
	}
	return true
}

// check refuses filters that can select nothing.
func (a attrFilter) check() error {
	if a.hasMin && a.hasMax && a.minSize > a.maxSize {
		return fmt.Errorf("--min-size %d is more than --max-size %d: nothing would be selected", a.minSize, a.maxSize)
	}
	if !a.newer.IsZero() && !a.older.IsZero() && !a.newer.Before(a.older) {
		return fmt.Errorf("--newer-than %s isn't before --older-than %s: nothing would be selected",
			a.newer.Format(time.RFC3339), a.older.Format(time.RFC3339))
	}
	return nil
}

// keepAttrs applies the size and date filters to name (a key, or a local source's path relative to its folder, with
// /), calling onAttrOut for one they leave out. A nil selection keeps everything.
func (s *selection) keepAttrs(name string, size int64, mtime time.Time) bool {
	if s == nil || s.attrs.keep(size, mtime) {
		return true
	}
	if s.onAttrOut != nil {
		s.onAttrOut(name)
	}
	return false
}

// hasAttrs reports whether the selection has size or date filters.
func (s *selection) hasAttrs() bool {
	return s != nil && s.attrs.set()
}

// attrOutNote is the note for one named object or file the size and date filters leave out.
func attrOutNote(what, nothing string) string {
	return what + ": left out by --min-size, --max-size, --newer-than or --older-than, so nothing is " + nothing
}

// fileAttrsKept reports whether the size and date filters keep the local file at path (Stat: a link's target, as
// uploaded), for a single-file source.
func fileAttrsKept(sel *selection, path string, info os.FileInfo) bool {
	return sel.keepAttrs(filepath.ToSlash(filepath.Base(path)), info.Size(), info.ModTime())
}

var durationRE = regexp.MustCompile(`^([0-9]+)([dw])$`)

// parseWhen reads a time: an RFC 3339 time (2026-12-01T00:00:00Z), or a duration back from now (30d, 2w, 12h, 90m,
// 1h30m), as d days and w weeks of 24 hours or a Go duration.
func parseWhen(s string, now time.Time) (time.Time, error) {
	s = strings.TrimSpace(s)
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	if m := durationRE.FindStringSubmatch(s); m != nil {
		n, err := strconv.ParseInt(m[1], 10, 64)
		day := int64(24 * time.Hour)
		if m[2] == "w" {
			day *= 7
		}
		if err != nil || n > math.MaxInt64/day {
			return time.Time{}, fmt.Errorf("%q: too long", s)
		}
		return now.Add(-time.Duration(n * day)), nil
	}
	if d, err := time.ParseDuration(s); err == nil && d >= 0 {
		return now.Add(-d), nil
	}
	return time.Time{}, fmt.Errorf("%q: give a duration back from now (30d, 2w, 12h, 90m) or an RFC 3339 time "+
		"(2026-12-01T00:00:00Z)", s)
}

// attrSizeFlag is --min-size's or --max-size's value, read as --part-size is (parseSize).
type attrSizeFlag struct {
	n   *int64
	has *bool
}

func (f attrSizeFlag) Set(s string) error {
	n, err := parseSize(s)
	if err != nil {
		return err
	}
	*f.n, *f.has = n, true
	return nil
}

func (f attrSizeFlag) String() string { return "" }

// attrNow is the "now" every duration counts back from, taken once, so --newer-than 1h --older-than 1h is the empty
// window check refuses rather than a few microseconds.
var attrNow = time.Now()

// whenFlag is --newer-than's or --older-than's value.
type whenFlag struct{ t *time.Time }

func (f whenFlag) Set(s string) error {
	t, err := parseWhen(s, attrNow)
	if err != nil {
		return err
	}
	*f.t = t
	return nil
}

func (f whenFlag) String() string { return "" }

// attrFlagsFor adds --min-size, --max-size, --newer-than and --older-than to cmd.
func attrFlagsFor(cmd *kingpin.CmdClause, a *attrFilter) {
	cmd.Flag("min-size", "Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as "+
		"--part-size: 100MB, 5GiB).").
		PlaceHolder("SIZE").SetValue(attrSizeFlag{n: &a.minSize, has: &a.hasMin})
	cmd.Flag("max-size", "Work only on objects or files of at most SIZE.").
		PlaceHolder("SIZE").SetValue(attrSizeFlag{n: &a.maxSize, has: &a.hasMax})
	cmd.Flag("newer-than", "Work only on objects or files modified after WHEN: a duration back from now (30d, "+
		"12h) or an RFC 3339 time.").PlaceHolder("WHEN").SetValue(whenFlag{t: &a.newer})
	cmd.Flag("older-than", "Work only on objects or files modified before WHEN.").
		PlaceHolder("WHEN").SetValue(whenFlag{t: &a.older})
}
