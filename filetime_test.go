package main

import (
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// datedStub is sizedObjectsStub, its listing giving every object the Last-Modified in listed (RFC 3339). An object's
// own answer has none, so a test sees that the listed time is the one used.
func datedStub(sizes map[string]int64, listed string) httpClientFunc {
	stub := sizedObjectsStub(sizes)
	return func(r *http.Request) (*http.Response, error) {
		resp, err := stub(r)
		if err != nil || r.URL.Query().Get("list-type") != "2" {
			return resp, err
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}
		return okResponse(strings.ReplaceAll(string(body), "</Key>", "</Key><LastModified>"+listed+"</LastModified>")), nil
	}
}

// https://github.com/sethkor/s3kor/issues/366: sync gives each file it downloads, whole or in parts, its object's
// time, so a repeat downloads nothing, joined or not, and with --if-source-newer too. An object written since is
// downloaded again, and cp leaves the time of the download.
func TestSyncSetsFileTimes(t *testing.T) {
	const listed = "2020-01-02T03:04:05.000Z"
	want := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	sizes := map[string]int64{"empty": 0, "large": transferPartSize + 1, "small": 100}
	for _, tt := range []struct {
		name   string
		noJoin bool
		policy overwritePolicy
	}{
		{"join", false, overwritePolicy{}},
		{"map", true, overwritePolicy{}},
		{"join, --if-source-newer", false, overwritePolicy{ifSourceNewer: true}},
		{"map, --if-source-newer", true, overwritePolicy{ifSourceNewer: true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dest := t.TempDir()
			run := func(listed string) int {
				t.Helper()
				rec := &recordingReporter{}
				sy, err := NewSync(false, "s3://bucket/", dest, 2, rec, offlineSessionWith(t, datedStub(sizes, listed)),
					uploadTemplate(), "", false)
				if err != nil {
					t.Fatal(err)
				}
				sy.noJoin, sy.overwrite = tt.noJoin, tt.policy
				waitOrFail(t, func() { err = sy.sync() })
				if err != nil {
					t.Fatal(err)
				}
				downloads := 0
				for _, ev := range rec.events {
					if ev.op == opDownload {
						downloads++
					}
				}
				return downloads
			}
			check := func(want time.Time) {
				t.Helper()
				checkSizes(t, dest, sizes)
				for key := range sizes {
					if info, err := os.Stat(filepath.Join(dest, key)); err != nil || !info.ModTime().Equal(want) {
						t.Errorf("%s: %v, %v; want it modified at %s", key, info, err, want)
					}
				}
			}
			if n := run(listed); n != len(sizes) {
				t.Errorf("the first sync downloaded %d files, want %d", n, len(sizes))
			}
			check(want)
			if n := run(listed); n != 0 {
				t.Errorf("a repeat downloaded %d files, want none", n)
			}
			if n := run("2020-01-02T03:04:06.000Z"); n != len(sizes) {
				t.Errorf("a sync of objects a second newer downloaded %d files, want %d", n, len(sizes))
			}
			check(want.Add(time.Second))
		})
	}
	t.Run("cp", func(t *testing.T) {
		dest := t.TempDir()
		cp, err := NewBucketCopier(false, "s3://bucket/", dest, 2, &recordingReporter{},
			offlineSessionWith(t, datedStub(sizes, listed)), uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := cp.copy(); err != nil {
			t.Fatal(err)
		}
		for key := range sizes {
			if info, err := os.Stat(filepath.Join(dest, key)); err != nil || time.Since(info.ModTime()) > time.Hour {
				t.Errorf("%s: %v, %v; want the time of the download", key, info, err)
			}
		}
	})
}

// A file system that keeps whole seconds, or even ones, rounds a time down: the file's is rounded up, so that it isn't
// older than its object. One that keeps nothing late enough leaves the file a time that is, and a note.
func TestObjectTimesRounding(t *testing.T) {
	odd := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	never := func(time.Time) time.Time { return time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC) }
	truncate := func(d time.Duration) func(time.Time) time.Time {
		return func(t time.Time) time.Time { return t.Truncate(d) }
	}
	const ms = time.Millisecond
	for _, tt := range []struct {
		name     string
		keeps    func(time.Time) time.Time
		modified time.Time
		want     time.Time // zero: about now, with a note
	}{
		{"whole seconds, a whole second", truncate(time.Second), odd, odd},
		{"whole seconds, a fraction", truncate(time.Second), odd.Add(ms), odd.Add(time.Second)},
		{"even seconds, an odd second", truncate(2 * time.Second), odd, odd.Add(time.Second)},
		{"even seconds, a fraction of an odd second", truncate(2 * time.Second), odd.Add(ms), odd.Add(time.Second)},
		{"even seconds, a fraction of an even one", truncate(2 * time.Second), odd.Add(1500 * ms), odd.Add(3 * time.Second)},
		{"nothing late enough", never, odd, time.Time{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "f")
			if err := os.WriteFile(path, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			rec := &recordingReporter{}
			o := newObjectTimes(rec)
			o.chtimes = func(name string, atime, mtime time.Time) error {
				if time.Since(mtime) > time.Hour { // the last resort, now, is kept as given
					mtime = tt.keeps(mtime)
				}
				return os.Chtimes(name, atime, mtime)
			}
			o.set(path, path, &tt.modified)
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if tt.want.IsZero() {
				if time.Since(info.ModTime()) > time.Hour || len(rec.notes) != 1 {
					t.Errorf("modified at %s, notes %q; want about now, and one note", info.ModTime(), rec.notes)
				}
			} else if !info.ModTime().Equal(tt.want) || len(rec.notes) != 0 {
				t.Errorf("modified at %s, notes %q; want %s, and none", info.ModTime().UTC(), rec.notes, tt.want)
			}
		})
	}
}

// A time that can't be set is one note for the run, not a failed download.
func TestObjectTimesRefused(t *testing.T) {
	dest := t.TempDir()
	rec := &recordingReporter{}
	sizes := map[string]int64{"a": 1, "b": 2}
	sy, err := NewSync(false, "s3://bucket/", dest, 2, rec,
		offlineSessionWith(t, datedStub(sizes, "2020-01-02T03:04:05.000Z")), uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.times.chtimes = func(string, time.Time, time.Time) error { return errors.New("not the owner") }
	waitOrFail(t, func() { err = sy.sync() })
	if err != nil {
		t.Fatal(err)
	}
	checkSizes(t, dest, sizes)
	if len(rec.notes) != 1 || !strings.Contains(rec.notes[0], "not the owner") {
		t.Errorf("notes %q, want one saying why", rec.notes)
	}
}
