package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// Week is one weekly listing benchmark's medians (bench-listing.yml's scheduled run): one line of listing.jsonl.
type Week struct {
	Schema int    `json:"schema"`
	Run    int64  `json:"run"`            // the workflow run's ID
	Date   string `json:"date"`           // when the run was created, RFC 3339, UTC
	Commit string `json:"commit"`         // master's commit, the build timed
	Base   string `json:"base,omitempty"` // the newest release's commit then, the build it was timed against
	// Where it ran, from the run's context, as a Night's.
	Where    string   `json:"where,omitempty"`
	Location string   `json:"location,omitempty"`
	Project  string   `json:"project,omitempty"`
	Compute  string   `json:"compute,omitempty"`
	Layouts  []Layout `json:"layouts"`
}

// Layout is one layout of the listing set in a week: median seconds for ls one page at a time
// (--no-parallel-listing) and du on the build, du on the base, and
// compare on each. 0: not timed.
type Layout struct {
	Layout      string  `json:"layout"`
	Keys        int     `json:"keys,omitempty"`
	Ls          float64 `json:"ls_seconds,omitempty"`
	Du          float64 `json:"du_seconds"`
	DuBase      float64 `json:"du_base_seconds,omitempty"`
	Compare     float64 `json:"compare_seconds,omitempty"`
	CompareBase float64 `json:"compare_base_seconds,omitempty"`
}

// listing is what this reads of a run's listing.json (tools/benchlisting.sh's, schema 1).
type listing struct {
	Schema   int  `json:"schema"`
	Baseline bool `json:"baseline"`
	Layouts  []struct {
		Layout      string  `json:"layout"`
		Keys        int     `json:"keys"`
		Ls          float64 `json:"ls_ref"`
		Du          float64 `json:"du_ref"`
		DuBase      float64 `json:"du_base"`
		Compare     float64 `json:"compare_ref"`
		CompareBase float64 `json:"compare_base"`
	} `json:"layouts"`
}

func (w Week) place() string { return place(w.Where, w.Project) }

func (w Week) id() int64 { return w.Run }

func (w Week) time() time.Time {
	t, _ := time.Parse(time.RFC3339, w.Date) // check has parsed it
	return t
}

// check says what is wrong with a week, as a Night's does.
func (w Week) check() error {
	if w.Schema != historySchema {
		return fmt.Errorf("schema %d: want %d", w.Schema, historySchema)
	}
	if w.Run <= 0 {
		return fmt.Errorf("run %d", w.Run)
	}
	if _, err := time.Parse(time.RFC3339, w.Date); err != nil {
		return fmt.Errorf("date %q: %w", w.Date, err)
	}
	if len(w.Layouts) == 0 {
		return errors.New("no layouts")
	}
	seen := map[string]bool{}
	for _, l := range w.Layouts {
		if l.Layout == "" || seen[l.Layout] {
			return fmt.Errorf("layout %q: unnamed, or twice", l.Layout)
		}
		seen[l.Layout] = true
		if !(l.Du > 0) || math.IsInf(l.Du, 0) {
			return fmt.Errorf("%s: du %v", l.Layout, l.Du)
		}
		for _, v := range []float64{l.Ls, l.DuBase, l.Compare, l.CompareBase} {
			if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
				return fmt.Errorf("%s: a median of %v", l.Layout, v)
			}
		}
	}
	return nil
}

// readWeek makes a week from an -add-listing value, RUN,DATE,COMMIT,LISTING,CONTEXT: the run's ID, when it was
// created, the commit it ran on, its listing.json and its context.json. A baseline run isn't a week: its ref is the
// old code.
func readWeek(spec string) (Week, error) {
	parts := strings.SplitN(spec, ",", 5)
	if len(parts) != 5 {
		return Week{}, fmt.Errorf("-add-listing %q: want RUN,DATE,COMMIT,LISTING,CONTEXT", spec)
	}
	run, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return Week{}, fmt.Errorf("-add-listing %q: run: %w", spec, err)
	}
	var l listing
	if err := readJSON(parts[3], &l); err != nil {
		return Week{}, err
	}
	if l.Schema != 1 {
		return Week{}, fmt.Errorf("%s: schema %d: want 1", parts[3], l.Schema)
	}
	if l.Baseline {
		return Week{}, fmt.Errorf("%s: a baseline run", parts[3])
	}
	var c struct{ Base, Where, Location, Project, Compute string }
	if err := readJSON(parts[4], &c); err != nil {
		return Week{}, err
	}
	w := Week{
		Schema: historySchema, Run: run, Date: parts[1], Commit: parts[2], Base: c.Base, Where: c.Where,
		Location: c.Location, Project: c.Project, Compute: c.Compute,
	}
	for _, y := range l.Layouts {
		w.Layouts = append(w.Layouts, Layout{
			Layout: y.Layout, Keys: y.Keys, Ls: y.Ls, Du: y.Du, DuBase: y.DuBase, Compare: y.Compare,
			CompareBase: y.CompareBase,
		})
	}
	if err := w.check(); err != nil {
		return Week{}, fmt.Errorf("%s: %w", parts[3], err)
	}
	return w, nil
}

func readJSON(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}
