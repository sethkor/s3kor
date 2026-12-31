package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// historySchema is the version of a line of history.jsonl, and of ondemand.jsonl and listing.jsonl.
const historySchema = 1

// Night is one nightly run's medians: one line of history.jsonl. A by-hand run's, a line of ondemand.jsonl, are the
// same.
type Night struct {
	Schema int    `json:"schema"`
	Run    int64  `json:"run"`    // the workflow run's ID
	Date   string `json:"date"`   // when the run was created, RFC 3339, UTC
	Commit string `json:"commit"` // the commit benchmarked
	Base   string `json:"base,omitempty"`
	// Where it ran, from the run's context: runs from different places aren't comparable.
	Where      string   `json:"where,omitempty"`
	Location   string   `json:"location,omitempty"`
	Project    string   `json:"project,omitempty"`
	Compute    string   `json:"compute,omitempty"`
	Benchmarks []Timing `json:"benchmarks"`
}

// Timing is one benchmark's medians in a night: this build's, and the base binary's in the same rounds.
type Timing struct {
	Op         string  `json:"op"`
	Median     float64 `json:"median_seconds"`
	BaseMedian float64 `json:"base_median_seconds,omitempty"` // 0: no base binary
}

// results is what this reads of a run's benchmarks.json (tools/benchgate's Results, schema 2).
type results struct {
	Schema     int               `json:"schema"`
	Commit     string            `json:"commit"`
	Context    map[string]string `json:"context"`
	Benchmarks []Timing          `json:"benchmarks"`
}

// place is where a night ran, as tools/benchgate's place has it: github (the default, and every run before the
// context was recorded), or codebuild and its project, since each project fixes its own compute type.
func (n Night) place() string { return place(n.Where, n.Project) }

func place(where, project string) string {
	switch where {
	case "", "github":
		return "github"
	default:
		return strings.TrimSpace(where + " " + project)
	}
}

func (n Night) id() int64 { return n.Run }

func (n Night) time() time.Time {
	t, _ := time.Parse(time.RFC3339, n.Date) // check has parsed it
	return t
}

// check says what is wrong with a night, so a damaged history is never published over a good one.
func (n Night) check() error {
	if n.Schema != historySchema {
		return fmt.Errorf("schema %d: want %d", n.Schema, historySchema)
	}
	if n.Run <= 0 {
		return fmt.Errorf("run %d", n.Run)
	}
	if _, err := time.Parse(time.RFC3339, n.Date); err != nil {
		return fmt.Errorf("date %q: %w", n.Date, err)
	}
	if len(n.Benchmarks) == 0 {
		return errors.New("no benchmarks")
	}
	seen := map[string]bool{}
	for _, b := range n.Benchmarks {
		if b.Op == "" || seen[b.Op] {
			return fmt.Errorf("benchmark %q: unnamed, or twice", b.Op)
		}
		seen[b.Op] = true
		if !(b.Median > 0) || math.IsInf(b.Median, 0) {
			return fmt.Errorf("%s: median %v", b.Op, b.Median)
		}
		if b.BaseMedian < 0 || math.IsNaN(b.BaseMedian) || math.IsInf(b.BaseMedian, 0) {
			return fmt.Errorf("%s: base median %v", b.Op, b.BaseMedian)
		}
	}
	return nil
}

// entry is a line of a history: a night of history.jsonl, a by-hand run of ondemand.jsonl, or a week of listing.jsonl.
type entry interface {
	check() error
	id() int64
	time() time.Time
}

// readHistory reads a history, one entry a line. Any line it can't read, or that fails check, is an error.
func readHistory[T entry](path string) ([]T, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var all []T
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(nil, 1<<20)
	for line := 1; sc.Scan(); line++ {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		var e T
		dec := json.NewDecoder(bytes.NewReader(sc.Bytes()))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&e); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, line, err)
		}
		// One entry a line and nothing after it: a second one joined on by a lost newline would be dropped.
		if _, err := dec.Token(); err != io.EOF {
			return nil, fmt.Errorf("%s line %d: more after the entry", path, line)
		}
		if err := e.check(); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, line, err)
		}
		all = append(all, e)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return all, nil
}

// readNight makes a night from an -add or -add-ondemand value, RUN,DATE,FILE: the run's ID, when it was created and its
// benchmarks.json.
func readNight(spec string) (Night, error) {
	parts := strings.SplitN(spec, ",", 3)
	if len(parts) != 3 {
		return Night{}, fmt.Errorf("run to add %q: want RUN,DATE,FILE", spec)
	}
	run, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return Night{}, fmt.Errorf("run to add %q: run: %w", spec, err)
	}
	data, err := os.ReadFile(parts[2])
	if err != nil {
		return Night{}, err
	}
	var r results
	if err := json.Unmarshal(data, &r); err != nil {
		return Night{}, fmt.Errorf("%s: %w", parts[2], err)
	}
	if r.Schema != 2 {
		return Night{}, fmt.Errorf("%s: schema %d: want 2", parts[2], r.Schema)
	}
	n := Night{
		Schema: historySchema, Run: run, Date: parts[1], Commit: r.Commit, Base: r.Context["base"],
		Where: r.Context["where"], Location: r.Context["location"], Project: r.Context["project"],
		Compute: r.Context["compute"], Benchmarks: r.Benchmarks,
	}
	if err := n.check(); err != nil {
		return Night{}, fmt.Errorf("%s: %w", parts[2], err)
	}
	return n, nil
}

// merge adds entries to a history, one line a run (an added entry replaces the history's own for the same run),
// oldest first.
func merge[T entry](history, added []T) []T {
	byRun := map[int64]T{}
	for _, e := range history {
		byRun[e.id()] = e
	}
	for _, e := range added {
		byRun[e.id()] = e
	}
	out := make([]T, 0, len(byRun))
	for _, e := range byRun {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool {
		if ti, tj := out[i].time(), out[j].time(); !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return out[i].id() < out[j].id()
	})
	return out
}

// writeHistory writes a history, one entry a line.
func writeHistory[T entry](path string, all []T) error {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	for _, e := range all {
		if err := enc.Encode(e); err != nil {
			return err
		}
	}
	return os.WriteFile(path, b.Bytes(), 0o644)
}
