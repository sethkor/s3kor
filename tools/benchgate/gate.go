package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
)

// Line is one benchmark's result, as TestAWSBench (awsbench_test.go) writes it: one JSON line per operation.
type Line struct {
	Schema  int       `json:"schema"`
	Op      string    `json:"op"`
	Run     string    `json:"run"`
	Commit  string    `json:"commit"`
	Version string    `json:"version"`
	Seconds []float64 `json:"seconds"`
	Median  float64   `json:"median_seconds"`
	Bytes   int64     `json:"bytes"`
	Objects int       `json:"objects"`
	MiBs    float64   `json:"mib_per_s,omitempty"`
}

// Doc is benchmarks.json, attached to every release: the run's lines, and a second look at any over the line.
type Doc struct {
	Schema     int    `json:"schema"`
	Version    string `json:"version"`
	Commit     string `json:"commit"`
	Run        string `json:"run"`
	Benchmarks []Line `json:"benchmarks"`
	Confirm    []Line `json:"confirm,omitempty"`
}

// Config is gate.json: which benchmarks gate a release, and the line each must stay under.
type Config struct {
	// Enforce: a regression blocks a release. False while the floors are still being learnt from nightly runs: a
	// regression is then only a warning.
	Enforce bool `json:"enforce"`
	// Ratio: a median more than this times the last release's is over the line, if it is FloorSeconds slower too.
	Ratio      float64          `json:"ratio"`
	Benchmarks map[string]Floor `json:"benchmarks"`
}

// Floor is one gated benchmark's absolute floor: a slowdown under it is never a regression, however large a ratio.
type Floor struct {
	FloorSeconds float64 `json:"floor_seconds"`
}

// ReadLines reads TestAWSBench's JSON lines.
func ReadLines(r io.Reader) ([]Line, error) {
	var lines []Line
	seen := map[string]bool{}
	sc := bufio.NewScanner(r)
	for n := 1; sc.Scan(); n++ {
		b := bytes.TrimSpace(sc.Bytes())
		if len(b) == 0 {
			continue
		}
		var l Line
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&l); err != nil {
			return nil, fmt.Errorf("line %d: %w", n, err)
		}
		switch {
		case l.Schema != 1:
			return nil, fmt.Errorf("line %d: schema %d, want 1", n, l.Schema)
		case l.Op == "":
			return nil, fmt.Errorf("line %d: no op", n)
		case seen[l.Op]:
			return nil, fmt.Errorf("line %d: %s twice", n, l.Op)
		case len(l.Seconds) == 0 || l.Median <= 0:
			return nil, fmt.Errorf("line %d: %s has no samples", n, l.Op)
		}
		seen[l.Op] = true
		lines = append(lines, l)
	}
	return lines, sc.Err()
}

// ReadConfig reads gate.json.
func ReadConfig(r io.Reader) (Config, error) {
	var c Config
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return c, err
	}
	if c.Ratio <= 1 {
		return c, fmt.Errorf("ratio %v: want more than 1", c.Ratio)
	}
	for op, f := range c.Benchmarks {
		if f.FloorSeconds <= 0 {
			return c, fmt.Errorf("%s: floor_seconds %v: want more than 0", op, f.FloorSeconds)
		}
	}
	return c, nil
}

// Row is one benchmark in the comparison.
type Row struct {
	Line
	Gated       bool
	Base        float64 // the fastest median of the releases compared with; 0 if none has it
	BaseVersion string  // the release that median is from
	Over        bool    // over the line in this run
	Confirmed   float64 // the second look's median; 0 if there was none
	Regressed   bool    // over the line, and again on the second look if there was one
}

// Result is the comparison of a run with the last releases.
type Result struct {
	Bases     []Doc // the releases compared with, newest first; none: nothing to compare with
	Rows      []Row
	Regressed []string
	Missing   []string // gated benchmarks the run didn't time: renamed, or a typo in gate.json
	NoBase    []string // gated benchmarks the run timed that no release compared with has: new, or renamed
	Gaps      []string // what the gate couldn't read, as the workflow or the files said (a release without its file)
}

// Holes is everything the gate couldn't compare. Under enforce a hole blocks as a regression does, since a silent
// hole would let a slowdown through.
func (r Result) Holes() []string {
	holes := slices.Clone(r.Gaps)
	if len(r.Missing) > 0 {
		holes = append(holes, "gated but not timed in this run: "+list(r.Missing))
	}
	if len(r.NoBase) > 0 {
		holes = append(holes, "gated but in none of the releases compared with: "+list(r.NoBase))
	}
	return holes
}

// Compare compares run (and confirm, a second look at those over the line, if not nil) with bases, the last
// releases' benchmarks.json files (newest first; none if there are none), and gaps, what the caller couldn't read.
// Each benchmark's line is the fastest of its medians in bases: a ratchet, so a slowdown spread over several
// releases, each step under the line, is still caught once it adds up within the releases compared with.
func Compare(cfg Config, run, confirm []Line, bases []Doc, gaps []string) Result {
	res := Result{Bases: bases, Gaps: gaps}
	baseOf := map[string]float64{}
	versionOf := map[string]string{}
	for _, d := range bases {
		of := map[string]float64{}
		for _, l := range d.Benchmarks {
			of[l.Op] = l.Median
		}
		// A benchmark that had a second look in that release: that look's median, so a first pass the second look
		// didn't bear out (or one accepted as slower and then normal) isn't the line.
		for _, l := range d.Confirm {
			if _, ok := of[l.Op]; ok && l.Median > 0 {
				of[l.Op] = l.Median
			}
		}
		for op, m := range of {
			if b, ok := baseOf[op]; !ok || m < b {
				baseOf[op], versionOf[op] = m, d.label()
			}
		}
	}
	confirmOf := map[string]float64{}
	for _, l := range confirm {
		confirmOf[l.Op] = l.Median
	}
	over := func(op string, median float64) bool {
		f, gated := cfg.Benchmarks[op]
		b := baseOf[op]
		return gated && b > 0 && median > b*cfg.Ratio && median-b > f.FloorSeconds
	}
	for _, l := range run {
		_, gated := cfg.Benchmarks[l.Op]
		r := Row{Line: l, Gated: gated, Base: baseOf[l.Op], BaseVersion: versionOf[l.Op], Over: over(l.Op, l.Median),
			Confirmed: confirmOf[l.Op]}
		// Slow twice to count: once in the run, and again on the second look. Without a second look at it (a run
		// that took none, or one that missed it), over the line once is enough.
		r.Regressed = r.Over && (r.Confirmed == 0 || over(l.Op, r.Confirmed))
		if r.Regressed {
			res.Regressed = append(res.Regressed, l.Op)
		}
		if gated && r.Base == 0 && len(bases) > 0 {
			res.NoBase = append(res.NoBase, l.Op)
		}
		res.Rows = append(res.Rows, r)
	}
	timed := map[string]bool{}
	for _, l := range run {
		timed[l.Op] = true
	}
	for op := range cfg.Benchmarks {
		if !timed[op] {
			res.Missing = append(res.Missing, op)
		}
	}
	slices.Sort(res.Missing)
	return res
}

// Over is the benchmarks over the line in the run, for a second look.
func (r Result) Over() []string {
	var ops []string
	for _, row := range r.Rows {
		if row.Over {
			ops = append(ops, row.Op)
		}
	}
	return ops
}

// Verdict is what the gate decides.
type Verdict int

const (
	Pass     Verdict = iota // nothing regressed, and no hole
	Warn                    // regressed or a hole, but the gate isn't enforced here
	Accepted                // regressed or a hole, enforced, and let through with a reason
	Block                   // regressed or a hole, enforced, and no reason given
)

// Decide is the verdict: enforce is whether this run may block (a release's) and the config enforces. A hole
// (Result.Holes) counts as a regression: under enforce it blocks unless acceptSlower gives a reason.
func Decide(res Result, enforce bool, acceptSlower string) Verdict {
	switch {
	case len(res.Regressed) == 0 && len(res.Holes()) == 0:
		return Pass
	case !enforce:
		return Warn
	case strings.TrimSpace(acceptSlower) != "":
		return Accepted
	default:
		return Block
	}
}

// throughputMin is the smallest benchmark that gets MiB/s in the table: below it the time is mostly round trips
// between GitHub's runner and the buckets in ap-southeast-2, so MiB/s says more about where the runner is than about
// s3kor.
const throughputMin = 32 << 20

// Markdown is the table for the run's summary and the release notes, and what the gate decided.
func Markdown(res Result, v Verdict, cfg Config, acceptSlower string) string {
	var b strings.Builder
	b.WriteString("## Benchmarks\n\n")
	if len(res.Bases) == 0 {
		b.WriteString("No earlier release's benchmarks to compare with: this run's are the baseline.\n\n")
	} else {
		versions := make([]string, len(res.Bases))
		for i, d := range res.Bases {
			versions[i] = d.label()
		}
		fmt.Fprintf(&b, "Compared with the fastest median of %s (over the line: more than %v× and more than the "+
			"floor slower).\n\n", strings.Join(versions, ", "), cfg.Ratio)
	}
	b.WriteString("| Benchmark | Median (s) | Samples | MiB/s | Previous (s) | Change | |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---|\n")
	for _, r := range res.Rows {
		mibs, prev, change := "", "", ""
		if r.MiBs > 0 && r.Bytes >= throughputMin {
			mibs = fmt.Sprintf("%.1f", r.MiBs)
		}
		if r.Base > 0 {
			prev = fmt.Sprintf("%.2f", r.Base)
			if len(res.Bases) > 1 {
				prev += " (" + orDash(r.BaseVersion) + ")"
			}
			change = fmt.Sprintf("%+.0f%%", (r.Median/r.Base-1)*100)
		}
		fmt.Fprintf(&b, "| `%s` | %.2f | %d | %s | %s | %s | %s |\n", r.Op, r.Median, len(r.Seconds), mibs, prev,
			change, status(r))
	}
	fmt.Fprintf(&b, "\nMiB/s only for benchmarks of %d MiB or more: below that, the time is mostly the round trips "+
		"between GitHub's runner and the buckets in ap-southeast-2.\n", throughputMin>>20)
	if len(res.Regressed) > 0 {
		fmt.Fprintf(&b, "\n**Slower than the last releases:** %s.\n", list(res.Regressed))
	}
	if holes := res.Holes(); len(holes) > 0 {
		b.WriteString("\n**Not compared:**\n\n")
		for _, h := range holes {
			fmt.Fprintf(&b, "- %s\n", h)
		}
	}
	switch v {
	case Pass:
	case Warn:
		b.WriteString("\nA warning only: the gate isn't enforced here.\n")
		if reason := oneLine(acceptSlower); reason != "" {
			fmt.Fprintf(&b, "Reason given: %s\n", reason)
		}
	case Accepted:
		fmt.Fprintf(&b, "\nAccepted. Reason: %s\n", oneLine(acceptSlower))
	case Block:
		b.WriteString("\nThe release stops here; to release anyway, run it again with a reason in accept-slower.\n")
	}
	return b.String()
}

func status(r Row) string {
	switch {
	case !r.Gated:
		return "not gated"
	case r.Regressed && r.Confirmed > 0:
		return fmt.Sprintf("**slower**, again on a second look (%.2f s)", r.Confirmed)
	case r.Regressed:
		return "**slower**"
	case r.Over:
		return fmt.Sprintf("over the line once, not on a second look (%.2f s)", r.Confirmed)
	}
	return ""
}

func list(ops []string) string {
	q := make([]string, len(ops))
	for i, op := range ops {
		q[i] = "`" + op + "`"
	}
	return strings.Join(q, ", ")
}

// oneLineText is s as one line, without backticks.
func oneLineText(s string) string {
	return strings.Join(strings.Fields(strings.ReplaceAll(s, "`", "'")), " ")
}

func orDash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}

// oneLine is a reason as one line in a code span, so it can't add headings, tables, links or mentions to the notes;
// "" if it is blank.
func oneLine(s string) string {
	s = oneLineText(s)
	if s == "" {
		return ""
	}
	return "`" + s + "`"
}

// Bundle is benchmarks.json for the run.
func Bundle(run, confirm []Line) (Doc, error) {
	if len(run) == 0 {
		return Doc{}, errors.New("no benchmarks")
	}
	return Doc{Schema: 1, Version: run[0].Version, Commit: run[0].Commit, Run: run[0].Run, Benchmarks: run,
		Confirm: confirm}, nil
}

// ReadDoc reads a release's benchmarks.json.
func ReadDoc(r io.Reader) (Doc, error) {
	var d Doc
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return d, err
	}
	if d.Schema != 1 {
		return d, fmt.Errorf("schema %d, want 1", d.Schema)
	}
	if len(d.Benchmarks) == 0 {
		return d, errors.New("no benchmarks")
	}
	for _, l := range d.Benchmarks {
		if l.Median <= 0 || math.IsNaN(l.Median) {
			return d, fmt.Errorf("%s: median %v", l.Op, l.Median)
		}
	}
	return d, nil
}

// label names a release's file by its version, or a run's (a run that isn't a release has none) by its run.
func (d Doc) label() string {
	switch {
	case d.Version != "":
		return d.Version
	case d.Run != "":
		return "run " + d.Run
	}
	return "—"
}
