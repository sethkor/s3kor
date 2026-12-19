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
	Gated     bool
	Base      float64 // the last release's median; 0 if it has none
	Over      bool    // over the line in this run
	Confirmed float64 // the second look's median; 0 if there was none
	Regressed bool    // over the line, and again on the second look if there was one
}

// Result is the comparison of a run with the last release.
type Result struct {
	Base      *Doc // nil: no last release to compare with
	Rows      []Row
	Regressed []string
	Missing   []string // gated benchmarks the run didn't time: renamed, or a typo in gate.json
}

// Compare compares run (and confirm, a second look at those over the line, if not nil) with base, the previous
// release's benchmarks.json (nil if there is none).
func Compare(cfg Config, run, confirm []Line, base *Doc) Result {
	res := Result{Base: base}
	baseOf := map[string]float64{}
	if base != nil {
		for _, l := range base.Benchmarks {
			baseOf[l.Op] = l.Median
		}
		// A benchmark that had a second look in the last release: that look's median, so a first pass the second
		// look didn't bear out (or one accepted as slower and then normal) isn't the next release's line.
		for _, l := range base.Confirm {
			if _, ok := baseOf[l.Op]; ok && l.Median > 0 {
				baseOf[l.Op] = l.Median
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
		r := Row{Line: l, Gated: gated, Base: baseOf[l.Op], Over: over(l.Op, l.Median), Confirmed: confirmOf[l.Op]}
		// Slow twice to count: once in the run, and again on the second look. Without a second look at it (a run
		// that took none, or one that missed it), over the line once is enough.
		r.Regressed = r.Over && (r.Confirmed == 0 || over(l.Op, r.Confirmed))
		if r.Regressed {
			res.Regressed = append(res.Regressed, l.Op)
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
	Pass     Verdict = iota // nothing regressed
	Warn                    // regressed, but the gate isn't enforced here
	Accepted                // regressed, enforced, and let through with a reason
	Block                   // regressed, enforced, and no reason given
)

// Decide is the verdict: enforce is whether this run may block (a release's) and the config enforces.
func Decide(res Result, enforce bool, acceptSlower string) Verdict {
	switch {
	case len(res.Regressed) == 0:
		return Pass
	case !enforce:
		return Warn
	case strings.TrimSpace(acceptSlower) != "":
		return Accepted
	default:
		return Block
	}
}

// Markdown is the table for the run's summary and the release notes, and what the gate decided.
func Markdown(res Result, v Verdict, cfg Config, acceptSlower string) string {
	var b strings.Builder
	b.WriteString("## Benchmarks\n\n")
	if res.Base == nil {
		b.WriteString("No last release's benchmarks to compare with: this run's are the baseline.\n\n")
	} else {
		fmt.Fprintf(&b, "Compared with %s (median of each; over the line: more than %v× and more than the floor "+
			"slower).\n\n", orDash(res.Base.Version), cfg.Ratio)
	}
	b.WriteString("| Benchmark | Median (s) | Samples | MiB/s | Previous (s) | Change | |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---|\n")
	for _, r := range res.Rows {
		mibs, prev, change := "", "", ""
		if r.MiBs > 0 {
			mibs = fmt.Sprintf("%.1f", r.MiBs)
		}
		if r.Base > 0 {
			prev = fmt.Sprintf("%.2f", r.Base)
			change = fmt.Sprintf("%+.0f%%", (r.Median/r.Base-1)*100)
		}
		fmt.Fprintf(&b, "| `%s` | %.2f | %d | %s | %s | %s | %s |\n", r.Op, r.Median, len(r.Seconds), mibs, prev,
			change, status(r))
	}
	switch v {
	case Pass:
	case Warn:
		fmt.Fprintf(&b, "\n**Slower than the last release:** %s. A warning only: the gate isn't enforced here.\n",
			list(res.Regressed))
		if reason := oneLine(acceptSlower); reason != "" {
			fmt.Fprintf(&b, "Reason given: %s\n", reason)
		}
	case Accepted:
		fmt.Fprintf(&b, "\n**Slower than the last release, accepted:** %s. Reason: %s\n", list(res.Regressed),
			oneLine(acceptSlower))
	case Block:
		fmt.Fprintf(&b, "\n**Slower than the last release:** %s. The release stops here; to release anyway, "+
			"run it again with a reason in accept-slower.\n", list(res.Regressed))
	}
	if len(res.Missing) > 0 {
		fmt.Fprintf(&b, "\n**Gated but not timed in this run:** %s.\n", list(res.Missing))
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

func orDash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}

// oneLine is a reason as one line in a code span, so it can't add headings, tables, links or mentions to the notes;
// "" if it is blank.
func oneLine(s string) string {
	s = strings.Join(strings.Fields(strings.ReplaceAll(s, "`", "'")), " ")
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
