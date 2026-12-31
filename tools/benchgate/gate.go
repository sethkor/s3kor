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

// lineSchema is the schema of TestAWSBench's lines this reads; 2 added the base binary's samples. A benchmarks.json
// from before it (schema 1, no base) still reads, for the trend.
const lineSchema = 2

// Line is one benchmark's result, as TestAWSBench (awsbench_test.go) writes it: one JSON line per operation.
type Line struct {
	Schema      int       `json:"schema"`
	Op          string    `json:"op"`
	Run         string    `json:"run"`
	Commit      string    `json:"commit"`
	Version     string    `json:"version"`
	Seconds     []float64 `json:"seconds"`
	Median      float64   `json:"median_seconds"`
	BaseSeconds []float64 `json:"base_seconds,omitempty"`        // the base binary's, in the same rounds
	BaseMedian  float64   `json:"base_median_seconds,omitempty"` // 0: no base binary
	Bytes       int64     `json:"bytes"`
	Objects     int       `json:"objects"`
	MiBs        float64   `json:"mib_per_s,omitempty"`
	PeakMiB     float64   `json:"peak_mib,omitempty"`      // the most memory a sample held; 0: not recorded
	BasePeakMiB float64   `json:"base_peak_mib,omitempty"` // the base binary's
}

// Doc is benchmarks.json, kept by every benchmarked run and attached to a release that asks for it: the run's lines,
// a second look at any over the line, and where the run ran.
type Doc struct {
	Schema     int               `json:"schema"`
	Version    string            `json:"version"`
	Commit     string            `json:"commit"`
	Run        string            `json:"run"`
	Context    map[string]string `json:"context,omitempty"`
	Benchmarks []Line            `json:"benchmarks"`
	Confirm    []Line            `json:"confirm,omitempty"`
}

// Config is gate.json: which benchmarks gate a release, and the lines.
type Config struct {
	// Enforce: a regression blocks a release. False until enough A/B runs show the ratio sits above the noise
	// (https://github.com/sethkor/s3kor/issues/204): a regression is then only a warning.
	Enforce bool `json:"enforce"`
	// Ratio: a gated benchmark is over the line when its median is more than Ratio times the base binary's, timed in
	// the same rounds.
	Ratio float64 `json:"ratio"`
	// TrendRatio: a benchmark's median more than this times its trend (the recent nightly runs') gets a warning.
	TrendRatio float64 `json:"trend_ratio"`
	// Benchmarks are the gated ones; a ratio of their own replaces the default.
	Benchmarks map[string]Gated `json:"benchmarks"`
}

// Gated is one gated benchmark's settings.
type Gated struct {
	Ratio float64 `json:"ratio,omitempty"`
}

// ratio is op's line.
func (c Config) ratio(op string) float64 {
	if g := c.Benchmarks[op]; g.Ratio > 0 {
		return g.Ratio
	}
	return c.Ratio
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
		case l.Schema != lineSchema:
			return nil, fmt.Errorf("line %d: schema %d, want %d", n, l.Schema, lineSchema)
		case l.Op == "":
			return nil, fmt.Errorf("line %d: no op", n)
		case seen[l.Op]:
			return nil, fmt.Errorf("line %d: %s twice", n, l.Op)
		case len(l.Seconds) == 0 || l.Median <= 0:
			return nil, fmt.Errorf("line %d: %s has no samples", n, l.Op)
		case (len(l.BaseSeconds) == 0) != (l.BaseMedian <= 0):
			return nil, fmt.Errorf("line %d: %s: the base's samples and median disagree", n, l.Op)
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
	if c.Ratio <= 1 || c.TrendRatio <= 1 {
		return c, fmt.Errorf("ratio %v, trend_ratio %v: want each more than 1", c.Ratio, c.TrendRatio)
	}
	for op, g := range c.Benchmarks {
		if g.Ratio != 0 && g.Ratio <= 1 {
			return c, fmt.Errorf("%s: ratio %v: want more than 1, or none for the default", op, g.Ratio)
		}
	}
	return c, nil
}

// Row is one benchmark in the comparison.
type Row struct {
	Line
	Gated       bool
	Ratio       float64 // Median / BaseMedian; 0 without a base
	Over        bool    // over the line in this run
	Confirmed   float64 // the second look's ratio; 0 if there was none
	Regressed   bool    // over the line, and again on the second look if there was one
	Trend       float64 // the median of the trend runs' medians; 0 if none has it
	TrendSlower bool    // more than TrendRatio times Trend: a warning only
}

// Result is the comparison of a run's build with the base binary, and with the trend.
type Result struct {
	AB          bool // a base binary was timed
	Trends      int  // the trend runs read
	Rows        []Row
	Regressed   []string
	TrendSlower []string
	Missing     []string // gated benchmarks the run didn't time: failed, renamed, or a typo in gate.json
	NoBase      []string // gated benchmarks timed without the base binary, in a run that timed it
	Gaps        []string // what the gate couldn't read, as the workflow or the files said (the base's build)
	Context     map[string]string
}

// Holes is everything the gate couldn't compare. Under enforce a hole blocks as a regression does, since a silent
// hole would let a slowdown through.
func (r Result) Holes() []string {
	holes := slices.Clone(r.Gaps)
	if len(r.Missing) > 0 {
		holes = append(holes, "gated but not timed in this run: "+list(r.Missing))
	}
	if len(r.NoBase) > 0 {
		holes = append(holes, "gated but not timed on the base binary: "+list(r.NoBase))
	}
	return holes
}

// Compare compares run (and confirm, a second look at those over the line, if not nil) with the base binary timed in
// the same rounds, and with trend, recent nightly runs' benchmarks.json files from the same place; gaps are what the
// caller couldn't read. Only the A/B can regress; the trend only warns.
func Compare(cfg Config, run, confirm []Line, trend []Doc, gaps []string) Result {
	res := Result{Trends: len(trend), Gaps: gaps}
	trendOf := map[string][]float64{}
	for _, d := range trend {
		for _, l := range d.Benchmarks {
			if l.Median > 0 {
				trendOf[l.Op] = append(trendOf[l.Op], l.Median)
			}
		}
	}
	confirmOf := map[string]float64{}
	for _, l := range confirm {
		if l.BaseMedian > 0 {
			confirmOf[l.Op] = l.Median / l.BaseMedian
		}
	}
	for _, l := range run {
		if l.BaseMedian > 0 {
			res.AB = true
		}
	}
	for _, l := range run {
		_, gated := cfg.Benchmarks[l.Op]
		r := Row{Line: l, Gated: gated, Confirmed: confirmOf[l.Op]}
		if l.BaseMedian > 0 {
			r.Ratio = l.Median / l.BaseMedian
		}
		r.Over = gated && r.Ratio > cfg.ratio(l.Op)
		// Slow twice to count: once in the run, and again on the second look. Without a second look at it (a run
		// that took none, or one that missed it), over the line once is enough.
		r.Regressed = r.Over && (r.Confirmed == 0 || r.Confirmed > cfg.ratio(l.Op))
		if r.Regressed {
			res.Regressed = append(res.Regressed, l.Op)
		}
		if gated && r.Ratio == 0 && res.AB {
			res.NoBase = append(res.NoBase, l.Op)
		}
		if t := trendOf[l.Op]; len(t) > 0 {
			r.Trend = median(t)
			if r.TrendSlower = l.Median > r.Trend*cfg.TrendRatio; r.TrendSlower {
				res.TrendSlower = append(res.TrendSlower, l.Op)
			}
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
// (Result.Holes) counts as a regression: under enforce it blocks unless acceptSlower gives a reason. The trend never
// counts.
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

// throughputMin is the smallest benchmark that gets MiB/s in the table: below it the time is mostly round trips to
// the buckets in ap-southeast-2, so MiB/s says more about where the run is than about s3kor.
const throughputMin = 32 << 20

// contextKeys are the context's keys, in the order the table's header gives them.
var contextKeys = []string{"where", "location", "project", "compute", "build", "base", "others_at_start",
	"others_at_end"}

// Markdown is the table for the run's summary and the release notes, and what the gate decided.
func Markdown(res Result, v Verdict, cfg Config, acceptSlower string) string {
	var b strings.Builder
	b.WriteString("## Benchmarks\n\n")
	var ctx []string
	for _, k := range contextKeys {
		if s := oneLineText(res.Context[k]); s != "" {
			ctx = append(ctx, k+": "+s)
		}
	}
	if len(ctx) > 0 {
		fmt.Fprintf(&b, "Ran with %s.\n\n", oneLine(strings.Join(ctx, "; ")))
	}
	if res.AB {
		fmt.Fprintf(&b, "Each benchmark ran on this build and on the base binary in the same rounds, taking turns; "+
			"over the line: a gated median more than %v× the base's.\n\n", cfg.Ratio)
	} else {
		b.WriteString("No base binary was timed: nothing to compare with in this run.\n\n")
	}
	if res.Trends > 0 {
		fmt.Fprintf(&b, "Trend: the median of the last %d nightly runs' medians, from the same place; more than %v× "+
			"it is a warning only.\n\n", res.Trends, cfg.TrendRatio)
	}
	b.WriteString("| Benchmark | Median (s) | Base (s) | Ratio | Samples | MiB/s | Peak MiB (base) | Trend (s) | |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, r := range res.Rows {
		mibs, base, ratio, peak, trend := "", "", "", "", ""
		if r.MiBs > 0 && r.Bytes >= throughputMin {
			mibs = fmt.Sprintf("%.1f", r.MiBs)
		}
		if r.Ratio > 0 {
			base, ratio = fmt.Sprintf("%.2f", r.BaseMedian), fmt.Sprintf("%.2f", r.Ratio)
		}
		if r.PeakMiB > 0 {
			peak = fmt.Sprintf("%.0f", r.PeakMiB)
			if r.BasePeakMiB > 0 {
				peak += fmt.Sprintf(" (%.0f)", r.BasePeakMiB)
			}
		}
		if r.Trend > 0 {
			trend = fmt.Sprintf("%.2f", r.Trend)
		}
		fmt.Fprintf(&b, "| `%s` | %.2f | %s | %s | %d | %s | %s | %s | %s |\n", r.Op, r.Median, base, ratio,
			len(r.Seconds), mibs, peak, trend, status(r))
	}
	fmt.Fprintf(&b, "\nMiB/s only for benchmarks of %d MiB or more: below that, the time is mostly round trips to "+
		"the buckets in ap-southeast-2.\n", throughputMin>>20)
	if len(res.Regressed) > 0 {
		fmt.Fprintf(&b, "\n**Slower than the base binary:** %s.\n", list(res.Regressed))
	}
	if len(res.TrendSlower) > 0 {
		fmt.Fprintf(&b, "\nSlower than the trend (a warning only): %s.\n", list(res.TrendSlower))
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
	var s []string
	switch {
	case !r.Gated:
		s = append(s, "not gated")
	case r.Regressed && r.Confirmed > 0:
		s = append(s, fmt.Sprintf("**slower**, again on a second look (%.2f×)", r.Confirmed))
	case r.Regressed:
		s = append(s, "**slower**")
	case r.Over:
		s = append(s, fmt.Sprintf("over the line once, not on a second look (%.2f×)", r.Confirmed))
	}
	if r.TrendSlower {
		s = append(s, "slower than the trend")
	}
	return strings.Join(s, "; ")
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

// docSchema is benchmarks.json's schema: 2 added the context and the lines' base samples.
const docSchema = 2

// Bundle is benchmarks.json for the run.
func Bundle(run, confirm []Line, ctx map[string]string) (Doc, error) {
	if len(run) == 0 {
		return Doc{}, errors.New("no benchmarks")
	}
	return Doc{Schema: docSchema, Version: run[0].Version, Commit: run[0].Commit, Run: run[0].Run, Context: ctx,
		Benchmarks: run, Confirm: confirm}, nil
}

// ReadDoc reads a run's benchmarks.json, this schema's or the one before (the trend reads older runs').
func ReadDoc(r io.Reader) (Doc, error) {
	var d Doc
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return d, err
	}
	if d.Schema != 1 && d.Schema != docSchema {
		return d, fmt.Errorf("schema %d, want 1 or %d", d.Schema, docSchema)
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

// place is where a run ran: github (the default, and every run before the context was recorded), or codebuild and
// its project, since each project fixes its own compute type. The trend compares only runs from the same place.
func place(ctx map[string]string) string {
	switch w := ctx["where"]; w {
	case "", "github":
		return "github"
	default:
		return strings.TrimSpace(w + " " + ctx["project"])
	}
}
