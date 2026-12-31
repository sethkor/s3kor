package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"html/template"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

//go:embed page.html
var pageHTML string

var pageTemplate = template.Must(template.New("page").Parse(pageHTML))

// gate is what the page reads of tools/benchgate/gate.json.
type gate struct {
	Enforce    bool    `json:"enforce"`
	Ratio      float64 `json:"ratio"`
	Benchmarks map[string]struct {
		Ratio float64 `json:"ratio"`
	} `json:"benchmarks"`
}

func readGate(path string) (gate, error) {
	var g gate
	data, err := os.ReadFile(path)
	if err != nil {
		return g, err
	}
	if err := json.Unmarshal(data, &g); err != nil {
		return g, fmt.Errorf("%s: %w", path, err)
	}
	if !(g.Ratio > 0) {
		return g, fmt.Errorf("%s: ratio %v", path, g.Ratio)
	}
	return g, nil
}

// line is a benchmark's gate ratio, and whether it is gated at all.
func (g gate) line(op string) (float64, bool) {
	b, ok := g.Benchmarks[op]
	if !ok {
		return 0, false
	}
	if b.Ratio > 0 {
		return b.Ratio, true
	}
	return g.Ratio, true
}

// A chart's size in SVG units, and the plot's edges inside it.
const (
	chartW, chartH                           = 360, 200
	plotLeft, plotRight, plotTop, plotBottom = 44, chartW - 14, 12, chartH - 26
)

type pageData struct {
	Repo        string
	Nights      int // the nights drawn
	First, Last string
	Place       string
	Location    string
	Compute     string
	Elsewhere   []placeCount // nights that ran somewhere else, and so aren't drawn
	Latest      *latestView
	Charts      []chartView
	Points      [][]point // each chart's nights, for the hover
	W, H        int
	Left, Right int
	Top, Bottom int
}

type placeCount struct {
	Place  string
	Nights int
}

type latestView struct {
	Run         int64
	Date        string
	Commit      string
	CommitShort string
	Base        string
	Enforce     bool
	Rows        []latestRow
}

type latestRow struct {
	Op, Build, Base, Ratio, Line string
	Status                       string // within, over, recorded, nobase
}

type chartView struct {
	Op        string
	Gated     bool
	YTicks    []tick
	XTicks    []tick
	BuildPath string
	BasePath  string
	Last      point // the newest night, marked
	Rows      []point
}

type tick struct {
	At     string // its place on the axis, in SVG units
	Label  string
	Anchor string
}

// point is one night of one benchmark: where it is drawn, and what the hover and the table say of it.
type point struct {
	X       float64 `json:"x"`
	Y       float64 `json:"y"`            // this build's median
	BaseY   float64 `json:"by,omitempty"` // the base binary's; 0: none
	Date    string  `json:"d"`
	Build   string  `json:"b"`
	Base    string  `json:"a,omitempty"`
	Ratio   string  `json:"r,omitempty"`
	Commit  string  `json:"-"`
	Short   string  `json:"c"`
	BaseTag string  `json:"n,omitempty"`
}

// render draws the page from the nights that ran in the same place as the newest one.
func render(nights []Night, g gate, repo string) ([]byte, error) {
	d := pageData{
		Repo: repo, W: chartW, H: chartH, Left: plotLeft, Right: plotRight, Top: plotTop, Bottom: plotBottom,
	}
	if len(nights) > 0 {
		newest := nights[len(nights)-1]
		var drawn []Night
		elsewhere := map[string]int{}
		for _, n := range nights {
			if n.place() == newest.place() {
				drawn = append(drawn, n)
			} else {
				elsewhere[n.place()]++
			}
		}
		for p, c := range elsewhere {
			d.Elsewhere = append(d.Elsewhere, placeCount{p, c})
		}
		sort.Slice(d.Elsewhere, func(i, j int) bool { return d.Elsewhere[i].Place < d.Elsewhere[j].Place })
		d.Nights = len(drawn)
		d.First, d.Last = day(drawn[0].time()), day(newest.time())
		d.Place, d.Location, d.Compute = newest.place(), newest.Location, newest.Compute
		d.Latest = latest(newest, g)
		d.Charts = charts(drawn, g)
		for _, c := range d.Charts {
			rows := append([]point(nil), c.Rows...)
			sort.SliceStable(rows, func(i, j int) bool { return rows[i].X < rows[j].X })
			d.Points = append(d.Points, rows)
		}
	}
	var b bytes.Buffer
	if err := pageTemplate.Execute(&b, d); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

func latest(n Night, g gate) *latestView {
	v := &latestView{
		Run: n.Run, Date: day(n.time()), Commit: n.Commit, CommitShort: short(n.Commit), Base: n.Base,
		Enforce: g.Enforce,
	}
	for _, b := range n.Benchmarks {
		r := latestRow{Op: b.Op, Build: seconds(b.Median), Status: "recorded"}
		line, gated := g.line(b.Op)
		if gated {
			r.Line = ratio(line)
			r.Status = "within"
		}
		if b.BaseMedian > 0 {
			r.Base = seconds(b.BaseMedian)
			r.Ratio = ratio(b.Median / b.BaseMedian)
			if gated && b.Median > line*b.BaseMedian {
				r.Status = "over"
			}
		} else if gated {
			r.Status = "nobase"
		}
		v.Rows = append(v.Rows, r)
	}
	return v
}

// charts makes one chart a benchmark, in the newest night's order, then any it lacks by name; every chart shares
// one time axis, and each has its own seconds axis from zero.
func charts(nights []Night, g gate) []chartView {
	var ops []string
	seen := map[string]bool{}
	for _, b := range nights[len(nights)-1].Benchmarks {
		ops = append(ops, b.Op)
		seen[b.Op] = true
	}
	var rest []string
	for _, n := range nights {
		for _, b := range n.Benchmarks {
			if !seen[b.Op] {
				rest = append(rest, b.Op)
				seen[b.Op] = true
			}
		}
	}
	sort.Strings(rest)
	ops = append(ops, rest...)

	from, to := nights[0].time(), nights[len(nights)-1].time()
	x := func(t time.Time) float64 {
		if !to.After(from) {
			return (plotLeft + plotRight) / 2
		}
		return round1(plotLeft + float64(t.Sub(from))/float64(to.Sub(from))*(plotRight-plotLeft))
	}
	xTicks := []tick{{At: num(x(from)), Label: shortDay(from, to), Anchor: "start"}}
	if to.After(from) {
		xTicks = append(xTicks, tick{At: num(x(to)), Label: shortDay(to, from), Anchor: "end"})
	}

	var out []chartView
	for _, op := range ops {
		c := chartView{Op: op, XTicks: xTicks}
		_, c.Gated = g.line(op)
		top := 0.0
		type timed struct {
			n Night
			b Timing
		}
		var ts []timed
		for _, n := range nights {
			for _, b := range n.Benchmarks {
				if b.Op == op {
					ts = append(ts, timed{n, b})
					top = math.Max(top, math.Max(b.Median, b.BaseMedian))
				}
			}
		}
		step, decimals := niceStep(top)
		top = math.Ceil(top/step-1e-9) * step
		y := func(s float64) float64 { return round1(plotBottom - s/top*(plotBottom-plotTop)) }
		for v := 0.0; v <= top+step/2; v += step {
			c.YTicks = append(c.YTicks, tick{At: num(y(v)), Label: strconv.FormatFloat(v, 'f', decimals, 64)})
		}
		var build, base strings.Builder
		for _, t := range ts {
			p := point{
				X: x(t.n.time()), Y: y(t.b.Median), Date: day(t.n.time()), Build: seconds(t.b.Median),
				Commit: t.n.Commit, Short: short(t.n.Commit), BaseTag: t.n.Base,
			}
			segment(&build, p.X, p.Y)
			if t.b.BaseMedian > 0 {
				p.BaseY = y(t.b.BaseMedian)
				p.Base = seconds(t.b.BaseMedian)
				p.Ratio = ratio(t.b.Median / t.b.BaseMedian)
				segment(&base, p.X, p.BaseY)
			}
			c.Rows = append(c.Rows, p)
		}
		c.BuildPath, c.BasePath = build.String(), base.String()
		c.Last = c.Rows[len(c.Rows)-1]
		// The table reads newest first.
		for i, j := 0, len(c.Rows)-1; i < j; i, j = i+1, j-1 {
			c.Rows[i], c.Rows[j] = c.Rows[j], c.Rows[i]
		}
		out = append(out, c)
	}
	return out
}

func segment(b *strings.Builder, x, y float64) {
	if b.Len() == 0 {
		b.WriteString("M")
	} else {
		b.WriteString(" L")
	}
	b.WriteString(num(x) + " " + num(y))
}

// niceStep is the gap between a seconds axis's ticks, 1, 2 or 5 times a power of ten, giving at most four above
// zero up to top, and the decimals its labels need.
func niceStep(top float64) (float64, int) {
	raw := top / 3
	pow := math.Pow(10, math.Floor(math.Log10(raw)))
	step := 10 * pow
	for _, f := range []float64{1, 2, 5} {
		if f*pow >= raw*(1-1e-9) {
			step = f * pow
			break
		}
	}
	decimals := 0
	if step < 1 {
		decimals = int(math.Ceil(-math.Log10(step) - 1e-9))
	}
	return step, decimals
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }

func num(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// seconds prints a median to three significant figures or so: 0.76 s, 12.3 s, 104 s.
func seconds(s float64) string {
	switch {
	case s < 10:
		return strconv.FormatFloat(s, 'f', 2, 64) + " s"
	case s < 100:
		return strconv.FormatFloat(s, 'f', 1, 64) + " s"
	default:
		return strconv.FormatFloat(s, 'f', 0, 64) + " s"
	}
}

func ratio(r float64) string { return strconv.FormatFloat(r, 'f', 2, 64) }

func short(commit string) string {
	if len(commit) > 7 {
		return commit[:7]
	}
	return commit
}

func day(t time.Time) string { return t.UTC().Format("2 Jan 2006") }

// shortDay is an axis label: the day and month, with the year only when the axis's other end is in another year.
func shortDay(t, other time.Time) string {
	if t.UTC().Year() != other.UTC().Year() {
		return t.UTC().Format("2 Jan 2006")
	}
	return t.UTC().Format("2 Jan")
}
