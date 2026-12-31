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

// geo is a chart's size and its plot's edges, for the template.
type geo struct{ W, H, Left, Right, Top, Bottom int }

var plotGeo = geo{chartW, chartH, plotLeft, plotRight, plotTop, plotBottom}

type pageData struct {
	Repo        string
	Nights      int // the nights drawn
	First, Last string
	Place       string
	Location    string
	Compute     string
	Elsewhere   []placeCount // nights that ran somewhere else, and so aren't drawn
	Latest      *latestView
	OnDemand    []onDemandRow
	Charts      []chartView
	Listing     *listingView
	Points      [][]point // each chart's nights or weeks, the nightly charts' then the listing's, for the hover
	W           int
}

type placeCount struct {
	Place string
	Runs  int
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
	Index     int // its place in the page's Points
	Geo       geo
	Label     string // what the chart is, for a reader who can't see it
	Op        string
	Gated     bool
	YTicks    []tick
	XTicks    []tick
	BuildPath string
	BasePath  string
	Last      point // its newest night, marked
	Rows      []point
}

type tick struct {
	At     string // its place on the axis, in SVG units
	Label  string
	Anchor string
}

// point is one night of one benchmark: where it is drawn, and what the hover and the table say of it.
type point struct {
	Run     int64   `json:"-"`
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

// render draws the page: the nights that ran in the same place as the newest one, each on-demand benchmark's
// newest result from the by-hand runs, then the listing weeks that ran where the newest of those did.
func render(nights, byHand []Night, weeks []Week, g gate, repo string) ([]byte, error) {
	d := pageData{Repo: repo, W: chartW}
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
		d.Elsewhere = counts(elsewhere)
		d.Nights = len(drawn)
		d.First, d.Last = day(drawn[0].time()), day(newest.time())
		d.Place, d.Location, d.Compute = newest.place(), newest.Location, newest.Compute
		d.Latest = latest(newest, g)
		d.OnDemand = onDemand(byHand, nights)
		d.Charts = charts(drawn, g)
		for i := range d.Charts {
			c := &d.Charts[i]
			c.Label = c.Op + ": median seconds each night, this build and the base release. The table below has the numbers."
			d.add(c)
		}
	}
	if len(weeks) > 0 {
		d.Listing = listingOf(weeks)
		for i := range d.Listing.Charts {
			c := &d.Listing.Charts[i].Chart
			c.Label = c.Op + ": du's median seconds each week, on master and on the release. The table below has the numbers."
			d.add(c)
		}
	}
	var b bytes.Buffer
	if err := pageTemplate.Execute(&b, d); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// add gives a chart its place in the page's Points, oldest first for the hover.
func (d *pageData) add(c *chartView) {
	c.Index = len(d.Points)
	rows := append([]point(nil), c.Rows...)
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].X < rows[j].X })
	d.Points = append(d.Points, rows)
}

func counts(by map[string]int) []placeCount {
	var out []placeCount
	for p, c := range by {
		out = append(out, placeCount{p, c})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Place < out[j].Place })
	return out
}

type listingView struct {
	Weeks       int // the weeks drawn
	First, Last string
	Place       string
	Location    string
	Compute     string
	Elsewhere   []placeCount
	Run         int64 // the newest week's
	Charts      []listChart
}

// listChart is one layout's chart, du on master against the release's, and its table, which has ls and compare too.
type listChart struct {
	Chart chartView
	Keys  int
	Rows  []listRow // newest first
}

type listRow struct {
	Date, Ls, Du, DuBase, Ratio, Compare, CompareBase string
	Commit, Short, BaseCommit, Base                   string
}

// listingOf makes the listing section from the weeks that ran in the same place as the newest one: each layout is
// drawn as a benchmark is, du on master as this build and du on the release as the base.
func listingOf(weeks []Week) *listingView {
	newest := weeks[len(weeks)-1]
	v := &listingView{
		Place: newest.place(), Location: newest.Location, Compute: newest.Compute, Run: newest.Run,
		Last: day(newest.time()),
	}
	var drawn []Night
	byRun := map[int64]map[string]Layout{}
	bases := map[int64]string{}
	elsewhere := map[string]int{}
	for _, w := range weeks {
		if w.place() != newest.place() {
			elsewhere[w.place()]++
			continue
		}
		n := Night{Run: w.Run, Date: w.Date, Commit: w.Commit, Base: short(w.Base)}
		byRun[w.Run] = map[string]Layout{}
		bases[w.Run] = w.Base
		for _, l := range w.Layouts {
			n.Benchmarks = append(n.Benchmarks, Timing{Op: l.Layout, Median: l.Du, BaseMedian: l.DuBase})
			byRun[w.Run][l.Layout] = l
		}
		drawn = append(drawn, n)
	}
	v.Elsewhere = counts(elsewhere)
	v.Weeks = len(drawn)
	v.First = day(drawn[0].time())
	for _, c := range charts(drawn, gate{}) {
		lc := listChart{Chart: c}
		for i, p := range c.Rows {
			l := byRun[p.Run][c.Op]
			if i == 0 {
				lc.Keys = l.Keys
			}
			lc.Rows = append(lc.Rows, listRow{
				Date: p.Date, Ls: orNone(l.Ls), Du: p.Build, DuBase: p.Base, Ratio: p.Ratio, Compare: orNone(l.Compare),
				CompareBase: orNone(l.CompareBase), Commit: p.Commit, Short: p.Short,
				BaseCommit: bases[p.Run], Base: p.BaseTag,
			})
		}
		v.Charts = append(v.Charts, lc)
	}
	return v
}

// orNone prints a median, or nothing for one that wasn't timed.
func orNone(s float64) string {
	if s > 0 {
		return seconds(s)
	}
	return ""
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
	if !to.After(from) {
		xTicks[0].Anchor = "middle"
	} else {
		xTicks = append(xTicks, tick{At: num(x(to)), Label: shortDay(to, from), Anchor: "end"})
	}

	var out []chartView
	for _, op := range ops {
		c := chartView{Geo: plotGeo, Op: op, XTicks: xTicks}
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
				Run: t.n.Run,
				X:   x(t.n.time()), Y: y(t.b.Median), Date: day(t.n.time()), Build: seconds(t.b.Median),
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
