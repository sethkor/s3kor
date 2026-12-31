package main

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

const testGate = `{"enforce": false, "ratio": 1.25, "benchmarks": {"up": {}, "down": {"ratio": 1.1}}}`

// resultsFile writes a benchmarks.json as tools/benchgate does, and returns an -add value for it.
func resultsFile(t *testing.T, dir, run, date, where, benchmarks string) string {
	t.Helper()
	path := filepath.Join(dir, run+".json")
	body := `{"schema": 2, "commit": "0123456789abcdef", "run": "r` + run + `-1-b", "context": {"base": "v1.0.0 (abc1234)",
		"where": "` + where + `", "project": "s3kor-bench-medium", "location": "ap-southeast-2", "build": "x:1"},
		"benchmarks": ` + benchmarks + `}`
	write(t, path, body)
	return run + "," + date + "," + path
}

func write(t *testing.T, path, body string) string {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// read returns a file's text, with a Windows checkout's line ends (page.html's, embedded) as everywhere else.
func read(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return strings.ReplaceAll(string(data), "\r\n", "\n")
}

const (
	threeOps = `[{"op": "up", "median_seconds": 1.2, "base_median_seconds": 1.0},
		{"op": "down", "median_seconds": 2.3, "base_median_seconds": 2.0},
		{"op": "big", "median_seconds": 60, "base_median_seconds": 40}]`
	oneOp = `[{"op": "up", "median_seconds": 1.3}]`
)

// The history only grows: a second run adds its nights to the first's, a night given again replaces its line, and
// the lines come out oldest first whatever order they were given in.
func TestRunAddsToHistory(t *testing.T) {
	dir := t.TempDir()
	gate := write(t, filepath.Join(dir, "gate.json"), testGate)
	out1, out2 := filepath.Join(dir, "out1"), filepath.Join(dir, "out2")

	add := []string{
		resultsFile(t, dir, "20", "2026-12-02T20:00:00Z", "codebuild", threeOps),
		resultsFile(t, dir, "10", "2026-12-01T20:00:00Z", "codebuild", oneOp),
	}
	if err := run(inputs{add: add}, gate, "o/r", out1); err != nil {
		t.Fatal(err)
	}
	first, err := readHistory[Night](filepath.Join(out1, "history.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 2 || first[0].Run != 10 || first[1].Run != 20 {
		t.Fatalf("first history: %+v", first)
	}
	if n := first[1]; n.Base != "v1.0.0 (abc1234)" || n.place() != "codebuild s3kor-bench-medium" ||
		len(n.Benchmarks) != 3 || n.Benchmarks[1].BaseMedian != 2.0 {
		t.Errorf("night 20: %+v", n)
	}
	if strings.Contains(read(t, filepath.Join(out1, "history.jsonl")), "x:1") {
		t.Error("the history keeps the build's ID")
	}

	add = []string{
		resultsFile(t, dir, "30", "2026-12-03T20:00:00Z", "codebuild", threeOps),
		resultsFile(t, dir, "10", "2026-12-01T20:00:00Z", "codebuild", `[{"op": "up", "median_seconds": 9}]`),
	}
	if err := run(inputs{history: filepath.Join(out1, "history.jsonl"), add: add}, gate, "o/r", out2); err != nil {
		t.Fatal(err)
	}
	second, err := readHistory[Night](filepath.Join(out2, "history.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 3 || second[0].Run != 10 || second[2].Run != 30 || second[0].Benchmarks[0].Median != 9 {
		t.Fatalf("second history: %+v", second)
	}

	// With nothing to add, the history comes out byte for byte the same: bench-trend.yml deploys only on a change.
	out3 := filepath.Join(dir, "out3")
	if err := run(inputs{history: filepath.Join(out2, "history.jsonl")}, gate, "o/r", out3); err != nil {
		t.Fatal(err)
	}
	if read(t, filepath.Join(out3, "history.jsonl")) != read(t, filepath.Join(out2, "history.jsonl")) {
		t.Error("the history changed with nothing added")
	}
}

// A history or a run it can't read stops it before anything is written.
func TestRunRefusesWhatItCannotRead(t *testing.T) {
	dir := t.TempDir()
	gate := write(t, filepath.Join(dir, "gate.json"), testGate)
	good := `{"schema":1,"run":10,"date":"2026-12-01T20:00:00Z","commit":"c","benchmarks":[{"op":"up","median_seconds":1}]}`
	twice := `[{"op":"up","median_seconds":1},{"op":"up","median_seconds":2}]`
	for name, tc := range map[string]struct{ history, add string }{
		"not JSON":             {history: good + "\n<html>404</html>\n"},
		"two nights on a line": {history: good + good + "\n"},
		"more after a night":   {history: good + " x\n"},
		"another schema":       {history: strings.Replace(good, `"schema":1`, `"schema":9`, 1)},
		"an unknown field":     {history: strings.Replace(good, `"run":10`, `"run":10,"extra":1`, 1)},
		"no date":              {history: strings.Replace(good, `2026-12-01T20:00:00Z`, ``, 1)},
		"no benchmarks":        {history: strings.Replace(good, `{"op":"up","median_seconds":1}`, ``, 1)},
		"a median of zero":     {history: strings.Replace(good, `"median_seconds":1`, `"median_seconds":0`, 1)},
		"a benchmark twice":    {add: resultsFile(t, dir, "20", "2026-12-02T20:00:00Z", "github", twice)},
		"a run's date":         {add: resultsFile(t, dir, "21", "yesterday", "github", oneOp)},
		"a run's ID":           {add: "x,2026-12-02T20:00:00Z,nowhere.json"},
		"a run's file":         {add: "22,2026-12-02T20:00:00Z," + filepath.Join(dir, "nowhere.json")},
		"an -add of 2 parts":   {add: "22,2026-12-02T20:00:00Z"},
	} {
		t.Run(name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "out")
			history := write(t, filepath.Join(t.TempDir(), "history.jsonl"), good+"\n")
			if tc.history != "" {
				write(t, history, tc.history)
			}
			var add []string
			if tc.add != "" {
				add = []string{tc.add}
			}
			if err := run(inputs{history: history, add: add}, gate, "o/r", out); err == nil {
				t.Error("no error")
			}
			if _, err := os.Stat(out); !os.IsNotExist(err) {
				t.Errorf("it wrote %s all the same (%v)", out, err)
			}
		})
	}
	if err := run(inputs{history: filepath.Join(dir, "missing.jsonl")}, gate, "o/r", filepath.Join(dir, "out")); err == nil {
		t.Error("a -history that doesn't exist: no error")
	}
}

// The page draws the nights from the newest night's place, counts the others, and marks the newest night's
// benchmarks against the gate.
func TestPage(t *testing.T) {
	dir := t.TempDir()
	gate := write(t, filepath.Join(dir, "gate.json"), testGate)
	out := filepath.Join(dir, "out")
	add := []string{
		resultsFile(t, dir, "5", "2026-11-30T20:00:00Z", "github", `[{"op": "up", "median_seconds": 777}]`),
		resultsFile(t, dir, "10", "2026-12-01T20:00:00Z", "codebuild", `[{"op": "old <b>", "median_seconds": 4}]`),
		resultsFile(t, dir, "20", "2027-01-02T20:00:00Z", "codebuild", threeOps),
	}
	if err := run(inputs{add: add}, gate, "o/r", out); err != nil {
		t.Fatal(err)
	}
	page := read(t, filepath.Join(out, "index.html"))
	for _, want := range []string{
		"from\n1 Dec 2026 to 2 Jan 2027: 2 nights",
		"<code>codebuild s3kor-bench-medium</code> in ap-southeast-2",
		"1 on <code>github</code>",
		`href="https://github.com/o/r/actions/runs/20"`,
		`href="https://github.com/o/r/commit/0123456789abcdef"><code>0123456</code>`,
		// up: 1.2 against 1.0 is within the default 1.25; down: 2.3 against 2.0 is over its own 1.1.
		`<td class="n">1.20 s</td><td class="n">1.00 s</td><td class="n">1.20</td><td class="n">1.25</td>` + "\n" +
			`<td class="within">`,
		`<td class="n">2.30 s</td><td class="n">2.00 s</td><td class="n">1.15</td><td class="n">1.10</td>` + "\n" +
			`<td class="over">`,
		`<td class="n">60.0 s</td><td class="n">40.0 s</td><td class="n">1.50</td><td class="n"></td>` + "\n" +
			`<td><span class="mark">–</span>recorded only`,
		"<figcaption>big <span>(not gated)</span></figcaption>",
		"<figcaption>old &lt;b&gt; <span>",
		`>1 Dec 2026</text>`, // the axis names the year when its ends are in different years
		`>2 Jan 2027</text>`,
		// big's axis runs to 60 in steps of 20, and 60 s sits at its top, at the plot's right edge.
		`<circle class="dot build" cx="346" cy="12" r="4"/>`,
		`>60</text>`,
	} {
		if !strings.Contains(page, want) {
			t.Errorf("the page lacks %q", want)
		}
	}
	for _, not := range []string{"777", "old <b>"} {
		if strings.Contains(page, not) {
			t.Errorf("the page has %q", not)
		}
	}
	if got := strings.Count(page, "<figure "); got != 4 {
		t.Errorf("%d charts: want 4 (up, down, big, then old)", got)
	}

	// An empty history still makes a page.
	empty := filepath.Join(dir, "empty")
	if err := run(inputs{}, gate, "o/r", empty); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(read(t, filepath.Join(empty, "index.html")), "No nightly run") {
		t.Error("the empty page doesn't say so")
	}
}

// The by-hand runs have a history of their own: the page shows the newest result of each benchmark the nights don't
// time, and none of it reaches the nights' history or charts.
func TestOnDemand(t *testing.T) {
	dir := t.TempDir()
	gate := write(t, filepath.Join(dir, "gate.json"), testGate)
	night := func(run, date, ops string) string { return resultsFile(t, dir, run, date, "codebuild", ops) }
	nights := []string{
		night("10", "2026-12-01T20:00:00Z",
			`[{"op": "up", "median_seconds": 1}, {"op": "dropped", "median_seconds": 1}]`),
		night("20", "2026-12-05T20:00:00Z",
			`[{"op": "up", "median_seconds": 1}, {"op": "promoted", "median_seconds": 1}]`),
	}
	out1, out2 := filepath.Join(dir, "out1"), filepath.Join(dir, "out2")
	in := inputs{add: nights, addOnDemand: []string{
		night("11", "2026-12-02T01:00:00Z", `[{"op": "up", "median_seconds": 555}, {"op": "dropped", "median_seconds": 555},
			{"op": "promoted", "median_seconds": 555}, {"op": "two", "median_seconds": 555},
			{"op": "mv", "median_seconds": 3, "base_median_seconds": 4}]`),
		"12,2026-12-02T02:00:00Z," + filepath.Join(dir, "nowhere.json"), // skipped
	}}
	if err := run(in, gate, "o/r", out1); err != nil {
		t.Fatal(err)
	}
	// The next run reads the history back, and a newer result replaces only its own benchmark's row.
	in = inputs{
		history: filepath.Join(out1, "history.jsonl"), onDemand: filepath.Join(out1, "ondemand.jsonl"),
		addOnDemand: []string{night("21", "2026-12-06T01:00:00Z", `[{"op": "two", "median_seconds": 6}]`)},
	}
	if err := run(in, gate, "o/r", out2); err != nil {
		t.Fatal(err)
	}
	runs, err := readHistory[Night](filepath.Join(out2, "ondemand.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 2 || runs[0].Run != 11 || runs[1].Run != 21 {
		t.Errorf("the by-hand history: %+v", runs)
	}
	if read(t, filepath.Join(out1, "history.jsonl")) != read(t, filepath.Join(out2, "history.jsonl")) {
		t.Error("adding a by-hand run changed the nights")
	}

	page := read(t, filepath.Join(out2, "index.html"))
	row := func(op, build, base, ratio, date, run string) string {
		return `<tr><td><code>` + op + `</code></td><td class="n">` + build + `</td><td class="n">` + base +
			`</td><td class="n">` + ratio + `</td><td>` + date + `</td><td><a href="https://github.com/o/r/actions/runs/` +
			run + `">` + run + `</a></td><td><a href="https://github.com/o/r/commit/0123456789abcdef"><code>0123456` +
			`</code></a></td><td>v1.0.0 (abc1234)</td><td><code>codebuild s3kor-bench-medium</code></td></tr>` + "\n"
	}
	want := row("mv", "3.00 s", "4.00 s", "0.75", "2 Dec 2026", "11") + row("two", "6.00 s", "", "", "6 Dec 2026", "21") +
		"</tbody>"
	if !strings.Contains(page, want) {
		t.Errorf("the page lacks\n%s", want)
	}
	if strings.Contains(page, "555") {
		t.Error("the page has a result a newer one replaced, or a nightly benchmark's from a by-hand run")
	}
	if got := strings.Count(page, "<figure "); got != 3 {
		t.Errorf("%d charts: want 3 (up, promoted, dropped)", got)
	}

	// With no on-demand result there is no table.
	out3 := filepath.Join(dir, "out3")
	if err := run(inputs{add: nights}, gate, "o/r", out3); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(read(t, filepath.Join(out3, "index.html")), "On demand") {
		t.Error("an On demand table with nothing in it")
	}
	// A damaged history stops it, as the nights' does.
	bad := write(t, filepath.Join(dir, "bad.jsonl"), "<html>\n")
	if err := run(inputs{onDemand: bad}, gate, "o/r", filepath.Join(dir, "out4")); err == nil {
		t.Error("a damaged by-hand history: no error")
	}
}

// Skipping a run is a warning only while the run is new: nothing records it, so every update skips it again.
func TestSkippedWarnsWhileNew(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	for spec, warns := range map[string]bool{
		"1,2026-12-10T06:00:00Z,f": true,
		"1,2026-12-08T12:00:00Z,f": true,
		"1,2026-12-08T11:59:59Z,f": false,
		"1,yesterday,f":            true,
		"1":                        true,
	} {
		if got := strings.HasPrefix(skipped(spec, os.ErrNotExist, now), "::warning::"); got != warns {
			t.Errorf("%s: a warning: %v, want %v", spec, got, warns)
		}
	}
}

// weekFiles writes a listing.json and a context.json as bench-listing.yml keeps them, and returns an -add-listing
// value for them.
func weekFiles(t *testing.T, dir, run, date, where, layouts string) string {
	t.Helper()
	l := write(t, filepath.Join(dir, run+"-listing.json"),
		`{"schema": 1, "runs": 3, "baseline": false, "layouts": `+layouts+`}`)
	c := write(t, filepath.Join(dir, run+"-context.json"), `{"where": "`+where+`", "project": "s3kor-bench-medium",
		"location": "ap-southeast-2", "build": "x:1", "ref": "fedcba987654", "base": "4b6b14242481"}`)
	return run + "," + date + ",fedcba9876543210," + l + "," + c
}

const twoLayouts = `[{"layout": "listing/big/", "keys": 100000, "faster": 0.5, "ls_ref": 6.77, "du_ref": 0.9,
	"du_base": 0.75, "du_marks": ["slower"], "compare_ref": 1.29, "compare_base": 1.27, "compare_marks": []},
	{"layout": "listing/flat", "keys": 20000, "faster": 0.7, "ls_ref": 1.18, "du_ref": 0.58, "du_base": 0.56,
	"du_marks": [], "compare_ref": 0.61, "compare_base": 0.65, "compare_marks": []}]`

// The listing weeks have a history of their own, beside the nights', and a section of the page.
func TestListing(t *testing.T) {
	dir := t.TempDir()
	gate := write(t, filepath.Join(dir, "gate.json"), testGate)
	out1, out2 := filepath.Join(dir, "out1"), filepath.Join(dir, "out2")
	in := inputs{
		add: []string{resultsFile(t, dir, "10", "2026-12-01T20:00:00Z", "codebuild", oneOp)},
		addListing: []string{
			weekFiles(t, dir, "11", "2026-11-29T20:00:00Z", "github", twoLayouts),
			weekFiles(t, dir, "12", "2026-12-06T20:00:00Z", "codebuild", twoLayouts),
		},
	}
	if err := run(in, gate, "o/r", out1); err != nil {
		t.Fatal(err)
	}
	// The next run reads both back and adds a week.
	in = inputs{
		history: filepath.Join(out1, "history.jsonl"), listing: filepath.Join(out1, "listing.jsonl"),
		addListing: []string{weekFiles(t, dir, "13", "2026-12-13T20:00:00Z", "codebuild", twoLayouts)},
	}
	if err := run(in, gate, "o/r", out2); err != nil {
		t.Fatal(err)
	}
	weeks, err := readHistory[Week](filepath.Join(out2, "listing.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(weeks) != 3 || weeks[0].Run != 11 || weeks[2].Run != 13 {
		t.Fatalf("the listing history: %+v", weeks)
	}
	if w := weeks[2]; w.Commit != "fedcba9876543210" || w.Base != "4b6b14242481" ||
		w.place() != "codebuild s3kor-bench-medium" || len(w.Layouts) != 2 ||
		w.Layouts[0] != (Layout{"listing/big/", 100000, 6.77, 0.9, 0.75, 1.29, 1.27}) {
		t.Errorf("week 13: %+v", w)
	}
	if read(t, filepath.Join(out1, "history.jsonl")) != read(t, filepath.Join(out2, "history.jsonl")) {
		t.Error("adding a week changed the nights")
	}

	page := read(t, filepath.Join(out2, "index.html"))
	for _, want := range []string{
		"from\n6 Dec 2026 to 13 Dec 2026: 2 weeks",
		"1 on <code>github</code>",
		`href="https://github.com/o/r/actions/runs/13"`,
		"<figcaption>listing/big/ <span>(100000 keys)</span></figcaption>",
		`<tr><td>13 Dec 2026</td><td class="n">6.77 s</td><td class="n">0.90 s</td><td class="n">0.75 s</td>` +
			`<td class="n">1.20</td><td class="n">1.29 s</td><td class="n">1.27 s</td>`,
		`<a href="https://github.com/o/r/commit/4b6b14242481"><code>4b6b142</code></a>`,
		`<figure class="card" data-i="0">`,
		`<figure class="card" data-i="1" data-build="du on master"`,
		`<figure class="card" data-i="2" data-build="du on master"`,
	} {
		if !strings.Contains(page, want) {
			t.Errorf("the page lacks %q", want)
		}
	}

	// The hover finds a chart's points by its data-i: the one nightly chart's, then each layout's, oldest first.
	m := regexp.MustCompile(`points = (\[\[.*\]\]);`).FindStringSubmatch(page)
	if m == nil {
		t.Fatal("the page has no points")
	}
	var points [][]struct{ D, B string }
	if err := json.Unmarshal([]byte(m[1]), &points); err != nil {
		t.Fatal(err)
	}
	if len(points) != 3 || len(points[0]) != 1 || len(points[1]) != 2 || len(points[2]) != 2 {
		t.Fatalf("points: %+v", points)
	}
	if points[0][0].B != "1.30 s" || points[1][0].D != "6 Dec 2026" || points[1][1].D != "13 Dec 2026" ||
		points[1][1].B != "0.90 s" || points[2][1].B != "0.58 s" {
		t.Errorf("points: %+v", points)
	}

	good := read(t, filepath.Join(out1, "listing.jsonl"))
	baseline := weekFiles(t, dir, "14", "2026-12-20T20:00:00Z", "codebuild", twoLayouts)
	write(t, filepath.Join(dir, "14-listing.json"), `{"schema": 1, "baseline": true, "layouts": `+twoLayouts+`}`)
	for name, listing := range map[string]string{
		"a night in the listing history": filepath.Join(out1, "history.jsonl"),
		"two weeks on a line": write(t, filepath.Join(dir, "joined.jsonl"),
			strings.ReplaceAll(good, "\n", "")),
	} {
		out := filepath.Join(t.TempDir(), "out")
		if err := run(inputs{listing: listing}, gate, "o/r", out); err == nil {
			t.Errorf("%s: no error", name)
		}
		if _, err := os.Stat(out); !os.IsNotExist(err) {
			t.Errorf("%s: it wrote %s all the same (%v)", name, out, err)
		}
	}

	// A week it can't read is left out, and what else there is to add still goes in.
	const date = "2026-12-20T20:00:00Z"
	for name, week := range map[string]string{
		"a baseline run": baseline,
		"no layouts":     weekFiles(t, dir, "15", date, "codebuild", `[]`),
		"no du":          weekFiles(t, dir, "16", date, "codebuild", `[{"layout": "listing/big/", "ls_ref": 1}]`),
		"a layout twice": weekFiles(t, dir, "18", date, "codebuild",
			`[{"layout": "listing/big/", "du_ref": 1}, {"layout": "listing/big/", "du_ref": 1}]`),
		"no context": "17," + date + ",c," + filepath.Join(dir, "13-listing.json") + "," +
			filepath.Join(dir, "nowhere.json"),
		"an -add-listing of 3 parts": "17," + date + ",c",
	} {
		out := filepath.Join(t.TempDir(), "out")
		in := inputs{
			add:        []string{resultsFile(t, dir, "20", date, "codebuild", oneOp)},
			listing:    filepath.Join(out1, "listing.jsonl"),
			addListing: []string{week},
		}
		if err := run(in, gate, "o/r", out); err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if read(t, filepath.Join(out, "listing.jsonl")) != good {
			t.Errorf("%s: the listing history changed", name)
		}
		if !strings.Contains(read(t, filepath.Join(out, "history.jsonl")), `"run":20`) {
			t.Errorf("%s: the night wasn't added", name)
		}
	}
}

func TestNiceStep(t *testing.T) {
	for _, tc := range []struct {
		top, step float64
		decimals  int
	}{
		{0.126, 0.05, 2}, {0.6, 0.2, 1}, {0.95, 0.5, 1}, {1.09, 0.5, 1}, {6.77, 5, 0}, {60, 20, 0}, {72, 50, 0},
	} {
		step, decimals := niceStep(tc.top)
		if math.Abs(step-tc.step) > tc.step*1e-9 || decimals != tc.decimals {
			t.Errorf("niceStep(%v) = %v, %d: want %v, %d", tc.top, step, decimals, tc.step, tc.decimals)
		}
	}
}
