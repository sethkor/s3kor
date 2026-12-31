package main

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
	if err := run("", add, gate, "o/r", out1); err != nil {
		t.Fatal(err)
	}
	first, err := readHistory(filepath.Join(out1, "history.jsonl"))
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
	if err := run(filepath.Join(out1, "history.jsonl"), add, gate, "o/r", out2); err != nil {
		t.Fatal(err)
	}
	second, err := readHistory(filepath.Join(out2, "history.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 3 || second[0].Run != 10 || second[2].Run != 30 || second[0].Benchmarks[0].Median != 9 {
		t.Fatalf("second history: %+v", second)
	}

	// With nothing to add, the history comes out byte for byte the same: bench-trend.yml deploys only on a change.
	out3 := filepath.Join(dir, "out3")
	if err := run(filepath.Join(out2, "history.jsonl"), nil, gate, "o/r", out3); err != nil {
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
			if err := run(history, add, gate, "o/r", out); err == nil {
				t.Error("no error")
			}
			if _, err := os.Stat(out); !os.IsNotExist(err) {
				t.Errorf("it wrote %s all the same (%v)", out, err)
			}
		})
	}
	if err := run(filepath.Join(dir, "missing.jsonl"), nil, gate, "o/r", filepath.Join(dir, "out")); err == nil {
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
	if err := run("", add, gate, "o/r", out); err != nil {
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
	if err := run("", nil, gate, "o/r", empty); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(read(t, filepath.Join(empty, "index.html")), "No nightly run") {
		t.Error("the empty page doesn't say so")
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
