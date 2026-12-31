package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

var testCfg = Config{Ratio: 1.25, TrendRatio: 1.5, Enforce: true, Benchmarks: map[string]Gated{
	"big":   {},
	"small": {Ratio: 2},
}}

// line is op's line, timed at median on this build and at base on the base binary (0: no base binary).
func line(op string, median, base float64) Line {
	l := Line{Schema: lineSchema, Op: op, Seconds: []float64{median}, Median: median}
	if base > 0 {
		l.BaseSeconds, l.BaseMedian = []float64{base}, base
	}
	return l
}

// nightly is a trend run's benchmarks.json.
func nightly(lines ...Line) Doc { return Doc{Schema: docSchema, Benchmarks: lines} }

func TestCompare(t *testing.T) {
	for _, tc := range []struct {
		name          string
		run, confirm  []Line
		over, regress []string
	}{
		{name: "no base binary", run: []Line{line("big", 400, 0)}},
		{name: "same speed", run: []Line{line("big", 41, 40), line("small", 2.1, 2)}},
		{name: "under the ratio", run: []Line{line("big", 49, 40)}},
		{name: "over the ratio", run: []Line{line("big", 51, 40)}, over: []string{"big"}, regress: []string{"big"}},
		{name: "its own ratio", run: []Line{line("small", 3.9, 2)}},
		{name: "over its own ratio", run: []Line{line("small", 4.1, 2)}, over: []string{"small"},
			regress: []string{"small"}},
		{name: "not gated", run: []Line{line("listing", 100, 1)}},
		{name: "slow twice", run: []Line{line("big", 51, 40)}, confirm: []Line{line("big", 60, 40)},
			over: []string{"big"}, regress: []string{"big"}},
		{name: "slow once", run: []Line{line("big", 51, 40)}, confirm: []Line{line("big", 45, 40)},
			over: []string{"big"}},
		{name: "second look missed it", run: []Line{line("big", 51, 40), line("small", 9, 2)},
			confirm: []Line{line("small", 2, 2)}, over: []string{"big", "small"}, regress: []string{"big"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := Compare(testCfg, tc.run, tc.confirm, nil, nil)
			if got := res.Over(); !slices.Equal(got, tc.over) {
				t.Errorf("over %q, want %q", got, tc.over)
			}
			if !slices.Equal(res.Regressed, tc.regress) {
				t.Errorf("regressed %q, want %q", res.Regressed, tc.regress)
			}
		})
	}
}

// TestTrend: the trend is the median of the nightly runs' medians, and only warns.
func TestTrend(t *testing.T) {
	trend := []Doc{nightly(line("big", 30, 0)), nightly(line("big", 40, 0)), nightly(line("big", 100, 0))}
	res := Compare(testCfg, []Line{line("big", 61, 60), line("small", 2, 2)}, nil, trend, nil)
	if r := res.Rows[0]; r.Trend != 40 || !r.TrendSlower {
		t.Errorf("trend %v, slower %v; want 40, true", r.Trend, r.TrendSlower)
	}
	if !slices.Equal(res.TrendSlower, []string{"big"}) || len(res.Regressed) != 0 {
		t.Errorf("trend slower %q, regressed %q", res.TrendSlower, res.Regressed)
	}
	if v := Decide(res, true, ""); v != Pass {
		t.Errorf("the trend decided %v; it only warns", v)
	}
	md := Markdown(res, Pass, testCfg, "")
	for _, want := range []string{"last 3 nightly runs", "| 40.00 | slower than the trend |",
		"Slower than the trend (a warning only): `big`"} {
		if !strings.Contains(md, want) {
			t.Errorf("no %q in\n%s", want, md)
		}
	}
}

// TestThroughputColumn: MiB/s only for a benchmark of 32 MiB or more.
func TestThroughputColumn(t *testing.T) {
	small := Line{Schema: lineSchema, Op: "small", Seconds: []float64{1}, Median: 1, Bytes: 12 << 20, MiBs: 12}
	big := Line{Schema: lineSchema, Op: "big", Seconds: []float64{2}, Median: 2, Bytes: 128 << 20, MiBs: 64}
	md := Markdown(Compare(testCfg, []Line{small, big}, nil, nil, nil), Pass, testCfg, "")
	if !strings.Contains(md, "| `big` | 2.00 |  |  | 1 | 64.0 |") || !strings.Contains(md, "| `small` | 1.00 |  |  | 1 |  |") {
		t.Errorf("MiB/s column:\n%s", md)
	}
}

// TestPeakColumn: the peak memory, with the base's beside it where both were read, and blank where neither was.
func TestPeakColumn(t *testing.T) {
	both, one, none := line("both", 1, 1), line("one", 1, 0), line("none", 1, 1)
	both.PeakMiB, both.BasePeakMiB = 151.6, 90.2
	one.PeakMiB = 64
	md := Markdown(Compare(testCfg, []Line{both, one, none}, nil, nil, nil), Pass, testCfg, "")
	for op, want := range map[string]string{"both": "152 (90)", "one": "64", "none": ""} {
		found := false
		for row := range strings.Lines(md) {
			if cells := strings.Split(row, "|"); strings.HasPrefix(row, "| `"+op+"` ") {
				found = len(cells) > 7 && strings.TrimSpace(cells[7]) == want
			}
		}
		if !found {
			t.Errorf("%s: want the peak %q in\n%s", op, want, md)
		}
	}
}

func TestDecide(t *testing.T) {
	slow := Compare(testCfg, []Line{line("big", 100, 40), line("small", 2, 2)}, nil, nil, nil)
	fine := Compare(testCfg, []Line{line("big", 40, 40), line("small", 2, 2)}, nil, nil, nil)
	// The holes: a gated benchmark not timed, one not timed on the base binary, and what the workflow couldn't do.
	notTimed := Compare(testCfg, []Line{line("big", 40, 40)}, nil, nil, nil)
	noBase := Compare(testCfg, []Line{line("big", 40, 40), line("small", 2, 0)}, nil, nil, nil)
	gap := Compare(testCfg, []Line{line("big", 40, 0), line("small", 2, 0)}, nil, nil,
		[]string{"building the base binary, v1.1.0"})
	for _, tc := range []struct {
		name    string
		res     Result
		enforce bool
		accept  string
		want    Verdict
	}{
		{"nothing slower", fine, true, "", Pass},
		{"warn only", slow, false, "", Warn},
		{"blocked", slow, true, "", Block},
		{"blank reason", slow, true, "  ", Block},
		{"accepted", slow, true, "new checksum on every part", Accepted},
		{"not timed, warn only", notTimed, false, "", Warn},
		{"not timed, blocked", notTimed, true, "", Block},
		{"not timed, accepted", notTimed, true, "renamed", Accepted},
		{"not on the base, warn only", noBase, false, "", Warn},
		{"not on the base, blocked", noBase, true, "", Block},
		{"not on the base, accepted", noBase, true, "new benchmark", Accepted},
		{"a gap, warn only", gap, false, "", Warn},
		{"a gap, blocked", gap, true, "", Block},
		{"a gap, accepted", gap, true, "the base won't build", Accepted},
	} {
		if got := Decide(tc.res, tc.enforce, tc.accept); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
	// No base binary at all, and nothing the workflow couldn't do (no release tag yet): nothing to compare, no hole.
	if res := Compare(testCfg, []Line{line("big", 40, 0), line("small", 2, 0)}, nil, nil, nil); len(res.Holes()) != 0 {
		t.Errorf("holes %q with no base binary", res.Holes())
	}
}

func TestMarkdown(t *testing.T) {
	res := Compare(testCfg, []Line{line("big", 100, 40), line("listing", 1, 1)}, nil, nil, nil)
	res.Context = map[string]string{"where": "codebuild", "location": "ap-southeast-2", "base": "v1.0.0 `x`"}
	md := Markdown(res, Accepted, testCfg, "intended:\n## not a heading")
	for _, want := range []string{"| `big` | 100.00 | 40.00 | 2.50 |", "not gated", "base binary:** `big`",
		"Reason: `intended: ## not a heading`", "`where: codebuild; location: ap-southeast-2; base: v1.0.0 'x'`",
		"1.25× the base's"} {
		if !strings.Contains(md, want) {
			t.Errorf("no %q in\n%s", want, md)
		}
	}
	if md := Markdown(Compare(testCfg, []Line{line("big", 1, 0)}, nil, nil, nil), Pass, testCfg, ""); !strings.Contains(md, "No base binary") {
		t.Errorf("no note without a base binary:\n%s", md)
	}
}

func TestReadLines(t *testing.T) {
	good := `{"schema":2,"op":"big","seconds":[1,2,3],"median_seconds":2,"base_seconds":[1],"base_median_seconds":1}` + "\n"
	if lines, err := ReadLines(strings.NewReader(good)); err != nil || len(lines) != 1 || lines[0].BaseMedian != 1 {
		t.Fatalf("%v, %v", lines, err)
	}
	for _, bad := range []string{
		good + good, // twice
		`{"schema":1,"op":"big","seconds":[1],"median_seconds":1}`,
		`{"schema":2,"op":"big","seconds":[],"median_seconds":0}`,
		`{"schema":2,"seconds":[1],"median_seconds":1}`,
		`{"schema":2,"op":"big","seconds":[1],"median_seconds":1,"base_seconds":[1]}`,
		`{"schema":2,"op":"big","seconds":[1],"median_seconds":1,"extra":1}`,
		`not json`,
	} {
		if _, err := ReadLines(strings.NewReader(bad)); err == nil {
			t.Errorf("no error for %s", bad)
		}
	}
}

// TestGateJSON: the committed settings parse.
func TestGateJSON(t *testing.T) {
	f, err := os.Open("gate.json")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	cfg, err := ReadConfig(f)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Benchmarks) == 0 {
		t.Error("gate.json gates nothing")
	}
	for _, bad := range []string{`{"ratio":1,"trend_ratio":1.5}`, `{"ratio":1.25,"trend_ratio":0}`,
		`{"ratio":1.25,"trend_ratio":1.5,"benchmarks":{"a":{"ratio":0.9}}}`,
		`{"ratio":1.25,"trend_ratio":1.5,"benchmarks":{"a":{"floor_seconds":3}}}`} {
		if _, err := ReadConfig(strings.NewReader(bad)); err == nil {
			t.Errorf("no error for %s", bad)
		}
	}
}

func TestBundleRoundTrip(t *testing.T) {
	ctx := map[string]string{"where": "codebuild"}
	doc, err := Bundle([]Line{{Schema: lineSchema, Op: "big", Version: "v1.2.3", Seconds: []float64{1}, Median: 1}}, nil, ctx)
	if err != nil || doc.Version != "v1.2.3" {
		t.Fatalf("%+v, %v", doc, err)
	}
	name := t.TempDir() + "/benchmarks.json"
	if err = writeJSON(name, doc); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if got, err := ReadDoc(f); err != nil || len(got.Benchmarks) != 1 || place(got.Context) != "codebuild" {
		t.Fatalf("%+v, %v", got, err)
	}
	// A schema 1 file, from before the A/B, still reads for the trend.
	old := `{"schema":1,"version":"","commit":"","run":"r1","benchmarks":[{"schema":1,"op":"big","seconds":[40],"median_seconds":40}]}`
	if got, err := ReadDoc(strings.NewReader(old)); err != nil || place(got.Context) != "github" {
		t.Fatalf("%+v, %v", got, err)
	}
}

func TestMissing(t *testing.T) {
	res := Compare(testCfg, []Line{line("big", 40, 40)}, nil, nil, nil)
	if !slices.Equal(res.Missing, []string{"small"}) {
		t.Errorf("missing %q, want [small]", res.Missing)
	}
	if md := Markdown(res, Warn, testCfg, ""); !strings.Contains(md, "not timed in this run: `small`") {
		t.Errorf("no missing note in\n%s", md)
	}
}

func TestWarnKeepsReason(t *testing.T) {
	res := Compare(testCfg, []Line{line("big", 100, 40)}, nil, nil, nil)
	if md := Markdown(res, Warn, testCfg, "on purpose"); !strings.Contains(md, "Reason given: `on purpose`") {
		t.Errorf("no reason in\n%s", md)
	}
}

// TestRun: the command's exit codes and files, from a release's run to a nightly one.
func TestRun(t *testing.T) {
	dir := t.TempDir()
	write := func(name, s string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	cfg := func(enforce bool) string {
		e := "false"
		if enforce {
			e = "true"
		}
		return write("gate-"+e+".json", `{"enforce":`+e+`,"ratio":1.25,"trend_ratio":1.5,"benchmarks":{"big":{}}}`)
	}
	slow := write("slow.jsonl", `{"schema":2,"op":"big","seconds":[100],"median_seconds":100,"base_seconds":[40],"base_median_seconds":40}`+"\n")
	fast := write("fast.jsonl", `{"schema":2,"op":"big","seconds":[41],"median_seconds":41,"base_seconds":[40],"base_median_seconds":40}`+"\n")
	noBase := write("nobase.jsonl", `{"schema":2,"op":"big","seconds":[41],"median_seconds":41}`+"\n")
	other := write("other.jsonl", `{"schema":2,"op":"other","seconds":[1],"median_seconds":1,"base_seconds":[1],"base_median_seconds":1}`+"\n")
	empty := write("empty.jsonl", "")
	doc := write("doc.json", `{"schema":2,"version":"v1.0.0","benchmarks":[{"schema":2,"op":"big","seconds":[40],"median_seconds":40}]}`)
	codebuild := write("codebuild.json", `{"where":"codebuild"}`)
	gaps := write("gaps.txt", "building the base binary, v1.1.0\n")
	nowhere := filepath.Join(dir, "nowhere")
	over := filepath.Join(dir, "over.txt")
	out := filepath.Join(dir, "benchmarks.json")
	for _, tc := range []struct {
		name string
		args []string
		code int
		over string
		none bool   // no comparison: no -over or -out written
		say  string // in the output
	}{
		{"enforced release, slow", []string{"-config", cfg(true), "-run", slow, "-enforce"}, 3, "big\n", false, ""},
		{"enforced release, accepted", []string{"-config", cfg(true), "-run", slow, "-enforce",
			"-accept-slower", "intended"}, 0, "big\n", false, ""},
		{"enforced release, slow once", []string{"-config", cfg(true), "-run", slow, "-enforce",
			"-confirm", fast}, 0, "big\n", false, ""},
		{"not enforced yet", []string{"-config", cfg(false), "-run", slow, "-enforce"}, 0, "big\n", false, ""},
		{"not a release", []string{"-config", cfg(true), "-run", slow}, 0, "big\n", false, ""},
		{"fast", []string{"-config", cfg(true), "-run", fast, "-enforce"}, 0, "", false, ""},
		{"no base binary", []string{"-config", cfg(true), "-run", noBase, "-enforce"}, 0, "", false, "No base binary"},
		{"slower than the trend", []string{"-config", cfg(true), "-run", slow, "-trend", doc}, 0, "big\n", false,
			"slower than the trend"},
		{"a trend from elsewhere", []string{"-config", cfg(true), "-run", fast, "-trend", doc, "-context", codebuild},
			0, "", false, "Ran with `where: codebuild`"},
		{"an unreadable trend", []string{"-config", cfg(true), "-run", fast, "-trend", slow, "-enforce"}, 0, "", false,
			"a trend run, skipped"},
		{"an unreadable context", []string{"-config", cfg(true), "-run", fast, "-context", slow, "-enforce"}, 0, "",
			false, "the run's context"},
		// Holes: blocked under enforce, unless accepted; a warning otherwise.
		{"a gap, enforced", []string{"-config", cfg(true), "-run", noBase, "-gaps", gaps, "-enforce"}, 3, "", false, ""},
		{"a gap, accepted", []string{"-config", cfg(true), "-run", noBase, "-gaps", gaps, "-enforce",
			"-accept-slower", "v1.1.0 won't build"}, 0, "", false, ""},
		{"a gap, not enforced", []string{"-config", cfg(false), "-run", noBase, "-gaps", gaps, "-enforce"}, 0, "", false, ""},
		{"gated not timed, enforced", []string{"-config", cfg(true), "-run", other, "-enforce"}, 3, "", false, ""},
		{"gated not timed, not enforced", []string{"-config", cfg(false), "-run", other, "-enforce"}, 0, "", false, ""},
		{"unreadable second look, enforced", []string{"-config", cfg(true), "-run", fast, "-enforce",
			"-confirm", doc}, 3, "", false, ""},
		// Errors that leave nothing to compare: the same rule, with no table.
		{"no run file, enforced", []string{"-config", cfg(true), "-run", nowhere, "-enforce"}, 3, "", true, ""},
		{"no run file, accepted", []string{"-config", cfg(true), "-run", nowhere, "-enforce", "-accept-slower", "x"}, 0, "", true, ""},
		{"no run file, not enforced", []string{"-config", cfg(false), "-run", nowhere, "-enforce"}, 0, "", true, ""},
		{"no run file, not a release", []string{"-config", cfg(true), "-run", nowhere}, 0, "", true, ""},
		{"an empty run", []string{"-config", cfg(false), "-run", empty}, 0, "", true, ""},
		{"no config, a release", []string{"-config", nowhere, "-run", fast, "-enforce"}, 3, "", true, ""},
		{"no config, accepted", []string{"-config", nowhere, "-run", fast, "-enforce", "-accept-slower", "x"}, 0, "", true, ""},
		{"no config, not a release", []string{"-config", nowhere, "-run", fast}, 0, "", true, ""},
		{"no -run", []string{"-config", cfg(true)}, 1, "", true, ""},
		{"check a good file", []string{"-check", doc}, 0, "", true, ""},
		{"check a bad one", []string{"-check", slow}, 1, "", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_ = os.Remove(over)
			_ = os.Remove(out)
			args := append(slices.Clone(tc.args), "-over", over, "-out", out)
			var stdout bytes.Buffer
			code, err := run(args, &stdout)
			if code != tc.code {
				t.Fatalf("exit %d (%v), want %d\n%s", code, err, tc.code, stdout.String())
			}
			if !strings.Contains(stdout.String(), tc.say) {
				t.Errorf("no %q in\n%s", tc.say, stdout.String())
			}
			if code == 1 {
				if err == nil {
					t.Error("exit 1 with no error")
				}
				return
			}
			if tc.none {
				if _, err := os.Stat(out); err == nil {
					t.Error("-out written with nothing to compare")
				}
				return
			}
			got, err := os.ReadFile(over)
			if err != nil || string(got) != tc.over {
				t.Errorf("-over: %q (%v), want %q", got, err, tc.over)
			}
			if _, err := os.Stat(out); err != nil {
				t.Errorf("-out: %v", err)
			}
		})
	}
}
