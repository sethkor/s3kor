package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

var testCfg = Config{Ratio: 1.5, Enforce: true, Benchmarks: map[string]Floor{
	"big":   {FloorSeconds: 20},
	"small": {FloorSeconds: 3},
}}

func line(op string, median float64) Line {
	return Line{Schema: 1, Op: op, Seconds: []float64{median}, Median: median}
}

func base(lines ...Line) Doc { return Doc{Schema: 1, Version: "v1.0.0", Benchmarks: lines} }

// bases is base(lines...) as the only release compared with.
func bases(lines ...Line) []Doc { return []Doc{base(lines...)} }

func TestCompare(t *testing.T) {
	prev := bases(line("big", 40), line("small", 2), line("listing", 1))
	for _, tc := range []struct {
		name          string
		run, confirm  []Line
		base          []Doc
		over, regress []string
	}{
		{name: "no previous release", run: []Line{line("big", 400)}},
		{name: "same speed", run: []Line{line("big", 41), line("small", 2.1)}, base: prev},
		{name: "over the ratio, under the floor", run: []Line{line("small", 4.9)}, base: prev},
		{name: "over the floor, under the ratio", run: []Line{line("big", 59)}, base: prev},
		{name: "over both", run: []Line{line("big", 61)}, base: prev, over: []string{"big"}, regress: []string{"big"}},
		{name: "not gated", run: []Line{line("listing", 100)}, base: prev},
		{name: "new benchmark", run: []Line{line("small", 100), line("big", 40)},
			base: bases(line("big", 40))},
		{name: "slow twice", run: []Line{line("big", 61)}, confirm: []Line{line("big", 70)}, base: prev,
			over: []string{"big"}, regress: []string{"big"}},
		{name: "slow once", run: []Line{line("big", 61)}, confirm: []Line{line("big", 45)}, base: prev,
			over: []string{"big"}},
		{name: "second look missed it", run: []Line{line("big", 61), line("small", 9)},
			confirm: []Line{line("small", 2)}, base: prev, over: []string{"big", "small"}, regress: []string{"big"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := Compare(testCfg, tc.run, tc.confirm, tc.base, nil)
			if got := res.Over(); !slices.Equal(got, tc.over) {
				t.Errorf("over %q, want %q", got, tc.over)
			}
			if !slices.Equal(res.Regressed, tc.regress) {
				t.Errorf("regressed %q, want %q", res.Regressed, tc.regress)
			}
		})
	}
}

// TestBaseConfirm: the last release's second look, where it had one, is its line.
func TestBaseConfirm(t *testing.T) {
	last := base(line("big", 100))
	last.Confirm = []Line{line("big", 40)}
	if res := Compare(testCfg, []Line{line("big", 90)}, nil, []Doc{last}, nil); !slices.Equal(res.Regressed, []string{"big"}) {
		t.Errorf("against the second look's 40 s, 90 s regressed: got %q", res.Regressed)
	}
}

// TestRatchet: the line is each benchmark's fastest median over the releases compared with, a second look counted;
// a benchmark in none of them is a hole, one in any of them isn't.
func TestRatchet(t *testing.T) {
	v3 := Doc{Schema: 1, Version: "v3", Benchmarks: []Line{line("big", 59), line("small", 5)}}
	v2 := Doc{Schema: 1, Version: "v2", Benchmarks: []Line{line("big", 50)}}
	v1 := Doc{Schema: 1, Version: "v1", Benchmarks: []Line{line("big", 70)}, Confirm: []Line{line("big", 40)}}
	run := []Line{line("big", 61), line("small", 2)}
	// Against v3 alone, 61 s is under 59 × 1.5; against v1's second look (40 s), it is over both lines.
	if res := Compare(testCfg, run, nil, []Doc{v3}, nil); len(res.Regressed) != 0 {
		t.Errorf("against v3 alone: regressed %q", res.Regressed)
	}
	res := Compare(testCfg, run, nil, []Doc{v3, v2, v1}, nil)
	if !slices.Equal(res.Regressed, []string{"big"}) {
		t.Errorf("against v3, v2, v1: regressed %q, want [big]", res.Regressed)
	}
	if r := res.Rows[0]; r.Base != 40 || r.BaseVersion != "v1" {
		t.Errorf("big's line %v from %q, want 40 from v1", r.Base, r.BaseVersion)
	}
	if r := res.Rows[1]; r.Base != 5 || r.BaseVersion != "v3" {
		t.Errorf("small's line %v from %q, want 5 from v3", r.Base, r.BaseVersion)
	}
	if len(res.NoBase) != 0 {
		t.Errorf("no base for %q: each is in one of the releases", res.NoBase)
	}
	if res := Compare(testCfg, run, nil, []Doc{v2, v1}, nil); !slices.Equal(res.NoBase, []string{"small"}) {
		t.Errorf("no base %q, want [small]", res.NoBase)
	}
	// No release at all is the first baseline, not a hole.
	if res := Compare(testCfg, run, nil, nil, nil); len(res.Holes()) != 0 {
		t.Errorf("holes %q with no release", res.Holes())
	}
	md := Markdown(res, Warn, testCfg, "")
	for _, want := range []string{"fastest median of v3, v2, v1", "| 40.00 (v1) |"} {
		if !strings.Contains(md, want) {
			t.Errorf("no %q in\n%s", want, md)
		}
	}
}

// TestThroughputColumn: MiB/s only for a benchmark of 32 MiB or more.
func TestThroughputColumn(t *testing.T) {
	small := Line{Schema: 1, Op: "small", Seconds: []float64{1}, Median: 1, Bytes: 12 << 20, MiBs: 12}
	big := Line{Schema: 1, Op: "big", Seconds: []float64{2}, Median: 2, Bytes: 128 << 20, MiBs: 64}
	md := Markdown(Compare(testCfg, []Line{small, big}, nil, nil, nil), Pass, testCfg, "")
	if !strings.Contains(md, "| `big` | 2.00 | 1 | 64.0 |") || !strings.Contains(md, "| `small` | 1.00 | 1 |  |") {
		t.Errorf("MiB/s column:\n%s", md)
	}
}

func TestDecide(t *testing.T) {
	both := []Line{line("big", 100), line("small", 2)}
	slow := Compare(testCfg, both, nil, bases(line("big", 40), line("small", 2)), nil)
	fine := Compare(testCfg, []Line{line("big", 40), line("small", 2)}, nil, bases(line("big", 40), line("small", 2)), nil)
	// The holes: a gated benchmark not timed, one in no release compared with, and what the workflow couldn't fetch.
	notTimed := Compare(testCfg, []Line{line("big", 40)}, nil, bases(line("big", 40), line("small", 2)), nil)
	noBase := Compare(testCfg, []Line{line("big", 40), line("small", 2)}, nil, bases(line("big", 40)), nil)
	gap := Compare(testCfg, []Line{line("big", 40), line("small", 2)}, nil, nil, []string{"v1.1.0 has no benchmarks.json"})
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
		{"in no release, warn only", noBase, false, "", Warn},
		{"in no release, blocked", noBase, true, "", Block},
		{"in no release, accepted", noBase, true, "new benchmark", Accepted},
		{"a gap, warn only", gap, false, "", Warn},
		{"a gap, blocked", gap, true, "", Block},
		{"a gap, accepted", gap, true, "a bad asset", Accepted},
	} {
		if got := Decide(tc.res, tc.enforce, tc.accept); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestMarkdown(t *testing.T) {
	res := Compare(testCfg, []Line{line("big", 100), line("listing", 1)}, nil, bases(line("big", 40)), nil)
	md := Markdown(res, Accepted, testCfg, "intended:\n## not a heading")
	for _, want := range []string{"| `big` | 100.00 |", "+150%", "not gated", "last releases:** `big`",
		"Reason: `intended: ## not a heading`"} {
		if !strings.Contains(md, want) {
			t.Errorf("no %q in\n%s", want, md)
		}
	}
	if md := Markdown(Compare(testCfg, []Line{line("big", 1)}, nil, nil, nil), Pass, testCfg, ""); !strings.Contains(md, "baseline") {
		t.Errorf("no baseline note without a previous release:\n%s", md)
	}
}

func TestReadLines(t *testing.T) {
	good := `{"schema":1,"op":"big","seconds":[1,2,3],"median_seconds":2}` + "\n"
	if lines, err := ReadLines(strings.NewReader(good)); err != nil || len(lines) != 1 {
		t.Fatalf("%v, %v", lines, err)
	}
	for _, bad := range []string{
		good + good, // twice
		`{"schema":2,"op":"big","seconds":[1],"median_seconds":1}`,
		`{"schema":1,"op":"big","seconds":[],"median_seconds":0}`,
		`{"schema":1,"seconds":[1],"median_seconds":1}`,
		`{"schema":1,"op":"big","seconds":[1],"median_seconds":1,"extra":1}`,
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
}

func TestBundleRoundTrip(t *testing.T) {
	doc, err := Bundle([]Line{{Schema: 1, Op: "big", Version: "v1.2.3", Seconds: []float64{1}, Median: 1}}, nil)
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
	if got, err := ReadDoc(f); err != nil || len(got.Benchmarks) != 1 {
		t.Fatalf("%+v, %v", got, err)
	}
}

func TestMissing(t *testing.T) {
	res := Compare(testCfg, []Line{line("big", 40)}, nil, nil, nil)
	if !slices.Equal(res.Missing, []string{"small"}) {
		t.Errorf("missing %q, want [small]", res.Missing)
	}
	if md := Markdown(res, Warn, testCfg, ""); !strings.Contains(md, "not timed in this run: `small`") {
		t.Errorf("no missing note in\n%s", md)
	}
}

func TestWarnKeepsReason(t *testing.T) {
	res := Compare(testCfg, []Line{line("big", 100)}, nil, bases(line("big", 40)), nil)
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
		return write("gate-"+e+".json", `{"enforce":`+e+`,"ratio":1.5,"benchmarks":{"big":{"floor_seconds":20}}}`)
	}
	slow := write("slow.jsonl", `{"schema":1,"op":"big","seconds":[100],"median_seconds":100}`+"\n")
	fast := write("fast.jsonl", `{"schema":1,"op":"big","seconds":[41],"median_seconds":41}`+"\n")
	other := write("other.jsonl", `{"schema":1,"op":"other","seconds":[1],"median_seconds":1}`+"\n")
	empty := write("empty.jsonl", "")
	last := write("last.json", `{"schema":1,"version":"v1.0.0","benchmarks":[{"schema":1,"op":"big","seconds":[40],"median_seconds":40}]}`)
	older := write("older.json", `{"schema":1,"version":"v0.9.0","benchmarks":[{"schema":1,"op":"big","seconds":[30],"median_seconds":30}]}`)
	gaps := write("gaps.txt", "v1.1.0, the latest release, has no benchmarks.json\n")
	nowhere := filepath.Join(dir, "nowhere")
	over := filepath.Join(dir, "over.txt")
	out := filepath.Join(dir, "benchmarks.json")
	for _, tc := range []struct {
		name string
		args []string
		code int
		over string
		none bool // no comparison: no -over or -out written
	}{
		{"enforced release, slow", []string{"-config", cfg(true), "-run", slow, "-base", last, "-enforce"}, 3, "big\n", false},
		{"enforced release, accepted", []string{"-config", cfg(true), "-run", slow, "-base", last, "-enforce",
			"-accept-slower", "intended"}, 0, "big\n", false},
		{"enforced release, slow once", []string{"-config", cfg(true), "-run", slow, "-base", last, "-enforce",
			"-confirm", fast}, 0, "big\n", false},
		{"not enforced yet", []string{"-config", cfg(false), "-run", slow, "-base", last, "-enforce"}, 0, "big\n", false},
		{"not a release", []string{"-config", cfg(true), "-run", slow, "-base", last}, 0, "big\n", false},
		{"fast", []string{"-config", cfg(true), "-run", fast, "-base", last, "-enforce"}, 0, "", false},
		{"fast, but slower than an older release", []string{"-config", cfg(true), "-run", fast, "-base", last,
			"-base", older, "-enforce"}, 0, "", false},
		{"slow against the older release", []string{"-config", cfg(true), "-run", write("mid.jsonl",
			`{"schema":1,"op":"big","seconds":[55],"median_seconds":55}`+"\n"), "-base", last, "-base", older,
			"-enforce"}, 3, "big\n", false},
		{"no last release", []string{"-config", cfg(true), "-run", slow, "-enforce"}, 0, "", false},
		// Holes: blocked under enforce, unless accepted; a warning otherwise.
		{"unreadable base, enforced", []string{"-config", cfg(true), "-run", fast, "-base", slow, "-enforce"}, 3, "", false},
		{"unreadable base, accepted", []string{"-config", cfg(true), "-run", fast, "-base", slow, "-enforce",
			"-accept-slower", "a bad asset"}, 0, "", false},
		{"unreadable base, not enforced", []string{"-config", cfg(false), "-run", fast, "-base", slow, "-enforce"}, 0, "", false},
		{"unreadable base, not a release", []string{"-config", cfg(true), "-run", fast, "-base", slow}, 0, "", false},
		{"one unreadable base of two", []string{"-config", cfg(true), "-run", slow, "-base", slow, "-base", last}, 0,
			"big\n", false},
		{"a gap, enforced", []string{"-config", cfg(true), "-run", fast, "-gaps", gaps, "-enforce"}, 3, "", false},
		{"a gap, accepted", []string{"-config", cfg(true), "-run", fast, "-gaps", gaps, "-enforce",
			"-accept-slower", "v1.1.0 predates the benchmarks"}, 0, "", false},
		{"a gap, not enforced", []string{"-config", cfg(false), "-run", fast, "-gaps", gaps, "-enforce"}, 0, "", false},
		{"gated not timed, enforced", []string{"-config", cfg(true), "-run", other, "-base", last, "-enforce"}, 3, "", false},
		{"gated not timed, not enforced", []string{"-config", cfg(false), "-run", other, "-base", last, "-enforce"}, 0, "", false},
		{"unreadable second look, enforced", []string{"-config", cfg(true), "-run", fast, "-base", last, "-enforce",
			"-confirm", last}, 3, "", false},
		// Errors that leave nothing to compare: the same rule, with no table.
		{"no run file, enforced", []string{"-config", cfg(true), "-run", nowhere, "-enforce"}, 3, "", true},
		{"no run file, accepted", []string{"-config", cfg(true), "-run", nowhere, "-enforce", "-accept-slower", "x"}, 0, "", true},
		{"no run file, not enforced", []string{"-config", cfg(false), "-run", nowhere, "-enforce"}, 0, "", true},
		{"no run file, not a release", []string{"-config", cfg(true), "-run", nowhere}, 0, "", true},
		{"an empty run", []string{"-config", cfg(false), "-run", empty}, 0, "", true},
		{"no config, a release", []string{"-config", nowhere, "-run", fast, "-enforce"}, 3, "", true},
		{"no config, accepted", []string{"-config", nowhere, "-run", fast, "-enforce", "-accept-slower", "x"}, 0, "", true},
		{"no config, not a release", []string{"-config", nowhere, "-run", fast}, 0, "", true},
		{"no -run", []string{"-config", cfg(true)}, 1, "", true},
		{"check a good file", []string{"-check", last}, 0, "", true},
		{"check a bad one", []string{"-check", slow}, 1, "", true},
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
