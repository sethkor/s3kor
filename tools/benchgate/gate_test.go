package main

import (
	"os"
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

func base(lines ...Line) *Doc { return &Doc{Schema: 1, Version: "v1.0.0", Benchmarks: lines} }

func TestCompare(t *testing.T) {
	prev := base(line("big", 40), line("small", 2), line("listing", 1))
	for _, tc := range []struct {
		name          string
		run, confirm  []Line
		base          *Doc
		over, regress []string
	}{
		{name: "no previous release", run: []Line{line("big", 400)}},
		{name: "same speed", run: []Line{line("big", 41), line("small", 2.1)}, base: prev},
		{name: "over the ratio, under the floor", run: []Line{line("small", 4.9)}, base: prev},
		{name: "over the floor, under the ratio", run: []Line{line("big", 59)}, base: prev},
		{name: "over both", run: []Line{line("big", 61)}, base: prev, over: []string{"big"}, regress: []string{"big"}},
		{name: "not gated", run: []Line{line("listing", 100)}, base: prev},
		{name: "new benchmark", run: []Line{line("small", 100), line("big", 40)},
			base: base(line("big", 40))},
		{name: "slow twice", run: []Line{line("big", 61)}, confirm: []Line{line("big", 70)}, base: prev,
			over: []string{"big"}, regress: []string{"big"}},
		{name: "slow once", run: []Line{line("big", 61)}, confirm: []Line{line("big", 45)}, base: prev,
			over: []string{"big"}},
		{name: "second look missed it", run: []Line{line("big", 61), line("small", 9)},
			confirm: []Line{line("small", 2)}, base: prev, over: []string{"big", "small"}, regress: []string{"big"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := Compare(testCfg, tc.run, tc.confirm, tc.base)
			if got := res.Over(); !slices.Equal(got, tc.over) {
				t.Errorf("over %q, want %q", got, tc.over)
			}
			if !slices.Equal(res.Regressed, tc.regress) {
				t.Errorf("regressed %q, want %q", res.Regressed, tc.regress)
			}
		})
	}
}

func TestDecide(t *testing.T) {
	slow := Compare(testCfg, []Line{line("big", 100)}, nil, base(line("big", 40)))
	fine := Compare(testCfg, []Line{line("big", 40)}, nil, base(line("big", 40)))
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
	} {
		if got := Decide(tc.res, tc.enforce, tc.accept); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestMarkdown(t *testing.T) {
	res := Compare(testCfg, []Line{line("big", 100), line("listing", 1)}, nil, base(line("big", 40)))
	md := Markdown(res, Accepted, testCfg, "intended:\n## not a heading")
	for _, want := range []string{"| `big` | 100.00 |", "+150%", "not gated", "accepted:** `big`",
		"Reason: intended: ## not a heading"} {
		if !strings.Contains(md, want) {
			t.Errorf("no %q in\n%s", want, md)
		}
	}
	if md := Markdown(Compare(testCfg, []Line{line("big", 1)}, nil, nil), Pass, testCfg, ""); !strings.Contains(md, "baseline") {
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
