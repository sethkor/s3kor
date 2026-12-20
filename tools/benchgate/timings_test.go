package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testOutput = `=== RUN   TestAWSCp
=== PAUSE TestAWSCp
=== CONT  TestAWSCp
    awsintegration_test.go:10: a log line
--- PASS: TestAWSCp (31.50s)
    --- PASS: TestAWSCp/up (12.25s)
    --- FAIL: TestAWSCp/down (1.00s)
--- SKIP: TestAWSArchive (0.00s)
--- FAIL: TestAWSSync (3.00s)
PASS
`

func TestParseTestOutput(t *testing.T) {
	got, err := ParseTestOutput(strings.NewReader(testOutput))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"TestAWSCp": 31.5, "TestAWSCp/up": 12.25}
	if len(got) != len(want) || got["TestAWSCp"] != 31.5 || got["TestAWSCp/up"] != 12.25 {
		t.Errorf("%v, want %v: passing tests only", got, want)
	}
	if _, err := ParseTestOutput(strings.NewReader("FAIL\n")); err == nil {
		t.Error("no error with no passing test")
	}
}

func TestCompareTimings(t *testing.T) {
	bases := []Timings{
		{Schema: 1, Tests: map[string]float64{"slow": 10, "noisy": 2, "steady": 30}},
		{Schema: 1, Tests: map[string]float64{"slow": 12, "noisy": 3, "steady": 31}},
		{Schema: 1, Tests: map[string]float64{"slow": 11, "steady": 29}},
	}
	cur := map[string]float64{
		"slow":   30, // over 2× and 10 s over its median, 11
		"noisy":  9,  // over 2×, but under the floor
		"steady": 55, // over the floor, but under 2×
		"new":    99, // in no earlier run
	}
	slow := CompareTimings(cur, bases)
	if len(slow) != 1 || slow[0].Name != "slow" || slow[0].Median != 11 || slow[0].Runs != 3 {
		t.Fatalf("%+v, want only slow, median 11 over 3 runs", slow)
	}
	md := TimingsMarkdown(slow, len(cur), len(bases))
	if !strings.Contains(md, "| `slow` | 30.0 | 11.0 | 3 |") {
		t.Errorf("no row for slow in\n%s", md)
	}
	if md := TimingsMarkdown(nil, 4, 0); !strings.Contains(md, "no earlier master run") {
		t.Errorf("no note without earlier runs:\n%s", md)
	}
}

// TestRunTimings: -timings writes timings.json, warns of a slow test, and never fails, whatever it can't read.
func TestRunTimings(t *testing.T) {
	dir := t.TempDir()
	write := func(name, s string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	out := write("tests.txt", testOutput)
	base := write("base.json", `{"schema":1,"run":"1","commit":"c","tests":{"TestAWSCp":10}}`)
	bad := write("bad.json", `{"schema":2}`)
	timings := filepath.Join(dir, "timings.json")
	var stdout bytes.Buffer
	code, err := run([]string{"-timings", out, "-timings-base", base, "-timings-base", bad, "-timings-out", timings},
		&stdout)
	if code != 0 || err != nil {
		t.Fatalf("exit %d, %v", code, err)
	}
	for _, want := range []string{"::warning::test timings: TestAWSCp took 31.5 s", "skipped"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("no %q in\n%s", want, stdout.String())
		}
	}
	f, err := os.Open(timings)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if got, err := ReadTimings(f); err != nil || got.Tests["TestAWSCp/up"] != 12.25 {
		t.Errorf("timings.json: %+v, %v", got, err)
	}
	stdout.Reset()
	if code, err := run([]string{"-timings", filepath.Join(dir, "nowhere")}, &stdout); code != 0 || err != nil {
		t.Errorf("no output to read: exit %d, %v", code, err)
	}
}
