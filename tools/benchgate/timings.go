package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// The real-S3 tests' own timings, an early and approximate sign that a change made something slower: every run of
// integration-aws.yml, itest/ pushes included, records how long each test took, and compares it with the median of
// the last successful master runs. Only ever a warning: the tests run 8 at a time against real S3 from a shared
// runner, so their timings are noisy, which the ratio and the floor allow for.
const (
	timingsRatio = 2.0 // slower: more than this times the median...
	timingsFloor = 10  // ...and more than this many seconds slower
)

// Timings is test-timings' timings.json: each passing test's seconds, top-level tests and subtests alike.
type Timings struct {
	Schema int                `json:"schema"`
	Run    string             `json:"run"`
	Commit string             `json:"commit"`
	Tests  map[string]float64 `json:"tests"`
}

// testResult is go test -v's line for a finished test: "--- PASS: TestX/sub (1.23s)", indented for a subtest.
var testResult = regexp.MustCompile(`^\s*--- PASS: (\S+) \((\d+(?:\.\d+)?)s\)\s*$`)

// ParseTestOutput reads go test -v's output: each passing test's seconds. Failed and skipped tests are left out.
func ParseTestOutput(r io.Reader) (map[string]float64, error) {
	tests := map[string]float64{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	for sc.Scan() {
		if m := testResult.FindStringSubmatch(sc.Text()); m != nil {
			s, err := strconv.ParseFloat(m[2], 64)
			if err == nil {
				tests[m[1]] = s
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(tests) == 0 {
		return nil, errors.New("no passing tests")
	}
	return tests, nil
}

// ReadTimings reads an earlier run's timings.json.
func ReadTimings(r io.Reader) (Timings, error) {
	var t Timings
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&t); err != nil {
		return t, err
	}
	if t.Schema != 1 {
		return t, fmt.Errorf("schema %d, want 1", t.Schema)
	}
	return t, nil
}

// SlowTest is a test notably slower than its median in the earlier runs.
type SlowTest struct {
	Name    string
	Seconds float64
	Median  float64 // over the earlier runs that have the test
	Runs    int     // how many earlier runs have it
}

// CompareTimings is the tests in cur more than timingsRatio times, and more than timingsFloor seconds, slower than
// their median in bases, by name.
func CompareTimings(cur map[string]float64, bases []Timings) []SlowTest {
	var slow []SlowTest
	for name, s := range cur {
		var prev []float64
		for _, b := range bases {
			if v, ok := b.Tests[name]; ok {
				prev = append(prev, v)
			}
		}
		if len(prev) == 0 {
			continue
		}
		m := median(prev)
		if s > m*timingsRatio && s-m > timingsFloor {
			slow = append(slow, SlowTest{Name: name, Seconds: s, Median: m, Runs: len(prev)})
		}
	}
	slices.SortFunc(slow, func(a, b SlowTest) int { return strings.Compare(a.Name, b.Name) })
	return slow
}

// TimingsMarkdown is the job summary's note on the tests' timings.
func TimingsMarkdown(slow []SlowTest, tests, bases int) string {
	var b strings.Builder
	b.WriteString("## Test timings\n\n")
	switch {
	case bases == 0:
		fmt.Fprintf(&b, "%d tests timed; no earlier master run's timings to compare with.\n", tests)
		return b.String()
	case len(slow) == 0:
		fmt.Fprintf(&b, "%d tests timed: none more than %v× and %d s slower than their median in the last %d "+
			"master runs.\n", tests, timingsRatio, timingsFloor, bases)
		return b.String()
	}
	fmt.Fprintf(&b, "More than %v× and %d s slower than their median in the last %d master runs (approximate: "+
		"the tests run 8 at a time on a shared runner; a warning only):\n\n", timingsRatio, timingsFloor, bases)
	b.WriteString("| Test | Seconds | Median (s) | Runs |\n|---|---:|---:|---:|\n")
	for _, s := range slow {
		fmt.Fprintf(&b, "| `%s` | %.1f | %.1f | %d |\n", s.Name, s.Seconds, s.Median, s.Runs)
	}
	return b.String()
}

// median is the median of xs, which mustn't be empty.
func median(xs []float64) float64 {
	s := slices.Sorted(slices.Values(xs))
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}
