package main

import (
	"testing"
	"time"
)

// benchRun is what the benchmarks' rounds (awsbench_test.go) need to know of one benchmark. It is here, without their
// build tag, so that its test runs with the others.
type benchRun struct {
	rounds int           // it runs in this many, or in all of them if 0
	failed bool          // it failed, so it is left out of the rounds after
	last   time.Duration // how long its last round took, setup and removal included
}

// in reports whether it runs in round, counted from 0.
func (r benchRun) in(round int) bool {
	return !r.failed && (r.rounds == 0 || round < r.rounds)
}

// roundTime is how long round should take, going by the last round of each benchmark that runs in it: not by the whole
// of the round before, which may have had longer ones that are finished.
func roundTime(runs []benchRun, round int) time.Duration {
	var total time.Duration
	for _, r := range runs {
		if r.in(round) {
			total += r.last
		}
	}
	return total
}

func TestRoundTime(t *testing.T) {
	runs := []benchRun{
		{last: 2 * time.Second},
		{rounds: 3, last: time.Minute},
		{failed: true, last: 5 * time.Second},
		{last: 3 * time.Second},
	}
	for _, c := range []struct {
		round int
		want  time.Duration
	}{
		{2, 65 * time.Second}, // the 3-round one's last
		{3, 5 * time.Second},  // without it
	} {
		if got := roundTime(runs, c.round); got != c.want {
			t.Errorf("roundTime of round %d = %v, want %v", c.round, got, c.want)
		}
	}
}
