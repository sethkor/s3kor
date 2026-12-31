package main

import "sort"

// onDemandRow is one on-demand benchmark's newest result: a row of the page's "On demand" table.
type onDemandRow struct {
	Op, Build, Base, Ratio string
	Date                   string
	Run                    int64
	Commit, Short          string
	BaseTag                string
	Place                  string
}

// onDemand makes the table of the benchmarks that only by-hand runs time, each one's newest result, by name. runs are
// the by-hand runs, which time the nightly benchmarks too: one of those is left out by its nights, so nothing here
// needs a list of names. A benchmark is on demand if neither the newest night timed it (it may have become a nightly
// one since) nor the night before the by-hand run did (it may have been a nightly one, dropped since). So a
// by-hand run made after a benchmark leaves the nightly run but before the next night doesn't show it: CONTRIBUTING.md
// says to wait for that night. Both histories are oldest first.
func onDemand(runs, nights []Night) []onDemandRow {
	if len(nights) == 0 {
		return nil
	}
	newest := nights[len(nights)-1]
	byOp := map[string]onDemandRow{}
	for _, r := range runs {
		before := nights[0]
		for _, n := range nights {
			if n.time().After(r.time()) {
				break
			}
			before = n
		}
		for _, b := range r.Benchmarks {
			if newest.times(b.Op) || before.times(b.Op) {
				continue
			}
			row := onDemandRow{
				Op: b.Op, Build: seconds(b.Median), Date: day(r.time()), Run: r.Run, Commit: r.Commit,
				Short: short(r.Commit), BaseTag: r.Base, Place: r.place(),
			}
			if b.BaseMedian > 0 {
				row.Base, row.Ratio = seconds(b.BaseMedian), ratio(b.Median/b.BaseMedian)
			}
			byOp[b.Op] = row
		}
	}
	rows := make([]onDemandRow, 0, len(byOp))
	for _, row := range byOp {
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Op < rows[j].Op })
	return rows
}

// times says whether a night timed a benchmark.
func (n Night) times(op string) bool {
	for _, b := range n.Benchmarks {
		if b.Op == op {
			return true
		}
	}
	return false
}
