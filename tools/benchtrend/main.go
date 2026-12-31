// Command benchtrend keeps the benchmarks' history and draws the trend page from it (CONTRIBUTING.md, "The trend
// page"; .github/workflows/bench-trend.yml).
//
//	go run ./tools/benchtrend [-history history.jsonl] [-add RUN,DATE,benchmarks.json -add ...] \
//	    [-ondemand ondemand.jsonl] [-add-ondemand RUN,DATE,benchmarks.json -add-ondemand ...] \
//	    [-listing listing.jsonl] [-add-listing RUN,DATE,COMMIT,listing.json,context.json -add-listing ...] \
//	    [-gate tools/benchgate/gate.json] [-repo OWNER/NAME] -out DIR
//
// -history is the nightly history so far, one night a line; without it the history starts empty. -add, given once for
// each nightly run to add, names the run's ID, when it was created (RFC 3339) and its benchmarks.json
// (tools/benchgate's); a run already in the history replaces its line. -ondemand and -add-ondemand are the same for the
// by-hand runs, kept apart so they never enter the nightly charts. -listing and -add-listing are the same for the
// weekly listing benchmark, one week a line: the run's ID, when it was created, the commit it ran on, and its
// listing.json (tools/benchlisting.sh's) and context.json.
//
// It writes DIR/history.jsonl, DIR/ondemand.jsonl and DIR/listing.jsonl, each history with what was added, oldest
// first, and DIR/index.html, the page: one chart for each benchmark, this build's median against the base binary's,
// from the nights that ran in the same place as the newest one, the newest night's ratios beside -gate's, the newest
// result of each benchmark that only by-hand runs time, and one chart for each layout of the listing set, du on master
// against the release's, from the weeks that ran where the newest did.
//
// It only ever adds to a history, and exits 1, writing nothing, if a line of one or a nightly run to add can't be read:
// a damaged history must never be published over a good one. A weekly or by-hand run it can't read is skipped, so that
// one bad artifact doesn't hold up the nights, with a warning while the run is new (warnFor): no history records it, so
// every later update meets it again until its artifact expires.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// warnFor is how long after a run was created skipping it is a warning, not just a line in the log.
const warnFor = 48 * time.Hour

type adds []string

func (a *adds) String() string     { return fmt.Sprint(*a) }
func (a *adds) Set(s string) error { *a = append(*a, s); return nil }

// inputs are the histories so far and the runs to add to each.
type inputs struct {
	history     string
	add         []string
	onDemand    string
	addOnDemand []string
	listing     string
	addListing  []string
}

func main() {
	var in inputs
	flag.StringVar(&in.history, "history", "", "the nightly history so far (history.jsonl); empty: none")
	flag.Var((*adds)(&in.add), "add", "a nightly run to add: RUN,DATE,benchmarks.json (repeatable)")
	flag.StringVar(&in.onDemand, "ondemand", "", "the by-hand runs' history so far (ondemand.jsonl); empty: none")
	flag.Var((*adds)(&in.addOnDemand), "add-ondemand", "a by-hand run to add: RUN,DATE,benchmarks.json (repeatable)")
	flag.StringVar(&in.listing, "listing", "", "the listing history so far (listing.jsonl); empty: none")
	flag.Var((*adds)(&in.addListing), "add-listing",
		"a weekly listing run to add: RUN,DATE,COMMIT,listing.json,context.json (repeatable)")
	gate := flag.String("gate", "tools/benchgate/gate.json", "the gate's settings")
	repo := flag.String("repo", "sethkor/s3kor", "the repository, for the page's links")
	out := flag.String("out", "", "the folder to write the histories and index.html to")
	flag.Parse()
	if *out == "" || flag.NArg() > 0 {
		flag.Usage()
		os.Exit(1)
	}
	if err := run(in, *gate, *repo, *out); err != nil {
		fmt.Fprintln(os.Stderr, "benchtrend:", err)
		os.Exit(1)
	}
}

// gather reads a history so far and the runs to add to it, and merges them. A run it can't read is an error, or with
// skip is left out, saying so (skipped).
func gather[T entry](history string, add []string, read func(string) (T, error), skip bool) ([]T, string, error) {
	var old []T
	if history != "" {
		var err error
		if old, err = readHistory[T](history); err != nil {
			return nil, "", err
		}
	}
	var added []T
	for _, spec := range add {
		e, err := read(spec)
		if err != nil && skip {
			fmt.Println(skipped(spec, err, time.Now()))
			continue
		}
		if err != nil {
			return nil, "", err
		}
		added = append(added, e)
	}
	all := merge(old, added)
	return all, fmt.Sprintf("%d (%d before, %d added)", len(all), len(old), len(added)), nil
}

// skipped is the line that says a run was left out: a warning, as GitHub Actions shows one, unless the run, from its
// -add value (RUN,DATE,...), was created more than warnFor before now.
func skipped(spec string, err error, now time.Time) string {
	line := fmt.Sprintf("skipped a run: %v", err)
	if parts := strings.SplitN(spec, ",", 3); len(parts) == 3 {
		if created, bad := time.Parse(time.RFC3339, parts[1]); bad == nil && now.Sub(created) > warnFor {
			return line
		}
	}
	return "::warning::" + line
}

func run(in inputs, gatePath, repo, out string) error {
	nights, nightCount, err := gather(in.history, in.add, readNight, false)
	if err != nil {
		return err
	}
	byHand, byHandCount, err := gather(in.onDemand, in.addOnDemand, readNight, true)
	if err != nil {
		return err
	}
	weeks, weekCount, err := gather(in.listing, in.addListing, readWeek, true)
	if err != nil {
		return err
	}
	g, err := readGate(gatePath)
	if err != nil {
		return err
	}
	page, err := render(nights, byHand, weeks, g, repo)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	if err := writeHistory(filepath.Join(out, "history.jsonl"), nights); err != nil {
		return err
	}
	if err := writeHistory(filepath.Join(out, "ondemand.jsonl"), byHand); err != nil {
		return err
	}
	if err := writeHistory(filepath.Join(out, "listing.jsonl"), weeks); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "index.html"), page, 0o644); err != nil {
		return err
	}
	fmt.Println("nights:", nightCount)
	fmt.Println("by-hand runs:", byHandCount)
	fmt.Println("listing weeks:", weekCount)
	return nil
}
