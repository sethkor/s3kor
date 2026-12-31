// Command benchtrend keeps the nightly benchmarks' history and draws the trend page from it (CONTRIBUTING.md,
// "The trend page"; .github/workflows/bench-trend.yml).
//
//	go run ./tools/benchtrend [-history history.jsonl] [-add RUN,DATE,benchmarks.json -add ...] \
//	    [-gate tools/benchgate/gate.json] [-repo OWNER/NAME] -out DIR
//
// -history is the history so far, one night a line; without it the history starts empty. -add, given once for each
// nightly run to add, names the run's ID, when it was created (RFC 3339) and its benchmarks.json (tools/benchgate's);
// a run already in the history replaces its line. It writes DIR/history.jsonl, the two together, oldest first, and
// DIR/index.html, the page: one chart for each benchmark, this build's median against the base binary's, from the
// nights that ran in the same place as the newest one, and the newest night's ratios beside -gate's.
//
// It only ever adds to the history, and exits 1, writing nothing, if a line of -history or an -add can't be read:
// a damaged history must never be published over a good one.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
)

type adds []string

func (a *adds) String() string     { return fmt.Sprint(*a) }
func (a *adds) Set(s string) error { *a = append(*a, s); return nil }

func main() {
	var add adds
	history := flag.String("history", "", "the history so far (history.jsonl); empty: none")
	flag.Var(&add, "add", "a nightly run to add: RUN,DATE,benchmarks.json (repeatable)")
	gate := flag.String("gate", "tools/benchgate/gate.json", "the gate's settings")
	repo := flag.String("repo", "sethkor/s3kor", "the repository, for the page's links")
	out := flag.String("out", "", "the folder to write history.jsonl and index.html to")
	flag.Parse()
	if *out == "" || flag.NArg() > 0 {
		flag.Usage()
		os.Exit(1)
	}
	if err := run(*history, add, *gate, *repo, *out); err != nil {
		fmt.Fprintln(os.Stderr, "benchtrend:", err)
		os.Exit(1)
	}
}

func run(history string, add []string, gatePath, repo, out string) error {
	var old []Night
	if history != "" {
		var err error
		if old, err = readHistory(history); err != nil {
			return err
		}
	}
	var added []Night
	for _, spec := range add {
		n, err := readNight(spec)
		if err != nil {
			return err
		}
		added = append(added, n)
	}
	g, err := readGate(gatePath)
	if err != nil {
		return err
	}
	nights := merge(old, added)
	page, err := render(nights, g, repo)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	if err := writeHistory(filepath.Join(out, "history.jsonl"), nights); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "index.html"), page, 0o644); err != nil {
		return err
	}
	fmt.Printf("%d nights (%d before, %d given)\n", len(nights), len(old), len(added))
	return nil
}
