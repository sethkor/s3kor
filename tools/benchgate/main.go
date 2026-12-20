// Command benchgate compares a real-S3 run's benchmarks (TestAWSBench's JSON lines) with the last releases'
// benchmarks.json files, and decides whether a release may go ahead (CONTRIBUTING.md, "Benchmarks").
//
//	go run ./tools/benchgate -run bench.jsonl [-confirm confirm.jsonl] [-base newest/benchmarks.json -base ...] \
//	    [-gaps gaps.txt] [-enforce] [-accept-slower REASON] [-out benchmarks.json] [-md table.md] [-over over.txt]
//	go run ./tools/benchgate -check benchmarks.json
//	go run ./tools/benchgate -timings tests.txt [-timings-base earlier/timings.json ...] [-timings-out timings.json] \
//	    [-md timings.md]
//
// -base, given once for each of the last releases (newest first; or, for a run that isn't a release while no
// release has the file, the last benchmarked master run's), is what the run is compared with: each benchmark's
// fastest median among them. -gaps names what the caller couldn't fetch, one per line (a latest release
// without benchmarks.json). -over writes the benchmarks over the line in -run, one per line, for a second look
// (-confirm). -enforce is given only by a release: then, if gate.json enforces, a regression or a hole (a gap, an
// unreadable -base or -confirm, a gated benchmark not timed or in no -base) blocks unless -accept-slower gives a
// reason. Without that, nothing here stops a run: an error reading or writing the files is a warning, and the run
// goes ahead with no comparison (a release with no benchmarks). Releases are immutable, so a bad file in one must
// never block every release after it.
//
// -timings reads the real-S3 tests' -v output, writes each passing test's seconds to -timings-out, and warns of any
// test notably slower than its median in the -timings-base files (timings.go). It never blocks: it exits 0, whatever
// it finds or fails to read, and 1 only on bad flags.
//
// It exits 0 when the run may go ahead (a warning or an accepted regression included), 3 when it is blocked, and 1
// only on bad flags or a -check of a file that can't be read.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

func main() {
	code, err := run(os.Args[1:], os.Stdout)
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchgate:", err)
		os.Exit(1)
	}
	os.Exit(code)
}

// stringsFlag is a flag given any number of times.
type stringsFlag []string

func (s *stringsFlag) String() string     { return strings.Join(*s, ",") }
func (s *stringsFlag) Set(v string) error { *s = append(*s, v); return nil }

func run(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("benchgate", flag.ContinueOnError)
	var (
		runFile     = fs.String("run", "", "the run's JSON lines")
		checkFile   = fs.String("check", "", "only read this benchmarks.json, and fail if it can't be")
		confirmFile = fs.String("confirm", "", "a second look at the benchmarks over the line, JSON lines")
		gapsFile    = fs.String("gaps", "", "what the caller couldn't fetch, one per line")
		configFile  = fs.String("config", "tools/benchgate/gate.json", "the gate's settings")
		enforce     = fs.Bool("enforce", false, "a release: a regression or a hole blocks, if the config enforces")
		accept      = fs.String("accept-slower", "", "the reason a regression or a hole is accepted")
		outFile     = fs.String("out", "", "write benchmarks.json here")
		mdFile      = fs.String("md", "", "write the Markdown table here")
		overFile    = fs.String("over", "", "write the benchmarks over the line here, one per line")
		timingsFile = fs.String("timings", "", "the real-S3 tests' -v output: compare their timings")
		timingsOut  = fs.String("timings-out", "", "write the tests' timings.json here")
		baseFiles   stringsFlag
		timingBases stringsFlag
	)
	fs.Var(&baseFiles, "base", "a last release's benchmarks.json, newest first; any number")
	fs.Var(&timingBases, "timings-base", "an earlier run's timings.json; any number")
	if err := fs.Parse(args); err != nil {
		return 1, err
	}
	if fs.NArg() > 0 {
		return 1, errors.New("no arguments, only flags")
	}
	if *checkFile != "" {
		if _, err := readWith(*checkFile, ReadDoc); err != nil {
			return 1, err
		}
		return 0, nil
	}
	if *timingsFile != "" {
		return runTimings(*timingsFile, *timingsOut, *mdFile, timingBases, stdout), nil
	}
	if *runFile == "" {
		return 1, errors.New("-run, -check or -timings is required")
	}
	reason := strings.TrimSpace(*accept)

	// Without a config, a release's run counts as enforced: gate.json is in the repo, so a bad one is fixed there.
	mayBlock := *enforce
	cfg, err := readWith(*configFile, ReadConfig)
	if err == nil {
		mayBlock = *enforce && cfg.Enforce
	}
	// fail: an error that leaves nothing to compare. A warning, unless the run may block and no reason is given.
	fail := func(err error) (int, error) {
		if *mdFile != "" {
			_ = os.WriteFile(*mdFile, []byte("## Benchmarks\n\nNone recorded: "+oneLine(err.Error())+"\n"), 0o644)
		}
		switch {
		case !mayBlock:
			_, _ = fmt.Fprintf(stdout, "::warning::benchgate: %v (a warning only: the gate isn't enforced here)\n", err)
			return 0, nil
		case reason != "":
			_, _ = fmt.Fprintf(stdout, "::warning::benchgate: %v (accepted: %s)\n", err, oneLineText(reason))
			return 0, nil
		}
		_, _ = fmt.Fprintf(stdout, "::error::benchgate: %v; to release anyway, give accept-slower a reason\n", err)
		return 3, nil
	}
	if err != nil {
		return fail(err)
	}
	runLines, err := readWith(*runFile, ReadLines)
	if err == nil && len(runLines) == 0 {
		err = fmt.Errorf("%s: no benchmarks", *runFile)
	}
	if err != nil {
		return fail(err)
	}

	var gaps []string
	if *gapsFile != "" {
		b, err := os.ReadFile(*gapsFile)
		if err != nil {
			gaps = append(gaps, "the list of what couldn't be fetched: "+err.Error())
		}
		for g := range strings.Lines(string(b)) {
			if g = oneLineText(g); g != "" {
				gaps = append(gaps, g)
			}
		}
	}
	var confirm []Line
	if *confirmFile != "" {
		if confirm, err = readWith(*confirmFile, ReadLines); err != nil {
			gaps = append(gaps, "the second look: "+oneLineText(err.Error()))
			confirm = nil
		}
	}
	var bases []Doc
	for _, f := range baseFiles {
		d, err := readWith(f, ReadDoc)
		if err != nil {
			gaps = append(gaps, "a release's benchmarks.json, skipped: "+oneLineText(err.Error()))
			continue
		}
		bases = append(bases, d)
	}

	res := Compare(cfg, runLines, confirm, bases, gaps)
	v := Decide(res, mayBlock, reason)
	md := Markdown(res, v, cfg, reason)
	_, _ = fmt.Fprint(stdout, md)

	if *outFile != "" {
		doc, err := Bundle(runLines, confirm)
		if err == nil {
			err = writeJSON(*outFile, doc)
		}
		if err != nil {
			return fail(err)
		}
	}
	if *mdFile != "" {
		if err = os.WriteFile(*mdFile, []byte(md), 0o644); err != nil {
			return fail(err)
		}
	}
	if *overFile != "" {
		over := strings.Join(res.Over(), "\n")
		if over != "" {
			over += "\n"
		}
		if err = os.WriteFile(*overFile, []byte(over), 0o644); err != nil {
			return fail(err)
		}
	}
	for _, h := range res.Holes() {
		_, _ = fmt.Fprintf(stdout, "::warning::not compared: %s\n", strings.ReplaceAll(h, "`", ""))
	}
	slower := strings.Join(res.Regressed, ", ")
	switch v {
	case Warn:
		if slower != "" {
			_, _ = fmt.Fprintf(stdout, "::warning::slower than the last releases: %s (warning only)\n", slower)
		}
	case Accepted:
		_, _ = fmt.Fprintf(stdout, "::warning::slower than the last releases, or not compared, accepted: %s\n",
			orDash(slower))
	case Block:
		_, _ = fmt.Fprintf(stdout, "::error::slower than the last releases, or not compared: %s; to release anyway, "+
			"give accept-slower a reason\n", orDash(slower))
		return 3, nil
	}
	return 0, nil
}

// runTimings is -timings: always 0, since the tests' timings only ever warn.
func runTimings(file, out, mdFile string, baseFiles []string, stdout io.Writer) int {
	warn := func(format string, a ...any) {
		_, _ = fmt.Fprintf(stdout, "::warning::test timings: "+format+"\n", a...)
	}
	cur, err := readWith(file, ParseTestOutput)
	if err != nil {
		warn("%v", err)
		return 0
	}
	if out != "" {
		t := Timings{Schema: 1, Run: os.Getenv("GITHUB_RUN_ID"), Commit: os.Getenv("GITHUB_SHA"), Tests: cur}
		if err := writeJSON(out, t); err != nil {
			warn("%v", err)
		}
	}
	var bases []Timings
	for _, f := range baseFiles {
		t, err := readWith(f, ReadTimings)
		if err != nil {
			warn("an earlier run's timings, skipped: %v", err)
			continue
		}
		bases = append(bases, t)
	}
	slow := CompareTimings(cur, bases)
	md := TimingsMarkdown(slow, len(cur), len(bases))
	_, _ = fmt.Fprint(stdout, md)
	for _, s := range slow {
		warn("%s took %.1f s, its median %.1f s", s.Name, s.Seconds, s.Median)
	}
	if mdFile != "" {
		if err := os.WriteFile(mdFile, []byte(md), 0o644); err != nil {
			warn("%v", err)
		}
	}
	return 0
}

func readWith[T any](name string, read func(io.Reader) (T, error)) (T, error) {
	f, err := os.Open(name)
	if err != nil {
		var zero T
		return zero, err
	}
	defer func() { _ = f.Close() }()
	v, err := read(f)
	if err != nil {
		return v, fmt.Errorf("%s: %w", name, err)
	}
	return v, nil
}

func writeJSON(name string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(name, append(b, '\n'), 0o644)
}
