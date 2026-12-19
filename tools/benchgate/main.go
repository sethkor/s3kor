// Command benchgate compares a real-S3 run's benchmarks (TestAWSBench's JSON lines) with the last release's
// benchmarks.json, and decides whether a release may go ahead (CONTRIBUTING.md, "Benchmarks").
//
//	go run ./tools/benchgate -run bench.jsonl [-confirm confirm.jsonl] [-base last/benchmarks.json] \
//	    [-enforce] [-accept-slower REASON] [-out benchmarks.json] [-md table.md] [-over over.txt]
//	go run ./tools/benchgate -check benchmarks.json
//
// -over writes the benchmarks over the line in -run, one per line, for a second look (-confirm). -enforce is given
// only by a release: then a regression, if gate.json enforces, blocks unless -accept-slower gives a reason. -check
// only reads a release's benchmarks.json. It exits 0 when the run may go ahead (a warning or an accepted regression
// included), 3 when it is blocked, 1 on an error.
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

func run(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("benchgate", flag.ContinueOnError)
	var (
		runFile     = fs.String("run", "", "the run's JSON lines")
		checkFile   = fs.String("check", "", "only read this benchmarks.json, and fail if it can't be")
		confirmFile = fs.String("confirm", "", "a second look at the benchmarks over the line, JSON lines")
		baseFile    = fs.String("base", "", "the last release's benchmarks.json; none: nothing to compare with")
		configFile  = fs.String("config", "tools/benchgate/gate.json", "the gate's settings")
		enforce     = fs.Bool("enforce", false, "a release: a regression blocks, if the config enforces")
		accept      = fs.String("accept-slower", "", "the reason a regression is accepted")
		outFile     = fs.String("out", "", "write benchmarks.json here")
		mdFile      = fs.String("md", "", "write the Markdown table here")
		overFile    = fs.String("over", "", "write the benchmarks over the line here, one per line")
	)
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
	if *runFile == "" {
		return 1, errors.New("-run or -check is required")
	}
	cfg, err := readWith(*configFile, ReadConfig)
	if err != nil {
		return 1, err
	}
	runLines, err := readWith(*runFile, ReadLines)
	if err != nil {
		return 1, err
	}
	var confirm []Line
	if *confirmFile != "" {
		if confirm, err = readWith(*confirmFile, ReadLines); err != nil {
			return 1, err
		}
	}
	var base *Doc
	if *baseFile != "" {
		d, err := readWith(*baseFile, ReadDoc)
		if err != nil {
			return 1, err
		}
		base = &d
	}

	res := Compare(cfg, runLines, confirm, base)
	v := Decide(res, *enforce && cfg.Enforce, *accept)
	md := Markdown(res, v, cfg, *accept)
	fmt.Fprint(stdout, md)

	if *outFile != "" {
		doc, err := Bundle(runLines, confirm)
		if err != nil {
			return 1, err
		}
		if err = writeJSON(*outFile, doc); err != nil {
			return 1, err
		}
	}
	if *mdFile != "" {
		if err = os.WriteFile(*mdFile, []byte(md), 0o644); err != nil {
			return 1, err
		}
	}
	if *overFile != "" {
		over := strings.Join(res.Over(), "\n")
		if over != "" {
			over += "\n"
		}
		if err = os.WriteFile(*overFile, []byte(over), 0o644); err != nil {
			return 1, err
		}
	}
	if len(res.Missing) > 0 {
		fmt.Fprintf(stdout, "::warning::gate.json gates benchmarks this run didn't time: %s\n",
			strings.Join(res.Missing, ", "))
	}
	switch v {
	case Warn:
		fmt.Fprintf(stdout, "::warning::slower than the last release: %s (warning only)\n", strings.Join(res.Regressed, ", "))
	case Accepted:
		fmt.Fprintf(stdout, "::warning::slower than the last release, accepted: %s\n", strings.Join(res.Regressed, ", "))
	case Block:
		fmt.Fprintf(stdout, "::error::slower than the last release: %s; to release anyway, give accept-slower a reason\n",
			strings.Join(res.Regressed, ", "))
		return 3, nil
	}
	return 0, nil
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
