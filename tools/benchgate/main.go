// Command benchgate compares a real-S3 run's benchmarks (TestAWSBench's JSON lines) with the previous release's
// benchmarks.json, and decides whether a release may go ahead (CONTRIBUTING.md, "Benchmarks").
//
//	go run ./tools/benchgate -run bench.jsonl [-confirm confirm.jsonl] [-base previous/benchmarks.json] \
//	    [-enforce] [-accept-slower REASON] [-out benchmarks.json] [-md table.md] [-over over.txt]
//
// -over writes the benchmarks over the line in -run, one per line, for a second look (-confirm). -enforce is given
// only by a release: then a regression, if gate.json enforces, blocks unless -accept-slower gives a reason. It exits
// 0 when the run may go ahead (a warning or an accepted regression included), 3 when it is blocked, 1 on an error.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

func main() {
	code, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchgate:", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func run() (int, error) {
	var (
		runFile     = flag.String("run", "", "the run's JSON lines (required)")
		confirmFile = flag.String("confirm", "", "a second look at the benchmarks over the line, JSON lines")
		baseFile    = flag.String("base", "", "the previous release's benchmarks.json; none: nothing to compare with")
		configFile  = flag.String("config", "tools/benchgate/gate.json", "the gate's settings")
		enforce     = flag.Bool("enforce", false, "a release: a regression blocks, if the config enforces")
		accept      = flag.String("accept-slower", "", "the reason a regression is accepted")
		outFile     = flag.String("out", "", "write benchmarks.json here")
		mdFile      = flag.String("md", "", "write the Markdown table here")
		overFile    = flag.String("over", "", "write the benchmarks over the line here, one per line")
	)
	flag.Parse()
	if *runFile == "" || flag.NArg() > 0 {
		flag.Usage()
		return 1, fmt.Errorf("-run is required, and there are no arguments")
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
	fmt.Print(md)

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
	switch v {
	case Warn:
		fmt.Printf("::warning::slower than the previous release: %s (warning only)\n", strings.Join(res.Regressed, ", "))
	case Accepted:
		fmt.Printf("::warning::slower than the previous release, accepted: %s\n", strings.Join(res.Regressed, ", "))
	case Block:
		fmt.Printf("::error::slower than the previous release: %s; to release anyway, give accept-slower a reason\n",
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
