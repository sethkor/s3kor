//go:build awsintegration

// TestAWSBench times s3kor's own commands against real S3, for tracking its performance across releases
// (CONTRIBUTING.md, "Benchmarks"). It runs only with S3KOR_AWS_BENCH_FILE set, and alone: integration-aws.yml runs it
// in a step of its own after the other tests, so nothing else shares the runner's network while it times.
//
// Each named operation runs S3KOR_AWS_BENCH_N times (default 5; fewer for the slowest, benchOp.n) and writes one JSON
// line to S3KOR_AWS_BENCH_FILE, which it empties first:
// its samples, their median, its bytes and objects, and MiB/s where it applies. Only the s3kor command is timed;
// the setup before it and the aws CLI's checks and removals after it are not. S3KOR_AWS_BENCH_OPS, a comma-separated
// list of names, runs only those (the release's second look at a benchmark over the line), and appends to the file.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sethkor/s3kor/internal/stagingset"
)

// benchLine is one operation's line in S3KOR_AWS_BENCH_FILE; tools/benchgate reads it.
type benchLine struct {
	Schema  int       `json:"schema"`
	Op      string    `json:"op"`
	Run     string    `json:"run"`
	Commit  string    `json:"commit"`
	Version string    `json:"version"`
	Seconds []float64 `json:"seconds"`
	Median  float64   `json:"median_seconds"`
	Bytes   int64     `json:"bytes"`
	Objects int       `json:"objects"`
	MiBs    float64   `json:"mib_per_s,omitempty"`
}

// benchOp is one named operation. prepare runs before each sample, untimed, and returns the s3kor arguments to time;
// after runs after each sample, untimed (checks and removal).
type benchOp struct {
	name       string
	bytes      int64
	objects    int
	throughput bool // MiB/s means something: the bytes cross the network or are copied in S3
	n          int  // samples, if fewer than S3KOR_AWS_BENCH_N's
	prepare    func(t *testing.T, i int) []string
	out        func(t *testing.T, stdout string) // checks the command's output, untimed
	after      func(t *testing.T, i int)
}

func TestAWSBench(t *testing.T) {
	file := os.Getenv("S3KOR_AWS_BENCH_FILE")
	if os.Getenv("S3KOR_AWS_TEST") != "1" || file == "" {
		t.Skip("S3KOR_AWS_TEST is not 1, or S3KOR_AWS_BENCH_FILE is unset")
	}
	if awsRaceBuilt { // -run named more than TestAWSBench (benchOnly): its timings would be a -race binary's
		t.Skip("the binary was built with -race: run the benchmarks alone, -run '^TestAWSBench$'")
	}
	n := 5
	if s := os.Getenv("S3KOR_AWS_BENCH_N"); s != "" {
		var err error
		if n, err = strconv.Atoi(s); err != nil || n < 1 || n > 20 {
			t.Fatalf("S3KOR_AWS_BENCH_N %q: want 1 to 20", s)
		}
	}
	var only []string
	if s := os.Getenv("S3KOR_AWS_BENCH_OPS"); s != "" {
		only = strings.Split(s, ",")
	}
	// A fresh file, so running it twice doesn't time each benchmark twice (which tools/benchgate rejects); a second
	// look (S3KOR_AWS_BENCH_OPS) adds to its own.
	flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
	if only != nil {
		flags = os.O_CREATE | os.O_WRONLY | os.O_APPEND
	}
	out, err := os.OpenFile(file, flags, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := out.Close(); err != nil {
			t.Error(err)
		}
	}()

	ops := benchOps(t)
	for _, name := range only {
		if !slices.ContainsFunc(ops, func(o benchOp) bool { return o.name == name }) {
			t.Fatalf("S3KOR_AWS_BENCH_OPS: no benchmark %q", name)
		}
	}
	for _, op := range ops {
		if only != nil && !slices.Contains(only, op.name) {
			continue
		}
		t.Run(op.name, func(t *testing.T) {
			line := benchLine{Schema: 1, Op: op.name, Run: awsRun, Commit: os.Getenv("GITHUB_SHA"),
				Version: os.Getenv("S3KOR_AWS_BENCH_VERSION"), Bytes: op.bytes, Objects: op.objects}
			samples := n
			if op.n > 0 {
				samples = min(op.n, n)
			}
			for i := range samples {
				args := op.prepare(t, i)
				start := time.Now()
				res := runS3korAWS(t, nil, args...)
				took := time.Since(start).Seconds()
				if res.code != 0 {
					t.Fatalf("s3kor %s: exit %d\nstderr: %s", strings.Join(args, " "), res.code, res.stderr)
				}
				line.Seconds = append(line.Seconds, took)
				if op.out != nil {
					op.out(t, res.stdout)
				}
				if op.after != nil {
					op.after(t, i)
				}
			}
			line.Median = median(line.Seconds)
			if op.throughput && line.Median > 0 {
				line.MiBs = float64(op.bytes) / (1 << 20) / line.Median
			}
			b, err := json.Marshal(line)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = out.Write(append(b, '\n')); err != nil {
				t.Fatal(err)
			}
			t.Logf("%s: median %.2f s of %v", op.name, line.Median, line.Seconds)
		})
	}
}

// benchBig is upload-128MiB's and download-128MiB's object size; benchSmall, the small tree's files.
const (
	benchBig   = 128 << 20
	benchSmall = 1000
)

// writePattern writes size bytes of a fixed pattern to name.
func writePattern(t *testing.T, name string, size int) {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i * 7)
	}
	if err := os.WriteFile(name, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func median(xs []float64) float64 {
	s := slices.Sorted(slices.Values(xs))
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}

// benchOps are the named operations, as CONTRIBUTING.md's table ("Benchmarks") lists them. Their names are what
// tools/benchgate's gate.json and every release's benchmarks.json know them by: renaming one starts its history
// again. Each times s3kor's own work (parts in flight, many objects at once, listing and comparing), not a single
// request's round trip from GitHub's runner to ap-southeast-2.
func benchOps(t *testing.T) []benchOp {
	p := awsRun + "/TestAWSBench/"
	big := manifest(t)[stagingset.BigKey]

	// The 128 MiB file: big enough that the time is mostly s3kor's parts in flight.
	upBigFile := filepath.Join(t.TempDir(), "up128.bin")
	writePattern(t, upBigFile, benchBig)
	// upBig is the 128 MiB object upload-128MiB writes, which download-128MiB reads: uploaded here, untimed, when
	// S3KOR_AWS_BENCH_OPS runs download-128MiB without upload-128MiB.
	upBig := func(t *testing.T) string {
		if len(listKeys(t, awsMain, p+"up128.bin")) == 0 {
			s3korAWS(t, "cp", upBigFile, s3uri(awsMain, p+"up128.bin"))
		}
		return s3uri(awsMain, p+"up128.bin")
	}

	// The small tree: benchSmall files of 1 KiB in folders of 100, written once, outside every timing.
	small := t.TempDir()
	for i := range benchSmall {
		name := filepath.Join(small, fmt.Sprintf("d%02d", i/100), fmt.Sprintf("f%04d.txt", i))
		if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, bytes.Repeat([]byte{byte('a' + i%26)}, 1<<10), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// seeded is the small tree at prefix in main, put there untimed by cmd (cp -r, or sync for sync's own
	// comparison) if it isn't there yet.
	seeded := func(t *testing.T, cmd, prefix string) string {
		dst := s3uri(awsMain, p+prefix)
		if len(listKeys(t, awsMain, p+prefix)) == 0 {
			if cmd == "sync" {
				s3korAWS(t, "sync", small, dst)
			} else {
				s3korAWS(t, "cp", "-r", small, dst)
			}
		}
		return dst
	}

	// The listing set's big layout (internal/stagingset, read-only in staging): 100,000 keys in 16 folders, which a
	// build with the parallel listing lists at once in du (https://github.com/sethkor/s3kor/issues/199), and ls
	// always serially.
	var listing stagingset.Layout
	for _, l := range stagingset.Layouts() {
		if l.Name == "big" {
			listing = l
		}
	}
	listingKeys := len(listing.Keys())
	listingURI := s3uri(awsStaging, listing.Prefix())
	// counted checks a listing found every key: an unseeded or reseeded staging bucket would time something else.
	counted := func(t *testing.T, got int) {
		if got != listingKeys {
			t.Fatalf("listed %d keys of %s, want %d: seed it (CONTRIBUTING.md, \"The staging bucket's golden set\")",
				got, listingURI, listingKeys)
		}
	}
	// empty removes, every version, what a sample made under the prefix prefix(i).
	empty := func(bucket, region string, prefix func(i int) string) func(t *testing.T, i int) {
		return func(t *testing.T, i int) {
			if err := awsEmpty(bucket, prefix(i), region); err != nil {
				t.Fatal(err)
			}
		}
	}
	smallBytes := int64(benchSmall) << 10
	return []benchOp{
		{
			name: "copy-5.5GiB-server-side", bytes: big.Size, objects: 1, throughput: true, n: 3,
			prepare: func(*testing.T, int) []string {
				return []string{"cp", "--part-size", "512MiB", s3uri(awsStaging, stagingset.BigKey), s3uri(awsMain, p+"big.bin")}
			},
			after: empty(awsMain, awsRegion, func(int) string { return p + "big.bin" }),
		},
		{
			name: "upload-128MiB", bytes: benchBig, objects: 1, throughput: true, n: 3,
			prepare: func(*testing.T, int) []string { return []string{"cp", upBigFile, s3uri(awsMain, p+"up128.bin")} },
		},
		{
			name: "download-128MiB", bytes: benchBig, objects: 1, throughput: true, n: 3,
			prepare: func(t *testing.T, _ int) []string {
				return []string{"cp", upBig(t), filepath.Join(t.TempDir(), "down128.bin")}
			},
		},
		{
			name: "upload-1000-small", bytes: smallBytes, objects: benchSmall, n: 3,
			prepare: func(_ *testing.T, i int) []string {
				return []string{"cp", "-r", small, s3uri(awsMain, fmt.Sprintf(p+"small-up-%d/", i))}
			},
		},
		{
			name: "download-1000-small", bytes: smallBytes, objects: benchSmall, n: 3,
			prepare: func(t *testing.T, _ int) []string {
				return []string{"cp", "-r", seeded(t, "cp", "small/"), t.TempDir()}
			},
		},
		{
			name: "copy-1000-small-s3-to-s3", bytes: smallBytes, objects: benchSmall, n: 3,
			prepare: func(t *testing.T, i int) []string {
				return []string{"cp", "-r", seeded(t, "cp", "small/"), s3uri(awsMain, fmt.Sprintf(p+"small-copy-%d/", i))}
			},
		},
		{
			// Removes what copy-1000-small-s3-to-s3 made, one copy a sample: with S3KOR_AWS_BENCH_OPS naming it
			// alone, it makes its own first.
			name: "rm-1000-small", objects: benchSmall, n: 3,
			prepare: func(t *testing.T, i int) []string {
				return []string{"rm", "-r", "--all-versions", seeded(t, "cp", fmt.Sprintf("small-copy-%d/", i))}
			},
		},
		{
			name: "sync-up-1000-small", bytes: smallBytes, objects: benchSmall, n: 3,
			prepare: func(_ *testing.T, i int) []string {
				return []string{"sync", small, s3uri(awsMain, fmt.Sprintf(p+"small-sync-%d/", i))}
			},
			// Emptied after each sample, so a second look syncs into an empty prefix again, not a no-op.
			after: empty(awsMain, awsRegion, func(i int) string { return fmt.Sprintf(p+"small-sync-%d/", i) }),
		},
		{
			// Copies nothing: what a sync costs in listing and comparing alone.
			name: "sync-unchanged-1000-small", objects: benchSmall,
			prepare: func(t *testing.T, _ int) []string {
				return []string{"sync", small, seeded(t, "sync", "small-unchanged/")}
			},
		},
		{
			// Listing alone, read-only: not gated until the parallel listing has a release to compare with.
			name: "ls-listing-big", objects: listingKeys, n: 3,
			prepare: func(*testing.T, int) []string { return []string{"ls", listingURI} },
			out:     func(t *testing.T, stdout string) { counted(t, strings.Count(stdout, "\n")) },
		},
		{
			name: "du-listing-big", objects: listingKeys, n: 3,
			prepare: func(*testing.T, int) []string { return []string{"du", listingURI} },
			out: func(t *testing.T, stdout string) {
				got := -1
				for l := range strings.Lines(stdout) {
					if s, ok := strings.CutPrefix(strings.TrimSpace(l), "Total Objects: "); ok {
						got, _ = strconv.Atoi(s)
					}
				}
				counted(t, got)
			},
		},
	}
}
