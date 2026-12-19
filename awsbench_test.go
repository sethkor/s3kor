//go:build awsintegration

// TestAWSBench times s3kor's own commands against real S3, for tracking its performance across releases
// (CONTRIBUTING.md, "Benchmarks"). It runs only with S3KOR_AWS_BENCH_FILE set, and alone: integration-aws.yml runs it
// in a step of its own after the other tests, so nothing else shares the runner's network while it times.
//
// Each named operation runs S3KOR_AWS_BENCH_N times (default 5) and writes one JSON line to S3KOR_AWS_BENCH_FILE:
// its samples, their median, its bytes and objects, and MiB/s where it applies. Only the s3kor command is timed;
// the setup before it and the aws CLI's checks and removals after it are not. S3KOR_AWS_BENCH_OPS, a comma-separated
// list of names, runs only those (the release's second look at a benchmark over the line).
package main

import (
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
	prepare    func(t *testing.T, i int) []string
	after      func(t *testing.T, i int)
}

func TestAWSBench(t *testing.T) {
	file := os.Getenv("S3KOR_AWS_BENCH_FILE")
	if os.Getenv("S3KOR_AWS_TEST") != "1" || file == "" {
		t.Skip("S3KOR_AWS_TEST is not 1, or S3KOR_AWS_BENCH_FILE is unset")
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
	out, err := os.OpenFile(file, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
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
			for i := range n {
				args := op.prepare(t, i)
				start := time.Now()
				res := runS3korAWS(t, nil, args...)
				took := time.Since(start).Seconds()
				if res.code != 0 {
					t.Fatalf("s3kor %s: exit %d\nstderr: %s", strings.Join(args, " "), res.code, res.stderr)
				}
				line.Seconds = append(line.Seconds, took)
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

func median(xs []float64) float64 {
	s := slices.Sorted(slices.Values(xs))
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}

// benchOps are the named operations. Their names are what tools/benchgate's gate.json and every release's
// benchmarks.json know them by: renaming one starts its history again.
func benchOps(t *testing.T) []benchOp {
	p := awsRun + "/TestAWSBench/"
	m := manifest(t)
	big := m[stagingset.BigKey]
	var goldenBytes int64
	goldenObjects := 0
	for _, o := range stagingset.Golden() {
		goldenBytes += o.Size
		goldenObjects++
	}
	// The local copy of golden/, for uploads and syncs; written once, outside every timing.
	local := t.TempDir()
	for _, o := range stagingset.Golden() {
		writeContent(t, filepath.Join(local, filepath.FromSlash(strings.TrimPrefix(o.Key, stagingset.GoldenPrefix))), o)
	}
	upload := make([]byte, awsMultiple)
	for i := range upload {
		upload[i] = byte(i * 7)
	}
	upFile := filepath.Join(t.TempDir(), "up.bin")
	if err := os.WriteFile(upFile, upload, 0o644); err != nil {
		t.Fatal(err)
	}
	goldenSrc := s3uri(awsMain, golden(stagingset.GoldenPrefix))
	// up is the 12 MiB object upload-12MiB writes, which download-12MiB and cat-12MiB read: uploaded here, untimed,
	// when S3KOR_AWS_BENCH_OPS runs either without upload-12MiB.
	up := func(t *testing.T) string {
		if len(listKeys(t, awsMain, p+"up.bin")) == 0 {
			s3korAWS(t, "cp", upFile, s3uri(awsMain, p+"up.bin"))
		}
		return s3uri(awsMain, p+"up.bin")
	}
	// empty removes, every version, what a sample made under the prefix prefix(i).
	empty := func(bucket, region string, prefix func(i int) string) func(t *testing.T, i int) {
		return func(t *testing.T, i int) {
			if err := awsEmpty(bucket, prefix(i), region); err != nil {
				t.Fatal(err)
			}
		}
	}
	return []benchOp{
		{
			name: "copy-5.5GiB-server-side", bytes: big.Size, objects: 1, throughput: true,
			prepare: func(*testing.T, int) []string {
				return []string{"cp", "--part-size", "512MiB", s3uri(awsStaging, stagingset.BigKey), s3uri(awsMain, p+"big.bin")}
			},
			after: empty(awsMain, awsRegion, func(int) string { return p + "big.bin" }),
		},
		{
			name: "upload-12MiB", bytes: awsMultiple, objects: 1, throughput: true,
			prepare: func(*testing.T, int) []string { return []string{"cp", upFile, s3uri(awsMain, p+"up.bin")} },
		},
		{
			name: "download-12MiB", bytes: awsMultiple, objects: 1, throughput: true,
			prepare: func(t *testing.T, _ int) []string {
				return []string{"cp", up(t), filepath.Join(t.TempDir(), "down.bin")}
			},
		},
		{
			name: "cat-12MiB", bytes: awsMultiple, objects: 1, throughput: true,
			prepare: func(t *testing.T, _ int) []string { return []string{"cat", up(t)} },
		},
		{
			name: "download-golden-recursive", bytes: goldenBytes, objects: goldenObjects, throughput: true,
			prepare: func(t *testing.T, _ int) []string { return []string{"cp", "-r", goldenSrc, t.TempDir()} },
		},
		{
			name: "copy-golden-s3-to-s3", bytes: goldenBytes, objects: goldenObjects, throughput: true,
			prepare: func(_ *testing.T, i int) []string {
				return []string{"cp", "-r", goldenSrc, s3uri(awsMain, fmt.Sprintf(p+"copy-%d/", i))}
			},
		},
		{
			// Removes what copy-golden-s3-to-s3 made, one copy a sample: with S3KOR_AWS_BENCH_OPS naming it alone,
			// it makes its own first.
			name: "rm-recursive-all-versions", bytes: 0, objects: goldenObjects,
			prepare: func(t *testing.T, i int) []string {
				dst := s3uri(awsMain, fmt.Sprintf(p+"copy-%d/", i))
				if len(listKeys(t, awsMain, fmt.Sprintf(p+"copy-%d/", i))) == 0 {
					s3korAWS(t, "cp", "-r", goldenSrc, dst)
				}
				return []string{"rm", "-r", "--all-versions", dst}
			},
		},
		{
			name: "sync-up", bytes: goldenBytes, objects: goldenObjects, throughput: true,
			prepare: func(_ *testing.T, i int) []string {
				return []string{"sync", local, s3uri(awsMain, fmt.Sprintf(p+"sync-%d/", i))}
			},
		},
		{
			// Copies nothing: what a sync costs in listing and comparing alone.
			name: "sync-unchanged", bytes: 0, objects: goldenObjects,
			prepare: func(t *testing.T, _ int) []string {
				dst := s3uri(awsMain, p+"sync-unchanged/")
				if len(listKeys(t, awsMain, p+"sync-unchanged/")) == 0 {
					s3korAWS(t, "sync", local, dst)
				}
				return []string{"sync", local, dst}
			},
		},
		{
			name: "sync-down", bytes: goldenBytes, objects: goldenObjects, throughput: true,
			prepare: func(t *testing.T, _ int) []string { return []string{"sync", goldenSrc, t.TempDir()} },
		},
		{
			name: "copy-cross-region", bytes: goldenBytes, objects: goldenObjects, throughput: true,
			prepare: func(_ *testing.T, i int) []string {
				return []string{"--detect-region", "cp", "-r", goldenSrc, s3uri(awsXReg, fmt.Sprintf(p+"x-%d/", i))}
			},
			after: empty(awsXReg, awsXRegion, func(i int) string { return fmt.Sprintf(p+"x-%d/", i) }),
		},
	}
}
