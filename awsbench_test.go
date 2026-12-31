//go:build awsintegration

// TestAWSBench times s3kor's own commands against real S3, for tracking its performance across releases
// (CONTRIBUTING.md, "Benchmarks"). It runs only with S3KOR_AWS_BENCH_FILE set, and alone: tools/benchgate/run-bench.sh
// runs it, in integration-aws.yml's benchmarks job (one benchmark at a time, everywhere) or in a CodeBuild build.
//
// It runs in rounds, S3KOR_AWS_BENCH_N of them (default 5; fewer for the slowest, benchOp.n): each round runs every
// named operation once. With S3KOR_AWS_BENCH_BASE_BIN, another s3kor binary (the last release's), each round runs
// each operation on the base binary too, the two taking turns at going first, so both see the same network and S3
// within seconds of each other: the gate compares their medians (an A/B), not this run's with another day's. Each
// operation writes one JSON line to S3KOR_AWS_BENCH_FILE, which it empties first: its samples and their median, the
// base's if there is one, its bytes and objects, and MiB/s where it applies. Only the s3kor command is timed; the
// setup before it and the aws CLI's checks and removals after it are not. S3KOR_AWS_BENCH_OPS, a comma-separated list
// of names, runs only those (the release's second look at a benchmark over the line), and appends to the file.
// S3KOR_AWS_BENCH_EXTRA=1, a by-hand run's, adds the benchmarks left out of the others (benchOp.extra).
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

// benchSchema is benchLine's schema: 2 added the base binary's samples.
const benchSchema = 2

// benchLine is one operation's line in S3KOR_AWS_BENCH_FILE; tools/benchgate reads it.
type benchLine struct {
	Schema      int       `json:"schema"`
	Op          string    `json:"op"`
	Run         string    `json:"run"`
	Commit      string    `json:"commit"`
	Version     string    `json:"version"`
	Seconds     []float64 `json:"seconds"`
	Median      float64   `json:"median_seconds"`
	BaseSeconds []float64 `json:"base_seconds,omitempty"`
	BaseMedian  float64   `json:"base_median_seconds,omitempty"`
	Bytes       int64     `json:"bytes"`
	Objects     int       `json:"objects"`
	MiBs        float64   `json:"mib_per_s,omitempty"`
	// The most memory any sample of each binary held (peakMemory); 0 where it can't be read.
	PeakMiB     float64 `json:"peak_mib,omitempty"`
	BasePeakMiB float64 `json:"base_peak_mib,omitempty"`
}

// benchOp is one named operation. prepare runs before each sample, untimed, and returns the s3kor arguments to time;
// after runs after each sample, untimed (checks and removal). A sample's i is unique in the run: twice its round, plus
// 1 for the base binary's.
type benchOp struct {
	name       string
	bytes      int64
	objects    int
	throughput bool // MiB/s means something: the bytes cross the network or are copied in S3
	n          int  // rounds, if fewer than S3KOR_AWS_BENCH_N's
	// from names the benchmark whose sample i this one's sample i works on: if that one's was timed and failed, it may
	// have left only part of it, so this one's is skipped.
	from string
	// extra: timed only with S3KOR_AWS_BENCH_EXTRA=1, which integration-aws.yml sets for a workflow_dispatch run that
	// isn't a release's and benchmarks in CodeBuild, or named in S3KOR_AWS_BENCH_OPS: not in the nightly runs, nor a
	// release's.
	extra bool
	// env is the timed command's environment, made before each sample, untimed; nil is this process's.
	env     func(t *testing.T) []string
	prepare func(t *testing.T, i int) []string
	after   func(t *testing.T, i int)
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
	baseBin := os.Getenv("S3KOR_AWS_BENCH_BASE_BIN")
	if baseBin != "" {
		if _, err := os.Stat(baseBin); err != nil {
			t.Fatalf("S3KOR_AWS_BENCH_BASE_BIN: %v", err)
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

	all := benchOps(t)
	for _, name := range only {
		if !slices.ContainsFunc(all, func(o benchOp) bool { return o.name == name }) {
			t.Fatalf("S3KOR_AWS_BENCH_OPS: no benchmark %q", name)
		}
	}
	extra := os.Getenv("S3KOR_AWS_BENCH_EXTRA") == "1"
	var ops []benchOp
	for _, op := range all {
		if slices.Contains(only, op.name) || (only == nil && (extra || !op.extra)) {
			ops = append(ops, op)
		}
	}
	lines := make([]benchLine, len(ops))
	runs := make([]benchRun, len(ops))
	for i, op := range ops {
		runs[i].rounds = op.n
		lines[i] = benchLine{Schema: benchSchema, Op: op.name, Run: awsRun, Commit: os.Getenv("GITHUB_SHA"),
			Version: os.Getenv("S3KOR_AWS_BENCH_VERSION"), Bytes: op.bytes, Objects: op.objects}
	}
	// bin is a binary timed in a round, its sample's i, and where its seconds go.
	type bin struct {
		path    string
		i       int
		seconds *[]float64
		peak    *float64
	}
	// baseFailed: the base binary failed a sample of that benchmark, so it times this build alone after that, and the
	// gate reports the missing base as a hole rather than losing this build's times too.
	baseFailed := make([]bool, len(ops))
	// partial holds the samples that started and didn't succeed, by sampleKey (benchOp.from).
	partial := map[string]bool{}
	sampleKey := func(op string, i int) string { return fmt.Sprintf("%s/%d", op, i) }
	for round := range n {
		// Go's -timeout panics and loses every line; stop before a round that wouldn't finish, and keep the rest.
		next := roundTime(runs, round)
		if dl, ok := t.Deadline(); ok && round > 0 && time.Until(dl) < next*3/2 {
			t.Logf("stopping after %d rounds: another would take about %s, and %s is left", round,
				next.Round(time.Second), time.Until(dl).Round(time.Second))
			break
		}
		for i, op := range ops {
			if !runs[i].in(round) {
				continue
			}
			opStart := time.Now()
			// The head's binary first in even rounds, the base's in odd ones.
			bins := []bin{{awsBinary, 2 * round, &lines[i].Seconds, &lines[i].PeakMiB}}
			if baseBin != "" && !baseFailed[i] {
				bins = append(bins, bin{baseBin, 2*round + 1, &lines[i].BaseSeconds, &lines[i].BasePeakMiB})
				if round%2 == 1 {
					slices.Reverse(bins)
				}
			}
			// A benchmark that fails is left out of the file, and out of the rounds after it: the gate reports it as
			// a hole.
			runs[i].failed = !t.Run(fmt.Sprintf("%s-round%d", op.name, round+1), func(t *testing.T) {
				for _, b := range bins {
					if op.from != "" && partial[sampleKey(op.from, b.i)] {
						t.Logf("no sample %d: %s's failed, and may have left only part of it", b.i, op.from)
						continue
					}
					args := op.prepare(t, b.i)
					var env []string
					if op.env != nil {
						env = op.env(t)
					}
					partial[sampleKey(op.name, b.i)] = true
					start := time.Now()
					res := runBinAWSEnv(t, b.path, env, nil, args...)
					took := time.Since(start).Seconds()
					if res.code != 0 && b.path == baseBin {
						t.Logf("the base binary: %s: exit %d, so no base for %s\nstderr: %s", strings.Join(args, " "),
							res.code, op.name, res.stderr)
						baseFailed[i], lines[i].BaseSeconds, lines[i].BasePeakMiB = true, nil, 0
						continue
					}
					if res.code != 0 {
						t.Fatalf("%s %s: exit %d\nstderr: %s", b.path, strings.Join(args, " "), res.code, res.stderr)
					}
					delete(partial, sampleKey(op.name, b.i))
					*b.seconds = append(*b.seconds, took)
					*b.peak = max(*b.peak, res.peakMiB)
					if op.after != nil {
						op.after(t, b.i)
					}
				}
			})
			runs[i].last = time.Since(opStart)
		}
	}
	for i, op := range ops {
		line := lines[i]
		if runs[i].failed || len(line.Seconds) == 0 {
			continue
		}
		line.Median = median(line.Seconds)
		if !baseFailed[i] && len(line.BaseSeconds) > 0 {
			line.BaseMedian = median(line.BaseSeconds)
		}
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
		t.Logf("%s: median %.2f s of %v, peak %.0f MiB; base median %.2f s of %v, peak %.0f MiB", op.name,
			line.Median, line.Seconds, line.PeakMiB, line.BaseMedian, line.BaseSeconds, line.BasePeakMiB)
	}
}

// benchBig is upload-128MiB's and download-128MiB's object size; benchHuge, the 4 GiB benchmarks'; benchSmall, the
// small tree's files.
const (
	benchBig         = 128 << 20
	benchHuge  int64 = 4 << 30
	benchSmall       = 1000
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

// benchProfiles is the environment for a benchmark that names the profile profAWS on both sides (providersEnv), with
// the test account's keys from the environment, as GitHub's runner has them, or else from the aws CLI, which reads
// a CodeBuild build's role: fresh for each sample, as a role's keys expire.
func benchProfiles(t *testing.T) []string {
	t.Helper()
	if os.Getenv("AWS_ACCESS_KEY_ID") != "" && os.Getenv("AWS_SECRET_ACCESS_KEY") != "" {
		return providersEnv(t, "unused", "unused")
	}
	out, err := awsOut(nil, "configure", "export-credentials", "--format", "process")
	if err != nil {
		t.Fatalf("the test account's credentials, for the profiles: %v", err)
	}
	var keys struct{ AccessKeyId, SecretAccessKey, SessionToken string }
	if err := json.Unmarshal(out, &keys); err != nil || keys.AccessKeyId == "" || keys.SecretAccessKey == "" {
		t.Fatalf("aws configure export-credentials: no keys in its output (%v)", err)
	}
	return providersEnvKeys(t, keys.AccessKeyId, keys.SecretAccessKey, keys.SessionToken, "unused", "unused")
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
// request's round trip to ap-southeast-2.
func benchOps(t *testing.T) []benchOp {
	p := awsRun + "/TestAWSBench/"
	big := manifest(t)[stagingset.BenchBigKey]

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

	// The 4 GiB file is a sparse one, so it takes no room or time to write, and reading it costs the disk nothing: the
	// time is s3kor's and S3's, not the build's disk. Made only for a run that uses it, since a file system without
	// sparse files would write all of it.
	hugeFile := filepath.Join(t.TempDir(), "up4g.bin")
	upHugeFile := func(t *testing.T) string {
		if _, err := os.Stat(hugeFile); err == nil {
			return hugeFile
		}
		if err := os.WriteFile(hugeFile, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(hugeFile, benchHuge); err != nil {
			t.Fatal(err)
		}
		return hugeFile
	}
	// huge is the 4 GiB object that download-4GiB and copy-4GiB-two-profiles read, uploaded untimed by the first.
	huge := func(t *testing.T) string {
		if len(listKeys(t, awsMain, p+"huge.bin")) == 0 {
			s3korAWS(t, "cp", upHugeFile(t), s3uri(awsMain, p+"huge.bin"))
		}
		return s3uri(awsMain, p+"huge.bin")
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
				return []string{"cp", s3uri(awsStaging, stagingset.BenchBigKey), s3uri(awsMain, p+"big.bin")}
			},
			after: empty(awsMain, awsRegion, func(int) string { return p + "big.bin" }),
		},
		{
			name: "upload-128MiB", bytes: benchBig, objects: 1, throughput: true,
			prepare: func(*testing.T, int) []string { return []string{"cp", upBigFile, s3uri(awsMain, p+"up128.bin")} },
		},
		{
			name: "download-128MiB", bytes: benchBig, objects: 1, throughput: true,
			prepare: func(t *testing.T, _ int) []string {
				return []string{"cp", upBig(t), filepath.Join(t.TempDir(), "down128.bin")}
			},
		},
		{
			name: "upload-1000-small", bytes: smallBytes, objects: benchSmall,
			prepare: func(_ *testing.T, i int) []string {
				return []string{"cp", "-r", small, s3uri(awsMain, fmt.Sprintf(p+"small-up-%d/", i))}
			},
		},
		{
			name: "download-1000-small", bytes: smallBytes, objects: benchSmall,
			prepare: func(t *testing.T, _ int) []string {
				return []string{"cp", "-r", seeded(t, "cp", "small/"), t.TempDir()}
			},
		},
		{
			name: "copy-1000-small-s3-to-s3", bytes: smallBytes, objects: benchSmall,
			prepare: func(t *testing.T, i int) []string {
				return []string{"cp", "-r", seeded(t, "cp", "small/"), s3uri(awsMain, fmt.Sprintf(p+"small-copy-%d/", i))}
			},
		},
		{
			// Removes what copy-1000-small-s3-to-s3 made, one copy a sample: with S3KOR_AWS_BENCH_OPS naming it
			// alone, it makes its own first; a copy that failed gives no sample.
			name: "rm-1000-small", objects: benchSmall, from: "copy-1000-small-s3-to-s3",
			prepare: func(t *testing.T, i int) []string {
				return []string{"rm", "-r", "--all-versions", seeded(t, "cp", fmt.Sprintf("small-copy-%d/", i))}
			},
		},
		{
			name: "sync-up-1000-small", bytes: smallBytes, objects: benchSmall,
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
		// The two between two buckets, main to scratch (https://github.com/sethkor/s3kor/issues/430): the ones above
		// have one bucket, so one host's connections, and no mv.
		{
			// Through this machine, a GetObject then a PutObject for each object: two clients, the source's and the
			// destination's, each worker going from one to the other.
			name: "copy-1000-small-two-profiles", bytes: smallBytes, objects: benchSmall, extra: true,
			env: benchProfiles,
			prepare: func(t *testing.T, i int) []string {
				return []string{"--profile", profAWS, "cp", "-r", seeded(t, "cp", "small/"),
					s3uri(awsScratch, fmt.Sprintf(p+"small-profiles-%d/", i)), "--dest-profile", profAWS}
			},
		},
		{
			// Each object: a CopyObject, mv's checks of the copy and of the source, then a DeleteObject. Every sample
			// moves a tree of its own, seeded untimed; the move leaves main's prefix with no current object, so a
			// second look seeds it again.
			name: "mv-1000-small-two-buckets", bytes: smallBytes, objects: benchSmall, extra: true,
			prepare: func(t *testing.T, i int) []string {
				return []string{"mv", "-r", seeded(t, "cp", fmt.Sprintf("small-mv-%d/", i)),
					s3uri(awsScratch, fmt.Sprintf(p+"small-mv-%d/", i))}
			},
		},
		// One huge object each way (https://github.com/sethkor/s3kor/issues/430): 128 MiB is over in half a second beside
		// the buckets, too short to show how many parts are in flight. The disk is kept out of both ends.
		{
			name: "upload-4GiB", bytes: benchHuge, objects: 1, throughput: true, n: 3, extra: true,
			prepare: func(t *testing.T, i int) []string {
				return []string{"cp", upHugeFile(t), s3uri(awsMain, fmt.Sprintf(p+"huge-up-%d.bin", i))}
			},
			after: empty(awsMain, awsRegion, func(i int) string { return fmt.Sprintf(p+"huge-up-%d.bin", i) }),
		},
		{
			name: "download-4GiB", bytes: benchHuge, objects: 1, throughput: true, n: 3, extra: true,
			prepare: func(t *testing.T, _ int) []string { return []string{"cp", huge(t), os.DevNull} },
		},
		{
			name: "copy-4GiB-two-profiles", bytes: benchHuge, objects: 1, throughput: true, n: 3, extra: true,
			env: benchProfiles,
			prepare: func(t *testing.T, i int) []string {
				return []string{"--profile", profAWS, "cp", huge(t),
					s3uri(awsScratch, fmt.Sprintf(p+"huge-profiles-%d.bin", i)), "--dest-profile", profAWS}
			},
			after: empty(awsScratch, awsRegion, func(i int) string { return fmt.Sprintf(p+"huge-profiles-%d.bin", i) }),
		},
	}
}
