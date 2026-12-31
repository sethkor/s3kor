package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// peakMemory follows the memory of the process pid, running the binary called name, until the function it returns is
// called, which gives its peak resident set in MiB, for the benchmarks (awsbench_test.go). It reads Linux's own
// high-water mark (VmHWM) every 20 ms, so only a rise in the last 20 ms is missed; on another system it gives 0. Not
// the exit's rusage: Go starts a process sharing its own memory until the exec, so Linux counts this test binary's peak
// in the child's.
func peakMemory(pid int, name string) func() float64 {
	status := fmt.Sprintf("/proc/%d/status", pid)
	stop, peak := make(chan struct{}), make(chan float64, 1)
	go func() {
		var most float64
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			b, _ := os.ReadFile(status) // gone once the process has ended and been waited for
			most = max(most, highWaterMiB(string(b), name))
			select {
			case <-stop:
				peak <- most
				return
			case <-tick.C:
			}
		}
	}()
	return func() float64 { close(stop); return <-peak }
}

// highWaterMiB is the VmHWM of a /proc/PID/status, in MiB; 0 without one, as for a process that has exited, or if the
// process isn't running name: once it has ended, another may be given its ID. Linux keeps a name's first 15 bytes.
func highWaterMiB(status, name string) float64 {
	if !strings.HasPrefix(status, "Name:\t"+name[:min(len(name), 15)]+"\n") {
		return 0
	}
	for line := range strings.Lines(status) {
		if v, ok := strings.CutPrefix(line, "VmHWM:"); ok {
			kib, _ := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), "kB")), 64)
			return kib / 1024
		}
	}
	return 0
}

func TestPeakMemory(t *testing.T) {
	const status = "Name:\ts3kor\nVmPeak:\t 2097152 kB\nVmHWM:\t   51712 kB\nVmRSS:\t   40960 kB\n"
	if got := highWaterMiB(status, "s3kor"); got != 50.5 {
		t.Errorf("highWaterMiB = %v, want 50.5", got)
	}
	if got := highWaterMiB("Name:\ts3kor\nState:\tZ (zombie)\n", "s3kor"); got != 0 {
		t.Errorf("highWaterMiB of an exited process = %v, want 0", got)
	}
	for _, name := range []string{"s3", "s3kor-base"} {
		if got := highWaterMiB(status, name); got != 0 {
			t.Errorf("highWaterMiB of s3kor's status for %s = %v, want 0: another process", name, got)
		}
	}
	long := strings.Replace(status, "s3kor", "s3kor-a-long-na", 1)
	if got := highWaterMiB(long, "s3kor-a-long-name"); got != 50.5 {
		t.Errorf("highWaterMiB of a name Linux cut to 15 bytes = %v, want 50.5", got)
	}
	got := peakMemory(os.Getpid(), filepath.Base(os.Args[0]))()
	if linux := runtime.GOOS == "linux"; linux != (got > 0) {
		t.Errorf("this process's peak on %s: %v MiB", runtime.GOOS, got)
	}
}
