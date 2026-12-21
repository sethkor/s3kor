package main

import (
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestConcurrentFlagDefaultAndValidation(t *testing.T) {
	tests := []struct {
		args    []string
		want    int
		wantErr bool
	}{
		{nil, DefaultConcurrent, false},
		{[]string{"-c", "7"}, 7, false},
		{[]string{"--concurrent=1"}, 1, false},
		{[]string{"-c", "0"}, 0, true},
		{[]string{"--concurrent=-3"}, 0, true},
		{[]string{"-c", "many"}, 0, true},
	}
	for _, tt := range tests {
		a := kingpin.New("test", "")
		a.Terminate(nil)
		cmd := a.Command("run", "")
		got := concurrentFlag(cmd, DefaultConcurrent, "")
		_, err := a.Parse(append([]string{"run"}, tt.args...))
		if tt.wantErr {
			if err == nil {
				t.Errorf("args %q: want an error, got none (value %d)", tt.args, *got)
			}
			continue
		}
		if err != nil {
			t.Errorf("args %q: %v", tt.args, err)
			continue
		}
		if *got != tt.want {
			t.Errorf("args %q: concurrent = %d, want %d", tt.args, *got, tt.want)
		}
	}
}

// sethkor/s3kor#41: every command takes --concurrent; sethkor/s3kor#73: cp and sync default to more than rm and ls.
func TestEveryCommandHasConcurrentFlag(t *testing.T) {
	for cmd, want := range map[*kingpin.CmdClause]int{
		rm: DefaultConcurrent, ls: DefaultConcurrent, cp: DefaultTransferConcurrent, syncOp: DefaultTransferConcurrent,
		mvCmd: DefaultTransferConcurrent,
	} {
		f := cmd.GetFlag("concurrent")
		if f == nil {
			t.Errorf("%s: no --concurrent flag", cmd.FullCommand())
			continue
		}
		if d := f.Model().Default; len(d) != 1 || d[0] != strconv.Itoa(want) {
			t.Errorf("%s: --concurrent default %q, want %d", cmd.FullCommand(), d, want)
		}
	}
}

// cp's and sync's default is s5cmd's worker count (README, Performance), and the open file limits Go raises to at
// start on a stock macOS (kern.maxfilesperproc, 10240 or more) and Linux (1024 at the least) leave it uncapped, so
// it prints no "near the open file limit" warning. Windows has no limit to read (0).
func TestDefaultTransferConcurrent(t *testing.T) {
	if DefaultTransferConcurrent != 256 {
		t.Errorf("DefaultTransferConcurrent = %d, want 256", DefaultTransferConcurrent)
	}
	for _, limit := range []uint64{0, 1024, 10240, 61440, 524288} {
		if got := capConcurrent(DefaultTransferConcurrent, limit); got != DefaultTransferConcurrent {
			t.Errorf("capConcurrent(%d, %d) = %d: the default would be capped", DefaultTransferConcurrent, limit, got)
		}
	}
}

func TestCapConcurrent(t *testing.T) {
	tests := []struct {
		n     int
		limit uint64
		want  int
	}{
		{100, 0, 100},     // unknown or unlimited
		{100, 10240, 100}, // macOS once Go has raised the limit
		{100, 256, 100},   // under 80% of the limit: unchanged
		{300, 256, 204},   // capped at 80%
		{30000, 1024, 819},
		{5, 1, 1}, // never below 1
	}
	for _, tt := range tests {
		if got := capConcurrent(tt.n, tt.limit); got != tt.want {
			t.Errorf("capConcurrent(%d, %d) = %d, want %d", tt.n, tt.limit, got, tt.want)
		}
	}
}

// rm's --concurrent bounds the DeleteObjects calls in flight. The client's HTTP client is a stub, so no request leaves
// the process.
func TestDeleteAllObjectsBoundedByConcurrent(t *testing.T) {
	const limit, batches = 3, 20
	var inFlight, peak int32
	svc := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
		n := atomic.AddInt32(&inFlight, 1)
		for {
			p := atomic.LoadInt32(&peak)
			if n <= p || atomic.CompareAndSwapInt32(&peak, p, n) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		atomic.AddInt32(&inFlight, -1)
		return okResponse("<DeleteResult></DeleteResult>"), nil
	})).s3Client()

	bd := &BucketDeleter{
		source:  url.URL{Scheme: "s3", Host: "bucket"},
		rep:     &recordingReporter{},
		objects: make(chan []types.Object),
		svc:     svc,
		errors:  make(chan deleteError, limit),
		threads: make(semaphore, limit),
	}
	go func() {
		for i := 0; i < batches; i++ {
			bd.objects <- []types.Object{{Key: aws.String(strconv.Itoa(i))}}
		}
		close(bd.objects)
	}()
	bd.ewg.Add(1)
	go bd.collectErrors()
	bd.deleteAllObjects(false)
	bd.ewg.Wait()

	if len(bd.errorList.errorList) > 0 {
		t.Fatalf("deleteAllObjects: %v", bd.errorList)
	}
	if n := len(bd.rep.(*recordingReporter).events); n != batches {
		t.Errorf("deleted %d objects, want %d", n, batches)
	}
	if peak > limit {
		t.Errorf("%d DeleteObjects calls ran at once, want at most %d", peak, limit)
	}
}

// sync --delete's DeleteObjects calls are bounded by -c too, for a server-side sync, whose copies run at many times -c
// (https://github.com/sethkor/s3kor/issues/146).
func TestSyncDeleteObjectsBoundedByConcurrent(t *testing.T) {
	const limit, batches = 2, 12
	var inFlight, peak int32
	rep := &recordingReporter{}
	sy, err := NewSync(false, "s3://src/p/", "s3://dst/mirror", limit, rep,
		offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
			n := atomic.AddInt32(&inFlight, 1)
			for {
				p := atomic.LoadInt32(&peak)
				if n <= p || atomic.CompareAndSwapInt32(&peak, p, n) {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
			atomic.AddInt32(&inFlight, -1)
			return okResponse("<DeleteResult></DeleteResult>"), nil
		})), uploadTemplate(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	sy.threads = make(semaphore, serverSideCopies(limit)) // as syncS3ToS3 has left it when the deletes start
	keys := make([]string, batches*deleteBatchSize)
	for i := range keys {
		keys[i] = "mirror/" + strconv.Itoa(i)
	}
	atomic.StoreInt32(&peak, 0)
	waitOrFail(t, func() { sy.deleteObjects(keys) })
	if len(sy.errorList.errorList) > 0 {
		t.Fatalf("deleteObjects: %v", sy.errorList.errorList)
	}
	if n := len(rep.events); n != len(keys) {
		t.Errorf("deleted %d objects, want %d", n, len(keys))
	}
	if peak > limit {
		t.Errorf("%d DeleteObjects calls ran at once, want at most %d", peak, limit)
	}
}

// sethkor/s3kor#76: an S3 to S3 copy with the same credentials runs 1,000 times --concurrent copies, at most 30,000.
func TestServerSideCopies(t *testing.T) {
	saved := openFileLimit
	t.Cleanup(func() { openFileLimit = saved })
	openFileLimit = func() uint64 { return 0 }
	for n, want := range map[int]int{1: 1000, 30: 30000, 100: 30000, 400: 30000} {
		if got := serverSideCopies(n); got != want {
			t.Errorf("serverSideCopies(%d) = %d, want %d", n, got, want)
		}
	}
	openFileLimit = func() uint64 { return 10240 }
	if got := serverSideCopies(100); got != 8192 {
		t.Errorf("with a limit of 10240: %d, want 8192", got)
	}
}
