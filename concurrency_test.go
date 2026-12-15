package main

import (
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alecthomas/kingpin"
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/service/s3"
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
		got := concurrentFlag(cmd)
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

// sethkor/s3kor#41: every command takes --concurrent, with the same default.
func TestEveryCommandHasConcurrentFlag(t *testing.T) {
	for _, cmd := range []*kingpin.CmdClause{rm, ls, cp, syncOp} {
		f := cmd.GetFlag("concurrent")
		if f == nil {
			t.Errorf("%s: no --concurrent flag", cmd.FullCommand())
			continue
		}
		if d := f.Model().Default; len(d) != 1 || d[0] != strconv.Itoa(DefaultConcurrent) {
			t.Errorf("%s: --concurrent default %q, want %d", cmd.FullCommand(), d, DefaultConcurrent)
		}
	}
}

// rm's --concurrent bounds the DeleteObjects calls in flight. The client's Send handler is replaced by a stub, so no
// request leaves the process.
func TestDeleteAllObjectsBoundedByConcurrent(t *testing.T) {
	const limit, batches = 3, 20
	var inFlight, peak int32
	svc := s3.New(offlineSession(t))
	svc.Handlers.Send.Clear()
	svc.Handlers.Send.PushBack(func(r *request.Request) {
		n := atomic.AddInt32(&inFlight, 1)
		for {
			p := atomic.LoadInt32(&peak)
			if n <= p || atomic.CompareAndSwapInt32(&peak, p, n) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		atomic.AddInt32(&inFlight, -1)
		r.HTTPResponse = &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("<DeleteResult></DeleteResult>")),
		}
	})

	bd := &BucketDeleter{
		source:  url.URL{Scheme: "s3", Host: "bucket"},
		quiet:   true,
		objects: make(chan []*s3.Object),
		svc:     svc,
		errors:  make(chan deleteError, limit),
		threads: make(semaphore, limit),
	}
	go func() {
		for i := 0; i < batches; i++ {
			bd.objects <- []*s3.Object{{Key: aws.String(strconv.Itoa(i))}}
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
	if bd.total != batches {
		t.Errorf("deleted %d objects, want %d", bd.total, batches)
	}
	if peak > limit {
		t.Errorf("%d DeleteObjects calls ran at once, want at most %d", peak, limit)
	}
}
