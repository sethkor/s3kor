package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"time"
)

// interrupts is what an interrupt (streamSignals) has this process do before it ends: the temporary files are removed
// (unfinished), and the uploads and copies in flight end, each aborting its multipart upload, whose parts S3 would
// otherwise keep, and bill for. The process then ends as it would have without this, by the signal. A second interrupt
// ends it at once. Uploads from stdin and --tar to S3 have their own (streamContext).
var interrupts = newInterrupter()

type interrupter struct {
	once   sync.Once
	ctx    context.Context // cancelled by an interrupt
	cancel context.CancelFunc

	mu       sync.Mutex
	stopped  bool
	inFlight int           // uploads and copies
	idle     chan struct{} // closed once stopped and none is in flight
}

func newInterrupter() *interrupter {
	i := &interrupter{idle: make(chan struct{})}
	i.ctx, i.cancel = context.WithCancel(context.Background())
	return i
}

// catch has the first interrupt from now on handled; until it is called, one ends the process as ever.
func (i *interrupter) catch() {
	i.once.Do(func() {
		sigs := streamSignals()
		if len(sigs) == 0 {
			return
		}
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, sigs...)
		go func() {
			sig := <-ch
			signal.Reset(sigs...) // first: the removal can hang, on a network share that has gone
			unfinished.remove()
			// A little longer than an abort is given, so that one that gets no answer still says what it left.
			i.stop(streamAbortTimeout + 5*time.Second)
			if p, err := os.FindProcess(os.Getpid()); err == nil && p.Signal(sig) == nil {
				time.Sleep(time.Second) // for the signal to end the process
			}
			os.Exit(exitFailed) // Windows, where a process can't signal itself
		}()
	})
}

// stop cancels the uploads and copies in flight, and waits up to limit for them to end.
func (i *interrupter) stop(limit time.Duration) {
	i.mu.Lock()
	i.stopped = true
	waiting := i.inFlight > 0
	i.mu.Unlock()
	i.cancel()
	if waiting {
		select {
		case <-i.idle:
		case <-time.After(limit):
		}
	}
}

// interruptible runs upload, a write of the destination object key, with a context that an interrupt cancels. After one,
// it doesn't return: the process is about to end, so nothing more is started or reported, but for the command that aborts
// an upload that couldn't be aborted.
func (cp *BucketCopier) interruptible(key string, upload func(ctx context.Context) error) error {
	i := interrupts
	i.catch()
	i.mu.Lock()
	if i.stopped {
		i.mu.Unlock()
		select {}
	}
	i.inFlight++
	i.mu.Unlock()

	err := upload(i.ctx)

	i.mu.Lock()
	i.inFlight--
	if !i.stopped {
		i.mu.Unlock()
		return err
	}
	if left := cp.withLeftover(key, err); errors.As(left, new(*leftoverUpload)) {
		_, _ = fmt.Fprintln(os.Stderr, left)
	}
	if i.inFlight == 0 {
		close(i.idle)
	}
	i.mu.Unlock()
	select {}
}
