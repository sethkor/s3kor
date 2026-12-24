package main

import (
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// deleteBatchesAtStart is how many DeleteObjects calls run at once to begin with (fewer if --concurrent is lower).
// Every key of a batch seems to count towards the 3,500 writes a second S3 gives a partitioned prefix (Hadoop's S3A
// documentation says so, and s3kor's timings fit), so three batches of 1,000 already come near it. 30 at once were
// throttled so much that 100,000 deletes took 7 times as long as at 3
// (https://github.com/sethkor/s3kor/issues/342).
const deleteBatchesAtStart = 3

// deleteMaxAttempts and deleteMaxBackoff are a throttled DeleteObjects call's attempts and longest wait between two, and
// those of mv's DeleteObject: about 5 minutes of waits on average before it fails. Other requests may wait up to 300 s
// (newRetryer), which here left a few unlucky deletes holding up the whole command long after the throttling had passed.
// deleteLimit is what eases the load of the batches instead.
const (
	deleteMaxAttempts = 120
	deleteMaxBackoff  = 5 * time.Second
)

// deleteLimit bounds the DeleteObjects calls in flight, adapting to throttling: it starts at deleteBatchesAtStart,
// allows one more after each round (as many batches as the limit) that S3 took without throttling, up to
// --concurrent, and halves, to no less than 1, when S3 throttles. A bucket with more partitions so gets more at once.
type deleteLimit struct {
	mu       sync.Mutex
	freed    *sync.Cond // a place may be free
	limit    int        // how many may be in flight now
	most     int        // --concurrent
	inFlight int
	peak     int       // the most in flight at once in this round
	taken    int       // batches S3 has taken in this round
	lastCut  time.Time // when the limit was last halved; what was sent before it says nothing about the new limit
}

func newDeleteLimit(most int) *deleteLimit {
	l := &deleteLimit{limit: min(deleteBatchesAtStart, most), most: most}
	l.freed = sync.NewCond(&l.mu)
	return l
}

// acquire waits for a place, which release gives back.
func (l *deleteLimit) acquire() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.inFlight >= l.limit {
		l.freed.Wait()
	}
	l.inFlight++
	l.peak = max(l.peak, l.inFlight)
}

func (l *deleteLimit) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.inFlight--
	l.freed.Broadcast()
}

// succeeded counts a batch S3 took, on an attempt sent at sent, before its release. A round that never used
// every place (the listing can't keep up, say) doesn't raise the limit: it says nothing about more at once.
func (l *deleteLimit) succeeded(sent time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if sent.Before(l.lastCut) {
		return
	}
	if l.taken++; l.taken < l.limit {
		return
	}
	if l.peak >= l.limit && l.limit < l.most {
		l.limit++
		l.freed.Broadcast()
	}
	l.taken, l.peak = 0, l.inFlight
}

// throttled halves the limit for an attempt sent at sent that S3 throttled, unless it was sent before the last halving:
// the batches in flight together are often throttled together, and that is one sign, not several.
func (l *deleteLimit) throttled(sent time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if sent.Before(l.lastCut) {
		return
	}
	l.limit = max(1, l.limit/2)
	l.taken, l.peak = 0, l.inFlight
	l.lastCut = time.Now()
}

// deleteThrottleBackoff gives a throttled delete's waits: random, up to 1 s, doubling to deleteMaxBackoff.
var deleteThrottleBackoff = retry.NewStandard(func(o *retry.StandardOptions) {
	o.MaxBackoff = deleteMaxBackoff
	o.Throttles = []retry.IsErrorThrottle{retryThrottles}
})

// throttleCode reports whether an error code, as DeleteObjects gives for a key it couldn't delete, is throttling.
func throttleCode(code string) bool {
	return retryThrottles.IsErrorThrottle(&smithy.GenericAPIError{Code: code}) == aws.TrueTernary
}

// deleteRetryer is one DeleteObjects call's retryer, or one of mv's DeleteObject calls', which has no limit (nil): every
// request's (boundedRetryer), but for throttling, which gets deleteMaxAttempts and deleteThrottleBackoff and is told to
// limit, and doesn't use up the attempts other errors get.
// The SDK calls RetryDelay from the one goroutine that makes the call.
type deleteRetryer struct {
	boundedRetryer
	limit *deleteLimit
	sent  time.Time // when the current attempt was sent, or will be after its wait (but for an X-Amz-Retry-After)
	other int       // failures so far that weren't throttling
}

// newDeleteRetryer makes the retryer of a call about to be sent; limit is nil for one it doesn't bound.
func newDeleteRetryer(limit *deleteLimit) *deleteRetryer {
	return &deleteRetryer{boundedRetryer: newBoundedRetryer(), limit: limit, sent: time.Now()}
}

// use is the S3 client option that gives one call the retryer.
func (r *deleteRetryer) use(o *s3.Options) { o.Retryer = r }

func (r *deleteRetryer) MaxAttempts() int { return deleteMaxAttempts }

func (r *deleteRetryer) RetryDelay(attempt int, err error) (time.Duration, error) {
	var delay time.Duration
	var delayErr error
	if r.throttle.IsErrorThrottle(err) == aws.TrueTernary {
		if r.limit != nil {
			r.limit.throttled(r.sent)
		}
		delay, delayErr = deleteThrottleBackoff.RetryDelay(attempt, err)
	} else {
		r.other++
		delay, delayErr = r.delay(r.other, err)
	}
	if delayErr != nil {
		return 0, delayErr
	}
	logRetry(attempt, err, delay)
	r.sent = time.Now().Add(delay)
	return delay, nil
}
