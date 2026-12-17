package main

import "sync"

// /Some semaphore components to be used
type empty struct{}
type semaphore chan empty

// acquire n resources
func (s semaphore) acquire(n int) {
	e := empty{}
	for i := 0; i < n; i++ {
		s <- e
	}
}

// release n resources
func (s semaphore) release(n int) {
	for i := 0; i < n; i++ {
		<-s
	}
}

// partSemaphore is a semaphore whose acquire takes n slots as one: a waiter holds the lock while it collects its
// slots, so two waiters never each hold some of what they need with none left for either, which acquiring one slot
// at a time could do once several large downloads wait at once (https://github.com/sethkor/s3kor/issues/87). Waiters
// are served one at a time, in the order they get the lock; release needs no lock.
type partSemaphore struct {
	mu    sync.Mutex
	slots semaphore
}

func newPartSemaphore(n int) *partSemaphore {
	return &partSemaphore{slots: make(semaphore, n)}
}

// acquire takes n slots, n at most the capacity, blocking until all are free.
func (p *partSemaphore) acquire(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.slots.acquire(n)
}

// release gives back n slots taken by acquire.
func (p *partSemaphore) release(n int) {
	p.slots.release(n)
}
