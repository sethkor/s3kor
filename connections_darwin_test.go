package main

import (
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"sync"
	"testing"
)

// Why macOS has a lower connection cap (maxDarwinConnections): each certificate check against the system's roots holds
// a thread while it waits, so many at once need about as many threads. It counts every thread the runtime has started,
// not only new ones, as the checks also use idle threads that earlier tests left.
func TestSystemVerifyHoldsThreads(t *testing.T) {
	const checks = 300 // far from macOS's 4,096 threads a process
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	cert := srv.Certificate()
	srv.Close()

	threads := pprof.Lookup("threadcreate")
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range checks {
		wg.Go(func() {
			<-start
			if _, err := cert.Verify(x509.VerifyOptions{DNSName: "example.com"}); err == nil {
				t.Error("the test server's certificate passed the system's check")
			}
		})
	}
	close(start)
	wg.Wait()
	if n := threads.Count(); n < checks/2 {
		t.Errorf("%d threads after %d certificate checks at once, want at least %d", n, checks, checks/2)
	}
}
