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
// a thread while it waits, so many at once make the runtime start about as many threads.
func TestSystemVerifyHoldsThreads(t *testing.T) {
	const checks = 300 // far from macOS's 4,096 threads a process
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	cert := srv.Certificate()
	srv.Close()

	threads := pprof.Lookup("threadcreate")
	before := threads.Count()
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
	if n := threads.Count() - before; n < checks/2 {
		t.Errorf("%d certificate checks at once started %d threads (%d before), want at least %d", checks, n, before, checks/2)
	}
}
