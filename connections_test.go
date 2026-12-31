package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// clientTransport is the transport settings of an S3 client's HTTP client.
func clientTransport(t *testing.T, c *s3.Client) *http.Transport {
	t.Helper()
	b, ok := c.Options().HTTPClient.(*awshttp.BuildableClient)
	if !ok {
		t.Fatalf("the S3 client's HTTP client is %T, want a BuildableClient", c.Options().HTTPClient)
	}
	return b.GetTransport()
}

// An S3 to S3 copy or move has two clients, and on macOS each connection being opened can hold a thread, of a limit that
// differs between Macs (https://github.com/sethkor/s3kor/issues/353).
func TestMaxConnections(t *testing.T) {
	for _, tc := range []struct {
		goos          string
		threads, want int
	}{
		{"darwin", 4096, 1024},
		{"darwin", 2048, 512},
		{"darwin", 0, 512}, // the limit can't be read
		{"darwin", 1 << 20, awshttp.DefaultHTTPTransportMaxConnsPerHost},
		{"darwin", 1, 1}, // never 0, which is no cap
		{"linux", 0, 0},
		{"windows", 0, 0},
	} {
		if n := maxConnections(tc.goos, tc.threads); n != tc.want {
			t.Errorf("maxConnections(%s, %d) = %d, want %d", tc.goos, tc.threads, n, tc.want)
		}
	}
}

// The limit is read on macOS, and on no other system.
func TestReadThreadLimit(t *testing.T) {
	if n := readThreadLimit(); (n > 0) != (runtime.GOOS == "darwin") {
		t.Errorf("readThreadLimit() = %d on %s", n, runtime.GOOS)
	}
}

// Every session's clients get the cap, --no-verify-ssl's included, and so does the side pool made from one.
func TestS3ClientConnectionCap(t *testing.T) {
	want := awshttp.DefaultHTTPTransportMaxConnsPerHost
	if n := maxConnections(runtime.GOOS, threadLimit()); n > 0 {
		want = n
	}
	insecure := insecureHTTPClient()
	for name, sess := range map[string]*awsSession{
		"default":         offlineSession(t),
		"--no-verify-ssl": offlineSessionWith(t, insecure),
	} {
		c := sess.s3Client()
		tr := clientTransport(t, c)
		if tr.MaxConnsPerHost != want {
			t.Errorf("%s: at most %d connections to a host, want %d", name, tr.MaxConnsPerHost, want)
		}
		if tr.MaxIdleConnsPerHost != want || tr.MaxIdleConns != want {
			t.Errorf("%s: keeps %d idle connections to a host and %d in all, want %d of each", name,
				tr.MaxIdleConnsPerHost, tr.MaxIdleConns, want)
		}
		var o s3.Options
		sidePool(c).(withOptions).opt(&o)
		side := o.HTTPClient.(*awshttp.BuildableClient).GetTransport()
		if got := side.MaxConnsPerHost; got != want {
			t.Errorf("%s: at most %d connections to a host in the side pool, want %d", name, got, want)
		}
		if side.MaxIdleConnsPerHost != want || side.MaxIdleConns != want || side.IdleConnTimeout != sideIdleTimeout {
			t.Errorf("%s: the side pool keeps %d idle connections to a host and %d in all for %s, want %d of each for %s",
				name, side.MaxIdleConnsPerHost, side.MaxIdleConns, side.IdleConnTimeout, want, sideIdleTimeout)
		}
		if got := tr.TLSClientConfig.InsecureSkipVerify; got != (name == "--no-verify-ssl") {
			t.Errorf("%s: InsecureSkipVerify = %v", name, got)
		}
	}
}

// The idle pool follows the cap, whichever it is, and nothing else changes; a transport without a cap, and a client
// that isn't the SDK's, are left alone.
func TestKeepIdleConnections(t *testing.T) {
	o := s3.Options{HTTPClient: awshttp.NewBuildableClient().WithReadTimeout(9 * time.Second)}
	keepIdleConnections(&o)
	got := o.HTTPClient.(*awshttp.BuildableClient)
	tr := got.GetTransport()
	if n := awshttp.DefaultHTTPTransportMaxConnsPerHost; tr.MaxConnsPerHost != n || tr.MaxIdleConnsPerHost != n ||
		tr.MaxIdleConns != n || tr.IdleConnTimeout != awshttp.DefaultHTTPTransportIdleConnTimeout {
		t.Errorf("the SDK's cap: %d at once, %d idle to a host, %d idle in all, for %s", tr.MaxConnsPerHost,
			tr.MaxIdleConnsPerHost, tr.MaxIdleConns, tr.IdleConnTimeout)
	}
	if d, ok := got.GetReadTimeout(); !ok || d != 9*time.Second {
		t.Errorf("read timeout = %v, %v, want 9s", d, ok)
	}

	limitConnections(&o, 5)
	keepIdleConnections(&o)
	tr = o.HTTPClient.(*awshttp.BuildableClient).GetTransport()
	if tr.MaxConnsPerHost != 5 || tr.MaxIdleConnsPerHost != 5 || tr.MaxIdleConns != 5 {
		t.Errorf("a cap of 5: %d at once, %d idle to a host, %d idle in all", tr.MaxConnsPerHost, tr.MaxIdleConnsPerHost,
			tr.MaxIdleConns)
	}

	o = s3.Options{HTTPClient: awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		tr.MaxConnsPerHost = 0
	})}
	keepIdleConnections(&o)
	tr = o.HTTPClient.(*awshttp.BuildableClient).GetTransport()
	if tr.MaxIdleConnsPerHost != awshttp.DefaultHTTPTransportMaxIdleConnsPerHost ||
		tr.MaxIdleConns != awshttp.DefaultHTTPTransportMaxIdleConns {
		t.Errorf("no cap: %d idle to a host, %d idle in all, want the SDK's", tr.MaxIdleConnsPerHost, tr.MaxIdleConns)
	}

	stub := httpClientFunc(func(*http.Request) (*http.Response, error) { return nil, nil })
	o = s3.Options{HTTPClient: stub}
	keepIdleConnections(&o)
	if _, ok := o.HTTPClient.(httpClientFunc); !ok {
		t.Errorf("a stub HTTP client was replaced with %T", o.HTTPClient)
	}
}

// More requests at once than the SDK keeps idle connections (10 to a host), twice: the second lot reuses the first's
// connections, where the SDK's own pool would have closed all but 10 and opened as many again
// (https://github.com/sethkor/s3kor/issues/419).
func TestIdleConnectionsReused(t *testing.T) {
	const atOnce = 30
	// Each lot's requests are answered together, once all have arrived, so each has a connection of its own.
	var (
		mu      sync.Mutex
		waiting int
		gate    = make(chan struct{})
		opened  atomic.Int32
	)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		mu.Lock()
		g := gate
		if waiting++; waiting == atOnce {
			close(gate)
			gate, waiting = make(chan struct{}), 0
		}
		mu.Unlock()
		<-g
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	c := sessionFor(t, srv.URL, false, false, false).s3Client()
	for lot := 1; lot <= 2; lot++ {
		var wg sync.WaitGroup
		for range atOnce {
			wg.Go(func() {
				if _, err := c.HeadObject(context.Background(), &s3.HeadObjectInput{
					Bucket: aws.String("b"), Key: aws.String("k")}); err != nil {
					t.Errorf("HeadObject: %v", err)
				}
			})
		}
		wg.Wait()
		if n := opened.Load(); n != atOnce {
			t.Fatalf("after lot %d of %d requests at once: %d connections opened, want %d", lot, atOnce, n, atOnce)
		}
	}
}

func TestLimitConnectionsKeepsSettings(t *testing.T) {
	proxied := errors.New("proxy asked")
	b := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		tr.TLSHandshakeTimeout = 7 * time.Second
		tr.TLSClientConfig.RootCAs = x509.NewCertPool()
		tr.Proxy = func(*http.Request) (*url.URL, error) { return nil, proxied }
	}).WithReadTimeout(9 * time.Second)
	o := s3.Options{HTTPClient: b}
	limitConnections(&o, 5)
	got := o.HTTPClient.(*awshttp.BuildableClient)
	tr := got.GetTransport()
	if tr.MaxConnsPerHost != 5 || tr.TLSHandshakeTimeout != 7*time.Second || tr.TLSClientConfig.RootCAs == nil ||
		!tr.ForceAttemptHTTP2 {
		t.Errorf("transport settings changed: %+v", tr)
	}
	if _, err := tr.Proxy(nil); err != proxied {
		t.Errorf("the proxy setting was lost: %v", err)
	}
	if d, ok := got.GetReadTimeout(); !ok || d != 9*time.Second {
		t.Errorf("read timeout = %v, %v, want 9s", d, ok)
	}
	if n := b.GetTransport().MaxConnsPerHost; n != awshttp.DefaultHTTPTransportMaxConnsPerHost {
		t.Errorf("the client it was given now has a cap of %d", n)
	}

	stub := httpClientFunc(func(*http.Request) (*http.Response, error) { return nil, nil })
	o = s3.Options{HTTPClient: stub}
	limitConnections(&o, 5)
	if _, ok := o.HTTPClient.(httpClientFunc); !ok {
		t.Errorf("a stub HTTP client was replaced with %T", o.HTTPClient)
	}
}

// Many requests at once on new connections: no more than the cap check a certificate at the same time.
func TestLimitConnectionsBoundsHandshakes(t *testing.T) {
	const limit, requests = 4, 40
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Connection", "close") // so that every request needs a handshake
	}))
	defer srv.Close()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())

	var now, peak, handshakes atomic.Int32
	client := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		tr.Proxy = nil
		tr.TLSClientConfig.RootCAs = roots
		tr.TLSClientConfig.NextProtos = []string{"http/1.1"} // one request a connection
		tr.ForceAttemptHTTP2 = false
		tr.TLSClientConfig.VerifyConnection = func(tls.ConnectionState) error {
			handshakes.Add(1)
			n := now.Add(1)
			defer now.Add(-1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			time.Sleep(20 * time.Millisecond) // a slow certificate check, so that they overlap
			return nil
		}
	})
	sess := offlineSessionWith(t, client)
	sess.endpoint = aws.String(srv.URL)
	c := sess.s3Client(func(o *s3.Options) { limitConnections(o, limit) })

	var wg sync.WaitGroup
	for range requests {
		wg.Go(func() {
			if _, err := c.HeadObject(context.Background(), &s3.HeadObjectInput{
				Bucket: aws.String("b"), Key: aws.String("k")}); err != nil {
				t.Errorf("HeadObject: %v", err)
			}
		})
	}
	wg.Wait()
	if p := peak.Load(); p > limit {
		t.Errorf("%d certificates checked at once, want at most %d", p, limit)
	}
	if n := handshakes.Load(); n < requests {
		t.Errorf("%d handshakes for %d requests: the requests shared connections, so this proves nothing", n, requests)
	}
}
