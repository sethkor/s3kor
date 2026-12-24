package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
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

// An S3 to S3 copy or move has two clients, and on macOS each connection being opened can hold a thread, of 4,096
// (https://github.com/sethkor/s3kor/issues/353).
func TestMaxConnections(t *testing.T) {
	const threads = 4096 // kern.num_taskthreads
	if n := maxConnections("darwin"); n < 1 || 2*n > threads/2 {
		t.Errorf("maxConnections(darwin) = %d: two clients' connections should need at most half of %d threads", n, threads)
	}
	for _, goos := range []string{"linux", "windows"} {
		if n := maxConnections(goos); n != 0 {
			t.Errorf("maxConnections(%s) = %d, want 0, the SDK's own cap", goos, n)
		}
	}
}

// Every session's clients get the cap, --no-verify-ssl's included, and so does the side pool made from one.
func TestS3ClientConnectionCap(t *testing.T) {
	want := awshttp.DefaultHTTPTransportMaxConnsPerHost
	if n := maxConnections(runtime.GOOS); n > 0 {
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
		var o s3.Options
		sidePool(c).(withOptions).opt(&o)
		if got := o.HTTPClient.(*awshttp.BuildableClient).GetTransport().MaxConnsPerHost; got != want {
			t.Errorf("%s: at most %d connections to a host in the side pool, want %d", name, got, want)
		}
		if got := tr.TLSClientConfig.InsecureSkipVerify; got != (name == "--no-verify-ssl") {
			t.Errorf("%s: InsecureSkipVerify = %v", name, got)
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
