package main

import (
	"fmt"
	"net/http"
	"strconv"
	"sync"

	"github.com/alecthomas/kingpin/v2"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// DefaultConcurrent is the default for rm's and ls's --concurrent flag, and DefaultTransferConcurrent cp's and sync's:
// how many objects or files s3kor works on at once. Each one holds at least one open file descriptor (a network
// connection, plus the local file for cp and sync to or from disk), so it is bounded by the process's open file limit
// (ulimit -n; capConcurrent); see docs/concurrency.md. A copy of many small objects is mostly round trips, so it keeps getting
// faster well past 30 at once (sethkor/s3kor#73 measured 2.5 times faster at 100 than at 30). 256 is s5cmd's default
// worker count, which made it faster than s3kor's old 100 on many small objects (docs/performance.md); the part caps
// (maxDownloadParts, maxLargeUploads) keep memory bounded for large ones however high it goes.
const (
	DefaultConcurrent         = 30
	DefaultTransferConcurrent = 256
)

// concurrentValue is a kingpin flag value that accepts only a positive integer: zero would leave the worker
// semaphore with no slots, so the command would never start any work, and a negative size panics.
type concurrentValue int

func (c *concurrentValue) Set(s string) error {
	n, err := strconv.Atoi(s)
	if err != nil {
		return fmt.Errorf("--concurrent must be a whole number, got %q", s)
	}
	if n < 1 {
		return fmt.Errorf("--concurrent must be at least 1, got %d", n)
	}
	*c = concurrentValue(n)
	return nil
}

func (c *concurrentValue) String() string { return strconv.Itoa(int(*c)) }

// concurrentFlag adds the shared --concurrent (-c) flag to a command, with the default def.
func concurrentFlag(cmd *kingpin.CmdClause, def int, help string) *int {
	v := new(concurrentValue)
	cmd.Flag("concurrent", help).Short('c').Default(strconv.Itoa(def)).SetValue(v)
	return (*int)(v)
}

// parallelListingFlag adds the shared --parallel-listing flag to a command, on by default: --no-parallel-listing lists
// one page at a time, whatever -c is (BucketLister.serial).
func parallelListingFlag(cmd *kingpin.CmdClause) *bool {
	return cmd.Flag("parallel-listing", "List a large prefix by several folders or key ranges at once; "+
		"--no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order "+
		"(docs/concurrency.md)").Default("true").Bool()
}

// maxServerSideCopies caps the server-side copies in flight of an S3 to S3 copy with the same credentials: 1,000
// times --concurrent, as before, but no more than v0.2.2's default gave (30 x 1,000). S3 takes about 3,500 copies a
// second per prefix, so far fewer already reach that rate; more only adds SlowDown retries and connections
// (sethkor/s3kor#76).
const maxServerSideCopies = 30000

// serverSideCopies is how many server-side copies an S3 to S3 copy with the same credentials runs at once, for
// --concurrent threads: 1,000 times it, at most maxServerSideCopies, and capped by the open file limit.
func serverSideCopies(threads int) int {
	return capConcurrent(min(threads*1000, maxServerSideCopies), openFileLimit())
}

// openFileLimit is readOpenFileLimit; a variable so that tests can set the limit.
var openFileLimit = readOpenFileLimit

// capConcurrent returns n, or less if n would come near the open file limit: at most 80% of limit, which leaves room
// for the files and connections s3kor holds besides its workers (docs/concurrency.md). A limit of 0 is unknown or
// unlimited, and caps nothing.
func capConcurrent(n int, limit uint64) int {
	if limit == 0 {
		return n
	}
	most := int(limit * 8 / 10)
	if most < 1 {
		most = 1
	}
	if n > most {
		return most
	}
	return n
}

// defaultThreadLimit stands in for macOS's limit on a process's threads when it can't be read: the lowest one seen.
const defaultThreadLimit = 2048

// threadLimit is readThreadLimit, read once: it doesn't change while s3kor runs.
var threadLimit = sync.OnceValue(readThreadLimit)

// maxConnections is the most connections an S3 client has at once to one host on goos, or 0 for the SDK's own cap,
// 2,048 (DefaultHTTPTransportMaxConnsPerHost). On macOS it is a quarter of threads, the most threads the system allows a
// process (0 if unknown), and never more than the SDK's cap. Go checks a certificate there with a call into macOS that
// holds a thread until it returns (SecTrustEvaluateWithError, crypto/x509's root_darwin.go), and running out of threads
// ends the process. An S3 to S3 copy or move has two clients, the source's and the destination's, so a quarter each
// leaves half the threads (https://github.com/sethkor/s3kor/issues/353). More copies at once than that wait for a
// connection, as they do above the SDK's cap.
func maxConnections(goos string, threads int) int {
	if goos != "darwin" {
		return 0
	}
	if threads <= 0 {
		threads = defaultThreadLimit
	}
	return max(1, min(threads/4, awshttp.DefaultHTTPTransportMaxConnsPerHost))
}

// limitConnections caps the client's connections to one host, those still being opened included, at n. The HTTP
// client's other settings (proxy, TLS, timeouts) stay as they are. A client that isn't the SDK's BuildableClient, such
// as a test's stub, is left alone.
func limitConnections(o *s3.Options, n int) {
	b, ok := o.HTTPClient.(*awshttp.BuildableClient)
	if !ok {
		return
	}
	o.HTTPClient = b.WithTransportOptions(func(t *http.Transport) { t.MaxConnsPerHost = n })
}

// keepIdleConnections lets the client keep as many idle connections open as it may have at once to one host
// (MaxConnsPerHost: limitConnections' cap, or the SDK's 2,048), so call it after limitConnections. The SDK's client
// keeps 10 idle to a host and 100 in all (DefaultHTTPTransportMaxIdleConnsPerHost, MaxIdleConns) and closes the rest
// as they go idle. A copy through this machine (--dest-profile) goes from the source's client to the destination's
// for each object, and mv from one request to the next, so with more than 10 objects in flight a connection is often
// idle for a moment, and closing it costs the next request a TCP and TLS handshake
// (https://github.com/sethkor/s3kor/issues/419). An idle connection still closes after the transport's
// IdleConnTimeout, and there are never more of them than the cap on open ones. A transport without a cap (not the
// SDK's default), or a client that isn't the SDK's BuildableClient, is left alone.
func keepIdleConnections(o *s3.Options) {
	b, ok := o.HTTPClient.(*awshttp.BuildableClient)
	if !ok {
		return
	}
	o.HTTPClient = b.WithTransportOptions(func(t *http.Transport) {
		if t.MaxConnsPerHost > 0 {
			t.MaxIdleConnsPerHost, t.MaxIdleConns = t.MaxConnsPerHost, t.MaxConnsPerHost
		}
	})
}
