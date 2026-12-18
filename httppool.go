package main

import (
	"net/http"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
)

// transferConnections is how many idle connections cp and sync keep for reuse with threads objects or files in
// flight: one per thread, plus one per part slot that large downloads can hold on top (maxDownloadParts). Large
// uploads aren't counted: each can run transferConcurrency parts at once, so they may use more connections than
// this, and those above it simply aren't kept when they go idle. The SDK's default keeps only 10 per host
// (awshttp.DefaultHTTPTransportMaxIdleConnsPerHost), so past -c 10 a connection freed while 10 were idle was closed,
// and the next request paid for a new one, TCP and TLS handshakes included.
func transferConnections(threads int) int {
	return threads + maxDownloadParts
}

// withConnectionPool returns sess with its HTTP client keeping up to conns idle connections, per host and in all,
// or sess itself if its client isn't the SDK's (a test's stub). LoadDefaultConfig leaves the client nil unless the
// profile has a CA bundle, and each S3 client then makes its own BuildableClient (s3's resolveHTTPClient), so nil
// starts from a new one, as the S3 client would. Only how many idle connections are kept changes: the SDK's other
// transport settings, a custom CA bundle included, stay as they were, and the S3 client still applies its own
// timeouts on top.
func withConnectionPool(sess *awsSession, conns int) *awsSession {
	var client *awshttp.BuildableClient
	switch c := sess.cfg.HTTPClient.(type) {
	case nil:
		client = awshttp.NewBuildableClient()
	case *awshttp.BuildableClient:
		client = c
	default:
		return sess
	}
	pooled := *sess
	pooled.cfg.HTTPClient = client.WithTransportOptions(func(t *http.Transport) {
		t.MaxIdleConns = conns
		t.MaxIdleConnsPerHost = conns
	})
	return &pooled
}
