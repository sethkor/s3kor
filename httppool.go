package main

import (
	"net/http"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
)

// transferConnections is how many idle connections cp and sync keep for reuse with threads objects or files in
// flight: one per thread, plus one per part slot that large transfers can hold on top (maxDownloadParts, which the
// uploads of large files stay under too). The SDK's default keeps only 10 per host
// (awshttp.DefaultHTTPTransportMaxIdleConnsPerHost), so past -c 10 most workers closed their connection after each
// request and opened a new one, TCP and TLS handshakes included, for the next.
func transferConnections(threads int) int {
	return threads + maxDownloadParts
}

// withConnectionPool returns sess with its HTTP client keeping up to conns idle connections, per host and in all,
// or sess itself if its client isn't the SDK's default (a test's stub). Only how many idle connections are kept
// changes: the SDK's other transport settings, a custom CA bundle included, stay as they were.
func withConnectionPool(sess *awsSession, conns int) *awsSession {
	client, ok := sess.cfg.HTTPClient.(*awshttp.BuildableClient)
	if !ok {
		return sess
	}
	pooled := *sess
	pooled.cfg.HTTPClient = client.WithTransportOptions(func(t *http.Transport) {
		t.MaxIdleConns = conns
		t.MaxIdleConnsPerHost = conns
	})
	return &pooled
}
