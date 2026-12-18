package main

import (
	"context"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
)

// The SDK's default client gets the idle pool, its other transport settings kept; the session it came from keeps the
// SDK's default; a client that isn't the SDK's (a test stub) is left alone.
func TestWithConnectionPool(t *testing.T) {
	base := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) { tr.MaxConnsPerHost = 7 })
	sess := &awsSession{cfg: aws.Config{HTTPClient: base}, accelerate: true}
	got := withConnectionPool(sess, 456)
	tr := got.cfg.HTTPClient.(*awshttp.BuildableClient).GetTransport()
	if tr.MaxIdleConns != 456 || tr.MaxIdleConnsPerHost != 456 {
		t.Errorf("idle connections %d, per host %d; want 456 and 456", tr.MaxIdleConns, tr.MaxIdleConnsPerHost)
	}
	if tr.MaxConnsPerHost != 7 {
		t.Errorf("MaxConnsPerHost %d, want 7 kept", tr.MaxConnsPerHost)
	}
	if !got.accelerate {
		t.Error("the session's other settings were lost")
	}
	if n := base.GetTransport().MaxIdleConnsPerHost; n != awshttp.DefaultHTTPTransportMaxIdleConnsPerHost {
		t.Errorf("the original client changed: %d idle per host", n)
	}

	stub := &awsSession{cfg: aws.Config{HTTPClient: httpClientFunc(func(*http.Request) (*http.Response, error) {
		return okResponse(""), nil
	})}}
	if withConnectionPool(stub, 456) != stub {
		t.Error("a stub client was replaced")
	}
}

// LoadDefaultConfig, as getAwsSession and destinationSession call it, gives the SDK's BuildableClient, which is what
// withConnectionPool resizes: if a new SDK gave something else, the pool would silently stay at the SDK's 10.
func TestDefaultConfigClientIsBuildable(t *testing.T) {
	cfg, err := config.LoadDefaultConfig(context.Background(), config.WithRegion("us-east-1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cfg.HTTPClient.(*awshttp.BuildableClient); !ok {
		t.Errorf("HTTPClient is %T, want *awshttp.BuildableClient", cfg.HTTPClient)
	}
}

func TestTransferConnections(t *testing.T) {
	for _, tt := range []struct{ threads, want int }{{1, 1 + maxDownloadParts}, {256, 256 + maxDownloadParts}} {
		if got := transferConnections(tt.threads); got != tt.want {
			t.Errorf("transferConnections(%d) = %d, want %d", tt.threads, got, tt.want)
		}
	}
}
