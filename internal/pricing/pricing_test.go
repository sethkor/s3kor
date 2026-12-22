package pricing

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/pricing"
)

// insecureHTTPClient is the session's HTTP client under --no-verify-ssl, as the root package's insecureHTTPClient
// (transfer.go) makes it.
func insecureHTTPClient() *awshttp.BuildableClient {
	return awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		if tr.TLSClientConfig == nil {
			tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		tr.TLSClientConfig.InsecureSkipVerify = true //nolint:gosec // as --no-verify-ssl does
	})
}

// The Price List Query API is served from three Regions; the nearest is used.
func TestPricingRegion(t *testing.T) {
	for region, want := range map[string]string{"us-east-1": "us-east-1", "us-west-2": "us-east-1",
		"ca-central-1": "us-east-1", "sa-east-1": "us-east-1", "eu-west-1": "eu-central-1", "me-south-1": "eu-central-1",
		"af-south-1": "eu-central-1", "il-central-1": "eu-central-1", "ap-southeast-2": "ap-south-1",
		"ap-northeast-1": "ap-south-1"} {
		if got := pricingRegion(region); got != want {
			t.Errorf("pricingRegion(%s) = %s, want %s", region, got, want)
		}
	}
}

// A usage type matches with or without a Region prefix, but not with another word in front, or another name.
func TestIsUsage(t *testing.T) {
	for _, tc := range []struct {
		usage, want string
		ok          bool
	}{
		{"Requests-Tier3", "Requests-Tier3", true},
		{"APS2-Requests-Tier3", "Requests-Tier3", true},
		{"EU-Requests-Tier3", "Requests-Tier3", true},
		{"USE1-Requests-INT-AA-Tier3", "Requests-INT-AA-Tier3", true},
		{"APS2-Requests-INT-Tier6", "Requests-Tier6", false},
		{"Vectors-TimedStorage-ByteHrs", "TimedStorage-ByteHrs", false},
		{"USE1-Files-TimedStorage-ByteHrs", "TimedStorage-ByteHrs", false},
		{"APS2-TimedStorage-INT-AA-ByteHrs", "TimedStorage-ByteHrs", false},
		{"APS2-Vectors-Request-Tier3", "Requests-Tier3", false},
	} {
		if got := isUsage(tc.usage, tc.want); got != tc.ok {
			t.Errorf("isUsage(%s, %s) = %v, want %v", tc.usage, tc.want, got, tc.ok)
		}
	}
}

// FindPrice gives no price when more than one listed price matches and they differ, as GetProducts' order can't
// pick one; the same price listed twice is fine.
func TestFindPriceAmbiguous(t *testing.T) {
	prices := []ListPrice{{UsageType: "APS2-Requests-Tier5", Unit: "Requests", USD: 0},
		{UsageType: "APS2-Requests-Tier5", operation: "RestoreObjectBulk", Unit: "Requests", USD: 0.001}}
	if _, reason := FindPrice(prices, "Requests-Tier5", RequestOp); !strings.Contains(reason, "more than one") {
		t.Errorf("two prices: reason %q", reason)
	}
	prices[1].USD = 0
	if p, reason := FindPrice(prices, "Requests-Tier5", RequestOp); reason != "" || p.USD != 0 {
		t.Errorf("the same price twice: %+v, %q", p, reason)
	}
	if _, reason := FindPrice(prices, "Requests-Tier5", StorageOp); reason != "" {
		t.Errorf("StorageOp takes the one without an operation: %q", reason)
	}
}

// The Price List client verifies TLS even under --no-verify-ssl, which is for an S3 endpoint's self-signed
// certificate: an insecure client there would let anyone on the path change the prices. Without the flag it keeps
// the session's own client.
func TestPricingClientVerifiesTLS(t *testing.T) {
	insecure := insecureHTTPClient()
	cfg := aws.Config{HTTPClient: insecure}
	c, ok := NewClient(cfg, true, "ap-southeast-2").(*pricing.Client)
	if !ok {
		t.Fatal("NewClient isn't a *pricing.Client")
	}
	if got := c.Options().Region; got != "ap-south-1" {
		t.Errorf("region %s, want ap-south-1", got)
	}
	b, ok := c.Options().HTTPClient.(*awshttp.BuildableClient)
	if !ok || b == insecure {
		t.Fatalf("--no-verify-ssl: HTTP client %T, want a new *awshttp.BuildableClient", c.Options().HTTPClient)
	}
	if tls := b.GetTransport().TLSClientConfig; tls != nil && tls.InsecureSkipVerify {
		t.Error("--no-verify-ssl: the Price List client skips TLS verification")
	}

	c = NewClient(cfg, false, "us-east-1").(*pricing.Client)
	if c.Options().HTTPClient != insecure {
		t.Errorf("without --no-verify-ssl: HTTP client %T, want the session's", c.Options().HTTPClient)
	}
}

// Under --no-verify-ssl the Price List client is the session's client, verifying: it keeps the custom CA bundle
// (AWS_CA_BUNDLE or a profile's ca_bundle, which the SDK adds as RootCAs) and the proxy, so a TLS-intercepting proxy
// still gets an estimate, and the session's own client still skips verification. A client that isn't the SDK's
// BuildableClient is replaced with a new one.
func TestPricingClientKeepsCABundle(t *testing.T) {
	roots := x509.NewCertPool()
	proxy, _ := url.Parse("http://proxy.example:3128")
	insecure := insecureHTTPClient().WithTransportOptions(func(tr *http.Transport) {
		tr.TLSClientConfig.RootCAs = roots
		tr.Proxy = http.ProxyURL(proxy)
	})
	cfg := aws.Config{HTTPClient: insecure}
	c := NewClient(cfg, true, "us-east-1").(*pricing.Client)
	b, ok := c.Options().HTTPClient.(*awshttp.BuildableClient)
	if !ok {
		t.Fatalf("HTTP client %T, want a *awshttp.BuildableClient", c.Options().HTTPClient)
	}
	tr := b.GetTransport()
	if tr.TLSClientConfig == nil || tr.TLSClientConfig.InsecureSkipVerify {
		t.Error("the Price List client skips TLS verification")
	}
	if tr.TLSClientConfig != nil && tr.TLSClientConfig.RootCAs != roots {
		t.Error("the Price List client dropped the session's RootCAs")
	}
	req := &http.Request{URL: &url.URL{Scheme: "https", Host: "api.pricing.us-east-1.amazonaws.com"}}
	if got, err := tr.Proxy(req); err != nil || got == nil || got.String() != proxy.String() {
		t.Errorf("proxy %v (%v), want %s", got, err, proxy)
	}
	if !insecure.GetTransport().TLSClientConfig.InsecureSkipVerify {
		t.Error("the session's client now verifies TLS: --no-verify-ssl no longer applies to S3")
	}

	cfg = aws.Config{HTTPClient: http.DefaultClient}
	c = NewClient(cfg, true, "us-east-1").(*pricing.Client)
	if _, ok := c.Options().HTTPClient.(*awshttp.BuildableClient); !ok {
		t.Errorf("another client: HTTP client %T, want a new *awshttp.BuildableClient", c.Options().HTTPClient)
	}
}

// A global endpoint_url (the session's BaseEndpoint), meant for an S3-compatible server, isn't used for the Price
// List lookups, which go to AWS's own endpoint.
func TestPricingClientIgnoresGlobalEndpoint(t *testing.T) {
	cfg := aws.Config{BaseEndpoint: aws.String("https://s3.example.com")}
	c, ok := NewClient(cfg, false, "ap-southeast-2").(*pricing.Client)
	if !ok {
		t.Fatal("NewClient isn't a *pricing.Client")
	}
	if ep := c.Options().BaseEndpoint; ep != nil {
		t.Errorf("the Price List client's BaseEndpoint is %q, want none", *ep)
	}
}
