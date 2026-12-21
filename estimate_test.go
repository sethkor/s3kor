package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/pricing"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// fakePrices is the Price List Query API for the tests: a recorded GetProducts response (testdata/pricing/<region>.json,
// trimmed from AWS's Price List for Amazon S3 in that Region, every entry as GetProducts gives it), served 10 entries
// a page, or err.
type fakePrices struct {
	docs []string
	err  error

	mu      sync.Mutex
	calls   int
	regions []string // the regionCode each call filtered on
}

func loadPrices(t *testing.T, region string) *fakePrices {
	t.Helper()
	b, err := os.ReadFile("testdata/pricing/" + region + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var out struct{ PriceList []string }
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return &fakePrices{docs: out.PriceList}
}

func (f *fakePrices) GetProducts(_ context.Context, in *pricing.GetProductsInput, _ ...func(*pricing.Options)) (*pricing.GetProductsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	for _, fl := range in.Filters {
		if aws.ToString(fl.Field) == "regionCode" {
			f.regions = append(f.regions, aws.ToString(fl.Value))
		}
	}
	if f.err != nil {
		return nil, f.err
	}
	if aws.ToString(in.ServiceCode) != "AmazonS3" {
		return &pricing.GetProductsOutput{}, nil
	}
	start := 0
	if in.NextToken != nil {
		start, _ = strconv.Atoi(*in.NextToken)
	}
	end := min(start+10, len(f.docs))
	out := &pricing.GetProductsOutput{PriceList: f.docs[start:end]}
	if end < len(f.docs) {
		out.NextToken = aws.String(strconv.Itoa(end))
	}
	return out, nil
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

// estimatePlan is a plan to restore 2 GiB in 2 GLACIER objects, 1 GiB in a DEEP_ARCHIVE one, and 1 GiB in an
// Intelligent-Tiering one in its Archive Access tier.
func estimatePlan() planCounts {
	return planCounts{toRestore: planTotal{objects: 4, bytes: 4 * gib}, classes: []planClass{
		{label: "DEEP_ARCHIVE", planTotal: planTotal{objects: 1, bytes: gib}},
		{label: "GLACIER", planTotal: planTotal{objects: 2, bytes: 2 * gib}},
		{label: "INTELLIGENT_TIERING (ARCHIVE_ACCESS)", planTotal: planTotal{objects: 1, bytes: gib}},
	}}
}

// estimateRestorer is a restorer for a bucket in us-east-1 (offlineSessionWith's) at the tier and days, pricing
// from prices.
func estimateRestorer(t *testing.T, prices productsAPI, tier string, days int32) *restorer {
	t.Helper()
	r := testRestorer(t, &restoreStub{}, &recordingReporter{}, "s3://bucket/k", restoreOptions{tier: tier, days: days,
		estimate: true})
	r.prices = prices
	return r
}

// itemsByPart is the estimate's items by "class part".
func itemsByPart(e *restoreEstimate) map[string]estimateItem {
	m := map[string]estimateItem{}
	for _, it := range e.items {
		label := it.class
		if it.archive != "" {
			label += " (" + it.archive + ")"
		}
		m[label+" "+it.part] = it
	}
	return m
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// https://github.com/sethkor/s3kor/issues/220: from us-east-1's recorded prices, at Standard for 30 days, the
// estimate picks each class's own usage type and operation (not the lifecycle transitions that share Requests-Tier3,
// nor the Vectors, Tables, Files or Annotation storage that end in TimedStorage-ByteHrs), and says DEEP_ARCHIVE's
// restore requests aren't listed. Every page is read, filtered on the bucket's Region.
func TestEstimateUSEast1(t *testing.T) {
	prices := loadPrices(t, "us-east-1")
	e := estimateRestorer(t, prices, "Standard", 30).priceEstimate(estimatePlan())
	if e.reason != "" {
		t.Fatalf("no estimate: %s", e.reason)
	}
	if prices.calls != 4 || prices.regions[0] != "us-east-1" {
		t.Errorf("%d GetProducts calls filtered on %v, want 4 pages, us-east-1", prices.calls, prices.regions)
	}
	items := itemsByPart(e)
	for label, want := range map[string]struct {
		usage   string
		perUnit float64
		cost    float64
	}{
		"GLACIER retrieval":                              {"Standard-Retrieval-Bytes", 0.01, 0.02},
		"GLACIER requests":                               {"Requests-Tier3", 0.00005, 0.0001},
		"GLACIER restored copy":                          {"TimedStorage-ByteHrs", 0.023, 0.046},
		"DEEP_ARCHIVE retrieval":                         {"Standard-Retrieval-Bytes", 0.02, 0.02},
		"DEEP_ARCHIVE restored copy":                     {"TimedStorage-ByteHrs", 0.023, 0.023},
		"INTELLIGENT_TIERING (ARCHIVE_ACCESS) retrieval": {"USE1-Standard-Retrieval-Bytes", 0, 0},
		"INTELLIGENT_TIERING (ARCHIVE_ACCESS) requests":  {"USE1-Requests-INT-AA-Tier3", 0, 0},
	} {
		it, ok := items[label]
		if !ok || it.reason != "" || it.usageType != want.usage || !near(it.perUnit, want.perUnit) ||
			!near(it.cost, want.cost) {
			t.Errorf("%s: %+v, want %s at %g, costing %g", label, it, want.usage, want.perUnit, want.cost)
		}
	}
	if it := items["DEEP_ARCHIVE requests"]; !strings.Contains(it.reason, "no Requests-GDA-Tier3 price") {
		t.Errorf("DEEP_ARCHIVE requests: %+v, want no price for Requests-GDA-Tier3", it)
	}
	if _, ok := items["INTELLIGENT_TIERING (ARCHIVE_ACCESS) restored copy"]; ok {
		t.Error("Intelligent-Tiering has a restored copy priced: it moves back to Frequent Access")
	}
	if total, complete := e.total(); !near(total, 0.1091) || complete {
		t.Errorf("total %g, complete %v; want 0.1091, not complete", total, complete)
	}
}

// From ap-southeast-2's recorded prices, whose usage types all carry APS2-: Bulk retrieval and requests, and
// Expedited's.
func TestEstimateSydney(t *testing.T) {
	r := estimateRestorer(t, loadPrices(t, "ap-southeast-2"), "Bulk", 15)
	r.svc = s3.New(r.svc.Options(), withRegion("ap-southeast-2"))
	items := itemsByPart(r.priceEstimate(estimatePlan()))
	for label, want := range map[string]struct {
		usage   string
		perUnit float64
	}{
		"GLACIER retrieval":                             {"APS2-Bulk-Retrieval-Bytes", 0},
		"GLACIER requests":                              {"APS2-Requests-Tier5", 0},
		"GLACIER restored copy":                         {"APS2-TimedStorage-ByteHrs", 0.025},
		"DEEP_ARCHIVE retrieval":                        {"APS2-Bulk-Retrieval-Bytes", 0.005},
		"DEEP_ARCHIVE restored copy":                    {"APS2-TimedStorage-ByteHrs", 0.025},
		"INTELLIGENT_TIERING (ARCHIVE_ACCESS) requests": {"APS2-Requests-INT-AA-Tier5", 0},
	} {
		if it := items[label]; it.reason != "" || it.usageType != want.usage || !near(it.perUnit, want.perUnit) {
			t.Errorf("%s: %+v, want %s at %g", label, it, want.usage, want.perUnit)
		}
	}
	if it := items["GLACIER restored copy"]; !near(it.cost, 2*0.025*15/30) {
		t.Errorf("restored copy for 15 days: %g", it.cost)
	}

	r = estimateRestorer(t, loadPrices(t, "ap-southeast-2"), "Expedited", 1)
	r.svc = s3.New(r.svc.Options(), withRegion("ap-southeast-2"))
	plan := planCounts{toRestore: planTotal{objects: 1, bytes: gib},
		classes: []planClass{{label: "GLACIER", planTotal: planTotal{objects: 1, bytes: gib}}}}
	items = itemsByPart(r.priceEstimate(plan))
	if it := items["GLACIER retrieval"]; it.usageType != "APS2-Expedited-Retrieval-Bytes" || !near(it.perUnit, 0.036) {
		t.Errorf("Expedited retrieval: %+v", it)
	}
	if it := items["GLACIER requests"]; it.usageType != "APS2-Requests-Tier6" || !near(it.perUnit, 0.012) {
		t.Errorf("Expedited requests: %+v, want APS2-Requests-Tier6, not Requests-INT-Tier6", it)
	}
}

// Without --days (a dry run), the restored copy has no estimate, and the rest does.
func TestEstimateNoDays(t *testing.T) {
	e := estimateRestorer(t, loadPrices(t, "us-east-1"), "Standard", 0).priceEstimate(estimatePlan())
	items := itemsByPart(e)
	if it := items["GLACIER restored copy"]; it.reason != "--days not given" {
		t.Errorf("restored copy without --days: %+v", it)
	}
	if it := items["GLACIER retrieval"]; it.reason != "" {
		t.Errorf("retrieval: %+v", it)
	}
}

// A lookup that fails is no estimate, with the reason: pricing:GetProducts refused says so.
func TestEstimateFails(t *testing.T) {
	denied := &fakePrices{err: &smithy.GenericAPIError{Code: "AccessDeniedException", Message: "not allowed"}}
	if e := estimateRestorer(t, denied, "Standard", 7).priceEstimate(estimatePlan()); e.reason !=
		"pricing:GetProducts isn't allowed" {
		t.Errorf("reason %q", e.reason)
	}
	other := &fakePrices{err: &smithy.GenericAPIError{Code: "ThrottlingException", Message: "slow down"}}
	if e := estimateRestorer(t, other, "Standard", 7).priceEstimate(estimatePlan()); !strings.Contains(e.reason,
		"looking up prices") || !strings.Contains(e.reason, "ThrottlingException") {
		t.Errorf("reason %q", e.reason)
	}
	if e := estimateRestorer(t, &fakePrices{}, "Standard", 7).priceEstimate(estimatePlan()); !strings.Contains(e.reason,
		"no Amazon S3 prices for us-east-1") {
		t.Errorf("an empty Price List: reason %q", e.reason)
	}
}

// restore --estimate puts the estimate in the plan, itemised, and its JSON in the plan record; a failed lookup
// prints "no estimate" and the restore goes on.
func TestRestoreEstimate(t *testing.T) {
	s := &restoreStub{classes: map[string]string{"a": "GLACIER", "b": "GLACIER"}}
	var out bytes.Buffer
	r := testRestorer(t, s, &chattyReporter{out: &out, errOut: io.Discard}, "s3://bucket/",
		restoreOptions{recursive: true, days: 7, yes: true, estimate: true})
	r.prices = loadPrices(t, "us-east-1")
	if err := r.run(); err != nil {
		t.Fatal(err)
	}
	for _, w := range []string{
		"  Estimate at list price, USD, us-east-1: <0.01\n",
		"    GLACIER retrieval: 0.000 GB at 0.01/GB = <0.01\n",
		"    GLACIER requests: 2 at 0.05 per 1,000 = <0.01\n",
		"    GLACIER restored copy: 0.000 GB as STANDARD for 7 days at 0.023/GB-month = <0.01\n",
		"    It can't see discounts, credits, private pricing or data transfer.\n",
	} {
		if !strings.Contains(out.String(), w) {
			t.Errorf("output\n%s\nwant %q in it", out.String(), w)
		}
	}

	s = &restoreStub{classes: map[string]string{"a": "GLACIER"}}
	out.Reset()
	r = testRestorer(t, s, &chattyReporter{out: &out, errOut: io.Discard}, "s3://bucket/",
		restoreOptions{recursive: true, days: 7, yes: true, estimate: true})
	r.prices = &fakePrices{err: &smithy.GenericAPIError{Code: "AccessDeniedException"}}
	if err := r.run(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "  Estimate: no estimate (pricing:GetProducts isn't allowed)\n") {
		t.Errorf("output\n%s\nwant no estimate", out.String())
	}
	if got := s.restored(); len(got) != 1 {
		t.Errorf("RestoreObject for %v after a failed estimate, want a", got)
	}

	s = &restoreStub{classes: map[string]string{"a": "GLACIER"}}
	out.Reset()
	r = testRestorer(t, s, newReporter(outputJSON, &out, io.Discard, false), "s3://bucket/",
		restoreOptions{recursive: true, days: 7, dryRun: true, estimate: true})
	r.prices = loadPrices(t, "us-east-1")
	if err := r.run(); err != nil {
		t.Fatal(err)
	}
	var plan jsonRecord
	if err := json.Unmarshal([]byte(strings.SplitN(out.String(), "\n", 2)[0]), &plan); err != nil {
		t.Fatal(err)
	}
	est := plan.Estimate
	if est == nil || est.Currency != "USD" || est.Region != "us-east-1" || !est.Complete || est.Total == nil ||
		len(est.Items) != 3 || est.Items[0].Part != "retrieval" || est.Items[0].UsageType != "Standard-Retrieval-Bytes" ||
		est.Items[0].PricePerUnit == nil || !near(*est.Items[0].PricePerUnit, 0.01) {
		t.Errorf("plan's estimate %+v", est)
	}
}

// findPrice gives no price when more than one listed price matches and they differ, as GetProducts' order can't
// pick one; the same price listed twice is fine.
func TestFindPriceAmbiguous(t *testing.T) {
	prices := []listPrice{{usageType: "APS2-Requests-Tier5", unit: "Requests", usd: 0},
		{usageType: "APS2-Requests-Tier5", operation: "RestoreObjectBulk", unit: "Requests", usd: 0.001}}
	if _, reason := findPrice(prices, "Requests-Tier5", requestOp); !strings.Contains(reason, "more than one") {
		t.Errorf("two prices: reason %q", reason)
	}
	prices[1].usd = 0
	if p, reason := findPrice(prices, "Requests-Tier5", requestOp); reason != "" || p.usd != 0 {
		t.Errorf("the same price twice: %+v, %q", p, reason)
	}
	if _, reason := findPrice(prices, "Requests-Tier5", storageOp); reason != "" {
		t.Errorf("storageOp takes the one without an operation: %q", reason)
	}
}

// A bucket in GovCloud (US), a China Region or another partition's (ISO, European Sovereign Cloud) gets no estimate,
// with the reason, and no lookup: their credentials can't sign for the aws partition's Price List, and China's prices
// aren't in USD.
func TestEstimateGovCloudChina(t *testing.T) {
	for region, want := range map[string]string{"us-gov-west-1": "GovCloud (US) isn't priced",
		"us-gov-east-1": "GovCloud (US) isn't priced", "cn-north-1": "China Regions aren't priced",
		"cn-northwest-1": "China Regions aren't priced", "us-iso-east-1": "us-iso-east-1 isn't priced",
		"us-isob-east-1": "us-isob-east-1 isn't priced", "eu-isoe-west-1": "eu-isoe-west-1 isn't priced",
		"eusc-de-east-1": "eusc-de-east-1 isn't priced"} {
		prices := loadPrices(t, "us-east-1")
		r := estimateRestorer(t, prices, "Standard", 7)
		r.svc = s3.New(r.svc.Options(), withRegion(region))
		e := r.priceEstimate(estimatePlan())
		if e == nil || !strings.HasPrefix(e.reason, want) || prices.calls != 0 {
			t.Errorf("%s: estimate %+v after %d lookups, want no estimate (%s...) and no lookup", region, e,
				prices.calls, want)
		}
	}
}

// The Price List client verifies TLS even under --no-verify-ssl, which is for an S3 endpoint's self-signed
// certificate: an insecure client there would let anyone on the path change the prices. Without the flag it keeps
// the session's own client.
func TestPricingClientVerifiesTLS(t *testing.T) {
	insecure := insecureHTTPClient()
	sess := &awsSession{cfg: aws.Config{HTTPClient: insecure}, insecure: true}
	c, ok := newPricingClient(sess, "ap-southeast-2").(*pricing.Client)
	if !ok {
		t.Fatal("newPricingClient isn't a *pricing.Client")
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

	c = newPricingClient(&awsSession{cfg: aws.Config{HTTPClient: insecure}}, "us-east-1").(*pricing.Client)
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
	sess := &awsSession{cfg: aws.Config{HTTPClient: insecure}, insecure: true}
	c := newPricingClient(sess, "us-east-1").(*pricing.Client)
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

	sess = &awsSession{cfg: aws.Config{HTTPClient: http.DefaultClient}, insecure: true}
	c = newPricingClient(sess, "us-east-1").(*pricing.Client)
	if _, ok := c.Options().HTTPClient.(*awshttp.BuildableClient); !ok {
		t.Errorf("another client: HTTP client %T, want a new *awshttp.BuildableClient", c.Options().HTTPClient)
	}
}

// A global endpoint_url (the session's BaseEndpoint), meant for an S3-compatible server, isn't used for the Price
// List lookups, which go to AWS's own endpoint.
func TestPricingClientIgnoresGlobalEndpoint(t *testing.T) {
	sess := &awsSession{cfg: aws.Config{BaseEndpoint: aws.String("https://s3.example.com")}}
	c, ok := newPricingClient(sess, "ap-southeast-2").(*pricing.Client)
	if !ok {
		t.Fatal("newPricingClient isn't a *pricing.Client")
	}
	if ep := c.Options().BaseEndpoint; ep != nil {
		t.Errorf("the Price List client's BaseEndpoint is %q, want none", *ep)
	}
}
