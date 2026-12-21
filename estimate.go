package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/pricing"
	pricingtypes "github.com/aws/aws-sdk-go-v2/service/pricing/types"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// restore --estimate: what the plan's restore would cost at list price, looked up when it runs from the AWS Price
// List Query API (pricing:GetProducts, no charge), so no price is kept in s3kor to go stale
// (https://github.com/sethkor/s3kor/issues/220, "Cost estimate"). An estimate never stops a restore or a dry run: a
// lookup that fails, or a price that isn't listed, is "no estimate" and a reason.

// productsAPI is the Price List Query API's GetProducts, for the estimate; a fake in the tests.
type productsAPI interface {
	GetProducts(ctx context.Context, in *pricing.GetProductsInput, optFns ...func(*pricing.Options)) (*pricing.GetProductsOutput, error)
}

// estimateTimeout bounds the whole lookup, so an unreachable endpoint delays the plan by no more than this.
const estimateTimeout = 30 * time.Second

// pricingRegion is the Region whose Price List Query API endpoint to call for a bucket in region: the API is served
// only from us-east-1, eu-central-1 and ap-south-1 (AWS General Reference, "AWS Price List Service" endpoints), each
// with every Region's prices; the nearest is taken. GovCloud (US), China and the other partitions' Regions get no estimate
// (priceEstimate).
func pricingRegion(region string) string {
	switch {
	case strings.HasPrefix(region, "eu-"), strings.HasPrefix(region, "me-"), strings.HasPrefix(region, "af-"),
		strings.HasPrefix(region, "il-"):
		return "eu-central-1"
	case strings.HasPrefix(region, "ap-"):
		return "ap-south-1"
	}
	return "us-east-1"
}

// newPricingClient is the Price List client for a bucket in region: its own client, in the nearest Region that
// serves the API, with sess's credentials. It always verifies TLS: --no-verify-ssl is for an S3 endpoint's
// self-signed certificate, and the Price List is AWS's own, so with sess's insecure client anyone on the path could
// change the prices the estimate shows.
func newPricingClient(sess *awsSession, region string) productsAPI {
	return pricing.NewFromConfig(sess.cfg, func(o *pricing.Options) {
		o.Region = pricingRegion(region)
		if o.BaseEndpoint != nil && sess.cfg.BaseEndpoint != nil && *o.BaseEndpoint == *sess.cfg.BaseEndpoint {
			// A global endpoint_url (or AWS_ENDPOINT_URL) is meant for S3, not the Price List. Told apart by value:
			// a Price List endpoint set on purpose to the same URL is dropped too.
			o.BaseEndpoint = nil
		}
		if sess.insecure {
			o.HTTPClient = verifyingHTTPClient(sess.cfg.HTTPClient)
		}
	})
}

// verifyingHTTPClient is c, when it's the SDK's BuildableClient, but verifying TLS certificates: it keeps c's proxy,
// timeouts and RootCAs (AWS_CA_BUNDLE or a profile's ca_bundle, for a TLS-intercepting proxy), and only turns
// InsecureSkipVerify off. WithTransportOptions works on a copy of c's transport and its TLS config, so c is unchanged.
// Any other client gets a new BuildableClient.
func verifyingHTTPClient(c aws.HTTPClient) aws.HTTPClient {
	b, ok := c.(*awshttp.BuildableClient)
	if !ok {
		return awshttp.NewBuildableClient()
	}
	return b.WithTransportOptions(func(tr *http.Transport) {
		if tr.TLSClientConfig != nil {
			tr.TLSClientConfig.InsecureSkipVerify = false
		}
	})
}

// listPrice is one listed price: a usage type, the operation it is for, and its first tier's USD price per unit.
type listPrice struct {
	usageType, operation, unit string
	usd                        float64
}

// priceListEntry is the part of one GetProducts PriceList entry (a JSON document) the estimate reads.
type priceListEntry struct {
	Product struct {
		Attributes struct {
			UsageType  string `json:"usagetype"`
			Operation  string `json:"operation"`
			RegionCode string `json:"regionCode"`
		} `json:"attributes"`
	} `json:"product"`
	Terms struct {
		OnDemand map[string]struct {
			PriceDimensions map[string]struct {
				BeginRange   string            `json:"beginRange"`
				Unit         string            `json:"unit"`
				PricePerUnit map[string]string `json:"pricePerUnit"`
			} `json:"priceDimensions"`
		} `json:"OnDemand"`
	} `json:"terms"`
}

// fetchPrices reads Amazon S3's prices for region, every page, through api.
func fetchPrices(ctx context.Context, api productsAPI, region string) ([]listPrice, error) {
	in := &pricing.GetProductsInput{ServiceCode: aws.String("AmazonS3"), FormatVersion: aws.String("aws_v1"),
		MaxResults: aws.Int32(100), Filters: []pricingtypes.Filter{
			{Field: aws.String("regionCode"), Type: pricingtypes.FilterTypeTermMatch, Value: aws.String(region)}}}
	var prices []listPrice
	for {
		out, err := api.GetProducts(ctx, in)
		if err != nil {
			return nil, err
		}
		for _, doc := range out.PriceList {
			p, err := parsePriceListEntry(doc)
			if err != nil {
				return nil, err
			}
			prices = append(prices, p...)
		}
		if aws.ToString(out.NextToken) == "" {
			break
		}
		in.NextToken = out.NextToken
	}
	if len(prices) == 0 {
		return nil, fmt.Errorf("the Price List has no Amazon S3 prices for %s", region)
	}
	return prices, nil
}

// parsePriceListEntry is one PriceList entry's on-demand prices in USD: the first tier's (beginRange 0) of each.
func parsePriceListEntry(doc string) ([]listPrice, error) {
	var e priceListEntry
	if err := json.Unmarshal([]byte(doc), &e); err != nil {
		return nil, fmt.Errorf("reading the Price List: %w", err)
	}
	var prices []listPrice
	for _, term := range e.Terms.OnDemand {
		for _, dim := range term.PriceDimensions {
			usd, ok := dim.PricePerUnit["USD"]
			if !ok || dim.BeginRange != "0" {
				continue
			}
			f, err := strconv.ParseFloat(usd, 64)
			if err != nil {
				return nil, fmt.Errorf("reading the Price List: price %q of %s: %w", usd,
					e.Product.Attributes.UsageType, err)
			}
			prices = append(prices, listPrice{usageType: e.Product.Attributes.UsageType,
				operation: e.Product.Attributes.Operation, unit: dim.Unit, usd: f})
		}
	}
	return prices, nil
}

// usagePrefix is the Region code a usage type starts with (USE1-, APS2-, EU-); us-east-1's older ones have none.
var usagePrefix = regexp.MustCompile(`^[A-Z]{2,4}[0-9]*$`)

// isUsage reports whether the usage type is want, with or without a Region's prefix: APS2-Requests-Tier3 and
// Requests-Tier3 are, Tables-Requests-Tier3 and APS2-Requests-INT-Tier3 aren't.
func isUsage(usageType, want string) bool {
	if usageType == want {
		return true
	}
	prefix, ok := strings.CutSuffix(usageType, "-"+want)
	return ok && usagePrefix.MatchString(prefix)
}

// findPrice is the price of the usage type whose operation op accepts, or why there's none: it isn't listed, or
// more than one price matches (GetProducts gives its entries in no set order, so the first can't be trusted).
func findPrice(prices []listPrice, usage string, op func(string) bool) (listPrice, string) {
	var found []listPrice
	for _, p := range prices {
		if isUsage(p.usageType, usage) && op(p.operation) {
			found = append(found, p)
		}
	}
	if len(found) == 0 {
		return listPrice{}, "no " + usage + " price in the Price List"
	}
	for _, p := range found[1:] {
		if p.usd != found[0].usd || p.unit != found[0].unit {
			return listPrice{}, "more than one " + usage + " price in the Price List"
		}
	}
	return found[0], ""
}

// The Price List's operations for a retrieval's bytes by archive; GLACIER's is RestoreObject, or none.
const (
	opDeepArchiveRestore = "DeepArchiveRestoreObject"
	opIntAARestore       = "IntAARestoreObject"
	opIntDAARestore      = "IntDAARestoreObject"
)

// retrievalOp accepts the retrieval-bytes operation for a class label's archive.
func retrievalOp(class, archive string) func(string) bool {
	want := ""
	switch {
	case types.StorageClass(class) == types.StorageClassDeepArchive:
		want = opDeepArchiveRestore
	case types.ArchiveStatus(archive) == types.ArchiveStatusArchiveAccess:
		want = opIntAARestore
	case types.ArchiveStatus(archive) == types.ArchiveStatusDeepArchiveAccess:
		want = opIntDAARestore
	}
	if want != "" {
		return func(op string) bool { return op == want }
	}
	// GLACIER's: RestoreObject for Standard and Bulk, none for Expedited.
	return func(op string) bool { return op == "RestoreObject" || op == "" }
}

// requestOp accepts a restore request's operation: RestoreObject, RestoreObjectBulk, RestoreObjectExpedited, or none
// (GLACIER's Bulk and Expedited), but not a lifecycle transition (S3-GlacierTransition and S3-GDATransition share
// Requests-Tier3).
func requestOp(op string) bool {
	switch op {
	case "", "RestoreObject", "RestoreObjectBulk", "RestoreObjectExpedited":
		return true
	}
	return false
}

// storageOp accepts STANDARD storage's operation: none.
func storageOp(op string) bool { return op == "" }

// requestUsage is the usage type of a restore request at the tier from the archive (S3 user guide, "Understanding
// your AWS billing and usage reports for Amazon S3"); "" where the tier isn't offered.
func requestUsage(class, archive string, tier types.Tier) string {
	var byTier map[types.Tier]string
	switch {
	case types.StorageClass(class) == types.StorageClassDeepArchive:
		byTier = map[types.Tier]string{types.TierStandard: "Requests-GDA-Tier3", types.TierBulk: "Requests-GDA-Tier5"}
	case types.ArchiveStatus(archive) == types.ArchiveStatusArchiveAccess:
		byTier = map[types.Tier]string{types.TierStandard: "Requests-INT-AA-Tier3", types.TierBulk: "Requests-INT-AA-Tier5",
			types.TierExpedited: "Requests-INT-Tier6"}
	case types.ArchiveStatus(archive) == types.ArchiveStatusDeepArchiveAccess:
		byTier = map[types.Tier]string{types.TierStandard: "Requests-INT-DAA-Tier3",
			types.TierBulk: "Requests-INT-DAA-Tier5"}
	default: // GLACIER
		byTier = map[types.Tier]string{types.TierStandard: "Requests-Tier3", types.TierBulk: "Requests-Tier5",
			types.TierExpedited: "Requests-Tier6"}
	}
	return byTier[tier]
}

// restoredCopyUsage is the usage type the restored copy of a GLACIER or DEEP_ARCHIVE object is billed under: S3
// Standard storage ("charged at the S3 Standard storage rate", Amazon S3 pricing).
const restoredCopyUsage = "TimedStorage-ByteHrs"

// The parts of an estimate.
const (
	partRetrieval = "retrieval"
	partRequests  = "requests"
	partStorage   = "restored copy"
)

// gib is a GB as AWS bills it: 2^30 bytes.
const gib = 1 << 30

// estimateItem is one priced part of the estimate, or one that couldn't be priced (reason). usageType is the usage
// type priced, as listed (with its Region prefix), or the one looked for.
type estimateItem struct {
	class, archive, part string
	usageType, unit      string
	quantity, perUnit    float64
	cost                 float64
	reason               string // why there's no price; "" when priced
}

// restoreEstimate is an estimate of a plan's restore at list price, in USD: its items, or why there's none.
type restoreEstimate struct {
	region string
	items  []estimateItem
	reason string // why there's no estimate at all; "" when there is one
}

// total is the sum of the priced items, and whether every item was priced.
func (e *restoreEstimate) total() (float64, bool) {
	var t float64
	complete := true
	for _, it := range e.items {
		if it.reason != "" {
			complete = false
			continue
		}
		t += it.cost
	}
	return t, complete
}

// priceEstimate prices the plan's restore at list price for the bucket's region: per class, the retrieval per GB, the
// restore requests, and (for GLACIER and DEEP_ARCHIVE) the restored copy's STANDARD storage for --days, a month
// taken as 30 days.
func (r *restorer) priceEstimate(c planCounts) *restoreEstimate {
	region := r.svc.Options().Region
	e := &restoreEstimate{region: region}
	switch {
	case c.toRestore.objects == 0:
		return nil
	case r.noEstimate != "":
		e.reason = r.noEstimate
		return e
	case r.svc.Options().BaseEndpoint != nil:
		e.reason = "a custom endpoint's prices aren't in the AWS Price List"
		return e
	case region == "":
		e.reason = "the bucket's region isn't known"
		return e
	case strings.HasPrefix(region, "us-gov-"):
		e.reason = "GovCloud (US) isn't priced: the Price List is looked up in the aws partition, which its " +
			"credentials can't sign for"
		return e
	case strings.HasPrefix(region, "cn-"):
		e.reason = "China Regions aren't priced: the Price List is looked up in the aws partition, which their " +
			"credentials can't sign for, and their prices aren't in USD"
		return e
	case strings.HasPrefix(region, "us-iso"), strings.HasPrefix(region, "eu-isoe-"), strings.HasPrefix(region, "eusc-"):
		e.reason = region + " isn't priced: the Price List is looked up in the aws partition, which its credentials " +
			"can't sign for"
		return e
	}
	ctx, cancel := context.WithTimeout(context.Background(), estimateTimeout)
	defer cancel()
	prices, err := fetchPrices(ctx, r.prices, region)
	if err != nil {
		e.reason = "looking up prices: " + err.Error()
		var ae interface{ ErrorCode() string }
		if errors.As(err, &ae) && ae.ErrorCode() == "AccessDeniedException" {
			e.reason = "pricing:GetProducts isn't allowed"
		}
		return e
	}
	tier := types.Tier(r.tier)
	for _, pc := range c.classes {
		class, archive, _ := strings.Cut(pc.label, " (")
		archive = strings.TrimSuffix(archive, ")")
		gb := float64(pc.bytes) / gib
		add := func(part, usage string, op func(string) bool, quantity float64, scale float64, reason string) {
			it := estimateItem{class: class, archive: archive, part: part, usageType: usage, quantity: quantity}
			if reason == "" {
				var p listPrice
				if p, reason = findPrice(prices, usage, op); reason == "" {
					it.usageType, it.unit, it.perUnit, it.cost = p.usageType, p.unit, p.usd, quantity*p.usd*scale
				} else {
					reason += " for " + region
				}
			}
			it.reason = reason
			e.items = append(e.items, it)
		}
		add(partRetrieval, string(tier)+"-Retrieval-Bytes", retrievalOp(class, archive), gb, 1, "")
		if usage := requestUsage(class, archive, tier); usage != "" {
			add(partRequests, usage, requestOp, float64(pc.objects), 1, "")
		} else {
			add(partRequests, "", requestOp, float64(pc.objects), 1, "no "+string(tier)+" tier for "+pc.label)
		}
		if types.StorageClass(class) == types.StorageClassIntelligentTiering {
			continue // it moves back to Frequent Access: no copy
		}
		reason := ""
		if r.days == 0 {
			reason = "--days not given"
		}
		add(partStorage, restoredCopyUsage, storageOp, gb, float64(r.days)/30, reason)
	}
	return e
}

// usd is an amount in US dollars as the estimate prints it: cents, or "<0.01" for less than a cent.
func usd(f float64) string {
	if f > 0 && f < 0.005 {
		return "<0.01"
	}
	return fmt.Sprintf("%.2f", math.Round(f*100)/100)
}

// estimateText is the estimate as the plan prints it, indented under the plan.
func (r *restorer) estimateText(e *restoreEstimate) []string {
	if e.reason != "" {
		return []string{"  Estimate: no estimate (" + e.reason + ")"}
	}
	total, complete := e.total()
	head := "  Estimate at list price, USD, " + e.region + ": " + usd(total)
	if !complete {
		head = "  Estimate at list price, USD, " + e.region + ": at least " + usd(total) + ", with parts unpriced"
	}
	lines := []string{head}
	for _, it := range e.items {
		label := it.class
		if it.archive != "" {
			label += " (" + it.archive + ")"
		}
		label += " " + it.part
		if it.reason != "" {
			lines = append(lines, "    "+label+": no estimate ("+it.reason+")")
			continue
		}
		var how string
		switch it.part {
		case partRetrieval:
			how = fmt.Sprintf("%.3f GB at %s/GB", it.quantity, priceText(it.perUnit))
		case partRequests:
			how = fmt.Sprintf("%s at %s per 1,000", groupDigits(int64(it.quantity)), priceText(it.perUnit*1000))
		case partStorage:
			how = fmt.Sprintf("%.3f GB as STANDARD for %s at %s/GB-month", it.quantity, plural(int64(r.days), "day"),
				priceText(it.perUnit))
		}
		lines = append(lines, "    "+label+": "+how+" = "+usd(it.cost))
	}
	lines = append(lines, "    It can't see discounts, credits, private pricing or data transfer.")
	return lines
}

// groupDigits is n with commas between thousands: 1,234,567.
func groupDigits(n int64) string {
	s := strconv.FormatInt(n, 10)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// priceText is a unit price as listed, without trailing zeros: 0.0036, 0.05, 0. It's rounded to 10 places, as the
// Price List gives them, so a price per 1,000 shows no float noise.
func priceText(f float64) string { return strconv.FormatFloat(math.Round(f*1e10)/1e10, 'f', -1, 64) }

// jsonEstimate is the estimate in restore's plan record.
type jsonEstimate struct {
	Currency string `json:"currency"`
	Region   string `json:"region"`
	// Total is the priced items' sum; Complete is false when an item has no price, so Total is a lower bound.
	Total      *float64           `json:"total,omitempty"`
	Complete   bool               `json:"complete"`
	Items      []jsonEstimateItem `json:"items,omitempty"`
	NoEstimate string             `json:"no_estimate,omitempty"`
}

// jsonEstimateItem is one part of the estimate.
type jsonEstimateItem struct {
	StorageClass  string   `json:"storage_class"`
	ArchiveStatus string   `json:"archive_status,omitempty"`
	Part          string   `json:"part"`
	UsageType     string   `json:"usage_type,omitempty"`
	Quantity      float64  `json:"quantity"`
	Unit          string   `json:"unit,omitempty"`
	PricePerUnit  *float64 `json:"price_per_unit,omitempty"`
	Cost          *float64 `json:"cost,omitempty"`
	NoEstimate    string   `json:"no_estimate,omitempty"`
}

// estimateJSON is the estimate as the plan record gives it.
func estimateJSON(e *restoreEstimate) *jsonEstimate {
	j := &jsonEstimate{Currency: "USD", Region: e.region, NoEstimate: e.reason}
	if e.reason != "" {
		return j
	}
	total, complete := e.total()
	total = math.Round(total*1e6) / 1e6
	j.Total, j.Complete = &total, complete
	for _, it := range e.items {
		ji := jsonEstimateItem{StorageClass: it.class, ArchiveStatus: it.archive, Part: it.part, UsageType: it.usageType,
			Quantity: it.quantity, Unit: it.unit, NoEstimate: it.reason}
		if it.reason == "" {
			// Rounded, so the JSON shows no float noise: unit prices to the Price List's 10 places, costs to 6.
			perUnit, cost := math.Round(it.perUnit*1e10)/1e10, math.Round(it.cost*1e6)/1e6
			ji.PricePerUnit, ji.Cost = &perUnit, &cost
		} else {
			ji.Unit = ""
		}
		j.Items = append(j.Items, ji)
	}
	return j
}
