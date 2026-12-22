// Package pricing looks up Amazon S3's list prices for restore --estimate, from the AWS Price List Query API
// (https://github.com/sethkor/s3kor/issues/220, "Cost estimate"), and knows which usage type and operation each part of
// a restore is billed under.
package pricing

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/pricing"
	pricingtypes "github.com/aws/aws-sdk-go-v2/service/pricing/types"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ProductsAPI is the Price List Query API's GetProducts, for the estimate; a fake in the tests.
type ProductsAPI interface {
	GetProducts(ctx context.Context, in *pricing.GetProductsInput, optFns ...func(*pricing.Options)) (*pricing.GetProductsOutput, error)
}

// pricingRegion is the Region whose Price List Query API endpoint to call for a bucket in region: the API is served
// only from us-east-1, eu-central-1 and ap-south-1 (AWS General Reference, "AWS Price List Service" endpoints), each
// with every Region's prices; the nearest is taken. GovCloud (US), China and the other partitions' Regions get no estimate
// (restore's priceEstimate).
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

// NewClient is the Price List client for a bucket in region: its own client, in the nearest Region that
// serves the API, with cfg's credentials. It always verifies TLS: --no-verify-ssl is for an S3 endpoint's
// self-signed certificate, and the Price List is AWS's own, so with cfg's client, when insecure says it skips
// verification, anyone on the path could change the prices the estimate shows.
func NewClient(cfg aws.Config, insecure bool, region string) ProductsAPI {
	return pricing.NewFromConfig(cfg, func(o *pricing.Options) {
		o.Region = pricingRegion(region)
		if o.BaseEndpoint != nil && cfg.BaseEndpoint != nil && *o.BaseEndpoint == *cfg.BaseEndpoint {
			// A global endpoint_url (or AWS_ENDPOINT_URL) is meant for S3, not the Price List. Told apart by value:
			// a Price List endpoint set on purpose to the same URL is dropped too.
			o.BaseEndpoint = nil
		}
		if insecure {
			o.HTTPClient = verifyingHTTPClient(cfg.HTTPClient)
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

// ListPrice is one listed price: a usage type, the operation it is for, and its first tier's USD price per unit.
type ListPrice struct {
	UsageType, operation, Unit string
	USD                        float64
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

// FetchPrices reads Amazon S3's prices for region, every page, through api.
func FetchPrices(ctx context.Context, api ProductsAPI, region string) ([]ListPrice, error) {
	in := &pricing.GetProductsInput{ServiceCode: aws.String("AmazonS3"), FormatVersion: aws.String("aws_v1"),
		MaxResults: aws.Int32(100), Filters: []pricingtypes.Filter{
			{Field: aws.String("regionCode"), Type: pricingtypes.FilterTypeTermMatch, Value: aws.String(region)}}}
	var prices []ListPrice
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
func parsePriceListEntry(doc string) ([]ListPrice, error) {
	var e priceListEntry
	if err := json.Unmarshal([]byte(doc), &e); err != nil {
		return nil, fmt.Errorf("reading the Price List: %w", err)
	}
	var prices []ListPrice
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
			prices = append(prices, ListPrice{UsageType: e.Product.Attributes.UsageType,
				operation: e.Product.Attributes.Operation, Unit: dim.Unit, USD: f})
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

// FindPrice is the price of the usage type whose operation op accepts, or why there's none: it isn't listed, or
// more than one price matches (GetProducts gives its entries in no set order, so the first can't be trusted).
func FindPrice(prices []ListPrice, usage string, op func(string) bool) (ListPrice, string) {
	var found []ListPrice
	for _, p := range prices {
		if isUsage(p.UsageType, usage) && op(p.operation) {
			found = append(found, p)
		}
	}
	if len(found) == 0 {
		return ListPrice{}, "no " + usage + " price in the Price List"
	}
	for _, p := range found[1:] {
		if p.USD != found[0].USD || p.Unit != found[0].Unit {
			return ListPrice{}, "more than one " + usage + " price in the Price List"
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

// RetrievalOp accepts the retrieval-bytes operation for a class label's archive.
func RetrievalOp(class, archive string) func(string) bool {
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

// RequestOp accepts a restore request's operation: RestoreObject, RestoreObjectBulk, RestoreObjectExpedited, or none
// (GLACIER's Bulk and Expedited), but not a lifecycle transition (S3-GlacierTransition and S3-GDATransition share
// Requests-Tier3).
func RequestOp(op string) bool {
	switch op {
	case "", "RestoreObject", "RestoreObjectBulk", "RestoreObjectExpedited":
		return true
	}
	return false
}

// StorageOp accepts STANDARD storage's operation: none.
func StorageOp(op string) bool { return op == "" }

// RequestUsage is the usage type of a restore request at the tier from the archive (S3 user guide, "Understanding
// your AWS billing and usage reports for Amazon S3"); "" where the tier isn't offered.
func RequestUsage(class, archive string, tier types.Tier) string {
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

// RestoredCopyUsage is the usage type the restored copy of a GLACIER or DEEP_ARCHIVE object is billed under: S3
// Standard storage ("charged at the S3 Standard storage rate", Amazon S3 pricing).
const RestoredCopyUsage = "TimedStorage-ByteHrs"
