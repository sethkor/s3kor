package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/sethkor/s3kor/internal/pricing"
)

// restore --estimate: what the plan's restore would cost at list price, looked up when it runs from the AWS Price
// List Query API (pricing:GetProducts, no charge), so no price is kept in s3kor to go stale
// (https://github.com/sethkor/s3kor/issues/220, "Cost estimate"). An estimate never stops a restore or a dry run: a
// lookup that fails, or a price that isn't listed, is "no estimate" and a reason.

// estimateTimeout bounds the whole lookup, so an unreachable endpoint delays the plan by no more than this.
const estimateTimeout = 30 * time.Second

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
	prices, err := pricing.FetchPrices(ctx, r.prices, region)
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
				var p pricing.ListPrice
				if p, reason = pricing.FindPrice(prices, usage, op); reason == "" {
					it.usageType, it.unit, it.perUnit, it.cost = p.UsageType, p.Unit, p.USD, quantity*p.USD*scale
				} else {
					reason += " for " + region
				}
			}
			it.reason = reason
			e.items = append(e.items, it)
		}
		add(partRetrieval, string(tier)+"-Retrieval-Bytes", pricing.RetrievalOp(class, archive), gb, 1, "")
		if usage := pricing.RequestUsage(class, archive, tier); usage != "" {
			add(partRequests, usage, pricing.RequestOp, float64(pc.objects), 1, "")
		} else {
			add(partRequests, "", pricing.RequestOp, float64(pc.objects), 1, "no "+string(tier)+" tier for "+pc.label)
		}
		if types.StorageClass(class) == types.StorageClassIntelligentTiering {
			continue // it moves back to Frequent Access: no copy
		}
		reason := ""
		if r.days == 0 {
			reason = "--days not given"
		}
		add(partStorage, pricing.RestoredCopyUsage, pricing.StorageOp, gb, float64(r.days)/30, reason)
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
