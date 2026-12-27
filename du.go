package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"slices"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// du: the total size and object count under a prefix. The command is made in the command table (commands.go).
var (
	duHumanize    *bool
	duByClass     *bool
	duAllVersions *bool
	duMultiPart   *bool
	duPath        *string
	duSelect      *selectFlags

	duParallelListing *bool
)

func init() {
	duHumanize = duCmd.Flag("humanize", "Sizes in binary units (KiB, MiB, GiB), rather than bytes").Default("false").Bool()
	duByClass = duCmd.Flag("group-by-storage-class", "A line for each storage class, then the totals").
		Default("false").Bool()
	duAllVersions = duCmd.Flag("all-versions", "Count every version of each object, not only the current one "+
		"(delete markers have no size and aren't counted)").Default("false").Bool()
	duMultiPart = duCmd.Flag("multi-part", "Count the multipart uploads in progress under the prefix too: how many, and "+
		"the size of their parts so far, which are billed, on lines of their own after the totals").Default("false").Bool()
	duParallelListing = parallelListingFlag(duCmd)
	duSelect = selectFlagsFor(duCmd)
	duPath = duCmd.Arg("S3Uri", "s3://bucket or s3://bucket/prefix").Required().String()
	addCommand(duCmd, command{run: func(sess *awsSession, _ reporter) error {
		return diskUsage(sess, *pDetectRegion, *duPath, *duHumanize, *duByClass, *duAllVersions, *duMultiPart, *duParallelListing,
			os.Stdout, duSelect)
	}, noJSON: true})
}

// duCount is a count of objects (or uploads) and their total size.
type duCount struct {
	objects, bytes int64
}

// duTotals is what du adds up, objects or uploads in progress: the totals, and the same per storage class.
type duTotals struct {
	total   duCount
	byClass map[string]duCount
}

// add counts one object (or object version, or upload) of the storage class. S3 may leave the class out for STANDARD.
func (t *duTotals) add(size int64, class string) {
	if class == "" {
		class = string(types.StorageClassStandard)
	}
	if t.byClass == nil {
		t.byClass = map[string]duCount{}
	}
	c := t.byClass[class]
	c.objects++
	c.bytes += size
	t.byClass[class] = c
	t.total.objects++
	t.total.bytes += size
}

// duSize is a size as du prints it: bytes, or with humanize in binary units, as the progress summary gives them.
func duSize(n int64, humanize bool) string {
	if humanize {
		return humanBytes(n)
	}
	return fmt.Sprint(n)
}

// writeClasses prints a line per storage class, sorted by name, that counts what (Objects, or Uploads).
func (t *duTotals) writeClasses(out io.Writer, what string, humanize bool) {
	for _, class := range slices.Sorted(maps.Keys(t.byClass)) {
		c := t.byClass[class]
		_, _ = fmt.Fprintf(out, "%s: %s: %d, Size: %s\n", class, what, c.objects, duSize(c.bytes, humanize))
	}
}

// writeUploads prints the uploads' totals, after a line per storage class with byClass. Neither line is one of write's,
// so a script that reads those reads the same with --multi-part.
func (t *duTotals) writeUploads(out io.Writer, humanize, byClass bool) {
	if byClass {
		t.writeClasses(out, "Uploads", humanize)
	}
	_, _ = fmt.Fprintf(out, "Unfinished Uploads: %d\n        Parts Size: %s\n", t.total.objects,
		duSize(t.total.bytes, humanize))
}

// write prints the totals as aws s3 ls --summarize does ("Total Objects: 3", "Total Size: 42"), after a line per
// storage class, sorted by name, with byClass.
func (t *duTotals) write(out io.Writer, humanize, byClass bool) {
	if byClass {
		t.writeClasses(out, "Objects", humanize)
	}
	_, _ = fmt.Fprintf(out, "Total Objects: %d\n   Total Size: %s\n", t.total.objects, duSize(t.total.bytes, humanize))
}

// countObjects adds up the objects under prefix that sel selects (nil: all): the current ones, or with allVersions
// every version. The current ones are listed in parallel, by folder or by key range, where that pays, with up
// to workers listings at once beside the serial one (listAllObjects; below 2, one page at a time); versions always one
// page at a time.
func countObjects(ctx context.Context, svc *s3.Client, bucket, prefix string, sel *selection, allVersions bool, workers int) (
	*duTotals, error) {
	t := &duTotals{}
	var p *string
	if prefix != "" {
		p = aws.String(prefix)
	}
	rl := sel.rangeListing(bucket)
	var after *string
	if a := rl.startAfter(); a != "" {
		after = aws.String(a) // matchKey keeps the range exact either way
	}
	if allVersions {
		in := s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Prefix: p, KeyMarker: after}
		err := eachVersionsPage(ctx, svc, in, sel.levelOnly(), func(page *s3.ListObjectVersionsOutput) bool {
			for _, v := range page.Versions {
				if !sel.matchKey(aws.ToString(v.Key)) ||
					!sel.keepAttrs(aws.ToString(v.Key), aws.ToInt64(v.Size), aws.ToTime(v.LastModified)) {
					continue
				}
				t.add(aws.ToInt64(v.Size), string(v.StorageClass))
			}
			rl.keys(len(page.Versions), func(i int) string { return aws.ToString(page.Versions[i].Key) })
			rl.keys(len(page.DeleteMarkers), func(i int) string { return aws.ToString(page.DeleteMarkers[i].Key) })
			return !rl.stop(aws.ToString(page.NextKeyMarker))
		})
		if err != nil {
			return nil, fmt.Errorf("listing versions in s3://%s: %w", bucket, err)
		}
		return t, nil
	}
	var mu sync.Mutex // listRange gives pages from several goroutines at once
	err := listRange(ctx, svc, bucket, prefix, rl, sel.levelOnly(), workers, func(contents []types.Object) {
		mu.Lock()
		defer mu.Unlock()
		for _, o := range contents {
			if sel.matchKey(aws.ToString(o.Key)) &&
				sel.keepAttrs(aws.ToString(o.Key), aws.ToInt64(o.Size), aws.ToTime(o.LastModified)) {
				t.add(aws.ToInt64(o.Size), string(o.StorageClass))
			}
		}
	})
	if err != nil {
		return nil, fmt.Errorf("listing s3://%s: %w", bucket, err)
	}
	return t, nil
}

// diskUsage is du. The prefix is matched as ls matches it: s3://bucket/photos counts photos/ and photos.txt alike.
// A listing that fails part way prints nothing. sf is du's --include, --exclude and --raw (nil for none); a wildcard
// matches whole keys, as ls's. parallel is --parallel-listing. With multiPart the uploads in progress are counted too,
// first, so one that completes meanwhile isn't missed (it may be counted as both), and a refusal comes before a long
// listing.
func diskUsage(sess *awsSession, detectRegion bool, uri string, humanize, byClass, allVersions, multiPart, parallel bool,
	out io.Writer, sf *selectFlags) error {
	bucket, key, err := splitS3URI(uri)
	if err != nil {
		return asSetupError(err)
	}
	if multiPart && sf != nil {
		if err := checkUploadFilters(sf); err != nil {
			return asSetupError(err)
		}
	}
	u := &url.URL{Scheme: "s3", Host: bucket, Path: "/" + key}
	sel, err := resolveSelection(u, sf, false)
	if err != nil {
		return asSetupError(err)
	}
	prefix := sel.listPrefix(*u)
	svc, err := checkBucket(sess, detectRegion, bucket)
	if err != nil {
		return asSetupError(err)
	}
	workers := listWorkers
	if !parallel {
		workers = 1
	}
	ctx := context.Background()
	var uploads *duTotals
	if multiPart {
		if uploads, err = countUploads(ctx, svc, *u, sel, workers); err != nil {
			return err
		}
	}
	t, err := countObjects(ctx, svc, bucket, prefix, sel, allVersions, workers)
	if err != nil {
		return err
	}
	var lines bytes.Buffer
	t.write(&lines, humanize, byClass)
	if uploads != nil {
		uploads.writeUploads(&lines, humanize, byClass)
	}
	_, err = out.Write(lines.Bytes())
	return err
}
