package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/sethkor/s3kor/internal/pricing"
)

// restore: ask S3 to restore archived objects, so a later cp, mv or sync can read them
// (https://github.com/sethkor/s3kor/issues/221). It always plans first, in one walk, prints the plan and asks before
// sending any RestoreObject (https://github.com/sethkor/s3kor/issues/220). The command is made in the command table
// (commands.go).
var (
	restoreQuiet        *bool
	restoreRecursive    *bool
	restoreDays         *int32
	restoreDaysSet      bool
	restoreTier         *string
	restoreYes          *bool
	restoreStatus       *bool
	restoreEstimateFlag *bool
	restoreConcurrent   *int
	restoreVersionID    *string
	restoreSelect       *selectFlags
	restorePath         *string
	restoreKeyList      *keyListFlags

	restoreParallelListing *bool
)

func init() {
	restoreQuiet = restoreCmd.Flag("quiet", "Print nothing but errors and the question: --output=silent.").Short('q').
		Default("false").Bool()
	restoreRecursive = restoreCmd.Flag("recursive", "Restore every archived object under the prefix").Short('r').
		Default("false").Bool()
	restoreDays = restoreCmd.Flag("days", "How many days a restored GLACIER or DEEP_ARCHIVE object stays readable "+
		"(billed as STANDARD storage meanwhile); no default: required when any is to be restored. Not sent for "+
		"Intelligent-Tiering, whose objects move back to its Frequent Access tier").PlaceHolder("N").
		IsSetByUser(&restoreDaysSet).Int32()
	restoreTier = restoreCmd.Flag("tier", "Retrieval tier: Standard, Bulk (cheapest, slowest) or Expedited (not for "+
		"DEEP_ARCHIVE)").Default(string(types.TierStandard)).
		Enum(string(types.TierStandard), string(types.TierBulk), string(types.TierExpedited))
	restoreYes = restoreCmd.Flag("yes", "Restore what the plan shows without asking; needed when stdin isn't a "+
		"terminal").Default("false").Bool()
	restoreStatus = restoreCmd.Flag("status", "Report how many objects are restored, in progress, not started or "+
		"not archived, and restore nothing").Default("false").Bool()
	restoreEstimateFlag = restoreCmd.Flag("estimate", "Add an estimate of the restore's cost at list price, in USD, "+
		"to the plan, looked up from the AWS Price List (needs pricing:GetProducts); never stops the restore").
		Default("false").Bool()
	restoreConcurrent = concurrentFlag(restoreCmd, DefaultConcurrent, "Maximum number of objects to work on at once.")
	restoreParallelListing = parallelListingFlag(restoreCmd)
	restoreVersionID = versionIDFlag(restoreCmd.Flag("version-id", "Restore this version of the object; without -r").
		PlaceHolder("ID"))
	restoreSelect = selectFlagsFor(restoreCmd)
	restoreKeyList = keyListFlagsFor(restoreCmd, listedMissingHelp)
	restorePath = restoreCmd.Arg("S3Uri", "s3://bucket/key, or with -r s3://bucket/prefix").Required().String()
	addCommand(restoreCmd, command{run: runRestore, quiet: restoreQuiet})
}

// The reasons on restore's skip events (objectEvent.reason), and its --status states.
const (
	reasonAlreadyRestored = "already_restored" // a restored copy is there to read
	reasonInProgress      = "in_progress"      // a restore of the object is under way
	reasonNotArchived     = "not_archived"     // the object can be read as it is
	// reasonExpiryExtended is a RestoreObject that S3 answered 200 OK: a restored copy was there already (restored
	// since the plan read the object), and S3 moved its expiry to --days.
	reasonExpiryExtended = "expiry_extended"
	statusNotStarted     = "not_started" // --status: archived, and no restore asked for
)

// restoreOptions are restore's flags, for newRestorer.
type restoreOptions struct {
	recursive bool
	versionID string
	// days is --days, 0 when not given: it has no default, and a restore that needs it refuses (restorer.check).
	days     int32
	tier     string
	threads  int
	selFlags *selectFlags
	status   bool // --status: report, restore nothing
	dryRun   bool
	yes      bool // --yes: don't ask
	estimate bool // --estimate: price the plan (estimate.go)
	// serialListing is --no-parallel-listing (BucketLister.serial).
	serialListing bool
	// list, when set (--files-from), is the keys to restore, under the source (keylist.go).
	list *keyList
}

// runRestore is restore.
func runRestore(sess *awsSession, rep reporter) error {
	if *restoreStatus && *pDryRun {
		return asSetupError(errors.New("--dry-run can't be used with restore --status, which restores nothing"))
	}
	if *restoreStatus && *restoreEstimateFlag {
		return asSetupError(errors.New("--estimate can't be used with restore --status, which restores nothing"))
	}
	if _, prints := rep.(infoReporter); *restoreEstimateFlag && !prints {
		return asSetupError(errors.New("--estimate adds to the plan, which -q (--output=silent) doesn't print"))
	}
	if restoreDaysSet && *restoreDays < 1 {
		return asSetupError(fmt.Errorf("--days must be at least 1, not %d", *restoreDays))
	}
	asks := !*restoreYes && !*restoreStatus && !*pDryRun
	if asks && restoreKeyList.file == stdio {
		return asSetupError(errors.New("--files-from - reads the list from stdin, where restore would read the answer to " +
			"its question: give --yes to restore without asking"))
	}
	if asks && !isConsole(os.Stdin) {
		// Refused before the walk, whose HeadObjects are billed: it couldn't end in a restore. isConsole, not
		// isTerminal: stdin on /dev/null (NUL on Windows), as under cron or systemd, is a character device too.
		return asSetupError(errNoTerminalYes)
	}
	list, err := restoreKeyList.open(*restorePath, *restoreRecursive, restoreSelect,
		ruledOut{"version-id", *restoreVersionID != ""})
	defer list.close()
	if err != nil {
		return asSetupError(err)
	}
	r, err := newRestorer(sess, *pDetectRegion, *restorePath, restoreOptions{recursive: *restoreRecursive,
		versionID: *restoreVersionID, days: *restoreDays, tier: *restoreTier, threads: *restoreConcurrent,
		selFlags: restoreSelect, status: *restoreStatus, dryRun: *pDryRun, yes: *restoreYes,
		estimate: *restoreEstimateFlag, serialListing: !*restoreParallelListing, list: list})
	if err != nil {
		return asSetupError(err)
	}
	r.rep = rep
	r.ask = terminalAsker(os.Stdin, os.Stderr, isConsole(os.Stdin))
	if r.estimate {
		r.prices = pricing.NewClient(sess.cfg, sess.insecure, r.svc.Options().Region)
		if *pNoSignRequest {
			r.noEstimate = "the Price List needs credentials, and --no-sign-request sends none"
		}
	}
	if m, ok := rep.(restoreMarker); ok && !r.status {
		m.markRestore()
	}
	return r.run()
}

// restoreMarker is a reporter whose summary can be made restore's up front, so a restore with nothing to restore, or
// only failures, still says so in restore's words. addNotArchived counts objects that needed no restore because they
// aren't archived, without an event each: the plan keeps no item for them (restorePlan).
type restoreMarker interface {
	markRestore()
	addNotArchived(n int64)
}

// asker asks the question and reports whether the answer was yes. errNoTerminal means it couldn't ask.
type asker func(question string) (bool, error)

// errNoTerminal is an asker's error when stdin isn't a terminal: restore refuses rather than assume an answer.
var errNoTerminal = errors.New("stdin isn't a terminal")

// errNoTerminalYes is restore's refusal when it can't ask.
var errNoTerminalYes = errors.New("restore asks before restoring, and stdin isn't a terminal: give --yes to " +
	"restore without asking")

// terminalAsker asks on out and reads the answer, a line, from in, when terminal (in is one): y or yes, in any case,
// is yes; anything else, or no line at all, is no.
func terminalAsker(in io.Reader, out io.Writer, terminal bool) asker {
	return func(question string) (bool, error) {
		if !terminal {
			return false, errNoTerminal
		}
		_, _ = fmt.Fprint(out, question+" [y/N] ")
		line, err := bufio.NewReader(in).ReadString('\n')
		if err != nil && line == "" {
			_, _ = fmt.Fprintln(out)
			return false, nil
		}
		switch strings.ToLower(strings.TrimSpace(line)) {
		case "y", "yes":
			return true, nil
		}
		return false, nil
	}
}

// restorer plans and makes the restores a restore names.
type restorer struct {
	restoreOptions
	svc    *s3.Client
	source url.URL
	sel    *selection
	rep    reporter
	ask    asker
	prices pricing.ProductsAPI // the Price List, for --estimate
	// noEstimate is why --estimate can't price this run, known before the lookup; "" otherwise.
	noEstimate string

	mu       sync.Mutex
	failures deleteErrorList // the per-object failures; rm's list type, so main counts them (failureCount)
}

// newRestorer checks restore's arguments and makes its restorer, with a client in the bucket's region. It reports to
// nothing and can't ask until its rep and ask are set.
func newRestorer(sess *awsSession, detectRegion bool, uri string, o restoreOptions) (*restorer, error) {
	if o.versionID != "" {
		if _, _, err := versionedObject(uri, o.recursive, o.selFlags); err != nil {
			return nil, err
		}
	}
	if o.days < 0 {
		return nil, fmt.Errorf("--days must be at least 1, not %d", o.days)
	}
	u, err := parseLocation(uri)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "s3" {
		return nil, errors.New("usage: s3kor restore <S3Uri>: restore needs an S3 object or prefix")
	}
	sel, err := resolveSelection(u, o.selFlags, o.recursive)
	if err != nil {
		return nil, err
	}
	if o.list == nil && !o.recursive && !sel.hasPattern() && (len(u.Path) < 2 || strings.HasSuffix(u.Path, "/")) {
		return nil, errors.New("must pass an object in the bucket to restore, not just the bucket name or a folder, " +
			"or use --recursive instead")
	}
	svc, err := checkBucket(sess, detectRegion, u.Host)
	if err != nil {
		return nil, err
	}
	return &restorer{restoreOptions: o, svc: svc, source: *u, sel: sel, rep: silentReporter{},
		ask: terminalAsker(nil, io.Discard, false)}, nil
}

// restoreItem is one object the plan looked at, and what it found.
type restoreItem struct {
	key, versionID string
	class          string // as the listing or HeadObject gives it, "" made STANDARD
	archiveStatus  string // an archived Intelligent-Tiering object's tier (HeadObject's ArchiveStatus); "" otherwise
	size           int64
	// state is "" for one to restore, or why not: reasonAlreadyRestored, reasonInProgress, or reasonNotArchived (which
	// the plan only counts).
	state  string
	expiry time.Time // an already restored copy's expiry, when S3 gives one
}

// classLabel is the item's storage class as the plan breaks it down: Intelligent-Tiering's with its archive tier.
func (it restoreItem) classLabel() string {
	if it.archiveStatus != "" {
		return it.class + " (" + it.archiveStatus + ")"
	}
	return it.class
}

// needsDays reports whether a restore of the item needs --days: GLACIER and DEEP_ARCHIVE do; Intelligent-Tiering
// doesn't take it.
func (it restoreItem) needsDays() bool {
	return types.StorageClass(it.class) != types.StorageClassIntelligentTiering
}

// noExpedited reports whether the item's archive has no Expedited retrieval: DEEP_ARCHIVE and Intelligent-Tiering's
// Deep Archive Access tier.
func (it restoreItem) noExpedited() bool {
	return types.StorageClass(it.class) == types.StorageClassDeepArchive ||
		types.ArchiveStatus(it.archiveStatus) == types.ArchiveStatusDeepArchiveAccess
}

// restorePlan is what one walk found: the archived objects selected, with their state, a count of the others, and
// the failures to read any. Objects that aren't archived are only counted, so the plan's memory grows with the archived
// objects, not with every key listed.
type restorePlan struct {
	items       []restoreItem // the archived objects (to restore, already restored or in progress), sorted by key
	notArchived int64         // the objects selected that aren't archived: no item each
	failures    []error       // HeadObject failures; a listing's comes back from plan on its own
}

// planTotal is a count of objects and their bytes.
type planTotal struct{ objects, bytes int64 }

// planClass is one storage class's share of the objects to restore.
type planClass struct {
	label string
	planTotal
}

// planCounts is the plan added up: the objects to restore, by class, and those that need none, by reason.
type planCounts struct {
	toRestore      planTotal
	classes        []planClass // sorted by label
	needDays       int64       // objects to restore that need --days (GLACIER, DEEP_ARCHIVE)
	intelligent    int64       // objects to restore from Intelligent-Tiering, which ignore --days
	noExpedited    int64       // objects to restore with no Expedited retrieval
	notArchived    int64
	restored       int64
	inProgress     int64
	earliestExpiry time.Time // of the already restored copies that give one
}

// counts adds the plan up.
func (p *restorePlan) counts() planCounts {
	c := planCounts{notArchived: p.notArchived}
	for _, it := range p.items {
		switch it.state {
		case reasonInProgress:
			c.inProgress++
			continue
		case reasonAlreadyRestored:
			c.restored++
			if !it.expiry.IsZero() && (c.earliestExpiry.IsZero() || it.expiry.Before(c.earliestExpiry)) {
				c.earliestExpiry = it.expiry
			}
			continue
		}
		c.toRestore.objects++
		c.toRestore.bytes += it.size
		label := it.classLabel()
		i := slices.IndexFunc(c.classes, func(pc planClass) bool { return pc.label == label })
		if i < 0 {
			c.classes = append(c.classes, planClass{label: label})
			i = len(c.classes) - 1
		}
		c.classes[i].objects++
		c.classes[i].bytes += it.size
		if it.needsDays() {
			c.needDays++
		} else {
			c.intelligent++
		}
		if it.noExpedited() {
			c.noExpedited++
		}
	}
	slices.SortFunc(c.classes, func(a, b planClass) int { return strings.Compare(a.label, b.label) })
	return c
}

// run plans the restore, then reports the status (--status), or prints the plan and what it would do (--dry-run),
// or prints the plan, asks, and restores what it planned.
func (r *restorer) run() error {
	start := time.Now()
	plan, listErr := r.plan()
	if r.status {
		return r.reportStatus(plan, listErr, start)
	}
	c := plan.counts()
	r.printPlan(plan, c, listErr == nil)
	if listErr != nil {
		// Restore nothing from part of a listing: the plan isn't all that was asked for.
		r.rep.start(layoutCount)
		r.rep.found(int64(len(plan.items)), 0)
		r.fail(listErr)
		r.reportPlanFailures(plan)
		r.rep.finish()
		return r.failures
	}
	if !r.dryRun {
		if err := r.check(c); err != nil {
			return asSetupError(err)
		}
		if c.toRestore.objects > 0 && !r.yes {
			ok, err := r.ask(fmt.Sprintf("Restore %s (%s) at tier %s?", plural(c.toRestore.objects, "object"),
				humanBytes(c.toRestore.bytes), r.tier))
			if errors.Is(err, errNoTerminal) {
				return asSetupError(errNoTerminalYes)
			}
			if err != nil || !ok {
				return asSetupError(errors.New("not confirmed: nothing restored"))
			}
		}
	}
	r.rep.start(layoutCount)
	r.rep.found(int64(len(plan.items)), 0)
	r.reportNotArchived(plan)
	r.reportPlanFailures(plan)
	r.restorePlanned(plan)
	r.rep.finish()
	if len(r.failures.errorList) > 0 {
		return r.failures
	}
	return nil
}

// check refuses a restore that needs a choice made, or that S3 would refuse: --days for GLACIER or DEEP_ARCHIVE
// objects, and a tier other than Expedited for DEEP_ARCHIVE ones. It runs before anything is sent.
func (r *restorer) check(c planCounts) error {
	if c.needDays > 0 && r.days == 0 {
		return fmt.Errorf("--days is required for the %s in GLACIER or DEEP_ARCHIVE: how many days each restored "+
			"copy stays readable, billed as STANDARD storage meanwhile", plural(c.needDays, "object"))
	}
	if c.noExpedited > 0 && types.Tier(r.tier) == types.TierExpedited {
		leaveOut := "with --exclude"
		if r.list != nil {
			leaveOut = "of the list"
		}
		return fmt.Errorf("--tier Expedited can't restore the %s in DEEP_ARCHIVE or Intelligent-Tiering's Deep "+
			"Archive Access tier: give --tier Standard or Bulk, or leave them out %s",
			plural(c.noExpedited, "object"), leaveOut)
	}
	return nil
}

// plan walks what the restore names: the one object, or each of --files-from's, with a HeadObject, or a listing, each
// archived object then read with a HeadObject for its restore state. A listing (or list) that fails is returned;
// HeadObject failures go in the plan.
func (r *restorer) plan() (*restorePlan, error) {
	p := &restorePlan{}
	var mu sync.Mutex
	add := func(it restoreItem, err error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case err != nil:
			p.failures = append(p.failures, err)
		case it.state == reasonNotArchived:
			p.notArchived++
		default:
			p.items = append(p.items, it)
		}
	}
	var err error
	if r.list != nil {
		err = r.planKeys(add)
	} else if !r.recursive && !r.sel.hasPattern() {
		r.planOne(strings.TrimPrefix(r.source.Path, "/"), add)
	} else {
		err = r.planListed(add)
	}
	slices.SortFunc(p.items, func(a, b restoreItem) int { return strings.Compare(a.key, b.key) })
	if r.list != nil {
		p.items = oncePerKey(p.items)
	}
	return p, err
}

// planOne reads the one object named with a HeadObject.
func (r *restorer) planOne(key string, add func(restoreItem, error)) {
	uri := s3URI(r.source.Host, key)
	if !r.sel.matchKey(key) {
		r.rep.note(uri + ": left out by " + r.sel.keyFilterNames() + ", so nothing is restored")
		return
	}
	h, err := r.head(key, r.versionID, "")
	if err != nil {
		add(restoreItem{}, err)
		return
	}
	if !r.sel.keepAttrs(key, h.size, h.lastModified) {
		r.rep.note(attrOutNote(uri, "restored"))
		return
	}
	add(h.restoreItem, nil)
}

// planListed lists the prefix, as rm -r does, and reads each archived object it selects with a HeadObject,
// --concurrent at once. Objects of other classes need no HeadObject: they aren't archived.
func (r *restorer) planListed(add func(restoreItem, error)) error {
	lister := NewBucketListerWithSvc(r.source, r.sel, false, r.threads, r.svc)
	lister.serial = r.serialListing
	pages := make(chan []types.Object, r.threads)
	lister.objects = pages
	listed := make(chan error, 1)
	go func() { listed <- lister.listObjects(false) }()

	threads := make(semaphore, r.threads)
	var wg sync.WaitGroup
	for page := range pages {
		for _, o := range page {
			key, class := aws.ToString(o.Key), string(o.StorageClass)
			if !restorableClass(class) {
				add(restoreItem{key: key, class: storageClassName(class), size: aws.ToInt64(o.Size),
					state: reasonNotArchived}, nil)
				continue
			}
			threads.acquire(1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer threads.release(1)
				h, err := r.head(key, "", class)
				add(h.restoreItem, err)
			}()
		}
	}
	wg.Wait()
	return <-listed
}

// headedItem is a restoreItem read with a HeadObject, with the object's date, for the filters.
type headedItem struct {
	restoreItem
	lastModified time.Time
}

// head reads one object's storage class, size, archive tier and restore state. listedClass, when given, is the class
// the listing gave, kept if the HeadObject gives none.
func (r *restorer) head(key, versionID, listedClass string) (headedItem, error) {
	uri := s3URI(r.source.Host, key)
	in := &s3.HeadObjectInput{Bucket: aws.String(r.source.Host), Key: aws.String(key)}
	if versionID != "" {
		in.VersionId = aws.String(versionID)
	}
	h, err := r.svc.HeadObject(context.Background(), in)
	if err != nil {
		return headedItem{}, objectError{err: fmt.Errorf("restoring %s: %w", uri, err), src: uri, versionID: versionID}
	}
	class := string(h.StorageClass)
	if class == "" {
		class = listedClass
	}
	it := restoreItem{key: key, versionID: versionID, class: storageClassName(class), size: aws.ToInt64(h.ContentLength)}
	it.state, it.expiry = restoreState(it.class, string(h.ArchiveStatus), aws.ToString(h.Restore))
	if it.state != reasonNotArchived && types.StorageClass(it.class) == types.StorageClassIntelligentTiering {
		it.archiveStatus = string(h.ArchiveStatus)
	}
	return headedItem{restoreItem: it, lastModified: aws.ToTime(h.LastModified)}, nil
}

// storageClassName is the class as s3kor names it: "" (S3 leaves STANDARD out) is STANDARD.
func storageClassName(class string) string {
	if class == "" {
		return string(types.StorageClassStandard)
	}
	return class
}

// restorableClass reports whether objects of the storage class (as a listing or HeadObject gives it; "" is STANDARD)
// may need a restore before they can be read. GLACIER_IR is read at once, like the other classes.
func restorableClass(class string) bool {
	switch types.StorageClass(class) {
	case types.StorageClassGlacier, types.StorageClassDeepArchive, types.StorageClassIntelligentTiering:
		return true
	}
	return false
}

// restoreHeader is HeadObject's Restore field: `ongoing-request="false", expiry-date="Fri, 21 Dec 2012 00:00:00 GMT"`
// once a restore has finished, `ongoing-request="true"` while one runs.
var restoreHeader = regexp.MustCompile(`ongoing-request="(true|false)"(?:,\s*expiry-date="([^"]+)")?`)

// restoreState is an object's state from its HeadObject: "" when it needs a restore, or reasonNotArchived,
// reasonInProgress or reasonAlreadyRestored (with the restored copy's expiry, where S3 gives one). An
// Intelligent-Tiering object is archived only with an archive status, which S3 gives only while the object is in an
// archive tier: a finished restore moves it to the Frequent Access tier, so a finished Restore header next to an
// archive status is from before it was archived again, and it needs a restore.
func restoreState(class, archiveStatus, restore string) (string, time.Time) {
	if !restorableClass(class) {
		return reasonNotArchived, time.Time{}
	}
	intelligent := types.StorageClass(class) == types.StorageClassIntelligentTiering
	if m := restoreHeader.FindStringSubmatch(restore); m != nil {
		if m[1] == "true" {
			return reasonInProgress, time.Time{}
		}
		if intelligent && archiveStatus != "" {
			return "", time.Time{}
		}
		expiry, _ := http.ParseTime(m[2]) // zero when S3 gives none, as for Intelligent-Tiering
		return reasonAlreadyRestored, expiry.UTC()
	}
	if intelligent && archiveStatus == "" {
		return reasonNotArchived, time.Time{}
	}
	return "", time.Time{}
}

// restoreRequest is the RestoreObject request for an object of the class. Intelligent-Tiering takes no Days: its
// restored object moves back to its Frequent Access tier for good, and S3 refuses Days for it.
func (r *restorer) restoreRequest(class string) *types.RestoreRequest {
	req := &types.RestoreRequest{GlacierJobParameters: &types.GlacierJobParameters{Tier: types.Tier(r.tier)}}
	if types.StorageClass(class) != types.StorageClassIntelligentTiering {
		req.Days = aws.Int32(r.days)
	}
	return req
}

// reportNotArchived adds the plan's objects that aren't archived to the summary's count, in one go: the plan keeps no
// item, so no skip event, for each.
func (r *restorer) reportNotArchived(p *restorePlan) {
	if m, ok := r.rep.(restoreMarker); ok && p.notArchived > 0 {
		m.addNotArchived(p.notArchived)
	}
}

// reportPlanFailures reports the HeadObject failures the plan met.
func (r *restorer) reportPlanFailures(p *restorePlan) {
	for _, err := range p.failures {
		r.fail(err)
	}
}

// restorePlanned reports the objects the plan skips, and restores the rest, --concurrent at once; under --dry-run it
// only reports them.
func (r *restorer) restorePlanned(p *restorePlan) {
	threads := make(semaphore, r.threads)
	var wg sync.WaitGroup
	for _, it := range p.items {
		ev := objectEvent{op: opRestore, src: s3URI(r.source.Host, it.key), versionID: it.versionID, bytes: it.size,
			storageClass: it.class}
		if it.state != "" {
			ev.op, ev.reason = opSkip, it.state
			r.rep.done(ev)
			continue
		}
		if r.dryRun {
			ev.dryRun = true
			r.rep.done(ev)
			continue
		}
		threads.acquire(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer threads.release(1)
			r.restoreObject(it, ev)
		}()
	}
	wg.Wait()
}

// restoreObject sends one RestoreObject, and reports it. A restore that another got to first since the plan read the
// object is reported as in progress, or as expiry_extended (S3 moved the restored copy's expiry), and an object that
// left its archive tier since then as not archived, not failed.
// SlowDown is retried, as every request is (newRetryer).
func (r *restorer) restoreObject(it restoreItem, ev objectEvent) {
	in := &s3.RestoreObjectInput{Bucket: aws.String(r.source.Host), Key: aws.String(it.key),
		RestoreRequest: r.restoreRequest(it.class)}
	if it.versionID != "" {
		in.VersionId = aws.String(it.versionID)
	}
	out, err := r.svc.RestoreObject(context.Background(), in)
	if err != nil {
		var ae smithy.APIError
		switch {
		case errors.As(err, &ae) && ae.ErrorCode() == "RestoreAlreadyInProgress":
			ev.op, ev.reason = opSkip, reasonInProgress
			r.rep.done(ev)
		case errors.As(err, &ae) && types.StorageClass(it.class) == types.StorageClassIntelligentTiering &&
			(ae.ErrorCode() == "InvalidObjectState" || ae.ErrorCode() == "ObjectAlreadyInActiveTierError"):
			// It left its archive tier since the plan read it: it can be read as it is.
			ev.op, ev.reason = opSkip, reasonNotArchived
			r.rep.done(ev)
		case errors.As(err, &ae) && ae.ErrorCode() == "InvalidObjectState" && r.leftArchive(it, &ev):
			// A GLACIER or DEEP_ARCHIVE object overwritten, or moved to another class, since the plan read it.
			ev.op, ev.reason = opSkip, reasonNotArchived
			r.rep.done(ev)
		default:
			r.fail(objectError{err: fmt.Errorf("restoring %s: %w", ev.src, err), src: ev.src, versionID: it.versionID})
		}
		return
	}
	// 202 Accepted starts a restore; 200 OK means S3 had a restored copy already, and only moved its expiry.
	if raw, ok := awsmiddleware.GetRawResponse(out.ResultMetadata).(*smithyhttp.Response); ok &&
		raw.StatusCode == http.StatusOK {
		ev.op, ev.reason = opSkip, reasonExpiryExtended
	}
	r.rep.done(ev)
}

// leftArchive reports whether the object, which S3 refused to restore with InvalidObjectState, is no longer archived:
// a fresh HeadObject finds it in a class that is read as it is, which it then sets as ev's, with the size it has now.
// Any other answer, a failed HeadObject included, keeps the refusal a failure.
func (r *restorer) leftArchive(it restoreItem, ev *objectEvent) bool {
	h, err := r.head(it.key, it.versionID, "")
	if err != nil || h.state != reasonNotArchived {
		return false
	}
	ev.storageClass, ev.bytes = h.class, h.size
	return true
}

// fail records and reports an object's failure.
func (r *restorer) fail(err error) {
	r.mu.Lock()
	r.failures.errorList = append(r.failures.errorList, deleteError{error: err})
	r.mu.Unlock()
	r.rep.failed(err)
}

// infoReporter is a reporter that prints restore's plan and status: text for the summary, chatty and pretty modes
// (with detail, the chatty mode's alone; "" prints nothing), rec for --output=json (nil: nothing). A rec whose op is
// summary is the JSON stream's summary.
type infoReporter interface {
	info(text string, detail bool, rec *jsonRecord)
}

// expiryText is an expiry as the plan and status print it.
func expiryText(t time.Time) string { return t.UTC().Format("2006-01-02 15:04 UTC") }

// expiryJSON is an expiry as --output=json gives it: RFC 3339, UTC; "" for none.
func expiryJSON(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// printPlan prints the plan: what would be restored, by class, at which tier and for how many days, and what needs no
// restore, by reason. Under --dry-run it says what a restore would refuse. listed is false when the listing failed:
// nothing is restored then, so there is no estimate.
func (r *restorer) printPlan(p *restorePlan, c planCounts, listed bool) {
	ir, ok := r.rep.(infoReporter)
	if !ok {
		return
	}
	var e *restoreEstimate
	// Not for a restore check will refuse, or after a failed listing: the lookup can take a while, for an answer that
	// isn't needed.
	if r.estimate && r.prices != nil && listed && (r.dryRun || r.check(c) == nil) {
		e = r.priceEstimate(c)
	}
	ir.info(r.planText(p, c, e), false, r.planRecord(p, c, e))
}

// planText is the plan as printed.
func (r *restorer) planText(p *restorePlan, c planCounts, e *restoreEstimate) string {
	line := "Plan: " + plural(c.toRestore.objects, "object") + " to restore"
	if c.toRestore.objects > 0 {
		line += ", " + humanBytes(c.toRestore.bytes) + ", at tier " + r.tier
		switch {
		case c.needDays > 0 && r.days > 0:
			line += " for " + plural(int64(r.days), "day")
		case c.needDays > 0:
			line += ", --days not given"
		}
	}
	lines := []string{line}
	for _, pc := range c.classes {
		lines = append(lines, fmt.Sprintf("  %s: %s, %s", pc.label, plural(pc.objects, "object"), humanBytes(pc.bytes)))
	}
	if c.intelligent > 0 {
		lines = append(lines, "  Intelligent-Tiering takes no --days: its objects move back to its Frequent Access "+
			"tier and stay there")
	}
	if s := skippedText(c); s != "" {
		lines = append(lines, "  Skipped: "+s)
	}
	if n := len(p.failures); n > 0 {
		lines = append(lines, fmt.Sprintf("  %s couldn't be read: the errors are listed at the end",
			plural(int64(n), "object")))
	}
	if e != nil {
		lines = append(lines, r.estimateText(e)...)
	}
	if r.dryRun {
		if err := r.check(c); err != nil {
			lines = append(lines, "  A restore would refuse: "+err.Error())
		}
	}
	return strings.Join(lines, "\n")
}

// planRecord is the plan as --output=json gives it: a plan record.
func (r *restorer) planRecord(p *restorePlan, c planCounts, e *restoreEstimate) *jsonRecord {
	rec := &jsonRecord{Op: "plan", Objects: &c.toRestore.objects, Bytes: &c.toRestore.bytes, Tier: r.tier,
		AlreadyRestored: nonZero(c.restored), InProgress: nonZero(c.inProgress), NotArchived: nonZero(c.notArchived),
		EarliestExpiry: expiryJSON(c.earliestExpiry), DaysNeeded: nonZero(c.needDays),
		Failed: nonZero(int64(len(p.failures))), DryRun: r.dryRun}
	if r.days > 0 {
		rec.Days = &r.days
	}
	classes := []jsonClass{}
	for _, pc := range c.classes {
		class, tier, _ := strings.Cut(pc.label, " (")
		classes = append(classes, jsonClass{StorageClass: class, ArchiveStatus: strings.TrimSuffix(tier, ")"),
			Objects: pc.objects, Bytes: pc.bytes})
	}
	rec.Classes = &classes
	if e != nil {
		rec.Estimate = estimateJSON(e)
	}
	return rec
}

// skippedText is the plan's objects that need no restore, by reason: "2 not archived, 1 already restored (earliest
// expiry ...), 1 in progress"; "" for none.
func skippedText(c planCounts) string {
	var parts []string
	if c.notArchived > 0 {
		parts = append(parts, fmt.Sprintf("%d not archived", c.notArchived))
	}
	if c.restored > 0 {
		s := fmt.Sprintf("%d already restored", c.restored)
		if !c.earliestExpiry.IsZero() {
			s += " (earliest expiry " + expiryText(c.earliestExpiry) + ")"
		}
		parts = append(parts, s)
	}
	if c.inProgress > 0 {
		parts = append(parts, fmt.Sprintf("%d in progress", c.inProgress))
	}
	return strings.Join(parts, ", ")
}

// reportStatus is --status: a line (chatty) or a record (json) per archived object, then how many are restored, in
// progress, not started and not archived. It restores nothing.
func (r *restorer) reportStatus(p *restorePlan, listErr error, start time.Time) error {
	if listErr != nil {
		r.fail(listErr)
	}
	r.reportPlanFailures(p)
	ir, _ := r.rep.(infoReporter)
	var restored, inProgress, notStarted int64
	notArchived := p.notArchived
	var earliest time.Time
	for _, it := range p.items {
		state, word := it.state, ""
		switch state {
		case reasonAlreadyRestored:
			restored++
			word = "restored"
			if !it.expiry.IsZero() {
				word += " until " + expiryText(it.expiry)
				if earliest.IsZero() || it.expiry.Before(earliest) {
					earliest = it.expiry
				}
			}
		case reasonInProgress:
			inProgress++
			word = "in progress"
		default:
			notStarted++
			state, word = statusNotStarted, "not started"
		}
		if ir == nil {
			continue
		}
		uri := s3URI(r.source.Host, it.key)
		text := word + ": " + uri
		if it.versionID != "" {
			text += " (version " + it.versionID + ")"
		}
		ir.info(text, true, &jsonRecord{Op: "status", Src: uri, VersionID: it.versionID, Size: &it.size,
			StorageClass: it.class, ArchiveStatus: it.archiveStatus, Reason: state, Expiry: expiryJSON(it.expiry)})
	}
	if ir != nil {
		s := fmt.Sprintf("Status: %d restored", restored)
		if !earliest.IsZero() {
			s += " (earliest expiry " + expiryText(earliest) + ")"
		}
		s += fmt.Sprintf(", %d in progress, %d not started, %d not archived", inProgress, notStarted, notArchived)
		failed := int64(len(r.failures.errorList))
		if failed > 0 {
			s += fmt.Sprintf(", %d failed", failed)
		}
		seconds := time.Since(start).Round(time.Millisecond).Seconds()
		ir.info(s, false, &jsonRecord{Op: "summary", AlreadyRestored: &restored, InProgress: &inProgress,
			NotStarted: &notStarted, NotArchived: &notArchived, EarliestExpiry: expiryJSON(earliest), Failed: &failed,
			Seconds: &seconds})
	}
	if len(r.failures.errorList) > 0 {
		return r.failures
	}
	return nil
}
