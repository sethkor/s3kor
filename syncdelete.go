package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"golang.org/x/net/publicsuffix"
)

// sync --delete: once every copy has ended without a failure, sync deletes what the destination has under the part
// the source maps onto and the source doesn't (https://github.com/sethkor/s3kor/issues/115). A failed copy, listing or
// walk means nothing is deleted. --max-delete N refuses, deleting nothing, when there would be more than N.

// deleteBatchSize is the most keys in one DeleteObjects call: S3's limit, as rm's batches.
const deleteBatchSize = 1000

// syncDeleteLimit checks sync's --delete and --max-delete and gives the limit: max, or -1 when --max-delete wasn't
// given (maxSet).
func syncDeleteLimit(deleteExtra bool, maxDelete int, maxSet bool) (int, error) {
	if !maxSet {
		return -1, nil
	}
	if !deleteExtra {
		return 0, errors.New("--max-delete needs --delete")
	}
	if maxDelete < 0 {
		return 0, fmt.Errorf("--max-delete %d: give 0 or more", maxDelete)
	}
	return maxDelete, nil
}

// withDelete turns on --delete, with at most maxDelete deletes (-1: no limit).
func (sy *BucketSyncer) withDelete(maxDelete int) {
	sy.deleteExtra = true
	sy.maxDelete = maxDelete
	sy.trackSource()
}

// trackSource records what the source has (seen) and what its selection leaves out (excludedAt), so that
// deleteCandidates can tell what only the destination has: --delete's deletes, and compare's "only in the
// destination".
func (sy *BucketSyncer) trackSource() {
	sy.seen = make(map[string]struct{})
	sy.excludedAt = make(map[string]struct{})
	if sy.source.Scheme == "s3" && sy.dest.Scheme != "s3" && sy.srcLister != nil {
		sy.srcLister.onExcluded = sy.excludedSource
	}
	if sy.sel.hasAttrs() {
		sy.sel.onAttrOut = sy.attrOutSource
	}
}

// attrOutSource records, for --delete, where a source key (or local file, by its path relative to the source folder)
// that the size and date filters leave out would be copied: the source still has it, so its copy at the destination
// is kept, whatever that copy's own size and date. The listing or walk calls it, in its own goroutines.
func (sy *BucketSyncer) attrOutSource(name string) {
	var at string
	switch {
	case sy.source.Scheme == "s3" && sy.dest.Scheme == "s3":
		at = sy.s3DestKey(name)
	case sy.dest.Scheme == "s3":
		_, at = sy.uploadPaths(fileJob{path: filepath.FromSlash(name)})
	default:
		rel, ok := sy.localRel(name)
		if !ok {
			return
		}
		at = rel
	}
	sy.excludedMu.Lock()
	sy.excludedAt[at] = struct{}{}
	sy.excludedMu.Unlock()
}

// excludedSource records, for --delete to a local folder, a source key the selection leaves out whose download would
// go to another path than the key itself (a//b and a/./b go to a/b): selectedAtDest matches a local file's path as
// the key, so without this the file a/b would be deleted though the key that maps there was excluded. A key that
// maps to itself needs no record: selectedAtDest already leaves its file out. The listing calls it, in its own
// goroutine.
func (sy *BucketSyncer) excludedSource(key string) {
	rel, ok := sy.localRel(key)
	if !ok || rel == key {
		return
	}
	sy.excludedMu.Lock()
	sy.excludedAt[rel] = struct{}{}
	sy.excludedMu.Unlock()
}

// sawSource records, for --delete, that the source has dest: a destination key, or a local path below the destination
// folder with / between folders, as destMap keys it.
func (sy *BucketSyncer) sawSource(dest string) {
	if sy.seen != nil {
		sy.seen[dest] = struct{}{}
	}
}

// localRel is where a download of key goes below the local destination folder, with / between folders, as the walk
// (file2Map) gives it. false: the download refuses the key (localPath).
func (sy *BucketSyncer) localRel(key string) (string, bool) {
	path, err := localPath(sy.dest.Path, key)
	if err != nil {
		return "", false
	}
	rel, err := filepath.Rel(filepath.Clean(sy.dest.Path), path)
	if err != nil {
		return "", false
	}
	return filepath.ToSlash(rel), true
}

// sourcePrefix is the prefix the source listing asks for.
func (sy *BucketSyncer) sourcePrefix() string {
	return strings.TrimPrefix(sy.source.Path, "/")
}

// deleteScope is the part of the destination the source maps onto, as a prefix of destMap's keys: --delete deletes
// nothing outside it. A listing's prefix is a plain string, so s3://bucket/a covers ab too, on both sides alike.
//   - S3 to S3: where s3DestKey puts the source prefix's keys.
//   - Local to S3: everything under the destination path ("" for a whole bucket).
//   - S3 to local: a download keeps each key's whole path under the folder, so the source prefix below it.
func (sy *BucketSyncer) deleteScope() string {
	switch {
	case sy.source.Scheme == "s3" && sy.dest.Scheme == "s3":
		return sy.s3DestKey(sy.sourcePrefix())
	case sy.dest.Scheme == "s3":
		return joinKey(sy.dest.Path, "")
	default:
		return strings.TrimLeft(sy.sourcePrefix(), "/")
	}
}

// selectedAtDest reports whether the source's selection (its wildcards and filters) selects k, a key of destMap: the
// source key (or local file) that would be copied to k is worked out and matched as the source listing or walk
// matches it. At an S3 destination, a key whose source name can't be worked out exactly (the copy's name for it
// isn't k) counts as not selected, and is kept. At a local destination the file's path is taken as the key; a source
// key that a download cleans (a//b, a/./b), that the listing returns and the selection leaves out, is recorded by
// excludedSource, and deleteCandidates keeps the file it maps to. A key outside the listed prefix (a//bx for the
// source a/b*, listed from a/b) is never seen, so the file it would map to is still selected: a gap, documented.
func (sy *BucketSyncer) selectedAtDest(k string) bool {
	if sy.sel == nil {
		return true
	}
	switch {
	case sy.source.Scheme == "s3" && sy.dest.Scheme == "s3":
		rest, ok := strings.CutPrefix(k, joinKey(sy.dest.Path, ""))
		if !ok {
			return false
		}
		key := rest
		if strings.HasSuffix(sy.source.Path, "/") {
			key = sy.sourcePrefix() + rest
		}
		return sy.s3DestKey(key) == k && sy.sel.matchKey(key)
	case sy.dest.Scheme == "s3": // from a local folder: the file's path below it, as the walk gives it
		rel, ok := strings.CutPrefix(k, joinKey(sy.dest.Path, ""))
		return ok && rel != "" && joinKey(sy.dest.Path, rel) == k && sy.sel.matchRel(rel)
	default: // to a local folder: a download keeps the key's whole path below it
		return sy.sel.matchKey(k)
	}
}

// checkDelete refuses a --delete that could delete what it shouldn't, before anything is copied: an S3 to S3 sync
// whose source and destination overlap in one bucket (the destination's deletes would include the source), or a
// local source that isn't a folder (everything else at the destination would go). A symbolic link to a folder is
// refused too: the walk doesn't follow a linked root, so it would find no files and every key in scope would go.
func (sy *BucketSyncer) checkDelete() error {
	if !sy.deleteExtra {
		return nil
	}
	if sy.source.Scheme == "s3" && sy.dest.Scheme == "s3" && sy.source.Host == sy.dest.Host {
		src, scope := sy.sourcePrefix(), sy.deleteScope()
		if strings.HasPrefix(src, scope) || strings.HasPrefix(scope, src) {
			// Two buckets of one name, on providers that are clearly not the same, can't overlap: by the endpoints'
			// names, then, as one store can have two names, by what is in them.
			from, to := sy.svc.Options().BaseEndpoint, sy.destSvc.Options().BaseEndpoint
			switch {
			case clearlyDifferentEndpoints(from, to):
				return sy.checkNotOneBucket(src, scope)
			case aws.ToString(from) != aws.ToString(to):
				return fmt.Errorf("--delete: the source and destination are both s3://%s, and their endpoints (%s and %s) "+
					"could be the same storage, so the deletes could include the source",
					sy.source.Host, endpointName(from), endpointName(to))
			}
			return fmt.Errorf("--delete: the source and destination overlap in s3://%s, so the deletes could include the source", sy.source.Host)
		}
	}
	if sy.source.Scheme != "s3" {
		info, err := os.Lstat(sy.source.Path)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("--delete: %s is a symbolic link: give the folder it points to", sy.source.Path)
		}
		if !info.IsDir() {
			return fmt.Errorf("--delete: %s is not a folder", sy.source.Path)
		}
	}
	return nil
}

// awsDomain stands for all of AWS's own endpoints in endpointDomain.
const awsDomain = "amazonaws.com"

// clearlyDifferentEndpoints reports whether two clients' endpoints (nil: AWS's own) are clearly different storage, so
// that a bucket name both have is two buckets: both are public DNS names, under different domains. Anything else could
// be one server under two names, and isn't clear: the same domain (a provider's regions), an IP address (a VPC
// endpoint, say, is AWS), a private name, or an endpoint that can't be read. It goes by the names alone, so one store
// with names under two public domains (a proxy's, or a provider's second domain) passes: checkNotOneBucket is for that.
func clearlyDifferentEndpoints(a, b *string) bool {
	da, db := endpointDomain(a), endpointDomain(b)
	return da != "" && db != "" && da != db
}

// checkNotOneBucket refuses a --delete whose source and destination, of one name, turn out to be one bucket: it lists
// the first page (up to 1,000 keys) under overlap, the part of the bucket that is in both the source and the deletes'
// scope, through each side's client. In one bucket the two pages hold the same objects, so one that is the same on
// both sides (sameListed) is enough to refuse; a copy in another bucket normally has a modified time of its own. Two
// buckets are refused too, the safe way round, if they were written in the same second or by a replication that keeps
// modified times, or if a listing fails. It needs s3:ListBucket on both sides, as the sync does, but on overlap itself,
// which a policy of exact prefixes must allow. With no source object under overlap the deletes can't take one, but if
// the source is a folder inside the deletes' scope they would still take all the rest of the bucket: the whole scope is
// then compared instead.
func (sy *BucketSyncer) checkNotOneBucket(src, scope string) error {
	page := func(svc *s3.Client, side, prefix string) ([]types.Object, error) {
		out, err := svc.ListObjectsV2(context.Background(),
			&s3.ListObjectsV2Input{Bucket: aws.String(sy.source.Host), Prefix: aws.String(prefix)})
		if err != nil {
			return nil, fmt.Errorf("--delete: checking that the source and destination, both s3://%s, aren't one bucket: "+
				"listing the %s: %w", sy.source.Host, side, err)
		}
		return out.Contents, nil
	}
	overlap := max(src, scope) // one is a prefix of the other, so max is the longer
	atSource, err := page(sy.svc, "source", overlap)
	if err == nil && len(atSource) == 0 && len(scope) < len(src) {
		// An empty source folder says nothing, and the deletes would take everything around it: compare that instead.
		// Only then, as a source key may be allowed to list no more than its own folder.
		overlap = scope
		atSource, err = page(sy.svc, "source", overlap)
	}
	if err != nil || len(atSource) == 0 {
		return err
	}
	atDest, err := page(sy.destSvc, "destination", overlap)
	if err != nil {
		return err
	}
	dest := make(map[string]types.Object, len(atDest))
	for _, o := range atDest {
		dest[aws.ToString(o.Key)] = o
	}
	for _, s := range atSource {
		if d, ok := dest[aws.ToString(s.Key)]; ok && sameListed(s, d) {
			return fmt.Errorf("--delete: the source and destination look like one bucket, s3://%s, reached through two "+
				"endpoints (%s and %s): %q has the same ETag, size and modified time on both sides, so the deletes "+
				"could include the source", sy.source.Host, endpointName(sy.svc.Options().BaseEndpoint),
				endpointName(sy.destSvc.Options().BaseEndpoint), aws.ToString(s.Key))
		}
	}
	return nil
}

// sameListed reports whether two listings' entries for one key are the same object: its ETag, size and modified time. A
// gateway may drop the ETag's quotes or the time's fraction of a second, so neither counts.
func sameListed(a, b types.Object) bool {
	etag := func(o types.Object) string { return strings.Trim(aws.ToString(o.ETag), `"`) }
	return etag(a) == etag(b) && aws.ToInt64(a.Size) == aws.ToInt64(b.Size) &&
		aws.ToTime(a.LastModified).Unix() == aws.ToTime(b.LastModified).Unix()
}

// endpointDomain is the last two labels of an endpoint's host name, or awsDomain for any of AWS's; "" if the name
// doesn't say whose server it is. Two labels are too few under a suffix such as com.au, where different providers then
// look the same: the safe way round. A host of only one or two labels (localhost, nas.lan), or under a top-level domain
// that isn't a public one (.internal, Kubernetes' .svc), is taken as private.
func endpointDomain(endpoint *string) string {
	if endpoint == nil {
		return awsDomain
	}
	u, err := url.Parse(*endpoint)
	if err != nil {
		return ""
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if _, err := netip.ParseAddr(host); err == nil {
		return ""
	}
	labels := strings.Split(host, ".")
	if len(labels) < 3 || slices.Contains(labels, "") {
		return ""
	}
	// home.arpa is for home networks. A number, in an IPv4 address's short form (127.0.1), isn't a public one either.
	last := labels[len(labels)-1]
	if _, icann := publicsuffix.PublicSuffix(last); !icann || last == "arpa" {
		return ""
	}
	domain := strings.Join(labels[len(labels)-2:], ".")
	switch domain {
	case "api.aws", // the dual-stack endpoints
		"ic.gov", "sgov.gov", "adc-e.uk": // the isolated partitions
		return awsDomain
	}
	// amazonaws.com, and the other partitions' amazonaws.com.cn, amazonwebservices.com.cn and amazonaws.eu.
	if slices.Contains(labels, "amazonaws") || slices.Contains(labels, "amazonwebservices") {
		return awsDomain
	}
	return domain
}

// endpointName is an endpoint as an error message names it: its host, never any user info in the URL.
func endpointName(endpoint *string) string {
	if endpoint == nil {
		return "AWS"
	}
	if u, err := url.Parse(*endpoint); err == nil && u.Host != "" {
		return u.Host
	}
	return "one that isn't a URL"
}

// deleteCandidates is what --delete would delete, sorted: what the destination has in deleteScope that the source
// doesn't. Left alone:
//   - local to S3, a key ending in /: a walk lists files only, so it can't say whether its folder is still there.
//   - S3 to local, a file whose path matches, but for case, a source key that had no file of exactly its name before
//     the copies: on a case-insensitive file system (macOS, Windows) it is the file just downloaded. A key that had
//     one is that file's, so another file whose name differs only in case is one the source doesn't have, as in a
//     bucket. The map path has such keys in both seen and destMap; the join leaves them out of seen, but for an
//     unclean key's (a//b, for the file a/b).
//   - what the source's wildcards and --include/--exclude don't select (selectedAtDest), or, S3 to local, a file a
//     key they leave out maps to (excludedSource): the listing and the walk leave it out of seen, so it must be left
//     out here too.
//   - what the size and date filters leave out, by the destination's own size and date, and the copy of each source
//     key or file they leave out (attrOutSource), which the source still has.
//   - S3 to local, a file that is the same file as a path the source has (keepSameFiles): a file system that stores
//     names in another Unicode form than the key's (HFS+) gives the walk a name that doesn't match the key's.
//   - local to S3, a key a symbolic link in the source names, or one under it (linkedKey): the walk neither uploads
//     nor follows a link, so it can't say what the link's file or folder holds.
func (sy *BucketSyncer) deleteCandidates() []string {
	scope := sy.deleteScope()
	var folded map[string]bool
	if sy.dest.Scheme != "s3" {
		folded = make(map[string]bool)
		for k := range sy.seen {
			if _, exact := sy.destMap[k]; !exact {
				folded[strings.ToLower(k)] = true
			}
		}
		// What --delete keeps for the source (excludedAt) is always folded, a file of exactly its name or not: a
		// file system that ignores case, or stores another Unicode form, may hold it under another name, and
		// keeping too much is the safe side.
		sy.excludedMu.Lock()
		for k := range sy.excludedAt {
			folded[strings.ToLower(k)] = true
		}
		sy.excludedMu.Unlock()
	}
	var out []string
	for k := range sy.destMap {
		if !strings.HasPrefix(k, scope) {
			continue
		}
		if _, ok := sy.seen[k]; ok {
			continue
		}
		if sy.source.Scheme != "s3" && strings.HasSuffix(k, "/") {
			continue
		}
		if folded != nil && folded[strings.ToLower(k)] {
			continue
		}
		if !sy.selectedAtDest(k) {
			continue
		}
		if d := sy.destMap[k]; sy.sel.hasAttrs() && !sy.sel.attrs.keep(d.size, d.modTime()) {
			continue
		}
		if sy.excludedAt != nil {
			sy.excludedMu.Lock()
			_, excluded := sy.excludedAt[k]
			sy.excludedMu.Unlock()
			if excluded {
				continue
			}
		}
		if local, ok := sy.linkedKey(k); ok { // last: only what would otherwise be deleted is reported (linkedKept)
			sy.linkHits = append(sy.linkHits, linkHit{key: k, local: local})
			continue
		}
		out = append(out, k)
	}
	if sy.dest.Scheme != "s3" {
		out = sy.keepSameFiles(out)
	}
	sort.Strings(out)
	return out
}

// linkedKey reports whether a symbolic link in the local source (linked) names destination key k, or a folder k is
// under, and gives that link's local path.
func (sy *BucketSyncer) linkedKey(k string) (string, bool) {
	if len(sy.linked) == 0 {
		return "", false
	}
	sy.excludedMu.Lock()
	defer sy.excludedMu.Unlock()
	for key := k; ; {
		if local, ok := sy.linked[key]; ok {
			return local, true
		}
		i := strings.LastIndex(key, "/")
		if i < 0 {
			return "", false
		}
		key = key[:i]
	}
}

// linkHit is a destination key deleteCandidates kept for a symbolic link in the local source, at local.
type linkHit struct{ key, local string }

// linkedKept reports what --delete leaves for a symbolic link in the local source (linkedKey): a kept record for each
// key, with reason "link", and one note per link on stderr.
func (sy *BucketSyncer) linkedKept() {
	slices.SortFunc(sy.linkHits, func(a, b linkHit) int { return strings.Compare(a.key, b.key) })
	perLink := make(map[string]int)
	for _, h := range sy.linkHits {
		perLink[h.local]++
		sy.rep.found(1, 0) // the walk counts regular files only: this key is counted here, as each delete is
		sy.rep.done(objectEvent{op: opKept, src: h.local, dst: s3URI(sy.dest.Host, h.key), reason: reasonLink,
			bytes: sy.destMap[h.key].size})
	}
	for _, local := range slices.Sorted(maps.Keys(perLink)) {
		sy.rep.note(fmt.Sprintf("--delete: %s is a symbolic link, which sync neither uploads nor follows: %s under "+
			"its name not deleted", local, plural(int64(perLink[local]), "key")))
	}
}

// keepSameFiles drops from candidates (paths below the local destination folder) each one that is the same file
// (os.SameFile) as a path the source has but the walk didn't find under that name: on HFS+, which stores é as e and
// an accent, the walk gives the stored name while the key (and seen) has the other form, and a lookup by either name
// reaches the one file, the one the download just wrote. Without golang.org/x/text the names can't be normalised, so
// the file system is asked instead. Only the source's paths missing from destMap with a byte over 0x7f are looked up
// (normalisation changes only non-ASCII names; case is folded already), and only when there are candidates, so a
// first sync of many plain names costs no lookups; a path that can't be looked up (a dry run's new key) matches
// nothing.
func (sy *BucketSyncer) keepSameFiles(candidates []string) []string {
	if len(candidates) == 0 {
		return candidates
	}
	var lookups []string // the source's paths to compare: non-ASCII, and not found by the walk under that name
	for rel := range sy.seen {
		if _, found := sy.destMap[rel]; !found && nonASCII(rel) {
			lookups = append(lookups, rel)
		}
	}
	sy.excludedMu.Lock()
	for rel := range sy.excludedAt { // kept for the source too (attrOutSource, excludedSource)
		if _, found := sy.destMap[rel]; !found && nonASCII(rel) {
			lookups = append(lookups, rel)
		}
	}
	sy.excludedMu.Unlock()
	if len(lookups) == 0 {
		return candidates
	}
	bySize := make(map[int64][]os.FileInfo)
	infos := make(map[string]os.FileInfo, len(candidates))
	for _, k := range candidates {
		info, err := os.Lstat(filepath.Join(sy.dest.Path, filepath.FromSlash(k)))
		if err != nil || !info.Mode().IsRegular() {
			continue // removableFile reports it
		}
		infos[k] = info
		bySize[info.Size()] = append(bySize[info.Size()], info)
	}
	if len(infos) == 0 {
		return candidates
	}
	var same []os.FileInfo
	for _, rel := range lookups {
		info, err := os.Lstat(filepath.Join(sy.dest.Path, filepath.FromSlash(rel)))
		if err != nil {
			continue
		}
		for _, c := range bySize[info.Size()] {
			if os.SameFile(c, info) {
				same = append(same, c)
			}
		}
	}
	if len(same) == 0 {
		return candidates
	}
	return slices.DeleteFunc(candidates, func(k string) bool {
		info, ok := infos[k]
		return ok && slices.ContainsFunc(same, func(s os.FileInfo) bool { return os.SameFile(s, info) })
	})
}

// deleteMissing runs --delete, once every copy has ended: nothing if any copy, listing or walk failed, and nothing,
// with a failure, if there are more to delete than --max-delete.
func (sy *BucketSyncer) deleteMissing() {
	if len(sy.errorList.errorList) > 0 || len(listingErrors(sy.srcLister, sy.destLister)) > 0 {
		sy.rep.note("--delete: nothing deleted, as the sync had failures")
		return
	}
	candidates := sy.deleteCandidates()
	sy.linkedKept()
	if sy.maxDelete >= 0 && len(candidates) > sy.maxDelete {
		sy.syncFailed(fmt.Errorf("--delete: %d to delete, more than --max-delete %d: nothing deleted", len(candidates), sy.maxDelete))
		return
	}
	if len(candidates) == 0 {
		return
	}
	if sy.dest.Scheme == "s3" {
		sy.deleteObjects(candidates)
	} else {
		sy.deleteFiles(candidates)
	}
}

// syncFailed records a failure after the copies have ended (their error collector has stopped).
func (sy *BucketSyncer) syncFailed(err error) {
	sy.errorList.errorList = append(sy.errorList.errorList, copyError{error: err})
	sy.rep.failed(err)
}

// deleteObjects deletes keys from the destination bucket in batches of up to deleteBatchSize, as rm does, through its
// BucketDeleter, at most -c at once.
func (sy *BucketSyncer) deleteObjects(keys []string) {
	threads := sy.concurrent()
	bd := &BucketDeleter{
		source:  url.URL{Scheme: "s3", Host: sy.dest.Host},
		rep:     sy.rep,
		svc:     sy.destSvc,
		objects: make(chan []types.Object, threads),
		errors:  make(chan deleteError, threads),
		threads: make(semaphore, threads),
		dryRun:  sy.dryRun,
	}
	bd.ewg.Add(1)
	go bd.collectErrors() // reports each failure
	go bd.deleteAllObjects(false)
	for start := 0; start < len(keys); start += deleteBatchSize {
		end := min(start+deleteBatchSize, len(keys))
		batch := make([]types.Object, 0, end-start)
		for _, k := range keys[start:end] {
			batch = append(batch, types.Object{Key: aws.String(k)})
		}
		bd.objects <- batch
	}
	close(bd.objects)
	bd.ewg.Wait()
	for _, e := range bd.errorList.errorList {
		sy.errorList.errorList = append(sy.errorList.errorList, copyError{error: e})
	}
}

// deleteFiles deletes rels, paths below the local destination folder, one by one.
func (sy *BucketSyncer) deleteFiles(rels []string) {
	for _, rel := range rels {
		sy.rep.found(1, 0)
		path, err := sy.removableFile(rel)
		if err == nil && sy.dryRun {
			sy.wouldDo(objectEvent{op: opDelete, src: path})
			continue
		}
		if err == nil {
			err = os.Remove(path)
		}
		if err != nil {
			sy.syncFailed(err)
			continue
		}
		sy.rep.done(objectEvent{op: opDelete, src: path})
	}
}

// removableFile is the local file rel (below the destination folder, / between folders) for --delete: a regular file,
// reached through folders, none of them a symbolic link, so a delete never leaves the destination folder. The folder
// itself may be a link. A folder swapped for a link between these checks and the delete would still be followed: a
// race with another local writer, accepted.
func (sy *BucketSyncer) removableFile(rel string) (string, error) {
	path, err := localPath(sy.dest.Path, rel)
	if err != nil {
		return "", fmt.Errorf("not deleted: %w", err)
	}
	at := filepath.Clean(sy.dest.Path)
	parts := strings.Split(rel, "/")
	for i, part := range parts {
		at = filepath.Join(at, part)
		info, err := os.Lstat(at)
		if err != nil {
			return "", err
		}
		last := i == len(parts)-1
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			return "", fmt.Errorf("%s: not deleted, %s is a symbolic link", path, at)
		case !last && !info.IsDir():
			return "", fmt.Errorf("%s: not deleted, %s is not a folder", path, at)
		case last && !info.Mode().IsRegular():
			return "", fmt.Errorf("%s: not deleted, not a regular file", path)
		}
	}
	return path, nil
}

// nonASCII reports whether s has a byte over 0x7f: only such a name has another Unicode normalisation form.
func nonASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] > 0x7f {
			return true
		}
	}
	return false
}
