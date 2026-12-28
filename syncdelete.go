package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"syscall"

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
	if !ok || rel == key && storedName(rel) == rel {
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

// storedName is the path below the local destination folder that the walk may give for the file written to rel: another on
// Windows for some (windowsName). Only may, as it stores a long path as it is.
func storedName(rel string) string {
	if runtime.GOOS == "windows" {
		return windowsName(rel)
	}
	return rel
}

// windowsName is the path that Windows stores the relative path rel under, both with / between folders: without the dots
// and spaces that end it, nor a single dot that ends a folder's name.
func windowsName(rel string) string {
	elems := strings.Split(rel, "/")
	for i, e := range elems {
		t := strings.TrimRight(e, ". ")
		if i < len(elems)-1 {
			if t = strings.TrimSuffix(e, "."); strings.HasSuffix(t, ".") {
				t = e
			}
		}
		if t != "" {
			elems[i] = t
		}
	}
	return strings.Join(elems, "/")
}

// sourcePrefix is the prefix the source listing asks for.
func (sy *BucketSyncer) sourcePrefix() string {
	return strings.TrimPrefix(sy.source.Path, "/")
}

// deleteScope is the part of the destination the source maps onto, as a prefix of destMap's keys: --delete deletes
// nothing outside it. A listing's prefix is a plain string, so s3://bucket/a covers ab too, on both sides alike.
//   - S3 to S3: where s3DestKey puts the source prefix's keys.
//   - Local to S3: everything under the destination path ("" for a whole bucket).
//   - S3 to local: sync keeps each key's whole path under the folder, so the source prefix below it.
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

// sourceInfo is the local source's Lstat; with --follow-symlinks, where it is a link, what it points to.
func (sy *BucketSyncer) sourceInfo() (os.FileInfo, error) {
	if sy.links.follow {
		return os.Stat(sy.source.Path)
	}
	return os.Lstat(sy.source.Path)
}

// checkDelete refuses a --delete that could delete what it shouldn't, before anything is copied: an S3 to S3 sync
// whose source and destination overlap in one bucket (the destination's deletes would include the source), or a
// local source that isn't a folder (everything else at the destination would go). A symbolic link to a folder is
// refused too, without --follow-symlinks: the walk doesn't follow a linked root, so it would find no files and every key
// in scope would go.
func (sy *BucketSyncer) checkDelete() error {
	if !sy.deleteExtra {
		return nil
	}
	sameName := sy.source.Host == sy.dest.Host
	if sy.source.Scheme == "s3" && sy.dest.Scheme == "s3" && (sameName || maybeOneBucket(sy.source.Host, sy.dest.Host)) {
		src, scope := sy.sourcePrefix(), sy.deleteScope()
		if strings.HasPrefix(src, scope) || strings.HasPrefix(scope, src) {
			if !sameName { // an access point's alias names some bucket: this one, if what is in the two is the same
				return sy.checkNotOneBucket(src, scope)
			}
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
		info, err := sy.sourceInfo()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("--delete: %s is a symbolic link: give the folder it points to, or --follow-symlinks",
				sy.source.Path)
		}
		if !info.IsDir() {
			return fmt.Errorf("--delete: %s is not a folder", sy.source.Path)
		}
	}
	return nil
}

// isAlias reports whether bucket is an access point's alias, which S3 takes for the name of the access point's bucket. A
// directory bucket's access point has none but its own name
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-points-directory-buckets-naming.html).
func isAlias(bucket string) bool {
	return strings.HasSuffix(bucket, "-s3alias") || strings.HasSuffix(bucket, "--xa-s3")
}

// maybeOneBucket reports whether two names that differ could be one bucket's: one is an alias, and both are of a directory
// bucket or neither is.
func maybeOneBucket(a, b string) bool {
	return a != b && (isAlias(a) || isAlias(b)) && isDirectoryBucket(a) == isDirectoryBucket(b)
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
// the first page with any keys (up to 1,000; a directory bucket's can be empty with more to follow, listWholeFolders) under overlap, the part of the bucket that is in both the source and the deletes'
// scope, through each side's client. In one bucket the two pages hold the same objects, so one that is the same on
// both sides (sameListed) is enough to refuse; a copy in another bucket normally has a modified time of its own. Two
// buckets are refused too, the safe way round, if they were written in the same second or by a replication that keeps
// modified times, or if a listing fails. It needs s3:ListBucket on both sides, as the sync does, but on overlap itself,
// which a policy of exact prefixes must allow. With no source object under overlap the deletes can't take one, but if
// the source is a folder inside the deletes' scope they would still take all the rest of the bucket: the whole scope is
// then compared instead.
func (sy *BucketSyncer) checkNotOneBucket(src, scope string) error {
	failed := func(doing string, err error) error {
		return fmt.Errorf("--delete: checking that the source, s3://%s, and the destination, s3://%s, aren't one "+
			"bucket: %s: %w", sy.source.Host, sy.dest.Host, doing, err)
	}
	overlap := max(src, scope) // one is a prefix of the other, so max is the longer
	atSource, err := firstObjects(sy.svc, sy.source.Host, overlap)
	if err == nil && len(atSource) == 0 && len(scope) < len(src) {
		// An empty source folder says nothing, and the deletes would take everything around it: compare that instead.
		// Only then, as a source key may be allowed to list no more than its own folder.
		overlap = scope
		atSource, err = firstObjects(sy.svc, sy.source.Host, overlap)
	}
	if err != nil {
		return failed("listing the source", err)
	}
	key, ok, err := sharedObject(sy.destSvc, sy.dest.Host, overlap, atSource)
	if err != nil {
		return failed("listing the destination", err)
	}
	if ok {
		names := fmt.Sprintf("s3://%s, reached through two endpoints (%s and %s)", sy.source.Host,
			endpointName(sy.svc.Options().BaseEndpoint), endpointName(sy.destSvc.Options().BaseEndpoint))
		if sy.source.Host != sy.dest.Host {
			names = fmt.Sprintf("under two names, s3://%s and s3://%s", sy.source.Host, sy.dest.Host)
		}
		return fmt.Errorf("--delete: the source and destination look like one bucket, %s: %q has the same ETag, size and "+
			"modified time on both sides, so the deletes could include the source", names, key)
	}
	return nil
}

// firstObjects is the first page with any keys of a listing of prefix.
func firstObjects(svc *s3.Client, bucket, prefix string) ([]types.Object, error) {
	pages := newPager(svc, s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)})
	for pages.more() {
		out, err := pages.next(context.Background())
		if err != nil {
			return nil, err
		}
		if len(out.Contents) > 0 {
			return out.Contents, nil
		}
	}
	return nil, nil
}

// sharedReads is how many of a listing's objects sharedObject looks up, one or more of which may have changed since.
const sharedReads = 10

// sharedObject looks in bucket for one of listed, the first objects under prefix of what may be the same bucket, and gives
// its key if it is the same there (sameListed). It lists prefix there too, but for a directory bucket, which lists its keys
// in no order, so that two listings may share none: it asks for a few of the objects by key.
func sharedObject(svc *s3.Client, bucket, prefix string, listed []types.Object) (key string, ok bool, err error) {
	if len(listed) == 0 {
		return "", false, nil
	}
	if !isDirectoryBucket(bucket) {
		there, err := firstObjects(svc, bucket, prefix)
		if err != nil {
			return "", false, err
		}
		key, ok = commonObject(listed, there)
		return key, ok, nil
	}
	for _, o := range listed[:min(sharedReads, len(listed))] {
		h, err := svc.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: o.Key})
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return "", false, err
		}
		if sameListed(o, types.Object{ETag: h.ETag, Size: h.ContentLength, LastModified: h.LastModified}) {
			return aws.ToString(o.Key), true, nil
		}
	}
	return "", false, nil
}

// commonObject is the key of an object that is the same in both listings (sameListed), if there is one.
func commonObject(a, b []types.Object) (string, bool) {
	inB := make(map[string]types.Object, len(b))
	for _, o := range b {
		inB[aws.ToString(o.Key)] = o
	}
	for _, o := range a {
		if other, ok := inB[aws.ToString(o.Key)]; ok && sameListed(o, other) {
			return aws.ToString(o.Key), true
		}
	}
	return "", false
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
//     unclean key's (a//b, for the file a/b). On Windows, so is the file a for the key "a." (storedName).
//   - what the source's wildcards and --include/--exclude don't select (selectedAtDest), or, S3 to local, a file a
//     key they leave out maps to (excludedSource): the listing and the walk leave it out of seen, so it must be left
//     out here too.
//   - what the size and date filters leave out, by the destination's own size and date, and the copy of each source
//     key or file they leave out (attrOutSource), which the source still has.
//   - S3 to local, a file that is the same file as a path the source has (keepSameFiles): a file system that stores
//     names in another Unicode form than the key's (HFS+) gives the walk a name that doesn't match the key's.
//   - local to S3, a key a symbolic link in the source names, or one under it (linkedKey), where the walk didn't follow
//     the link: it can't say what the link's file or folder holds.
func (sy *BucketSyncer) deleteCandidates() []string {
	scope := sy.deleteScope()
	var folded map[string]bool
	if sy.dest.Scheme != "s3" {
		folded = make(map[string]bool)
		for k := range sy.seen {
			if _, exact := sy.destMap[k]; !exact {
				folded[strings.ToLower(k)] = true
				folded[strings.ToLower(storedName(k))] = true
			}
		}
		// What --delete keeps for the source (excludedAt) is always folded, a file of exactly its name or not: a
		// file system that ignores case, or stores another Unicode form, may hold it under another name, and
		// keeping too much is the safe side.
		sy.excludedMu.Lock()
		for k := range sy.excludedAt {
			folded[strings.ToLower(k)] = true
			folded[strings.ToLower(storedName(k))] = true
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
	what := "is a symbolic link, which sync neither uploads nor follows"
	if sy.links.follow {
		what = "is a symbolic link that wasn't followed"
	}
	for _, local := range slices.Sorted(maps.Keys(perLink)) {
		sy.rep.note(fmt.Sprintf("--delete: %s %s: %s under its name not deleted", local, what,
			plural(int64(perLink[local]), "key")))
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
// BucketDeleter, at most -c at once and fewer while S3 throttles (deleteLimit). From a local source, each batch's files
// are looked for again first (stillGone).
func (sy *BucketSyncer) deleteObjects(keys []string) {
	threads := sy.concurrent()
	bd := &BucketDeleter{
		source:  url.URL{Scheme: "s3", Host: sy.dest.Host},
		rep:     sy.rep,
		svc:     sy.destSvc,
		errors:  make(chan deleteError, threads),
		threads: threads,
		dryRun:  sy.dryRun,
	}
	bd.ewg.Add(1)
	go bd.collectErrors() // reports each failure
	limit := newDeleteLimit(threads)
	deleteBatch := bd.deleteObjects(limit)
	back := 0 // keys whose file is there after all
	for start := 0; start < len(keys); start += deleteBatchSize {
		chunk := keys[start:min(start+deleteBatchSize, len(keys))]
		// Its place first: with S3 throttling, one can take minutes to come free, too long after stillGone's look.
		limit.acquire()
		if sy.source.Scheme != "s3" {
			chunk = sy.stillGone(chunk, &back)
		}
		if len(chunk) == 0 {
			limit.release()
			continue
		}
		batch := make([]types.ObjectIdentifier, 0, len(chunk))
		for _, k := range chunk {
			batch = append(batch, types.ObjectIdentifier{Key: aws.String(k)})
		}
		bd.wg.Add(1)
		go deleteBatch(batch)
	}
	bd.wg.Wait()
	close(bd.errors)
	bd.ewg.Wait()
	if back > 0 {
		sy.rep.note(fmt.Sprintf("--delete: %s not deleted: the source has a file or link of that name now, which "+
			"came while the sync ran", plural(int64(back), "key")))
	}
	for _, e := range bd.errorList.errorList {
		sy.errorList.errorList = append(sy.errorList.errorList, copyError{error: e})
	}
}

// stillGone is those of keys, about to be deleted, whose file the local source still doesn't have. The walk may have
// read a file's folder long before the deletes, so a file moved into it since is in no listing, though its key is one
// the source has. Such keys are counted in back; one whose file can't be looked for is a failure, and isn't deleted.
// So are all of them if the source folder itself has gone (a share no longer mounted, say).
func (sy *BucketSyncer) stillGone(keys []string, back *int) []string {
	rels := make([]string, len(keys))
	for i, k := range keys {
		rels[i] = strings.TrimPrefix(k, joinKey(sy.dest.Path, ""))
	}
	there, errs := sourceHas(sy.source.Path, rels, os.Lstat)
	if info, err := os.Stat(sy.source.Path); err != nil || !info.IsDir() { // after the lookups: it was there for them all
		if err == nil {
			err = errors.New("not a folder")
		}
		sy.syncFailed(fmt.Errorf("--delete: %s not deleted, the source folder %s has gone: %w",
			plural(int64(len(keys)), "key"), sy.source.Path, err))
		return nil
	}
	gone := make([]string, 0, len(keys))
	for i, k := range keys {
		switch {
		case errs[i] != nil:
			sy.syncFailed(fmt.Errorf("%s: not deleted, can't tell whether the source has its file: %w",
				s3URI(sy.dest.Host, k), errs[i]))
		case there[i]:
			*back++
		default:
			gone = append(gone, k)
		}
	}
	return gone
}

// sourceHas reports, for each of rels (/ between folders), whether the folder root has it under exactly that name: a
// regular file, or a link, which --delete keeps too (linkedKey); or the error that leaves it unknown. lstat is os.Lstat.
//
// A file system that ignores case, or a name's Unicode form, finds a file by a name that isn't its own, and a renamed
// file's old key must still go: so each part of a path that is found is looked for in its folder's own list of names.
// Those lists are read only after every lookup, once each: one read before a file came would make it look renamed.
func sourceHas(root string, rels []string, lstat func(string) (os.FileInfo, error)) (there []bool, errs []error) {
	there, errs = make([]bool, len(rels)), make([]error, len(rels))
	for i, rel := range rels {
		if !fs.ValidPath(rel) {
			continue // a//b, ../b: the walk gives no such name
		}
		info, err := lstat(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			if !noSuchFile(err) {
				errs[i] = err
			}
			continue
		}
		// Anything else, a folder say, has taken the file's name.
		there[i] = info.Mode().IsRegular() || info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0
	}
	names := make(map[string]map[string]struct{}) // by folder
	for i, rel := range rels {
		if there[i] {
			there[i], errs[i] = exactName(filepath.Clean(root), rel, names)
		}
	}
	return there, errs
}

// exactName reports whether each part of rel is in its folder's list of names, from root down, keeping the lists in names.
func exactName(root, rel string, names map[string]map[string]struct{}) (bool, error) {
	dir := root
	for part := range strings.SplitSeq(rel, "/") {
		in, ok := names[dir]
		if !ok {
			entries, err := os.ReadDir(dir)
			if err != nil {
				if noSuchFile(err) {
					err = nil
				}
				return false, err
			}
			in = make(map[string]struct{}, len(entries))
			for _, e := range entries {
				in[e.Name()] = struct{}{}
			}
			names[dir] = in
		}
		if _, ok := in[part]; !ok {
			return false, nil
		}
		dir = filepath.Join(dir, part)
	}
	return true, nil
}

// noSuchFile reports whether err, from looking a path up, says that there is no such file, or that there can't be one:
// a key may be a name the file system doesn't allow. Any other error (no permission, a disk's) doesn't say.
func noSuchFile(err error) bool {
	const errorInvalidName = syscall.Errno(123) // Windows' ERROR_INVALID_NAME: a:b, a?b
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.ENAMETOOLONG) ||
		errors.Is(err, syscall.EINVAL) || runtime.GOOS == "windows" && errors.Is(err, errorInvalidName)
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
