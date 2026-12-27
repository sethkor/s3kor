package main

import (
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// checkNested refuses an S3 to S3 cp or sync of a prefix to a place inside it, whose listing would have the copies too: it
// would copy its own copies, and each run would nest them a level deeper. Not where each object goes onto itself (a
// change of storage class, say), nor where the selection leaves the copies out. mv refuses any overlap itself
// (overlappingMove), but for one that only an access point's alias shows.
func (cp *BucketCopier) checkNested() error {
	sameName := cp.source.Host == cp.dest.Host
	if cp.source.Scheme != "s3" || cp.dest.Scheme != "s3" || cp.single || cp.list != nil || cp.tar != nil ||
		!sameName && !isAlias(cp.source.Host) && !isAlias(cp.dest.Host) ||
		aws.ToString(cp.svc.Options().BaseEndpoint) != aws.ToString(cp.destSvc.Options().BaseEndpoint) {
		return nil
	}
	from := cp.sel.listPrefix(cp.source)
	to := cp.s3DestKey(from) // each of the source's keys goes to this, followed by what is after from in it
	if to == from || !strings.HasPrefix(to, from) || !cp.sel.reaches(to) {
		return nil
	}
	oneBucket := ""
	if !sameName {
		key, ok := cp.aliasKey(from)
		if !ok {
			return nil
		}
		oneBucket = fmt.Sprintf(" (the two look like one bucket under two names: %q has the same ETag, size and modified time "+
			"in both)", key)
	}
	return fmt.Errorf("the destination, s3://%s/%s, is inside the source, s3://%s/%s%s, so each run would copy what the last "+
		"one wrote: copy to another prefix or bucket, or leave the destination out with --exclude", cp.dest.Host,
		strings.TrimPrefix(cp.dest.Path, "/"), cp.source.Host, from, oneBucket)
}

// aliasKey reports whether the source and destination, one of them an access point's alias, look like one bucket, as
// sync --delete tells it (checkNotOneBucket), and by which key under prefix. A listing that fails says nothing, and the
// copy goes on with a note: it needn't be allowed to list the destination, and copies that nest cost storage, not data.
func (cp *BucketCopier) aliasKey(prefix string) (string, bool) {
	atSource, err := firstObjects(cp.svc, cp.source.Host, prefix)
	if err != nil || len(atSource) == 0 {
		return "", false // the copy's own listing says so
	}
	atDest, err := firstObjects(cp.destSvc, cp.dest.Host, prefix)
	if err != nil {
		cp.rep.note(fmt.Sprintf("couldn't check that s3://%s and s3://%s aren't one bucket, whose copies would then be copied "+
			"again by each run: %v", cp.source.Host, cp.dest.Host, err))
		return "", false
	}
	return commonObject(atSource, atDest)
}

// reaches reports whether the selection could have a key that starts with prefix: false only if its pattern, its filters
// or its key range show that it has none. The size and date filters aren't asked, as they depend on the objects.
func (s *selection) reaches(prefix string) bool {
	if s == nil {
		return true
	}
	rel := strings.TrimPrefix(prefix, s.base) // checkNested's prefix starts with it
	if s.keys.misses(prefix) || (s.pattern != nil && !s.patternReaches(rel)) {
		return false
	}
	for i := len(s.rules) - 1; i >= 0; i-- { // the last that matches decides
		switch r := s.rules[i]; {
		case r.include && r.glob.reaches(rel):
			return true
		case !r.include && r.glob.matchesAll(rel):
			return false
		}
	}
	return true
}

// patternReaches is reaches for the source's pattern: without -r, a pattern with no ** matches names of its own depth.
func (s *selection) patternReaches(rel string) bool {
	if !s.pattern.reaches(rel) {
		return false
	}
	if s.folders {
		return true
	}
	slashes := 0
	for _, p := range s.pattern.parts {
		if p.slash {
			return true
		}
		slashes += strings.Count(p.text, "/")
	}
	return slashes >= strings.Count(rel, "/")
}

// reaches reports whether g could match a name that starts with prefix, by the text g starts with.
func (g *glob) reaches(prefix string) bool {
	text := ""
	if len(g.parts) > 0 && g.parts[0].kind == globLiteral {
		text = g.parts[0].text
	}
	return strings.HasPrefix(text, prefix) || strings.HasPrefix(prefix, text)
}

// matchesAll reports whether g matches every name that starts with prefix: it ends in a * that crosses / (as a filter's
// does), and the rest of it matches the start of prefix.
func (g *glob) matchesAll(prefix string) bool {
	last := len(g.parts) - 1
	if last < 0 || g.parts[last].kind != globStar || !g.parts[last].slash {
		return false
	}
	head := &glob{parts: g.parts[:last]}
	for i := range len(prefix) + 1 {
		if head.match(prefix[:i]) {
			return true
		}
	}
	return false
}
