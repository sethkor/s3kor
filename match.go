package main

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/alecthomas/kingpin/v2"
)

// Wildcards in an S3 source, --include and --exclude, and --raw (https://github.com/sethkor/s3kor/issues/114). One
// matcher serves every command: a selection says which of the keys under a listing prefix a command works on, by the
// key relative to the source's folder.
//
// Two dialects of one pattern language, both matched on whole characters (UTF-8), case-sensitively, with no escape:
//   - a source argument's key: * is any run of characters but /, ** any run including /, ? one character but /.
//   - --include and --exclude, as aws s3's: *, ** and ? match / too. [ is refused there: aws s3 reads [...] as a
//     character class, which this matcher doesn't have, so a filter written for aws s3 would silently select other
//     keys.

// globKind is what one part of a compiled pattern matches.
type globKind int

const (
	globLiteral globKind = iota // its text, byte for byte
	globOne                     // one character
	globStar                    // any run of characters, empty too
)

type globPart struct {
	kind  globKind
	text  string // globLiteral's
	slash bool   // globOne and globStar: may match a /
}

// glob is a compiled pattern.
type glob struct {
	parts []globPart
}

// wildcards are the characters a source key's pattern reads as wildcards.
const wildcards = "*?"

// compileGlob compiles pattern in the source dialect, or with filter in --include/--exclude's.
func compileGlob(pattern string, filter bool) (*glob, error) {
	if filter && strings.Contains(pattern, "[") {
		return nil, fmt.Errorf("%q: [ isn't supported in --include or --exclude (aws s3 reads [...] as a set of "+
			"characters, which s3kor doesn't): use ? for one character", pattern)
	}
	g := &glob{}
	var lit strings.Builder
	flush := func() {
		if lit.Len() > 0 {
			g.parts = append(g.parts, globPart{kind: globLiteral, text: lit.String()})
			lit.Reset()
		}
	}
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '*':
			flush()
			cross := filter
			for i+1 < len(pattern) && pattern[i+1] == '*' { // ** (or more): crosses /
				cross = true
				i++
			}
			g.parts = append(g.parts, globPart{kind: globStar, slash: cross})
		case '?':
			flush()
			g.parts = append(g.parts, globPart{kind: globOne, slash: filter})
		default:
			lit.WriteByte(pattern[i])
		}
	}
	flush()
	return g, nil
}

// match reports whether the whole of s matches g. Each (part, position) pair is tried at most once, so a pattern with
// many stars can't take exponential time.
func (g *glob) match(s string) bool {
	var failed []bool // by part and position, made at the first star that fails
	var at func(p, i int) bool
	at = func(p, i int) bool {
		for {
			if p == len(g.parts) {
				return i == len(s)
			}
			part := g.parts[p]
			switch part.kind {
			case globLiteral:
				if !strings.HasPrefix(s[i:], part.text) {
					return false
				}
				p, i = p+1, i+len(part.text)
				continue
			case globOne:
				if i == len(s) {
					return false
				}
				r, w := utf8.DecodeRuneInString(s[i:])
				if r == '/' && !part.slash {
					return false
				}
				p, i = p+1, i+w
				continue
			}
			// globStar: as few characters as possible first, then one more at a time.
			if failed != nil && failed[p*(len(s)+1)+i] {
				return false
			}
			for j := i; ; {
				if at(p+1, j) {
					return true
				}
				if j == len(s) {
					break
				}
				r, w := utf8.DecodeRuneInString(s[j:])
				if r == '/' && !part.slash {
					break
				}
				j += w
			}
			if failed == nil {
				failed = make([]bool, len(g.parts)*(len(s)+1))
			}
			failed[p*(len(s)+1)+i] = true
			return false
		}
	}
	return at(0, 0)
}

// filterRule is one --include or --exclude.
type filterRule struct {
	include bool
	pattern string
	glob    *glob
}

// selectFlags are a command's --include, --exclude (in the order given), --raw, the size and date filters, and the
// key range.
type selectFlags struct {
	rules []filterRule
	raw   bool
	attrs attrFilter
	keys  keyRange
}

// ruleFlag is --include's or --exclude's value: each one given adds a rule to the same list, so their order is kept.
type ruleFlag struct {
	sf      *selectFlags
	include bool
}

func (f ruleFlag) Set(pattern string) error {
	g, err := compileGlob(pattern, true)
	if err != nil {
		return err
	}
	f.sf.rules = append(f.sf.rules, filterRule{include: f.include, pattern: pattern, glob: g})
	return nil
}

func (f ruleFlag) String() string { return "" }

// IsCumulative makes the flag repeatable (kingpin).
func (f ruleFlag) IsCumulative() bool { return true }

// selectFlagsFor adds --include, --exclude, --raw, the size and date filters and the key range to cmd.
func selectFlagsFor(cmd *kingpin.CmdClause) *selectFlags {
	sf := &selectFlags{}
	cmd.Flag("include", "Work on the keys or files that match PATTERN after all, even if an earlier --exclude "+
		"left them out; repeatable, the last one that matches decides (README: Wildcards and filters).").
		PlaceHolder("PATTERN").SetValue(ruleFlag{sf: sf, include: true})
	cmd.Flag("exclude", "Leave out the keys or files that match PATTERN; repeatable, the last --include or "+
		"--exclude that matches decides.").PlaceHolder("PATTERN").SetValue(ruleFlag{sf: sf})
	cmd.Flag("raw", "Take * and ? in an S3 key as part of the key, not as wildcards.").Default("false").BoolVar(&sf.raw)
	attrFlagsFor(cmd, &sf.attrs)
	keyRangeFlagsFor(cmd, &sf.keys)
	return sf
}

// selection is which keys (or local files) a command works on.
type selection struct {
	// base is the source's folder: the part of its key up to its last / (before any wildcard), which the pattern
	// and the filters match the rest of the key after.
	base string
	// prefix is what to list: the longest literal start of the source's key, base included.
	prefix string
	// pattern is the source key's wildcard pattern, after base; nil when it has none.
	pattern *glob
	// folders (-r): the pattern also selects every key in a folder it matches, as a shell's rm -r dir/* would.
	folders bool
	rules   []filterRule
	// attrs are the size and date filters (attrs.go), applied after the key's.
	attrs attrFilter
	// keys are --start-after and --stop-at (keyrange.go), compared with base followed by the key relative to it.
	keys keyRange
	// onAttrOut, when set (sync --delete), is called with each key (or a local source's path relative to its folder,
	// with /) that the key filters keep but the size and date filters leave out, from the listing's or walk's
	// goroutines.
	onAttrOut func(name string)
}

// keepRel applies the filters to rel, a key relative to base (or a file's path relative to a local source folder,
// with /): everything is in until a rule says otherwise, and the last rule that matches decides, as in aws s3.
func (s *selection) keepRel(rel string) bool {
	keep := true
	for _, r := range s.rules {
		if r.glob.match(rel) {
			keep = r.include
		}
	}
	return keep
}

// matchRel reports whether rel, relative to base, is selected: base followed by rel is inside the key range, the
// pattern (if any) matches rel, or with folders one of its folders, and the filters keep it.
func (s *selection) matchRel(rel string) bool {
	if s == nil {
		return true
	}
	if !s.keys.in(s.base + rel) {
		return false
	}
	if s.pattern != nil && !s.patternMatches(rel) {
		return false
	}
	return s.keepRel(rel)
}

func (s *selection) patternMatches(rel string) bool {
	if s.pattern.match(rel) {
		return true
	}
	if !s.folders {
		return false
	}
	for i := 0; i < len(rel); i++ {
		if rel[i] == '/' && (s.pattern.match(rel[:i]) || s.pattern.match(rel[:i+1])) {
			return true
		}
	}
	return false
}

// matchKey reports whether an S3 key is selected. A key outside base never is.
func (s *selection) matchKey(key string) bool {
	if s == nil {
		return true
	}
	rel, ok := strings.CutPrefix(key, s.base)
	return ok && s.matchRel(rel)
}

// hasPattern reports whether the source had wildcards.
func (s *selection) hasPattern() bool {
	return s != nil && s.pattern != nil
}

// levelOnly reports whether every key it can select is in the level that listPrefix is in, in no folder below: the
// pattern's wildcards don't cross a /, it has no / of its own after the first of them, and -r doesn't take the folders it
// matches.
func (s *selection) levelOnly() bool {
	return s.hasPattern() && !s.folders && !slices.ContainsFunc(s.pattern.parts, func(p globPart) bool {
		return p.slash || strings.Contains(p.text, "/")
	})
}

// listPrefix is the prefix to list for a source whose URL is u (after resolveSelection).
func (s *selection) listPrefix(u url.URL) string {
	if s != nil {
		return s.prefix
	}
	return strings.TrimPrefix(u.Path, "/")
}

// errNoWildcards is the refusal of a wildcard where a command (or a caller passing no selectFlags) takes none.
func errNoWildcards(uri string) error {
	return fmt.Errorf("%s: * and ? are wildcards in an S3 key, which can't be used here; give --raw to take them "+
		"as part of the key", uri)
}

// resolveSelection works out a source's selection from its URL (parseLocation's) and the command's selectFlags (nil
// for none: no filters, and a wildcard is refused). recursive is -r. For a source with wildcards, u's path becomes its
// folder (base), so a copy names its destinations relative to that as it does for a source ending in /. A local
// source takes the filters only: its wildcards are the shell's.
func resolveSelection(u *url.URL, sf *selectFlags, recursive bool) (*selection, error) {
	var rules []filterRule
	var attrs attrFilter
	var keys keyRange
	if sf != nil {
		rules, attrs, keys = sf.rules, sf.attrs, sf.keys
		if err := attrs.check(); err != nil {
			return nil, err
		}
		if err := keys.check(); err != nil {
			return nil, err
		}
	}
	if u.Scheme != "s3" {
		if len(rules) == 0 && !attrs.set() && !keys.set() {
			return nil, nil
		}
		return &selection{rules: rules, attrs: attrs, keys: keys}, nil
	}
	key := strings.TrimPrefix(u.Path, "/")
	wild := strings.IndexAny(key, wildcards)
	if wild < 0 || (sf != nil && sf.raw) {
		if len(rules) == 0 {
			if !attrs.set() && !keys.set() {
				return nil, nil
			}
			// The size and date filters, and the key range (whole keys), don't depend on where the key's folder starts.
			return &selection{base: key[:strings.LastIndex(key, "/")+1], prefix: key, attrs: attrs, keys: keys}, nil
		}
		// With -r (and sync), aws s3 takes s3://b/logs as the folder logs/ and matches filters below it, where s3kor
		// lists the prefix logs (logs.txt too) and would match them from the bucket's root: an --exclude 'keep/*'
		// written for aws s3 would then protect nothing. Refused rather than read either way.
		if recursive && key != "" && !strings.HasSuffix(key, "/") {
			return nil, fmt.Errorf("%s: with -r (and for sync), --include and --exclude need a source ending in / "+
				"(s3://%s/%s/), so it's clear which folder their patterns start from", s3URI(u.Host, key), u.Host, key)
		}
		return &selection{base: key[:strings.LastIndex(key, "/")+1], prefix: key, rules: rules, attrs: attrs,
			keys: keys}, nil
	}
	if sf == nil {
		return nil, errNoWildcards(s3URI(u.Host, key))
	}
	base := key[:strings.LastIndex(key[:wild], "/")+1]
	g, err := compileGlob(key[len(base):], false)
	if err != nil {
		return nil, err
	}
	u.Path = "/" + base
	return &selection{base: base, prefix: key[:wild], pattern: g, folders: recursive, rules: rules, attrs: attrs,
		keys: keys}, nil
}

// literalDest refuses a wildcard in an S3 destination's key unless --raw says the key has * or ? in it: a
// destination names where to write, so a wildcard there is a mistake (or a rename s3kor doesn't do).
func literalDest(u *url.URL, sf *selectFlags) error {
	if u.Scheme != "s3" || !strings.ContainsAny(u.Path, wildcards) || (sf != nil && sf.raw) {
		return nil
	}
	if sf == nil {
		return errNoWildcards(s3URI(u.Host, strings.TrimPrefix(u.Path, "/")))
	}
	return fmt.Errorf("%s: a destination can't have wildcards; give --raw if * or ? are part of the key",
		s3URI(u.Host, strings.TrimPrefix(u.Path, "/")))
}
