package main

import (
	"net/http"
	"net/url"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// selectFlagNames are selectFlagsFor's flags, for TestFlagsUnchanged's inventory.
var selectFlagNames = append(append([]string{"include  ", "exclude  ", "raw  false"}, attrFlagNames...), keyRangeFlagNames...)

func mustGlob(t *testing.T, pattern string, filter bool) *glob {
	t.Helper()
	g, err := compileGlob(pattern, filter)
	if err != nil {
		t.Fatalf("compileGlob(%q): %v", pattern, err)
	}
	return g
}

// The source dialect: * and ? stop at /, ** doesn't; characters are whole UTF-8 characters, compared byte for byte.
func TestGlobSource(t *testing.T) {
	for _, tc := range []struct {
		pattern, key string
		want         bool
	}{
		{"*.gz", "a.gz", true},
		{"*.gz", "dir/a.gz", false},
		{"**.gz", "dir/sub/a.gz", true},
		{"**", "", true},
		{"*", "", true},
		{"*", "a/", false},
		{"*/", "a/", true}, // a folder marker
		{"dir/*", "dir/", true},
		{"a?c", "abc", true},
		{"a?c", "a/c", false},
		{"a?c", "ac", false},
		{"a?c", "aéc", true},        // one character, two bytes
		{"a?c", "ae\u0301c", false}, // e and a combining accent are two
		{"a?c", "a\u202fc", true},   // narrow no-break space is one character
		{"a\u202fc", "a c", false},  // and not a space
		{"my file*", "my file (1).txt", true},
		{"*#*", "notes#old", true}, // # and % are plain characters
		{"100%", "100%", true},
		{"a%20b", "a b", false},    // nothing is decoded
		{"dir\\*", "dir\\x", true}, // \ is a character of the key, not a separator or an escape
		{"dir\\*", "dir/x", false},
		{"*\\*", "a\\b\\c", true}, // * crosses \ (only / is a folder)
		{"[a]", "[a]", true},      // [ is plain in a source
		{"[a]", "a", false},
		{"a*b*c*d", "aXbYcZd", true},
		{"a*b*c*d", "abcdabcdabc", false},
		{"ünï*", "ünïcode", true},
		{"ÜNÏ*", "ünïcode", false}, // case-sensitive
		{"x", "x\xff", false},
		{"x?", "x\xff", true}, // an invalid byte counts as one character
	} {
		if got := mustGlob(t, tc.pattern, false).match(tc.key); got != tc.want {
			t.Errorf("source %q match %q = %v, want %v", tc.pattern, tc.key, got, tc.want)
		}
	}
}

// --include and --exclude use aws s3's: *, ** and ? match / too, and [ is refused.
func TestGlobFilter(t *testing.T) {
	for _, tc := range []struct {
		pattern, key string
		want         bool
	}{
		{"*.gz", "dir/sub/a.gz", true},
		{"dir/*", "dir/sub/a", true},
		{"a?c", "a/c", true},
		{"*", "", true},
		{"*.tmp", "a.tmp/x", false},
	} {
		if got := mustGlob(t, tc.pattern, true).match(tc.key); got != tc.want {
			t.Errorf("filter %q match %q = %v, want %v", tc.pattern, tc.key, got, tc.want)
		}
	}
	if _, err := compileGlob("log[0-9]", true); err == nil || !strings.Contains(err.Error(), "[ isn't supported") {
		t.Errorf("filter log[0-9]: %v, want a refusal", err)
	}
}

// A pattern of many stars against a long key that doesn't match ends at once: each part and position is tried once.
func TestGlobNoBlowUp(t *testing.T) {
	g := mustGlob(t, strings.Repeat("*a", 20)+"b", true)
	if g.match(strings.Repeat("a", 500)) {
		t.Error("matched")
	}
}

// --include and --exclude keep their order across the two flags, and the last one that matches decides.
func TestRuleFlagOrder(t *testing.T) {
	app := kingpin.New("t", "")
	cmd := app.Command("x", "")
	sf := selectFlagsFor(cmd)
	if _, err := app.Parse([]string{"x", "--exclude", "*", "--include", "*.gz", "--exclude", "old/*", "--raw"}); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range sf.rules {
		got = append(got, map[bool]string{true: "+", false: "-"}[r.include]+r.pattern)
	}
	if strings.Join(got, " ") != "-* +*.gz -old/*" || !sf.raw {
		t.Fatalf("rules %q, raw %v", got, sf.raw)
	}
	s := &selection{rules: sf.rules}
	for rel, want := range map[string]bool{"a.gz": true, "a.txt": false, "old/a.gz": false, "new/a.gz": true} {
		if got := s.matchRel(rel); got != want {
			t.Errorf("%s: %v, want %v", rel, got, want)
		}
	}
	if _, err := app.Parse([]string{"x", "--include", "a[1]"}); err == nil {
		t.Error("--include a[1] accepted")
	}
}

func resolved(t *testing.T, uri string, sf *selectFlags, recursive bool) (*url.URL, *selection) {
	t.Helper()
	u, err := parseLocation(uri)
	if err != nil {
		t.Fatal(err)
	}
	sel, err := resolveSelection(u, sf, recursive)
	if err != nil {
		t.Fatalf("%s: %v", uri, err)
	}
	return u, sel
}

// A source's folder (base) is its key up to the last / before any wildcard; filters match keys after it.
func TestResolveSelection(t *testing.T) {
	ex := func(p string) *selectFlags {
		return &selectFlags{rules: []filterRule{{pattern: p, glob: mustGlob(t, p, true)}}}
	}
	for _, tc := range []struct {
		uri                string
		sf                 *selectFlags
		path, base, prefix string
		key                string
		want               bool
	}{
		{"s3://b/logs/*.gz", &selectFlags{}, "/logs/", "logs/", "logs/", "logs/a.gz", true},
		{"s3://b/logs/*.gz", &selectFlags{}, "/logs/", "logs/", "logs/", "logs/x/a.gz", false},
		{"s3://b/logs/*.gz", &selectFlags{}, "/logs/", "logs/", "logs/", "logsa.gz", false},
		{"s3://b/lo?s/*.gz", &selectFlags{}, "/", "", "lo", "logs/a.gz", true},
		{"s3://b/logs/", ex("*.tmp"), "/logs/", "logs/", "logs/", "logs/x/a.tmp", false},
		{"s3://b/logs/", ex("*.tmp"), "/logs/", "logs/", "logs/", "logs/x/a.gz", true},
		{"s3://b/logs", ex("logs/*"), "/logs", "", "logs", "logs/a", false}, // relative to the bucket here
		{"s3://b/logs", ex("logs/*"), "/logs", "", "logs", "logs.txt", true},
		{"s3://b/a?b", &selectFlags{raw: true}, "/a?b", "", "a?b", "a?b", true},
	} {
		u, sel := resolved(t, tc.uri, tc.sf, false)
		if u.Path != tc.path || sel.listPrefix(*u) != tc.prefix || (sel != nil && sel.base != tc.base) {
			t.Errorf("%s: path %q prefix %q sel %+v; want %q %q base %q", tc.uri, u.Path, sel.listPrefix(*u), sel,
				tc.path, tc.prefix, tc.base)
		}
		if got := sel.matchKey(tc.key); got != tc.want {
			t.Errorf("%s: matchKey(%q) = %v, want %v", tc.uri, tc.key, got, tc.want)
		}
	}
	// With -r, filters on an S3 source not ending in / are refused: aws s3 would match them below logs/.
	for _, p := range []string{"/logs", "/a/logs"} {
		if _, err := resolveSelection(&url.URL{Scheme: "s3", Host: "b", Path: p}, ex("*"), true); err == nil ||
			!strings.Contains(err.Error(), "ending in /") {
			t.Errorf("-r %s with a filter: %v, want a refusal", p, err)
		}
	}
	for _, p := range []string{"", "/", "/logs/", "/logs*"} {
		if _, err := resolveSelection(&url.URL{Scheme: "s3", Host: "b", Path: p}, ex("*"), true); err != nil {
			t.Errorf("-r %q with a filter: %v", p, err)
		}
	}
	if _, err := resolveSelection(&url.URL{Scheme: "s3", Host: "b", Path: "/a*"}, nil, false); err == nil {
		t.Error("a wildcard without selectFlags accepted")
	}
	// A local source takes the filters only: its * is the shell's, or a file name.
	u := &url.URL{Path: "dir/*.txt"}
	if sel, err := resolveSelection(u, &selectFlags{}, true); err != nil || sel != nil || u.Path != "dir/*.txt" {
		t.Errorf("local: %+v, %v, %q", sel, err, u.Path)
	}
}

// With -r, a pattern also selects everything in a folder it matches, as rm -r dir/* does in a shell.
func TestSelectionFolders(t *testing.T) {
	for _, recursive := range []bool{false, true} {
		_, sel := resolved(t, "s3://b/2024-*", &selectFlags{}, recursive)
		for key, want := range map[string]bool{
			"2024-01":         true,
			"2024-01/a.log":   recursive,
			"2024-01/x/b.log": recursive,
			"2024-01/":        recursive,
			"2023-12/a.log":   false,
			"x/2024-01/a.log": false,
		} {
			if got := sel.matchKey(key); got != want {
				t.Errorf("-r %v: %q = %v, want %v", recursive, key, got, want)
			}
		}
		_, sel = resolved(t, "s3://b/2024-*/", &selectFlags{}, recursive)
		if got := sel.matchKey("2024-01/a.log"); got != recursive {
			t.Errorf("-r %v: 2024-*/ selects 2024-01/a.log: %v", recursive, got)
		}
	}
}

// A walked local file is matched by its path below the source folder with /, on Windows too; a single file by its
// name.
func TestFileSelected(t *testing.T) {
	sel := &selection{rules: []filterRule{{pattern: "sub/*.tmp", glob: mustGlob(t, "sub/*.tmp", true)}}}
	if fileSelected(sel, "src", filepath.Join("sub", "a.tmp"), nil) {
		t.Error("sub/a.tmp kept")
	}
	if !fileSelected(sel, "src", filepath.Join("other", "a.tmp"), nil) {
		t.Error("other/a.tmp left out")
	}
	if runtime.GOOS != "windows" && !fileSelected(sel, "src", `sub\a.tmp`, nil) {
		t.Error(`a file named sub\a.tmp (not in a folder) left out`)
	}
	sel = &selection{rules: []filterRule{{pattern: "*.tmp", glob: mustGlob(t, "*.tmp", true)}}}
	if fileSelected(sel, filepath.Join("dir", "a.tmp"), "", nil) || !fileSelected(sel, filepath.Join("dir", "a.txt"), "", nil) {
		t.Error("a single file isn't matched by its name")
	}
	if !fileSelected(nil, "src", "x", nil) {
		t.Error("no selection left a file out")
	}
}

// sync --delete leaves alone what the source's selection doesn't select, at the destination, in each direction.
func TestSelectedAtDest(t *testing.T) {
	ex := &selectFlags{rules: []filterRule{{pattern: "*.tmp", glob: mustGlob(t, "*.tmp", true)}}}
	for _, tc := range []struct {
		src, dst string
		sf       *selectFlags
		key      string
		want     bool
	}{
		{"s3://a/p/", "s3://b/m/", ex, "m/x.txt", true},
		{"s3://a/p/", "s3://b/m/", ex, "m/x.tmp", false},
		{"s3://a/p/*.gz", "s3://b/m/", &selectFlags{}, "m/x.gz", true},
		{"s3://a/p/*.gz", "s3://b/m/", &selectFlags{}, "m/x.txt", false},
		{"s3://a/p/*.gz", "s3://b/m/", &selectFlags{}, "m/d/x.gz", false}, // * stops at /, and d isn't *.gz
		{"s3://a/p*", "s3://b/m", &selectFlags{}, "m/p/x.tmp", true},      // a wildcard: base "", so the prefix is kept
		{"s3://a/p*", "s3://b/m", &selectFlags{}, "m/q/x.txt", false},
		{"s3://a/p/", "s3://b/m/", ex, "other/x.txt", false}, // outside the destination path
		{"s3://a/p/", "s3://b/m/", ex, "m//x.txt", false},    // its source key can't be worked out exactly
		{"local", "s3://b/m", ex, "m/d/x.tmp", false},
		{"local", "s3://b/m", ex, "m/d/x.txt", true},
		{"local", "s3://b", ex, "x.tmp", false},
		{"s3://a/p/*.gz", "local", &selectFlags{}, "p/x.gz", true},
		{"s3://a/p/*.gz", "local", &selectFlags{}, "p/x.txt", false},
		{"s3://a/p/", "local", ex, "p/x.tmp", false},
	} {
		sy := &BucketSyncer{BucketCopier: &BucketCopier{}}
		src, sel := resolved(t, strings.Replace(tc.src, "local", "/tmp/x", 1), tc.sf, true)
		dst, _ := resolved(t, strings.Replace(tc.dst, "local", "/tmp/y", 1), nil, false)
		sy.source, sy.dest, sy.sel = *src, *dst, sel
		if got := sy.selectedAtDest(tc.key); got != tc.want {
			t.Errorf("%s -> %s: %q selected %v, want %v", tc.src, tc.dst, tc.key, got, tc.want)
		}
	}
}

// Fuzz: an S3 URI's key round-trips exactly through parseLocation, whatever it holds, and with --raw is listed as
// typed. Without --raw a wildcard key becomes its folder and a pattern that matches the key as typed and lists a
// prefix of it.
func FuzzParseLocation(f *testing.F) {
	for _, s := range []string{"", "k", "dir/", "a?b", "a*b", "**", "notes#old/", "a%20b", "100%", "ünï", "a\u202fb",
		"dir\\k", "/lead", "x//y", "?", "*/", "a\xffb", "a b/c d"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, key string) {
		uri := "s3://bucket/" + key
		u, err := parseLocation(uri)
		if err != nil {
			t.Fatalf("%q: %v", uri, err)
		}
		if u.Host != "bucket" || u.Path != "/"+key {
			t.Fatalf("%q: read as %q %q", uri, u.Host, u.Path)
		}
		raw := *u
		if sel, err := resolveSelection(&raw, &selectFlags{raw: true}, false); err != nil || raw.Path != u.Path ||
			sel.listPrefix(raw) != key {
			t.Fatalf("%q with --raw: %v, path %q, prefix %q", uri, err, raw.Path, sel.listPrefix(raw))
		}
		for _, recursive := range []bool{false, true} {
			w := *u
			sel, err := resolveSelection(&w, &selectFlags{}, recursive)
			if err != nil {
				t.Fatalf("%q: %v", uri, err)
			}
			if !strings.ContainsAny(key, wildcards) {
				if sel != nil || w.Path != u.Path {
					t.Fatalf("%q: no wildcard, but %+v, %q", uri, sel, w.Path)
				}
				continue
			}
			if !strings.HasPrefix(key, sel.prefix) || !strings.HasPrefix(sel.prefix, sel.base) ||
				w.Path != "/"+sel.base {
				t.Fatalf("%q: prefix %q base %q path %q", uri, sel.prefix, sel.base, w.Path)
			}
			if !sel.matchKey(key) {
				t.Fatalf("%q: the pattern doesn't match its own text", uri)
			}
		}
	})
}

// Fuzz: a key a source pattern selects always starts with the prefix listed for it (so the listing finds every match),
// with and without -r, and matching never panics.
func FuzzSelection(f *testing.F) {
	for _, s := range [][2]string{{"logs/*.gz", "logs/a.gz"}, {"a?c", "aéc"}, {"**", "x/y"}, {"2024-*", "2024-01/x"},
		{"*#*", "a#b"}, {"x?", "x\xff"}, {"d/*/", "d/e/"}, {"*a*a*a*b", "aaaaaaaaaa"}} {
		f.Add(s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, pattern, key string) {
		u, err := parseLocation("s3://bucket/" + pattern)
		if err != nil {
			t.Fatal(err)
		}
		for _, recursive := range []bool{false, true} {
			w := *u
			sel, err := resolveSelection(&w, &selectFlags{}, recursive)
			if err != nil {
				t.Fatal(err)
			}
			// Without a wildcard there is no pattern: the listing's prefix alone says which keys.
			if sel.hasPattern() && sel.matchKey(key) && !strings.HasPrefix(key, sel.listPrefix(w)) {
				t.Fatalf("%q selects %q, outside the listed prefix %q", pattern, key, sel.listPrefix(w))
			}
		}
		if g, err := compileGlob(pattern, true); err == nil {
			g.match(key)
		}
	})
}

// rm without -r leaves its one key alone when a filter excludes it: nothing is sent (svc is nil, so a request would
// panic).
func TestRmSingleKeyExcluded(t *testing.T) {
	u := url.URL{Scheme: "s3", Host: "b", Path: "/keep.txt"}
	sel, err := resolveSelection(&u, &selectFlags{rules: []filterRule{{pattern: "*.txt",
		glob: mustGlob(t, "*.txt", true)}}}, false)
	if err != nil {
		t.Fatal(err)
	}
	bd := &BucketDeleter{source: u, sel: sel, rep: silentReporter{}}
	if err := bd.deleteAll(); err != nil {
		t.Fatal(err)
	}
}

// A stream (cp with -, or cat) is one object: a pattern or filter with it is refused, and - itself is never a pattern;
// --raw takes * and ? as part of the one key.
func TestStreamSelection(t *testing.T) {
	sess := offlineSession(t)
	ex := &selectFlags{rules: []filterRule{{pattern: "*", glob: mustGlob(t, "*", true)}}}
	for _, tc := range []struct {
		src, dst string
		sf       *selectFlags
	}{
		{"s3://b/*.gz", stdio, &selectFlags{}},
		{"s3://b/k", stdio, ex},
		{stdio, "s3://b/k", ex},
	} {
		_, err := NewBucketCopier(false, tc.src, tc.dst, 4, nil, sess, uploadTemplate(), "", false, false,
			withStreams(), withSelection(tc.sf))
		if err == nil || !strings.Contains(err.Error(), "one stream") {
			t.Errorf("cp %s %s: %v, want a refusal", tc.src, tc.dst, err)
		}
	}
	cp, err := NewBucketCopier(false, "s3://b/what?.txt", stdio, 4, nil, sess, uploadTemplate(), "", false, false,
		withStreams(), withSelection(&selectFlags{raw: true}))
	if err != nil {
		t.Fatalf("--raw: %v", err)
	}
	if cp.source.Path != "/what?.txt" {
		t.Errorf("--raw stream source %q, want /what?.txt", cp.source.Path)
	}
	if _, err := NewBucketCopier(false, "s3://b/k", stdio, 4, nil, sess, uploadTemplate(), "", false, false,
		withStreams(), withSelection(&selectFlags{})); err != nil {
		t.Errorf("cp s3://b/k -: %v", err)
	}
}

// https://github.com/sethkor/s3kor/issues/159: a single-key S3 source (mv without -r, cp --version-id) whose key a
// filter leaves out gets the note a local single-file cp and rm give, rather than exiting 0 with nothing said. A key
// that is there and kept, or one that isn't there at all, gets none.
func TestFilteredOutNote(t *testing.T) {
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated>` +
			`<Contents><Key>k</Key><Size>1</Size></Contents><Contents><Key>k2</Key><Size>1</Size></Contents></ListBucketResult>`
	}}
	svc := offlineSessionWith(t, fake).s3Client()
	exclude := func(pattern string) *selection {
		return &selection{rules: []filterRule{{pattern: pattern, glob: mustGlob(t, pattern, true)}}}
	}
	want := "s3://b/k: left out by --include/--exclude, so nothing is copied or moved"
	for _, tc := range []struct {
		name, onlyKey string
		sel           *selection
		note          bool
	}{
		{"excluded", "k", exclude("k"), true},
		{"kept", "k", exclude("k2"), false},
		{"not there", "missing", exclude("k"), false},
		{"no filters", "k", nil, false},
	} {
		bl := NewBucketListerWithSvc(url.URL{Scheme: "s3", Host: "b", Path: "/" + tc.onlyKey}, tc.sel, false, 2, svc)
		bl.onlyKey = tc.onlyKey
		bl.objects = make(chan []types.Object, 4)
		if err := bl.listObjects(false); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		rec := &recordingReporter{}
		cp := &BucketCopier{rep: rec}
		if err := cp.finish(bl); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := slices.Contains(rec.notes, want); got != tc.note || (!tc.note && len(rec.notes) != 0) {
			t.Errorf("%s: notes %q, want the note: %v", tc.name, rec.notes, tc.note)
		}
	}

	// cp --version-id: the key is matched before its HeadObject, which isn't sent.
	bl := NewBucketListerWithSvc(url.URL{Scheme: "s3", Host: "b", Path: "/k"}, exclude("k"), false, 2, svc)
	bl.versionID = "v1"
	bl.objects = make(chan []types.Object, 1)
	calls := len(fake.calls)
	if err := bl.listObjects(false); err != nil || len(fake.calls) != calls {
		t.Fatalf("--version-id: %v, requests %q; want none", err, fake.calls[calls:])
	}
	if got := bl.filteredOutNote(); got != want {
		t.Errorf("--version-id: note %q, want %q", got, want)
	}
}
