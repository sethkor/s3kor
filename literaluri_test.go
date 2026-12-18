package main

import (
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// listerFor is NewBucketListerWithSvc for an S3 URI, as a command parses it, with no selection.
func listerFor(uri string, versions bool, threads int, svc *s3.Client) (*BucketLister, error) {
	u, err := parseLocation(uri)
	if err != nil {
		return nil, err
	}
	return NewBucketListerWithSvc(*u, nil, versions, threads, svc), nil
}

// An S3 URI's key is taken as typed: ?, # and % are part of it, never a query, a fragment or an escape
// (https://github.com/sethkor/s3kor/issues/114). Path is the key after a /, or empty for a bare bucket.
func TestParseLocationLiteral(t *testing.T) {
	for uri, want := range map[string][2]string{
		"s3://b":             {"b", ""},
		"s3://b/":            {"b", "/"},
		"S3://B/k":           {"B", "/k"},
		"s3://b/k?x":         {"b", "/k?x"},
		"s3://b/k?":          {"b", "/k?"},
		"s3://b/notes#old/":  {"b", "/notes#old/"},
		"s3://b/a%20b":       {"b", "/a%20b"},
		"s3://b/100%":        {"b", "/100%"},
		"s3://b/a b+é;x":     {"b", "/a b+é;x"},
		"s3://b//lead":       {"b", "//lead"},
		"s3://b/a\u202fb":    {"b", "/a\u202fb"},
		"s3://b/dir\\k.txt":  {"b", "/dir\\k.txt"},
		"s3://b/x/../y/./z/": {"b", "/x/../y/./z/"},
	} {
		u, err := parseLocation(uri)
		if err != nil {
			t.Errorf("parseLocation(%q): %v", uri, err)
			continue
		}
		if u.Scheme != "s3" || u.Host != want[0] || u.Path != want[1] || u.RawQuery != "" || u.Fragment != "" {
			t.Errorf("parseLocation(%q) = %q %q %q, want s3 %q %q", uri, u.Scheme, u.Host, u.Path, want[0], want[1])
		}
	}
	for uri, want := range map[string]string{
		"s3://user@b/k": "isn't a bucket name",
		"s3://b:1/k":    "isn't a bucket name",
		"s3://b?x/k":    "isn't a bucket name",
		"s3:///k":       "has no bucket name",
		"s3://":         "has no bucket name",
	} {
		if _, err := parseLocation(uri); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("parseLocation(%q): %v, want %q", uri, err, want)
		}
	}
	// A local path is taken as is, ?, # and % too.
	for _, p := range []string{"a?b", "c#d", "e%20f", `C:\data`} {
		if u, err := parseLocation(p); err != nil || u.Scheme != "" || u.Path != p {
			t.Errorf("parseLocation(%q) = %+v, %v", p, u, err)
		}
	}
}

// A caller that passes no selectFlags (rb --force, and these) gets a wildcard refused, before any request; a bucket
// name that isn't one is refused by every command.
func TestCommandsRefuseWithoutSelectFlags(t *testing.T) {
	for uri, want := range map[string]string{
		"s3://b/k?x":    "are wildcards",
		"s3://b/*.txt":  "are wildcards",
		"s3://user@b/k": "isn't a bucket name",
		"s3://b:1/k":    "isn't a bucket name",
	} {
		check := func(cmd string, err error) {
			t.Helper()
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s %s: %v, want a refusal (%s)", cmd, uri, err, want)
			}
		}
		sess := offlineSessionWith(t, httpClientFunc(func(r *http.Request) (*http.Response, error) {
			t.Fatalf("%s: a request was sent: %s %s", uri, r.Method, r.URL)
			return nil, nil
		}))
		_, err := NewBucketCopier(false, uri, t.TempDir(), 4, nil, sess, uploadTemplate(), "", true, false)
		check("cp (source)", err)
		_, err = NewBucketCopier(false, t.TempDir(), uri, 4, nil, sess, uploadTemplate(), "", true, false)
		check("cp (destination)", err)
		_, err = NewSync(false, uri, t.TempDir(), 4, nil, sess, uploadTemplate(), "", false)
		check("sync (source)", err)
		_, err = NewSync(false, t.TempDir(), uri, 4, nil, sess, uploadTemplate(), "", false) // also --delete's
		check("sync (destination)", err)
		_, err = NewTarCopier(false, uri, t.TempDir()+"/out.tar", "", 4, nil, sess)
		check("cp --tar", err)
		_, err = NewBucketLister(false, uri, false, 4, sess, nil)
		check("ls", err)
		_, err = NewBucketDeleter(false, uri, nil, 4, false, true, false, sess, nil)
		check("rm", err)
		_, err = newMover(false, uri, t.TempDir(), 4, true, nil, sess, uploadTemplate())
		check("mv", err)
	}
}

// A destination's key is never a pattern: a wildcard in it is refused unless --raw says it's part of the key.
func TestDestinationWildcard(t *testing.T) {
	sess := offlineSession(t)
	for _, sf := range []*selectFlags{nil, {}} {
		_, err := NewBucketCopier(false, t.TempDir(), "s3://b/out/*.txt", 4, nil, sess, uploadTemplate(), "", true,
			false, withSelection(sf))
		if err == nil || !strings.Contains(err.Error(), "wildcards") {
			t.Errorf("cp to s3://b/out/*.txt (flags %v): %v, want a refusal", sf, err)
		}
	}
	cp, err := NewBucketCopier(false, t.TempDir(), "s3://b/out/what?.txt", 4, nil, sess, uploadTemplate(), "", true,
		false, withSelection(&selectFlags{raw: true}))
	if err != nil {
		t.Fatalf("--raw: %v", err)
	}
	if cp.dest.Path != "/out/what?.txt" {
		t.Errorf("--raw destination %q, want /out/what?.txt", cp.dest.Path)
	}
}

// With selectFlags, a wildcard source lists its longest literal start, and its path becomes its folder, so the copy
// names destinations as for a source ending in /. --raw takes the key as typed.
func TestCopierWildcardSource(t *testing.T) {
	sess := offlineSession(t)
	for _, tc := range []struct {
		src            string
		raw, recursive bool
		path, prefix   string
		pattern        bool
	}{
		{"s3://b/logs/2024-*/app?.log", false, false, "/logs/", "logs/2024-", true},
		{"s3://b/*.gz", false, true, "/", "", true},
		{"s3://b/logs/a?b#c%d", true, false, "/logs/a?b#c%d", "logs/a?b#c%d", false},
		{"s3://b/notes#old/", false, true, "/notes#old/", "notes#old/", false},
	} {
		cp, err := NewBucketCopier(false, tc.src, t.TempDir(), 4, nil, sess, uploadTemplate(), "", tc.recursive,
			false, withSelection(&selectFlags{raw: tc.raw}))
		if err != nil {
			t.Errorf("%s: %v", tc.src, err)
			continue
		}
		if cp.source.Path != tc.path || cp.srcLister.sel.listPrefix(cp.source) != tc.prefix ||
			cp.sel.hasPattern() != tc.pattern {
			t.Errorf("%s: path %q, prefix %q, pattern %v; want %q, %q, %v", tc.src, cp.source.Path,
				cp.srcLister.sel.listPrefix(cp.source), cp.sel.hasPattern(), tc.path, tc.prefix, tc.pattern)
		}
		if tc.pattern && cp.sel.folders != tc.recursive {
			t.Errorf("%s: folders %v, want -r's %v", tc.src, cp.sel.folders, tc.recursive)
		}
	}
}
