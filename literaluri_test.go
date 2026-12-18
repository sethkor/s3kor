package main

import (
	"net/http"
	"strings"
	"testing"
)

// An S3 URI with ?, # or % in its key, or a bucket that isn't a bucket name, is read by url.Parse as another key or
// bucket. Every command that parses one that way refuses it before sending anything (offlineSession has no server).
var misreadURIs = map[string]string{
	"s3://b/k?x":        "would be read as another key",
	"s3://b/notes#old/": "would be read as another key",
	"s3://b/k?":         "would be read as another key", // url.Parse's ForceQuery
	"s3://b/a%20b":      "would be read as another key",
	"s3://b/100%":       "would be read as another key", // not an escape: url.Parse fails
	"s3://user@b/k":     "isn't a bucket name",
	"s3://b:1/k":        "isn't a bucket name",
}

func TestParseLocationLiteral(t *testing.T) {
	for uri, want := range misreadURIs {
		if _, err := parseLocation(uri); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("parseLocation(%q): %v, want %q", uri, err, want)
		}
	}
	for _, uri := range []string{"s3://b", "s3://b/", "S3://B/k", "s3://b/a b+é;x", "s3://b/dir/k.txt"} {
		if _, err := parseLocation(uri); err != nil {
			t.Errorf("parseLocation(%q): %v, want it passed", uri, err)
		}
	}
}

func TestCommandsRefuseMisreadURIs(t *testing.T) {
	for uri, want := range misreadURIs {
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
		_, err = NewBucketLister(false, uri, false, 4, sess)
		check("ls", err)
		_, err = NewBucketDeleter(false, uri, nil, 4, false, true, false, sess)
		check("rm", err)
		_, err = newMover(false, uri, t.TempDir(), 4, true, nil, sess, uploadTemplate())
		check("mv", err)
	}
}
