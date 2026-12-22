package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
)

func init() {
	wantFlags["rm"] = append([]string{"quiet q false", "recursive r false", "all-versions  false", "multi-part  false", "concurrent c 30", "version-id  ", "parallel-listing  true"}, selectFlagNames...)
}

// https://github.com/sethkor/s3kor/issues/159: rm --multi-part aborts only the uploads of the keys rm selects. A
// pattern, a filter, or one key (with --all-versions, the only one-key rm that reaches the uploads) leaves the other
// keys' uploads alone. The stub lists uploads under the request's prefix, as S3 does, and records each abort.
func TestRmMultiPartScope(t *testing.T) {
	uploads := []string{"logs/a.gz", "logs/b.txt", "logs/a.gz.bak", "logsx/d.gz"}
	run := func(t *testing.T, uri string, recursive, versions bool, sf *selectFlags) []string {
		t.Helper()
		var mu sync.Mutex
		var aborted []string
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				var b strings.Builder
				b.WriteString(`<ListMultipartUploadsResult><Bucket>b</Bucket><IsTruncated>false</IsTruncated>`)
				for _, k := range uploads {
					if strings.HasPrefix(k, q.Get("prefix")) {
						fmt.Fprintf(&b, `<Upload><Key>%s</Key><UploadId>id-%s</UploadId></Upload>`, k, k)
					}
				}
				b.WriteString(`</ListMultipartUploadsResult>`)
				return 200, nil, b.String()
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				mu.Lock()
				aborted = append(aborted, strings.TrimPrefix(q.Get("uploadId"), "id-"))
				mu.Unlock()
				return 204, nil, ""
			case q.Has("versions"):
				return 200, nil, `<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>`
			case q.Get("list-type") == "2":
				return 200, nil, `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`
			}
			return 204, nil, ""
		}}
		bd, err := NewBucketDeleter(false, uri, nil, 4, versions, recursive, true, offlineSessionWith(t, fake), sf)
		if err != nil {
			t.Fatal(err)
		}
		if err := bd.delete(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		slices.Sort(aborted)
		return aborted
	}
	exclude := func(pattern string) *selectFlags {
		return &selectFlags{rules: []filterRule{{pattern: pattern, glob: mustGlob(t, pattern, true)}}}
	}
	for _, tc := range []struct {
		name               string
		uri                string
		recursive, version bool
		sf                 *selectFlags
		want               []string
	}{
		{"a pattern", "s3://b/logs/*.gz", false, false, &selectFlags{}, []string{"logs/a.gz"}},
		{"a filter", "s3://b/logs/", true, false, exclude("*.txt"), []string{"logs/a.gz", "logs/a.gz.bak"}},
		{"one key, --all-versions", "s3://b/logs/a.gz", false, true, &selectFlags{}, []string{"logs/a.gz"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := run(t, tc.uri, tc.recursive, tc.version, tc.sf); !slices.Equal(got, tc.want) {
				t.Errorf("aborted %q, want %q", got, tc.want)
			}
		})
	}
}
