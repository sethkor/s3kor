//go:build integration

package main

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

// https://github.com/sethkor/s3kor/issues/364: each way of writing to S3 works with neither an ACL nor an encryption
// header, and sends them when --acl and --sse are given, with the values that were once the defaults too.
func TestIntegrationUploadHeaders(t *testing.T) {
	t.Parallel()
	needServer(t)
	src := newBucket(t, false)
	putObject(t, src, "p/a.txt", []byte("a\n"))
	putObject(t, src, "p/big.bin", bigBody())
	dir, moved := t.TempDir(), t.TempDir()
	fill := func(t *testing.T, dir string) {
		t.Helper()
		for name, body := range map[string][]byte{"a.txt": []byte("a\n"), "big.bin": bigBody()} {
			if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	fill(t, dir)
	env := itDestProfileEnv(t)
	from := "s3://" + src + "/p/"

	for _, tc := range []struct {
		name   string
		args   []string // but for the destination, which comes last
		stdin  []byte
		writes int // the requests that create an object
	}{
		{"cp upload", []string{"cp", "-r", dir}, nil, 2},
		{"sync upload", []string{"sync", dir}, nil, 2},
		{"mv upload", []string{"mv", "-r", moved}, nil, 2},
		{"cp S3 to S3", []string{"cp", "-r", from}, nil, 2},
		{"cp --dest-profile", []string{"cp", "-r", "--dest-profile", "dest", from}, nil, 2},
		{"cp stdin", []string{"cp", "-"}, []byte("a\n"), 1},
		{"cp stdin in parts", []string{"cp", "--part-size", "5MiB", "-"}, bigBody(), 1},
		{"cp --tar", []string{"cp", "-r", from, "--tar"}, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, given := range []bool{false, true} {
				if tc.args[0] == "mv" {
					fill(t, moved) // the run before moved them away
				}
				bucket := newBucket(t, false)
				args, acl, sse := append([]string{}, tc.args...), "", ""
				if given {
					acl, sse = "private", "AES256"
					args = append([]string{args[0], "--acl", acl, "--sse", sse}, args[1:]...)
				}
				res := runS3korIn(t, env, tc.stdin, append(args, "s3://"+bucket+"/out/x")...)
				if res.code != 0 {
					t.Fatalf("%q: exit %d\nstderr: %s", args, res.code, res.stderr)
				}
				created := 0
				for _, r := range writesTo(res.reqs, bucket) {
					create := (r.method == http.MethodPut && !r.query.Has("partNumber")) || r.query.Has("uploads")
					wantACL, wantSSE := acl, sse
					if create {
						created++
					} else {
						wantACL, wantSSE = "", "" // a part, or the end of its upload
					}
					if a, s := r.header.Get("X-Amz-Acl"), r.header.Get("X-Amz-Server-Side-Encryption"); a != wantACL || s != wantSSE {
						t.Errorf("%q: %s sent ACL %q and encryption %q, want %q and %q", args, r, a, s, wantACL, wantSSE)
					}
				}
				if created != tc.writes {
					t.Errorf("%q: %d objects created, want %d: %v", args, created, tc.writes, res.reqs)
				}
			}
		})
	}
}
