//go:build integration

package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// https://github.com/sethkor/s3kor/issues/189: compare against a real S3 API, both ways and S3 to S3: exit 0 when they
// match, 1 with a record per difference when they don't, and nothing written either way.
func TestIntegrationCompare(t *testing.T) {
	t.Parallel()
	needServer(t)
	bucket, copyBucket := newBucket(t, false), newBucket(t, false)
	src := localTree(t)
	s3kor(t, "sync", src, "s3://"+bucket)
	s3kor(t, "sync", "s3://"+bucket, "s3://"+copyBucket)

	t.Run("they match", func(t *testing.T) {
		for _, args := range [][]string{
			{src, "s3://" + bucket},
			{"s3://" + bucket, src},
			{"--checksum", "s3://" + bucket, "s3://" + copyBucket},
			{"--checksum", src, "s3://" + bucket},
		} {
			res := s3kor(t, append([]string{"--output", "json", "compare"}, args...)...)
			if len(writes(res.reqs)) != 0 {
				t.Errorf("compare %q wrote %v", args, writes(res.reqs))
			}
			recs, summary := jsonLines(t, res.stdout)
			if len(recs) != 0 || *summary.Same != int64(len(fixture)) {
				t.Errorf("compare %q: records %+v, summary %+v; want none, all %d the same", args, recs, summary,
					len(fixture))
			}
		}
	})

	// A same-sized edit: only --checksum finds it.
	if err := os.WriteFile(filepath.Join(src, "a.txt"), []byte("ALPHA\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("a same-sized edit", func(t *testing.T) {
		s3kor(t, "compare", src, "s3://"+bucket) // exit 0: the sizes match
		res := runS3kor(t, nil, "--output", "json", "compare", "--checksum", src, "s3://"+bucket)
		noFallBack(t, res)
		if res.code != exitFailed {
			t.Fatalf("--checksum: exit %d, want 1\nstderr: %s", res.code, res.stderr)
		}
		recs, _ := jsonLines(t, res.stdout)
		if len(recs) != 1 || recs[0].Op != "differs" || filepath.Base(recs[0].Src) != "a.txt" {
			t.Errorf("--checksum: records %+v, want a.txt differing", recs)
		}
	})

	// Each kind of difference: a file of another size, a file only the folder has, and an object only the bucket
	// has.
	if err := os.WriteFile(filepath.Join(src, "a.txt"), []byte("a longer body\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "new.txt"), []byte("new\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	putObject(t, bucket, "extra.txt", []byte("extra\n"))
	t.Run("they differ", func(t *testing.T) {
		res := runS3kor(t, nil, "--output", "json", "compare", src, "s3://"+bucket)
		if res.code != exitFailed {
			t.Fatalf("exit %d, want 1\nstderr: %s", res.code, res.stderr)
		}
		recs, summary := jsonLines(t, res.stdout)
		var got []string
		for _, r := range recs {
			name := r.Src // a pair's source, or the one side's
			if name == "" {
				name = r.Dst
			}
			got = append(got, r.Op+" "+filepath.Base(name))
		}
		slices.Sort(got)
		want := []string{"differs a.txt", "only_dest extra.txt", "only_source new.txt"}
		if !slices.Equal(got, want) {
			t.Errorf("records %q, want %q", got, want)
		}
		if *summary.Differs != 1 || *summary.OnlySource != 1 || *summary.OnlyDest != 1 ||
			*summary.Same != int64(len(fixture)-1) {
			t.Errorf("summary %+v", summary)
		}
	})
	t.Run("-q prints nothing, exit 1", func(t *testing.T) {
		res := runS3kor(t, nil, "compare", "-q", src, "s3://"+bucket)
		if res.code != exitFailed || res.stdout != "" {
			t.Errorf("exit %d, stdout %q; want 1 and nothing", res.code, res.stdout)
		}
	})
}
