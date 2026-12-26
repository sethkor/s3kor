//go:build awsintegration

package main

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestAWSMaxBandwidth: --max-bandwidth (https://github.com/sethkor/s3kor/issues/370) against real S3, which closes a
// connection that is idle for about 20 seconds. An object goes up in three parts at once, at most 128 KB/s each, the
// longest lasting about 48 seconds, then comes down in one request that lasts as long (in parts, its first would come
// alone, and each would be over sooner). Only the least time is checked, as a busy runner can take longer. A connection
// that S3 dropped, and s3kor tried again, shows in the log, as retries or as a longer time.
func TestAWSMaxBandwidth(t *testing.T) {
	needAWS(t)
	const rate = 256 << 10
	least := time.Duration(awsMultiple/rate)*time.Second - time.Second // a limiter lets a run start a little ahead
	p := testPrefix(t)
	body := make([]byte, awsMultiple)
	_, _ = rand.Read(body)
	dir := t.TempDir()
	file, down := filepath.Join(dir, "body.bin"), filepath.Join(dir, "down.bin")
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	uri := s3uri(awsMain, p+"body.bin")
	for _, c := range []struct{ name, threshold, source, dest string }{
		{"upload", "5MiB", file, uri},
		{"download", "16MiB", uri, down},
	} {
		start := time.Now()
		res := s3korAWS(t, "--debug", "cp", "--max-bandwidth", "256KB/s", "--multipart-threshold", c.threshold, c.source,
			c.dest) // fails the test unless it exits 0
		took := time.Since(start)
		t.Logf("%s: %v, %d retries logged", c.name, took, strings.Count(res.stderr, "\tretry\t")) // retrylog.go
		if took < least {
			t.Errorf("%s took %v, want at least %v", c.name, took, least)
		}
	}
	h := awsHeadObject(t, awsMain, p+"body.bin")
	if partSuffix(h.ETag) != "-3" {
		t.Errorf("ETag %s: want three parts", h.ETag)
	}
	checkFullChecksum(t, h) // the parts' checksums are sent after bodies the limit has paced
	if sum := objectSum(t, awsMain, p+"body.bin"); sum != bytesSum(body) {
		t.Errorf("uploaded SHA-256 %s, want %s", sum, bytesSum(body))
	}
	if sum := fileSum(t, down); sum != bytesSum(body) {
		t.Errorf("downloaded SHA-256 %s, want %s", sum, bytesSum(body))
	}
}
