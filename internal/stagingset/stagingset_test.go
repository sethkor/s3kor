package stagingset

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

// The committed manifest must be what the generator makes: a change to a key, a size or the content would otherwise
// leave the tests checking copies against a staging bucket seeded with something else. Such a change means reseeding
// the bucket (CONTRIBUTING.md) and committing the new manifest (go run ./tools/stagingset manifest).
func TestManifestMatchesGenerator(t *testing.T) {
	want, err := Manifest()
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err = WriteManifest(&b, want); err != nil {
		t.Fatal(err)
	}
	// A Windows checkout may give the committed file CRLF line endings (no .gitattributes), as help_test.go allows for.
	if b.String() != strings.ReplaceAll(string(manifestJSON), "\r\n", "\n") {
		t.Errorf("manifest.json is out of date: run go run ./tools/stagingset manifest > internal/stagingset/manifest.json, and reseed the staging bucket (CONTRIBUTING.md)\nwant:\n%s", b.String())
	}
}

func TestContentIsDeterministic(t *testing.T) {
	for _, o := range Objects() {
		if o.Size > 16<<20 {
			continue // a big object: Manifest hashes it
		}
		a, err := io.ReadAll(Content(o))
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(Content(o))
		if int64(len(a)) != o.Size || !bytes.Equal(a, b) {
			t.Errorf("%s: %d bytes, want %d, the same each time", o.Key, len(a), o.Size)
		}
	}
}

func TestSetShape(t *testing.T) {
	seen := map[string]bool{}
	for _, o := range Golden() {
		if seen[o.Key] {
			t.Errorf("%s: twice", o.Key)
		}
		seen[o.Key] = true
		if o.StorageClass != "STANDARD" {
			t.Errorf("%s: %s under %s, which the reset copies", o.Key, o.StorageClass, GoldenPrefix)
		}
	}
	for _, k := range []string{BigKey, BenchBigKey, ArchiveKey} {
		if strings.HasPrefix(k, GoldenPrefix) {
			t.Errorf("%s is under %s, which the reset copies", k, GoldenPrefix)
		}
		if _, ok := Lookup(k); !ok {
			t.Errorf("%s isn't in the set", k)
		}
	}
	for _, k := range []string{BigKey, BenchBigKey} {
		if big, _ := Lookup(k); big.Size <= 5<<30 || !Composed(big) {
			t.Errorf("%s: %d bytes, composed %t; want over 5 GiB (CopyObject's limit), composed", k, big.Size, Composed(big))
		}
	}
}
