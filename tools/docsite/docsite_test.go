package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The repository's own docs make a site: every page is in docs/SUMMARY.md, and every relative link names a file.
func TestBuildRepository(t *testing.T) {
	out := t.TempDir()
	if err := build("../..", out, "v1.2.3"); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"SUMMARY.md", "index.md", "commands/index.md", "commands/cp.md", "output-demo.gif"} {
		if _, err := os.Stat(filepath.Join(out, filepath.FromSlash(f))); err != nil {
			t.Error(err)
		}
	}
	if _, err := os.Stat(filepath.Join(out, "output-demo.tape")); err == nil {
		t.Error("output-demo.tape is on the site, and no page links to it")
	}
}

func TestRewrite(t *testing.T) {
	src := t.TempDir()
	for _, f := range []string{"README.md", "SECURITY.md", "docs/a.md", "docs/commands/README.md", "docs/commands/cp.md"} {
		p := filepath.Join(src, filepath.FromSlash(f))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ page, text, want string }{
		{"README.md", "[a](docs/a.md#b---c)", "[a](a.md#b---c)"},
		{"README.md", "[c](docs/commands/README.md)", "[c](commands/index.md)"},
		{"README.md", "[s](SECURITY.md)", "[s](https://github.com/sethkor/s3kor/blob/v1.2.3/SECURITY.md)"},
		{"docs/commands/cp.md", "[r](../../README.md#sync) [a](../a.md)", "[r](../index.md#sync) [a](../a.md)"},
		{"docs/commands/cp.md", "[here](#x) [web](https://e.example/a.md)", "[here](#x) [web](https://e.example/a.md)"},
		{"docs/a.md", "```\n[a](none.md)\n```\n[c](commands/cp.md)", "```\n[a](none.md)\n```\n[c](commands/cp.md)"},
	} {
		got, err := rewrite(c.text, c.page, src, "v1.2.3", func(string) {})
		if err != nil || got != c.want {
			t.Errorf("%s: %q gave %q, %v; want %q", c.page, c.text, got, err, c.want)
		}
	}
	for _, text := range []string{
		"[x](none.md)", "[x]: commands/cp.md", `[x](commands/cp.md "title")`, "[x](<commands/cp.md>)",
		`<img alt="x" src="a.gif">`,
	} {
		if got, err := rewrite(text, "docs/a.md", src, "v1.2.3", func(string) {}); err == nil {
			t.Errorf("%q gave %q, want an error", text, got)
		}
	}
}

// A page that docs/SUMMARY.md leaves out would silently not be on the site, and one in docs/bench would be lost under
// the trend page.
func TestBuildRefuses(t *testing.T) {
	src := t.TempDir()
	if err := os.MkdirAll(filepath.Join(src, "docs", "bench"), 0o755); err != nil {
		t.Fatal(err)
	}
	for f, text := range map[string]string{
		"README.md": "", "docs/SUMMARY.md": "[s3kor](../README.md)", "docs/a.md": "",
	} {
		if err := os.WriteFile(filepath.Join(src, filepath.FromSlash(f)), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := build(src, t.TempDir(), "v1.2.3"); err == nil || !strings.Contains(err.Error(), "docs/a.md") {
		t.Errorf("got %v, want an error naming docs/a.md", err)
	}
	if err := os.WriteFile(filepath.Join(src, "docs", "bench", "b.md"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := build(src, t.TempDir(), "v1.2.3"); err == nil || !strings.Contains(err.Error(), "docs/bench/b.md") {
		t.Errorf("got %v, want an error naming docs/bench/b.md", err)
	}
}
