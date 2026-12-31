// Command docsite makes the source of the documentation website from README.md and docs/, for mdBook (build.sh;
// CONTRIBUTING.md, "The website"). The pages stay the ones GitHub shows: only their links change.
//
//	docsite -src TREE -out DIR -ref TAG
//
// README.md becomes the front page, and docs/ moves up beside it, so a README.md is an index.md, which mdBook serves as
// its folder. A relative link to a file under docs/ is rewritten to where that file is on the site; one to any other
// file of the repository goes to that file on GitHub, at TAG. A file that isn't a page is on the site only if a page
// links to it.
//
// It knows one form of link, [text](target), and fails on the others that could be relative (unsupported), rather than
// leave one broken. It reads line by line, so a link written as an example must be in a fenced block: in inline code it
// counts as a link. It doesn't check a link's #heading.
package main

import (
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
)

const repoURL = "https://github.com/sethkor/s3kor"

func main() {
	src := flag.String("src", ".", "the repository's files, at the version to publish")
	out := flag.String("out", "", "the folder to write, mdBook's src")
	ref := flag.String("ref", "master", "that version's tag, for links to files that aren't on the site")
	flag.Parse()
	if *out == "" || flag.NArg() > 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := build(*src, *out, *ref); err != nil {
		fmt.Fprintln(os.Stderr, "docsite:", err)
		os.Exit(1)
	}
}

// build writes the site's source to out, from the repository's files in src.
func build(src, out, ref string) error {
	files := []string{"README.md"}
	err := fs.WalkDir(os.DirFS(src), "docs", func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			files = append(files, p)
		}
		return err
	})
	if err != nil {
		return err
	}
	listed := map[string]bool{"docs/SUMMARY.md": true}
	linked := map[string]bool{}
	for _, f := range files {
		if strings.HasPrefix(f, "docs/bench/") {
			return fmt.Errorf("%s: the site has the benchmark trend page at bench/", f)
		}
		if path.Ext(f) != ".md" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(src, filepath.FromSlash(f)))
		if err != nil {
			return err
		}
		text, err := rewrite(strings.ReplaceAll(string(b), "\r\n", "\n"), f, src, ref, func(file string) {
			linked[file] = true
			if f == "docs/SUMMARY.md" {
				listed[file] = true
			}
		})
		if err != nil {
			return err
		}
		if err := write(out, f, []byte(text)); err != nil {
			return err
		}
	}
	for _, f := range files {
		switch {
		case path.Ext(f) == ".md":
			if !listed[f] {
				return fmt.Errorf("%s isn't in docs/SUMMARY.md, so the site would leave it out", f)
			}
		case linked[f]:
			b, err := os.ReadFile(filepath.Join(src, filepath.FromSlash(f)))
			if err != nil {
				return err
			}
			if err := write(out, f, b); err != nil {
				return err
			}
		}
	}
	return nil
}

// write puts the repository's file f, as b, where the site's source has it.
func write(out, f string, b []byte) error {
	to := filepath.Join(out, filepath.FromSlash(sitePath(f)))
	if err := os.MkdirAll(filepath.Dir(to), 0o755); err != nil {
		return err
	}
	return os.WriteFile(to, b, 0o644)
}

// sitePath is where the repository's file f is in the site's source.
func sitePath(f string) string {
	f = strings.TrimPrefix(f, "docs/")
	if path.Base(f) == "README.md" {
		return path.Join(path.Dir(f), "index.md")
	}
	return f
}

var (
	link     = regexp.MustCompile(`\]\(([^)\s]+)\)`)
	absolute = regexp.MustCompile(`^[a-z][a-z0-9+.-]*:`)
	// A reference's definition, a link with a title or in angle brackets, and an HTML tag's relative address.
	unsupported = regexp.MustCompile(`^ {0,3}\[[^\]]+\]:\s|\]\((<|[^)\s]+\s)|<[a-z]+\s[^>]*(href|src)="[^"#:]+"`)
)

// rewrite gives page's text with its relative links as the site needs them, telling linked of each file it links to
// that is README.md or under docs/. A link to a file that isn't there is an error.
func rewrite(text, page, src, ref string, linked func(string)) (string, error) {
	var failed error
	lines := strings.Split(text, "\n")
	fenced := false
	for i, line := range lines {
		if t := strings.TrimSpace(line); strings.HasPrefix(t, "```") || strings.HasPrefix(t, "~~~") {
			fenced = !fenced
		}
		if fenced {
			continue
		}
		if m := unsupported.FindString(line); m != "" {
			return "", fmt.Errorf("%s:%d: %q: write a relative link as [text](target)", page, i+1, m)
		}
		lines[i] = link.ReplaceAllStringFunc(line, func(m string) string {
			target := m[2 : len(m)-1]
			if absolute.MatchString(target) || strings.HasPrefix(target, "#") {
				return m
			}
			file, anchor, _ := strings.Cut(target, "#")
			if anchor != "" {
				anchor = "#" + anchor
			}
			file = path.Join(path.Dir(page), file)
			if _, err := os.Stat(filepath.Join(src, filepath.FromSlash(file))); err != nil {
				failed = fmt.Errorf("%s links to %s: %w", page, target, err)
				return m
			}
			if file != "README.md" && !strings.HasPrefix(file, "docs/") {
				return "](" + repoURL + "/blob/" + ref + "/" + file + anchor + ")"
			}
			linked(file)
			rel, err := filepath.Rel(filepath.FromSlash(path.Dir(sitePath(page))), filepath.FromSlash(sitePath(file)))
			if err != nil {
				failed = err
				return m
			}
			return "](" + filepath.ToSlash(rel) + anchor + ")"
		})
	}
	return strings.Join(lines, "\n"), failed
}
