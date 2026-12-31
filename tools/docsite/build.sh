#!/usr/bin/env bash
# build.sh TAG OUT: the documentation website of the release TAG (any commit, to try it), in OUT, for bench-trend.yml
# (CONTRIBUTING.md, "The website"). OUT gets docs-version.txt too, with TAG in it.
#
# The pages are TAG's README.md and docs/, and the generator is this checkout's. A TAG from before docs/SUMMARY.md gets
# a front page that points to the docs on GitHub instead.
#
# Needs git with TAG fetched, go, and mdbook (or MDBOOK, its path). Writes only OUT, which must not exist yet (a build
# that fails leaves none), and a temporary folder.
set -euo pipefail

if [ $# -ne 2 ]; then
	echo "usage: $0 TAG OUT" >&2
	exit 1
fi
if [ -e "$2" ]; then
	echo "$0: $2 is already there: remove it, or name a new folder" >&2
	exit 1
fi
tag=$1
mkdir -p "$(dirname "$2")"
to=$(cd "$(dirname "$2")" && pwd)/$(basename "$2")
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
out=$work/out # moved to OUT once it's whole
mkdir "$out"
cd "$here/../.."

if git cat-file -e "$tag:docs/SUMMARY.md" 2>/dev/null; then
	mkdir "$work/tree" "$work/book"
	git archive "$tag" | tar -x -C "$work/tree"
	cp "$here/book.toml" "$work/book/"
	go run ./tools/docsite -src "$work/tree" -out "$work/book/src" -ref "$tag"
	"${MDBOOK:-mdbook}" build --dest-dir "$out" "$work/book"
else
	git rev-parse --verify --quiet "$tag^{commit}" >/dev/null || {
		echo "$0: no commit $tag here" >&2
		exit 1
	}
	cat >"$out/index.html" <<'HTML'
<!DOCTYPE html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>s3kor</title>
<h1>s3kor</h1>
<p><a href="https://github.com/sethkor/s3kor#readme">Documentation on GitHub</a>. It will be here from the next release.</p>
<p><a href="bench/">Benchmark trend</a></p>
</html>
HTML
fi
printf '%s\n' "$tag" >"$out/docs-version.txt"
mv "$out" "$to"
