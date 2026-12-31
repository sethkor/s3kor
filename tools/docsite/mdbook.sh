#!/usr/bin/env bash
# mdbook.sh DIR: puts mdBook in DIR (as DIR/mdbook), for build.sh, on a Linux x86-64 runner: ci.yml and bench-trend.yml.
# This is the one place that pins it, by version and checksum. Dependabot doesn't update it: for a new version, take the
# checksum from the release's page (the digest beside the file).
set -euo pipefail

version=0.5.4
sha256=5222beabd3e37dc5be0d18ff99b79058469354db5c220153a1b92db5ba12be89

if [ $# -ne 1 ]; then
	echo "usage: $0 DIR" >&2
	exit 1
fi
mkdir -p "$1"
curl -sSfL --retry 3 --max-time 120 -o "$1/mdbook.tar.gz" \
	"https://github.com/rust-lang/mdBook/releases/download/v$version/mdbook-v$version-x86_64-unknown-linux-musl.tar.gz"
echo "$sha256  $1/mdbook.tar.gz" | sha256sum -c -
tar -xzf "$1/mdbook.tar.gz" -C "$1" mdbook
