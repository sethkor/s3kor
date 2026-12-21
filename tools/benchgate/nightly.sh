#!/usr/bin/env bash
# nightly.sh [RUNS]: each benchmark's spread over the last RUNS (default 30) successful nightly runs of
# integration-aws.yml on master, from their benchmarks artifacts (kept 90 days), for deciding when the gate can enforce
# (https://github.com/sethkor/s3kor/issues/204). Prints a Markdown table: each benchmark's nights, and the lowest,
# median and highest of its medians, and their spread (highest minus lowest); and, for the A/B runs, the highest
# ratio of its median to the base binary's. A gate.json ratio goes above the highest ratio of the clean runs, so noise
# alone never crosses the line.
#
# Needs gh, logged in with read access to the repository, and jq. Reads only; writes only a temporary folder.
set -euo pipefail

runs=${1:-30}
repo=${GITHUB_REPOSITORY:-sethkor/s3kor}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

gh run list --repo "$repo" --workflow integration-aws.yml --branch master --event schedule --status success \
	--limit "$runs" --json databaseId --jq '.[].databaseId' >"$work/ids"
while read -r id; do
	if GITHUB_REPOSITORY=$repo "$(dirname "$0")/fetch-artifact.sh" "$id" benchmarks "$work/$id" &&
		[ -s "$work/$id/run.jsonl" ]; then
		echo "run $id" >&2
	else
		echo "run $id: skipped" >&2
	fi
done <"$work/ids"

shopt -s nullglob
files=("$work"/*/run.jsonl)
if [ ${#files[@]} -eq 0 ]; then
	echo "no nightly run's benchmarks to read" >&2
	exit 1
fi
echo "${#files[@]} nightly runs"
echo
echo "| Benchmark | Nights | Lowest (s) | Median (s) | Highest (s) | Spread (s) | Highest ratio |"
echo "|---|---:|---:|---:|---:|---:|---:|"
cat "${files[@]}" | jq -rs '
	def r: . * 100 | round / 100;
	group_by(.op)[]
	| (map(.median_seconds) | sort) as $m
	| ($m | length) as $n
	| (if $n % 2 == 1 then $m[($n - 1) / 2] else ($m[$n / 2 - 1] + $m[$n / 2]) / 2 end) as $med
	| (map(select((.base_median_seconds // 0) > 0) | .median_seconds / .base_median_seconds) | max) as $ratio
	| "| `\(.[0].op)` | \($n) | \($m[0] | r) | \($med | r) | \($m[-1] | r) | \(($m[-1] - $m[0]) | r) | \(if $ratio then ($ratio | r) else "" end) |"'
