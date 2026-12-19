#!/usr/bin/env bash
# The listing benchmark (issue 199; CONTRIBUTING.md, "Listing benchmark"), as bench-listing.yml runs it: times s3kor
# listing each layout of the staging bucket's listing set, RUNS times, taking turns run by run:
#   ls on REF_BIN (ls always lists serially), du on REF_BIN, du on BASE_BIN (master's). du lists in parallel where
#   the build has the parallel listing (https://github.com/sethkor/s3kor/pull/194); before it, du lists serially too.
# Writes the medians as a Markdown table to stdout, and fails if any layout's du on REF_BIN is slower than on BASE_BIN
# by more than 10% and more than half a second, or if any listing gives the wrong number of keys. Then lists each
# layout once more with du --debug on REF_BIN, untimed, and writes a second table from its trace ("list request"
# lines, a build with the parallel listing): its requests by kind, with their median latency, and when the last one
# ended. A layout with a Faster bound (internal/stagingset/listing.go) also fails the run if REF_BIN traces its
# listing and its du takes more than that fraction of BASE_BIN's time.
#
#   tools/benchlisting.sh BUCKET REF_BIN BASE_BIN [RUNS]
#
# Needs credentials that may read BUCKET, go (for the layouts: go run ./tools/stagingset layouts) and jq, from the
# repo's root. Linux only (GNU date's %N), as on GitHub's runners.
set -euo pipefail

if [ $# -lt 3 ] || [ $# -gt 4 ]; then
	echo "usage: $0 BUCKET REF_BIN BASE_BIN [RUNS]" >&2
	exit 2
fi
bucket=$1 ref=$2 base=$3 runs=${4:-3}
# Over both, du on REF_BIN counts as slower than on BASE_BIN: 10%, as a ratio of the medians, and half a second, so
# runner and network jitter on the short layouts (a few seconds, the same serial listing on both) doesn't fail a run.
# On a layout listed in a few seconds, the floor lets through more than 10%; the table shows the ratio either way.
limit=1.10 floor=0.5

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
go run ./tools/stagingset layouts >"$work/layouts"

# timed NAME LAYOUT WANT CMD...: runs CMD, appends its seconds to $work/NAME.LAYOUT, and checks it listed WANT keys.
timed() {
	local name=$1 layout=$2 want=$3
	shift 3
	local start end got
	start=$(date +%s.%N)
	"$@" >"$work/out" </dev/null # not the layouts the loop reads
	end=$(date +%s.%N)
	awk -v s="$start" -v e="$end" 'BEGIN {printf "%.3f\n", e - s}' >>"$work/$name.${layout//\//_}"
	case $2 in
	ls) got=$(wc -l <"$work/out") ;;
	du) got=$(sed -n 's/^Total Objects: //p' "$work/out") ;;
	esac
	if [ "$((got))" -ne "$want" ]; then
		echo "::error::$name on $layout listed $got keys, want $want" >&2
		exit 1
	fi
}

for run in $(seq "$runs"); do
	while IFS=$'\t' read -r layout keys _ _; do
		echo "run $run of $runs: $layout" >&2
		uri="s3://$bucket/$layout"
		timed ls-ref "$layout" "$keys" "$ref" ls "$uri"
		timed du-ref "$layout" "$keys" "$ref" du "$uri"
		timed du-base "$layout" "$keys" "$base" du "$uri"
	done <"$work/layouts"
done

# The trace: one more du --debug on REF_BIN per layout, untimed. A build without the trace logs no "list request".
while IFS=$'\t' read -r layout _ _ _; do
	echo "trace: $layout" >&2
	"$ref" --debug du "s3://$bucket/$layout" >/dev/null 2>"$work/trace.${layout//\//_}" </dev/null
	sed -n 's/^.*\tlist request\t//p' "$work/trace.${layout//\//_}" >"$work/requests.${layout//\//_}"
done <"$work/layouts"

median() { sort -n "$1" | awk '{v[NR] = $1} END {m = (NR % 2) ? v[(NR + 1) / 2] : (v[NR / 2] + v[NR / 2 + 1]) / 2; printf "%.2f", m}'; }

failed=0
echo "| Layout | Keys | ls, ref | du, ref | du, base | du ref / base | Expected |"
echo "|---|---|---|---|---|---|---|"
while IFS=$'\t' read -r layout keys faster expect; do
	f=${layout//\//_}
	lsr=$(median "$work/ls-ref.$f") dur=$(median "$work/du-ref.$f") dub=$(median "$work/du-base.$f")
	ratio=$(awk -v r="$dur" -v b="$dub" 'BEGIN {printf "%.2f", r / b}')
	mark=""
	if awk -v r="$dur" -v b="$dub" -v l="$limit" -v f="$floor" 'BEGIN {exit !(r / b > l && r - b > f)}'; then
		mark=" **slower**"
		failed=1
	fi
	if [ "$faster" != 0 ]; then
		expect="$expect (at most $faster)"
		if [ -s "$work/requests.$f" ] && awk -v r="$dur" -v b="$dub" -v m="$faster" 'BEGIN {exit !(r / b > m)}'; then
			mark="$mark **not faster**"
			failed=1
		fi
	fi
	# shellcheck disable=SC2016 # the backticks are Markdown
	printf '| `%s` | %d | %s s | %s s | %s s | %s%s | %s |\n' "$layout" "$keys" "$lsr" "$dur" "$dub" "$ratio" "$mark" "$expect"
done <"$work/layouts"
echo
echo "Medians of $runs runs each, the three taking turns run by run."
echo
echo "Where the ref's time goes: one more du --debug on it, untimed. Requests by kind, each count × median latency:"
echo "the first page; the delimited listings of a level; folders (with the first page of a level gone down into);"
echo "the rest of a level listed from start-after; serial pages after the first."
echo
echo "| Layout | Requests | First | Delimited | Folders | Rest | Serial | Last ends at |"
echo "|---|---|---|---|---|---|---|---|"
while IFS=$'\t' read -r layout _ _ _; do
	f=${layout//\//_}
	if [ ! -s "$work/requests.$f" ]; then
		# shellcheck disable=SC2016 # the backticks are Markdown
		printf '| `%s` | no trace: a build without the listing trace |||||||\n' "$layout"
		continue
	fi
	# shellcheck disable=SC2016 # the backticks are Markdown; $p and the rest are jq's
	jq -rs --arg p "$layout" '
		def kind: if .delimiter != "" then "delimited" elif .start_after != "" then "rest"
			elif .prefix != $p then "folder" elif .continued then "serial" else "first" end;
		def cell($k): [.[] | select(kind == $k) | .ms] | sort |
			if length == 0 then "-" else "\(length) × \(.[(length - 1) / 2 | floor]) ms" end;
		"| `\($p)` | \(length) | \(cell("first")) | \(cell("delimited")) | \(cell("folder")) | \(cell("rest")) | " +
			"\(cell("serial")) | \(map(.at_ms + .ms) | max) ms |"' "$work/requests.$f"
done <"$work/layouts"
if [ "$failed" -ne 0 ]; then
	echo "::error::du on the ref is more than 10% (and 0.5 s) slower than on the base on a layout (the table)" >&2
	exit 1
fi
