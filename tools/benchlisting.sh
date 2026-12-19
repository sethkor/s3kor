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
# listing and its du takes more than that fraction of its own ls's time (ls lists serially in every build, so the
# bound means the same before and after master has the parallel listing), or leaves no trace of that layout.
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

# The trace: one more du --debug on REF_BIN per layout, untimed. A build without the trace (before PR 194) logs no
# "list request". A trace run that fails is noted, not the end of the run: the timings above still get their table.
traced=0 # REF_BIN traced some layout: it has the trace, so a Faster layout without one fails rather than passes
trace_failed=0
while IFS=$'\t' read -r layout _ _ _; do
	f=${layout//\//_}
	echo "trace: $layout" >&2
	if ! "$ref" --debug du "s3://$bucket/$layout" >/dev/null 2>"$work/trace.$f" </dev/null; then
		echo "::warning::du --debug on $layout failed: no trace for it" >&2
		trace_failed=1
	fi
	sed -n 's/^.*\tlist request\t//p' "$work/trace.$f" >"$work/requests.$f"
	if [ -s "$work/requests.$f" ]; then
		traced=1
	fi
done <"$work/layouts"

median() { sort -n "$1" | awk '{v[NR] = $1} END {m = (NR % 2) ? v[(NR + 1) / 2] : (v[NR / 2] + v[NR / 2 + 1]) / 2; printf "%.2f", m}'; }

slower=0 not_faster=0
echo "| Layout | Keys | ls, ref | du, ref | du, base | du ref / base | Expected |"
echo "|---|---|---|---|---|---|---|"
while IFS=$'\t' read -r layout keys faster expect; do
	f=${layout//\//_}
	lsr=$(median "$work/ls-ref.$f") dur=$(median "$work/du-ref.$f") dub=$(median "$work/du-base.$f")
	ratio=$(awk -v r="$dur" -v b="$dub" 'BEGIN {printf "%.2f", r / b}')
	mark=""
	if awk -v r="$dur" -v b="$dub" -v l="$limit" -v f="$floor" 'BEGIN {exit !(r / b > l && r - b > f)}'; then
		mark=" **slower**"
		slower=1
	fi
	# The Faster bound holds once REF_BIN traces its listing, which a build with the parallel listing does. It fails
	# open only if no layout at all is traced (a build without the trace, or the log line renamed): the second table
	# then says "no trace" on every row.
	if [ "$faster" != 0 ]; then
		expect="$expect (du at most $faster of ls)"
		if [ "$traced" -eq 1 ] && awk -v r="$dur" -v s="$lsr" -v m="$faster" 'BEGIN {exit !(r / s > m)}'; then
			mark="$mark **not faster**"
			not_faster=1
		elif [ "$traced" -eq 1 ] && [ ! -s "$work/requests.$f" ]; then
			mark="$mark **no trace**"
			not_faster=1
		fi
	fi
	# shellcheck disable=SC2016 # the backticks are Markdown
	printf '| `%s` | %d | %s s | %s s | %s s | %s%s | %s |\n' "$layout" "$keys" "$lsr" "$dur" "$dub" "$ratio" "$mark" "$expect"
done <"$work/layouts"
echo
echo "Medians of $runs runs each, the three taking turns run by run."
echo
echo "Where the ref's time goes: one more du --debug on it, untimed. Requests by kind, each count × median latency:"
echo "the first page; the delimited listings of a level; folders (with a level gone down into, its first page and"
echo "serial pages); the rest of a level listed from start-after; serial pages after the first."
echo
echo "| Layout | Requests | First | Delimited | Folders | Rest | Serial | Last ends at |"
echo "|---|---|---|---|---|---|---|---|"
while IFS=$'\t' read -r layout _ _ _; do
	f=${layout//\//_}
	if [ ! -s "$work/requests.$f" ]; then
		# shellcheck disable=SC2016 # the backticks are Markdown
		printf '| `%s` | no trace |||||||\n' "$layout"
		continue
	fi
	# shellcheck disable=SC2016 # the backticks are Markdown; $p and the rest are jq's
	jq -rs --arg p "$layout" '
		def kind: if (.delimiter // "") != "" then "delimited" elif (.start_after // "") != "" then "rest"
			elif .prefix != $p then "folder" elif .continued == true then "serial" else "first" end;
		def median: if length % 2 == 1 then .[(length - 1) / 2] else (.[length / 2 - 1] + .[length / 2]) / 2 end;
		def cell($k): [.[] | select(kind == $k) | .ms // 0] | sort |
			if length == 0 then "-" else "\(length) × \(median) ms" end;
		"| `\($p)` | \(length) | \(cell("first")) | \(cell("delimited")) | \(cell("folder")) | \(cell("rest")) | " +
			"\(cell("serial")) | \(map((.at_ms // 0) + (.ms // 0)) | max) ms |"' "$work/requests.$f" ||
		printf '| `%s` | trace unreadable (jq failed) |||||||\n' "$layout"
done <"$work/layouts"
if [ "$trace_failed" -ne 0 ]; then
	echo
	echo "A du --debug trace run failed (the job's warnings): its row shows what it logged before failing, if anything."
fi
if [ "$slower" -ne 0 ]; then
	echo "::error::du on the ref is more than 10% (and 0.5 s) slower than on the base on a layout (the table)" >&2
fi
if [ "$not_faster" -ne 0 ]; then
	echo "::error::du on the ref takes more than a layout's Faster bound of its ls's time, or left no trace (the table)" >&2
fi
if [ "$slower" -ne 0 ] || [ "$not_faster" -ne 0 ]; then
	exit 1
fi
