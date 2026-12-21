#!/usr/bin/env bash
# The listing benchmark (issue 199; CONTRIBUTING.md, "Listing benchmark"), as bench-listing.yml runs it: times s3kor
# listing each layout of the staging bucket's listing set, RUNS times, taking turns run by run:
#   ls on REF_BIN (ls always lists serially), du on REF_BIN, du on BASE_BIN (master's). du lists in parallel where
#   the build has the parallel listing (https://github.com/sethkor/s3kor/pull/194); before it, du lists serially too.
#   Then compare of the layout with itself on REF_BIN and on BASE_BIN: compare lists both sides as sync does, and
#   copies nothing, so it times sync's listing and comparison with nothing to copy (sync joins the two listings where
#   the build has the merge-join, https://github.com/sethkor/s3kor/issues/211; before it, it holds the destination's).
# Writes the medians as a Markdown table to stdout, and fails if any layout's du or compare on REF_BIN is slower than
# on BASE_BIN by more than 10% and more than half a second, or if any listing gives the wrong number of keys.
#
#   tools/benchlisting.sh BUCKET REF_BIN BASE_BIN [RUNS]
#
# Needs credentials that may read BUCKET, and go (for the layouts: go run ./tools/stagingset layouts), from the repo's
# root. Linux only (GNU date's %N), as on GitHub's runners.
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
	compare) got=$(sed -n 's/^Compared .*: \([0-9]*\) the same.*/\1/p' "$work/out") ;; # every key the same as itself
	esac
	if [ "$((got))" -ne "$want" ]; then
		echo "::error::$name on $layout listed $got keys, want $want" >&2
		exit 1
	fi
}

for run in $(seq "$runs"); do
	while IFS=$'\t' read -r layout keys _; do
		echo "run $run of $runs: $layout" >&2
		uri="s3://$bucket/$layout"
		timed ls-ref "$layout" "$keys" "$ref" ls "$uri"
		timed du-ref "$layout" "$keys" "$ref" du "$uri"
		timed du-base "$layout" "$keys" "$base" du "$uri"
		timed cmp-ref "$layout" "$keys" "$ref" compare "$uri" "$uri"
		timed cmp-base "$layout" "$keys" "$base" compare "$uri" "$uri"
	done <"$work/layouts"
done

median() { sort -n "$1" | awk '{v[NR] = $1} END {m = (NR % 2) ? v[(NR + 1) / 2] : (v[NR / 2] + v[NR / 2 + 1]) / 2; printf "%.2f", m}'; }

# versus REF BASE: the ratio of two medians, marked **slower** past the limit (the loop below fails the run on it:
# versus runs in a subshell, so it can't set failed itself).
versus() {
	local ratio
	ratio=$(awk -v r="$1" -v b="$2" 'BEGIN {printf "%.2f", r / b}')
	if awk -v r="$1" -v b="$2" -v l="$limit" -v f="$floor" 'BEGIN {exit !(r / b > l && r - b > f)}'; then
		ratio+=" **slower**"
	fi
	echo "$ratio"
}

failed=0

echo "| Layout | Keys | ls, ref | du, ref | du, base | du ref / base | compare, ref | compare, base | compare ref / base | Expected |"
echo "|---|---|---|---|---|---|---|---|---|---|"
while IFS=$'\t' read -r layout keys expect; do
	f=${layout//\//_}
	lsr=$(median "$work/ls-ref.$f") dur=$(median "$work/du-ref.$f") dub=$(median "$work/du-base.$f")
	cmr=$(median "$work/cmp-ref.$f") cmb=$(median "$work/cmp-base.$f")
	du=$(versus "$dur" "$dub")
	cmp=$(versus "$cmr" "$cmb")
	case "$du$cmp" in *slower*) failed=1 ;; esac
	# shellcheck disable=SC2016 # the backticks are Markdown
	printf '| `%s` | %d | %s s | %s s | %s s | %s | %s s | %s s | %s | %s |\n' "$layout" "$keys" "$lsr" "$dur" "$dub" \
		"$du" "$cmr" "$cmb" "$cmp" "$expect"
done <"$work/layouts"
echo
echo "Medians of $runs runs each, the five taking turns run by run. compare compares each layout with itself."
if [ "$failed" -ne 0 ]; then
	echo "::error::du or compare on the ref is more than 10% (and 0.5 s) slower than on the base on a layout (the table)" >&2
	exit 1
fi
