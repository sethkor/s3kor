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
# Then lists each layout once more with du --debug and compare --debug on REF_BIN, untimed, and writes a second table
# from their trace ("list request" lines, logged by a build with the trace: listtrace.go): requests by kind with
# their median latency, new connections, and when the first started and the last ended. A layout with a Faster bound
# (internal/stagingset/listing.go) also fails the run if REF_BIN traces its listing and its du or compare takes more
# than that fraction of its own ls's time (ls lists serially in every build), or leaves no trace of that layout.
# A layout with an Above is timed a second time by its prefix without the /, where the bound is du's alone; compare
# maps such a source's keys, their whole path kept, under the destination, so there it compares with the bucket.
#
# With S3KOR_BENCH_BASELINE=1 the ref is the old code, timed against a base that has the change being measured: a ref
# that is slower, or over a Faster bound, is still marked in the table but doesn't fail the run. A wrong key count and
# a missing trace still do.
#
#   tools/benchlisting.sh BUCKET REF_BIN BASE_BIN [RUNS [JSON]]
#
# JSON, a file to write, gets the first table's medians: {schema, runs, baseline, layouts: [{layout, keys, faster (0:
# no bound), ls_ref, du_ref, du_base, du_marks, compare_ref, compare_base, compare_marks}]}, times in seconds, marks
# the table's ("slower", "not faster", "no trace").
#
# Needs credentials that may read BUCKET, go (for the layouts: go run ./tools/stagingset layouts) and jq, from the
# repo's root. Linux only (GNU date's %N), as on GitHub's runners.
set -euo pipefail

if [ $# -lt 3 ] || [ $# -gt 5 ]; then
	echo "usage: $0 BUCKET REF_BIN BASE_BIN [RUNS [JSON]]" >&2
	exit 2
fi
bucket=$1 ref=$2 base=$3 runs=${4:-3} json=${5:-}
baseline=false
[ "${S3KOR_BENCH_BASELINE:-}" != 1 ] || baseline=true
# Over both, du on REF_BIN counts as slower than on BASE_BIN: 10%, as a ratio of the medians, and half a second, so
# runner and network jitter on the short layouts (a few seconds, the same serial listing on both) doesn't fail a run.
# On a layout listed in a few seconds, the floor lets through more than 10%; the table shows the ratio either way.
limit=1.10 floor=0.5

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
go run ./tools/stagingset layouts >"$work/layouts"

# itself LAYOUT: the destination that compare maps the layout's keys onto themselves in.
itself() {
	case $1 in
	*/) echo "s3://$bucket/$1" ;;
	*) echo "s3://$bucket" ;;
	esac
}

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
	while IFS=$'\t' read -r layout keys _ _; do
		echo "run $run of $runs: $layout" >&2
		uri="s3://$bucket/$layout" same=$(itself "$layout")
		timed ls-ref "$layout" "$keys" "$ref" ls "$uri"
		timed du-ref "$layout" "$keys" "$ref" du "$uri"
		timed du-base "$layout" "$keys" "$base" du "$uri"
		timed cmp-ref "$layout" "$keys" "$ref" compare "$uri" "$same"
		timed cmp-base "$layout" "$keys" "$base" compare "$uri" "$same"
	done <"$work/layouts"
done

# The trace: one more du --debug and compare --debug on REF_BIN per layout, untimed. A build without the trace logs no
# "list request". A trace run that fails is noted, not the end of the run: the timings above still get their table.
traced=0 # REF_BIN traced some layout: it has the trace, so a Faster layout without one fails rather than passes
trace_failed=0
while IFS=$'\t' read -r layout _ _ _; do
	f=${layout//\//_}
	uri="s3://$bucket/$layout"
	for cmd in du compare; do
		echo "trace: $cmd $layout" >&2
		args=("$uri")
		[ "$cmd" = compare ] && args+=("$(itself "$layout")")
		if ! "$ref" --debug "$cmd" "${args[@]}" >/dev/null 2>"$work/trace.$cmd.$f" </dev/null; then
			echo "::warning::$cmd --debug on $layout failed: no trace for it" >&2
			trace_failed=1
		fi
		sed -n 's/^.*\tlist request\t//p' "$work/trace.$cmd.$f" >"$work/requests.$cmd.$f"
		if [ -s "$work/requests.$cmd.$f" ]; then
			traced=1
		fi
	done
done <"$work/layouts"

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

# beyond TIME LS BOUND REQUESTS: " **not faster**" if TIME is over BOUND of LS, and " **no trace**" if REQUESTS is empty: either or both.
beyond() {
	if awk -v t="$1" -v s="$2" -v m="$3" 'BEGIN {exit !(s > 0 && t / s > m)}'; then
		printf ' **not faster**'
	fi
	if [ ! -s "$4" ]; then
		printf ' **no trace**'
	fi
}

failed=0 not_faster=0 no_trace=0

echo "| Layout | Keys | ls, ref | du, ref | du, base | du ref / base | compare, ref | compare, base | compare ref / base | Expected |"
echo "|---|---|---|---|---|---|---|---|---|---|"
while IFS=$'\t' read -r layout keys faster held expect; do
	f=${layout//\//_}
	lsr=$(median "$work/ls-ref.$f") dur=$(median "$work/du-ref.$f") dub=$(median "$work/du-base.$f")
	cmr=$(median "$work/cmp-ref.$f") cmb=$(median "$work/cmp-base.$f")
	du=$(versus "$dur" "$dub")
	cmp=$(versus "$cmr" "$cmb")
	case "$du$cmp" in *slower*) failed=1 ;; esac
	# The Faster bound holds once REF_BIN traces its listing. It fails open only if no layout at all is traced (a
	# build without the trace, or the log line renamed): the second table then says "no trace" on every row.
	if [ "$faster" != 0 ]; then
		expect="$expect ($held at most $faster of ls)"
		if [ "$traced" -eq 1 ]; then
			du+=$(beyond "$dur" "$lsr" "$faster" "$work/requests.du.$f")
			[ "$held" = du ] || cmp+=$(beyond "$cmr" "$lsr" "$faster" "$work/requests.compare.$f")
			case "$du$cmp" in *"not faster"*) not_faster=1 ;; esac
			case "$du$cmp" in *"no trace"*) no_trace=1 ;; esac
		fi
	fi
	# shellcheck disable=SC2016 # the backticks are Markdown
	printf '| `%s` | %d | %s s | %s s | %s s | %s | %s s | %s s | %s | %s |\n' "$layout" "$keys" "$lsr" "$dur" "$dub" \
		"$du" "$cmr" "$cmb" "$cmp" "$expect"
	jq -cn --arg layout "$layout" --argjson keys "$keys" --argjson faster "$faster" --argjson lsr "$lsr" \
		--argjson dur "$dur" --argjson dub "$dub" --arg du "$du" --argjson cmr "$cmr" --argjson cmb "$cmb" \
		--arg cmp "$cmp" 'def marks: [scan("\\*\\*([^*]+)\\*\\*") | .[0]];
			{layout: $layout, keys: $keys, faster: $faster, ls_ref: $lsr, du_ref: $dur, du_base: $dub,
			du_marks: ($du | marks), compare_ref: $cmr, compare_base: $cmb, compare_marks: ($cmp | marks)}' \
		>>"$work/medians"
done <"$work/layouts"
if [ -n "$json" ]; then
	jq -s --argjson runs "$runs" --argjson baseline "$baseline" \
		'{schema: 1, runs: $runs, baseline: $baseline, layouts: .}' "$work/medians" >"$json"
fi
echo
echo "Medians of $runs runs each, the five taking turns run by run. compare compares each layout with itself."
if [ "$baseline" = true ]; then
	echo
	echo "A baseline run: the ref is the old code, the base has the change being measured. A ref marked slower or not"
	echo "faster doesn't fail it."
fi
echo
echo "Where the ref's time goes: one more du --debug and compare --debug on it, untimed (compare lists the layout twice,"
echo "once a side). Requests by kind, each count × median latency: the first page; the delimited listings of a level;"
echo "folders (with a level gone down into, its first page and serial pages); listings from start-after (the serial"
echo "listing's jumps, a join's tail); serial pages after the first. New: the requests on a new connection, and their"
echo "median TLS handshake. Start and end: the first request's start and the last one's end, since the process started."
echo "compare's one-key probes (whether a side's keys sort as the destination's, and whether a folder may be listed) count"
echo "as first pages and delimited listings."
echo
echo "| Layout | Command | Requests | New | First | Delimited | Folders | Start-after | Serial | Start | End |"
echo "|---|---|---|---|---|---|---|---|---|---|---|"
while IFS=$'\t' read -r layout _ _ _; do
	f=${layout//\//_}
	for cmd in du compare; do
		r="$work/requests.$cmd.$f"
		if [ ! -s "$r" ]; then
			# shellcheck disable=SC2016 # the backticks are Markdown
			printf '| `%s` | %s | no trace |||||||||\n' "$layout" "$cmd"
			continue
		fi
		# shellcheck disable=SC2016 # the backticks are Markdown; $p and the rest are jq's
		jq -rs --arg p "$layout" --arg c "$cmd" '
			def kind: if (.delimiter // "") != "" then "delimited" elif (.start_after // "") != "" then "after"
				elif .prefix != $p then "folder" elif .continued == true then "serial" else "first" end;
			def median: if length % 2 == 1 then .[(length - 1) / 2] else (.[length / 2 - 1] + .[length / 2]) / 2 end;
			def cell($k): [.[] | select(kind == $k) | .ms // 0] | sort |
				if length == 0 then "-" else "\(length) × \(median) ms" end;
			([.[] | select(.reused == false)]) as $new |
			"| `\($p)` | \($c) | \(length) | " +
				(if ($new | length) == 0 then "0" else "\($new | length), TLS \([$new[] | .tls_ms // 0] | sort | median) ms" end) +
				" | \(cell("first")) | \(cell("delimited")) | \(cell("folder")) | \(cell("after")) | \(cell("serial")) | " +
				"\(map(.at_ms // 0) | min) ms | \(map((.at_ms // 0) + (.ms // 0)) | max) ms |"' "$r" ||
			printf '| `%s` | %s | trace unreadable (jq failed) |||||||||\n' "$layout" "$cmd"
	done
done <"$work/layouts"
if [ "$trace_failed" -ne 0 ]; then
	echo
	echo "A --debug trace run failed (the job's warnings): its row shows what it logged before failing, if anything."
fi
# In a baseline run the ref's speed is only noted; anything else still fails it.
level=error
[ "$baseline" = false ] || level=notice
if [ "$failed" -ne 0 ]; then
	echo "::$level::du or compare on the ref is over 10% (and 0.5 s) slower than on the base (the table)" >&2
fi
if [ "$not_faster" -ne 0 ]; then
	echo "::$level::du or compare on the ref takes more than a layout's Faster bound of its ls's time (the table)" >&2
fi
if [ "$no_trace" -ne 0 ]; then
	echo "::error::du or compare on the ref left no trace of a layout with a Faster bound (the table)" >&2
	exit 1
fi
if [ "$baseline" = false ] && { [ "$failed" -ne 0 ] || [ "$not_faster" -ne 0 ]; }; then
	exit 1
fi
