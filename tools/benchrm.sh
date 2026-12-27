#!/usr/bin/env bash
# The rm benchmark (issue 183; CONTRIBUTING.md, "rm benchmark"): times `aws s3 rm --recursive` against `s3kor rm -r`
# at each of two -c, on identical copies of one set of objects. Run by hand only: no workflow runs it, as each run
# pays for its copies (a delete uses one up).
#
#   benchrm.sh copy SOURCE BUCKET S3KOR [RUNS]   copies SOURCE (s3://bucket/prefix/) to BUCKET's copy1/, copy2/ and so on,
#                                                3 x RUNS of them, and compares each with SOURCE
#   benchrm.sh time BUCKET S3KOR KEYS [RUNS]     times the deletes, each of one copy of KEYS objects, and writes the
#                                                times, then a Markdown table of the medians
#
# RUNS is 3 unless given, and must be the same for both; an odd number, for the median. BUCKET is one kept for this,
# unversioned (so that a delete is a delete, not a delete marker), and holds nothing else. It is the only bucket written
# to or deleted from, and SOURCE can't be in it; both refuse one that has had versioning on, and copy one that isn't
# empty. The tools take turns, each going first in turn, S3KOR_BENCH_PAUSE seconds apart (30 unless set) so one delete's
# throttling fades before the next. Before each delete the copy must hold KEYS objects, and after it none: anything else
# stops the run, leaving the copies not yet deleted. S3KOR_BENCH_C, "3 30" unless set, is the two -c values: over
# 1,000 x the lower one in KEYS, or both have every batch in flight at once and time the same.
#
# Needs the aws CLI, and credentials and a region from the environment (AWS_PROFILE, AWS_REGION). Leave the aws CLI's s3
# settings (max_concurrent_requests and the rest) at their defaults, or say so with the results.
set -euo pipefail

usage() {
	echo "usage: $0 copy SOURCE BUCKET S3KOR [RUNS] | $0 time BUCKET S3KOR KEYS [RUNS]" >&2
	exit 2
}

# count URI: how many objects are under it, old versions included: in a versioned bucket a delete leaves those, and the
# run stops.
count() { "$s3kor" du --all-versions "$1" | sed -n 's/^Total Objects: *//p'; }

# unversioned BUCKET: stops the run unless BUCKET has never had versioning on.
unversioned() {
	local status
	status=$(aws s3api get-bucket-versioning --bucket "$1" --query Status --output text)
	[ "$status" = None ] || { echo "$0: $1 must never have had versioning on: it's $status" >&2 && exit 1; }
}

copy() {
	local source=$1 bucket=$2 n got
	case $source in
	"s3://$bucket" | "s3://$bucket/"*)
		echo "$0: SOURCE is in $bucket, which this benchmark deletes from" >&2
		exit 2
		;;
	s3://*/) ;;
	*) usage ;;
	esac
	unversioned "$bucket"
	got=$(count "s3://$bucket/")
	[ "$got" = 0 ] || { echo "$0: $bucket isn't empty: it holds $got objects, old versions included" >&2 && exit 1; }
	for ((n = 1; n <= 3 * runs; n++)); do
		"$s3kor" cp -r -q --acl bucket-owner-full-control "$source" "s3://$bucket/copy$n/"
		"$s3kor" compare "$source" "s3://$bucket/copy$n/"
	done
}

# delete TOOL URI: TOOL is aws, or s3kor's -c.
delete() {
	case $1 in
	aws) aws s3 rm --recursive --quiet "$2" ;;
	*) "$s3kor" rm -r -q -c "$1" "$2" ;;
	esac
}

timed() {
	local bucket=$1 keys=$2 n=0 round turn tool uri got secs
	local -a tools
	read -r -a tools <<<"aws ${S3KOR_BENCH_C:-3 30}"
	if [ "${#tools[@]}" -ne 3 ] || ! [[ ${tools[1]} =~ ^[1-9][0-9]*$ && ${tools[2]} =~ ^[1-9][0-9]*$ ]] ||
		[ "${tools[1]}" = "${tools[2]}" ]; then
		echo "$0: S3KOR_BENCH_C must be two different numbers, as in \"3 30\"" >&2
		exit 2
	fi
	[[ $keys =~ ^[1-9][0-9]*$ ]] || usage
	unversioned "$bucket" # versioning may have been turned on since copy
	for ((round = 0; round < runs; round++)); do
		for ((turn = 0; turn < 3; turn++)); do
			tool=${tools[(round + turn) % 3]}
			n=$((n + 1))
			[ "$n" -eq 1 ] || sleep "${S3KOR_BENCH_PAUSE:-30}"
			uri=s3://$bucket/copy$n/
			got=$(count "$uri")
			[ "$got" = "$keys" ] || { echo "$0: copy$n/ holds $got objects, want $keys" >&2 && exit 1; }
			secs=$({ TIMEFORMAT=%R && time delete "$tool" "$uri" >"$work/err" 2>&1; } 2>&1) || {
				cat "$work/err" >&2
				exit 1
			}
			got=$(count "$uri")
			[ "$got" = 0 ] || { echo "$0: $tool left $got objects in copy$n/" >&2 && exit 1; }
			echo "$secs" >>"$work/$tool"
			echo "round $((round + 1)): $tool: $secs s"
		done
	done
	printf '\n| Tool | Median |\n|---|---:|\n'
	for tool in "${tools[@]}"; do
		echo "| $tool | $(sort -n "$work/$tool" | sed -n "$(((runs + 1) / 2))p") s |"
	done
}

[ $# -ge 4 ] && [ $# -le 5 ] || usage
runs=${5:-3}
[[ $runs =~ ^([1-9][0-9]*)?[13579]$ ]] || usage
bucket=$2
[ "$1" != copy ] || bucket=$3
[[ $bucket =~ ^[a-z0-9][a-z0-9.-]*$ ]] || { echo "$0: BUCKET is a bucket's name alone, not \"$bucket\"" >&2 && exit 2; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
case $1 in
copy) s3kor=$4 && copy "$2" "$3" ;;
time) s3kor=$3 && timed "$2" "$4" ;;
*) usage ;;
esac
