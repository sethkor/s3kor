#!/usr/bin/env bash
# run-bench.sh: one benchmark run (CONTRIBUTING.md, "Benchmarks"), the same on a GitHub runner (integration-aws.yml's
# benchmarks job) and in a CodeBuild build (codebuild.sh). From the repo's root, with the test account's
# credentials and the aws CLI:
#   - builds the base binary, S3KOR_BENCH_BASE (a commit, or a tag; empty: no base, and nothing to compare with; named
#     S3KOR_BENCH_BASE_NAME in the context), in a worktree, as the tests build this commit's (go build, no -race);
#   - runs TestAWSBench with it, S3KOR_AWS_BENCH_N rounds, into bench/run.jsonl;
#   - writes bench/context.json (where it ran) and bench/benchmarks.json and benchmarks.md, compared with the base
#     binary alone (the workflow compares again with the trend and, in a release, a second look and the gate).
# With S3KOR_AWS_BENCH_OPS (a second look) it times only those, into bench/confirm.jsonl, and writes nothing else.
# With S3KOR_AWS_BENCH_EXTRA=1 it times the benchmarks that run only when asked for too (the two-bucket ones).
# With S3KOR_BENCH_MODE=listing (bench-listing.yml, in CodeBuild through codebuild.sh) it runs the listing benchmark
# instead (CONTRIBUTING.md, "Listing benchmark"): this commit's tools/benchlisting.sh, S3KOR_BENCH_REF's build against
# S3KOR_BENCH_BASE's (both full commits), on the staging bucket; it writes bench/context.json, the table to
# bench/listing.md (and to the log) and its medians to bench/listing.json, and exits with the script's status. With
# S3KOR_BENCH_BASELINE=1 the ref is the old code, and being slower doesn't fail it. Linux only, as the script is.
# What it couldn't do goes to bench/gaps.txt, which the gate reports. It exits with TestAWSBench's status.
#
# Its own S3KOR_AWS_RUN (integration-aws.yml's is r<run>-<attempt>-b, bench-listing.yml's -l), so its cleanup
# touches only its own prefixes.
set -uo pipefail

mkdir -p bench
: >>bench/gaps.txt
export S3KOR_AWS_TEST=1
base=${S3KOR_BENCH_BASE:-}
mode=${S3KOR_BENCH_MODE:-}
case $mode in
'' | listing) ;;
*)
	echo "run-bench: S3KOR_BENCH_MODE '$mode': want listing, or nothing for the benchmarks" >&2
	exit 2
	;;
esac
work=$(mktemp -d)
trap 'git worktree remove --force "$work/base" >/dev/null 2>&1
git worktree remove --force "$work/ref" >/dev/null 2>&1
rm -rf "$work"' EXIT
gap() { echo "run-bench: $*" >&2; echo "$*" >>bench/gaps.txt; }

# context BASE [REF]: writes bench/context.json. Where it ran: in CodeBuild, the build's Region and ID; on GitHub's
# runners, which don't say their region, the runner's environment (github-hosted) and the run.
context() {
	local where location build
	if [ -n "${CODEBUILD_BUILD_ID:-}" ]; then
		where=codebuild location=${AWS_REGION:-unknown} build=$CODEBUILD_BUILD_ID
	else
		where=github location=${RUNNER_ENVIRONMENT:-unknown}
		build="${GITHUB_SERVER_URL:-}/${GITHUB_REPOSITORY:-}/actions/runs/${GITHUB_RUN_ID:-}"
	fi
	jq -n --arg where "$where" --arg location "$location" --arg build "$build" --arg base "$1" --arg ref "${2:-}" \
		'{where: $where, location: $location, build: $build, base: $base} + if $ref == "" then {} else {ref: $ref} end' \
		>bench/context.json
}

if [ "$mode" = listing ]; then
	ref=${S3KOR_BENCH_REF:-}
	if [[ ! $ref =~ ^[0-9a-f]{40}$ ]] || [[ ! $base =~ ^[0-9a-f]{40}$ ]]; then
		echo "run-bench: listing: S3KOR_BENCH_REF '$ref', S3KOR_BENCH_BASE '$base': want full commits (40 hex)" >&2
		exit 2
	fi
	for side in ref base; do
		commit=${!side}
		# A shallow clone (CodeBuild's) may not have it: fetch that one commit.
		if ! git rev-parse -q --verify "$commit^{commit}" >/dev/null && ! git fetch -q --depth=1 origin "$commit"; then
			gap "fetching the listing's $side, $commit"
			exit 1
		fi
		if ! git worktree add -q --detach "$work/$side" "$commit" >/dev/null ||
			! (cd "$work/$side" && go build -o "$work/s3kor-$side" .); then
			gap "building the listing's $side binary, $commit"
			exit 1
		fi
	done
	context "${base:0:12}" "${ref:0:12}"
	# The staging bucket, named for the account (CONTRIBUTING.md, "The staging bucket's golden set").
	if ! account=$(aws sts get-caller-identity --query Account --output text); then
		gap "the listing: no account ID, so no staging bucket"
		exit 1
	fi
	echo "run-bench: listing ${ref:0:12} against ${base:0:12}"
	# By default inside a CodeBuild build's 45 minutes, leaving it time for the upload.
	timeout "${S3KOR_BENCH_TIMEOUT:-35m}" tools/benchlisting.sh "sethkor-s3kor-test-staging-$account" \
		"$work/s3kor-ref" "$work/s3kor-base" 3 bench/listing.json >bench/listing.md
	code=$?
	cat bench/listing.md # the tables in the log too, for reading a run without its summary or results bucket
	# In CodeBuild its ::error:: lines reach only the build's log: say why in the gaps, which the job's summary shows.
	case $code in
	0) ;;
	124) gap "the listing ran past its timeout, ${S3KOR_BENCH_TIMEOUT:-35m}" ;;
	*)
		why=
		if [ "${S3KOR_BENCH_BASELINE:-}" != 1 ]; then # a baseline run doesn't fail on these two
			if grep -q '\*\*slower\*\*' bench/listing.md; then
				why=1
				gap "the listing: du or compare on the ref is slower than on the base on a layout (the table)"
			fi
			if grep -q '\*\*not faster\*\*' bench/listing.md; then
				why=1
				gap "the listing: du or compare on the ref is over a layout's Faster bound of its ls (the table)"
			fi
		fi
		if grep -q '\*\*no trace\*\*' bench/listing.md; then
			why=1
			gap "the listing: du or compare on the ref left no trace of a layout with a Faster bound (the table)"
		fi
		[ -n "$why" ] || gap "the listing failed (exit $code) before its table was whole: a wrong key count, or see the log"
		;;
	esac
	exit "$code"
fi

if [ -n "$base" ]; then
	# A shallow clone (CodeBuild's) may not have it: fetch that one commit.
	git rev-parse -q --verify "$base^{commit}" >/dev/null || git fetch -q --depth=1 origin "$base" ||
		gap "fetching the base, $base"
	if git worktree add -q --detach "$work/base" "$base" >/dev/null &&
		(cd "$work/base" && go build -o "$work/s3kor-base" .); then
		export S3KOR_AWS_BENCH_BASE_BIN=$work/s3kor-base
		echo "run-bench: base $base, $(git rev-parse --short "$base^{commit}")"
	else
		gap "building the base binary, $base"
	fi
fi

if [ -n "${S3KOR_AWS_BENCH_OPS:-}" ]; then
	export S3KOR_AWS_BENCH_FILE=$PWD/bench/confirm.jsonl
	go test -tags awsintegration -count=1 -timeout "${S3KOR_BENCH_TIMEOUT:-22m}" -v -run '^TestAWSBench$' .
	exit
fi

context "${base:+${S3KOR_BENCH_BASE_NAME:-$base} ($(git rev-parse -q --short "$base^{commit}" 2>/dev/null))}"

export S3KOR_AWS_BENCH_FILE=$PWD/bench/run.jsonl
go test -tags awsintegration -count=1 -timeout "${S3KOR_BENCH_TIMEOUT:-45m}" -v -run '^TestAWSBench$' .
code=$?
go run ./tools/benchgate -run bench/run.jsonl -gaps bench/gaps.txt -context bench/context.json \
	-out bench/benchmarks.json -md bench/benchmarks.md >/dev/null ||
	echo "run-bench: benchgate failed" >&2
exit "$code"
