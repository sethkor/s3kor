#!/usr/bin/env bash
# run-bench.sh: one benchmark run (CONTRIBUTING.md, "Benchmarks"), the same on a GitHub runner (integration-aws.yml's
# benchmarks job) and in a CodeBuild build (buildspec-bench.yml). From the repo's root, with the test account's
# credentials and the aws CLI:
#   - builds the base binary, S3KOR_BENCH_BASE (a commit, or a tag; empty: no base, and nothing to compare with; named
#     S3KOR_BENCH_BASE_NAME in the context), in a worktree, as the tests build this commit's (go build, no -race);
#   - runs TestAWSBench with it, S3KOR_AWS_BENCH_N rounds, into bench/run.jsonl;
#   - writes bench/context.json (where it ran) and bench/benchmarks.json and benchmarks.md, compared with the base
#     binary alone (the workflow compares again with the trend and, in a release, a second look and the gate).
# With S3KOR_AWS_BENCH_OPS (a second look) it times only those, into bench/confirm.jsonl, and writes nothing else.
# What it couldn't do goes to bench/gaps.txt, which the gate reports. It exits with TestAWSBench's status.
#
# Its own S3KOR_AWS_RUN (the workflow's is r<run>-<attempt>-b), so its cleanup touches only its own prefixes.
set -uo pipefail

mkdir -p bench
: >>bench/gaps.txt
export S3KOR_AWS_TEST=1
base=${S3KOR_BENCH_BASE:-}
work=$(mktemp -d)
trap 'git worktree remove --force "$work/base" >/dev/null 2>&1; rm -rf "$work"' EXIT
gap() { echo "run-bench: $*" >&2; echo "$*" >>bench/gaps.txt; }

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

# Where it ran: in CodeBuild, the build's Region and ID; on GitHub's runners, which don't say their region, the
# runner's environment (github-hosted) and the run.
if [ -n "${CODEBUILD_BUILD_ID:-}" ]; then
	where=codebuild location=${AWS_REGION:-unknown} build=$CODEBUILD_BUILD_ID
else
	where=github location=${RUNNER_ENVIRONMENT:-unknown}
	build="${GITHUB_SERVER_URL:-}/${GITHUB_REPOSITORY:-}/actions/runs/${GITHUB_RUN_ID:-}"
fi
jq -n --arg where "$where" --arg location "$location" --arg build "$build" \
	--arg base "${base:+${S3KOR_BENCH_BASE_NAME:-$base} ($(git rev-parse -q --short "$base^{commit}" 2>/dev/null))}" \
	'{where: $where, location: $location, build: $build, base: $base}' >bench/context.json

export S3KOR_AWS_BENCH_FILE=$PWD/bench/run.jsonl
go test -tags awsintegration -count=1 -timeout "${S3KOR_BENCH_TIMEOUT:-45m}" -v -run '^TestAWSBench$' .
code=$?
go run ./tools/benchgate -run bench/run.jsonl -gaps bench/gaps.txt -context bench/context.json \
	-out bench/benchmarks.json -md bench/benchmarks.md >/dev/null ||
	echo "run-bench: benchgate failed" >&2
exit "$code"
