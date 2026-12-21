#!/usr/bin/env bash
# codebuild.sh LABEL MINUTES: runs run-bench.sh in a CodeBuild build (buildspec-bench.yml) instead of on this runner,
# for integration-aws.yml's benchmarks job when bench_where is codebuild (CONTRIBUTING.md, "Benchmarks on
# CodeBuild"). Starts a build of GITHUB_SHA in the project S3KOR_BENCH_PROJECT, passing the run's settings, waits for
# it (polling every 30 seconds, at most MINUTES, then stops it), and copies what it wrote to
# S3KOR_BENCH_RESULTS/S3KOR_AWS_RUN/LABEL/ into bench/. LABEL is run, or confirm for a second look. It adds the
# project and the build's compute type to bench/context.json. It never overrides the project's compute type or image:
# the project fixes them, and the role may not change them.
#
# Needs the aws CLI and jq, with credentials that may start, read and stop builds in that project and read the
# results. Exits 0 only if the build succeeded; what the build wrote is fetched either way.
set -euo pipefail

if [ $# -ne 2 ]; then
	echo "usage: $0 LABEL MINUTES" >&2
	exit 1
fi
label=$1 minutes=$2
: "${S3KOR_BENCH_PROJECT:?the CodeBuild project (the repository variable S3KOR_BENCH_CODEBUILD_PROJECT)}"
: "${S3KOR_BENCH_RESULTS:?where builds put results, s3://BUCKET/PREFIX (S3KOR_BENCH_RESULT_BUCKET and _PREFIX)}"
: "${S3KOR_AWS_RUN:?}" "${GITHUB_SHA:?}"
if [[ ! $S3KOR_BENCH_RESULTS =~ ^s3://[a-z0-9][a-z0-9.-]+/ ]]; then
	echo "codebuild: results '$S3KOR_BENCH_RESULTS': set S3KOR_BENCH_RESULT_BUCKET (and _PREFIX)" >&2
	exit 1
fi
uri=${S3KOR_BENCH_RESULTS%/}/$S3KOR_AWS_RUN/$label/
mkdir -p bench

# Only the settings a run takes; an empty one is left out.
env=()
for name in S3KOR_AWS_RUN GITHUB_SHA S3KOR_BENCH_BASE S3KOR_BENCH_BASE_NAME S3KOR_AWS_BENCH_VERSION \
	S3KOR_AWS_BENCH_OPS S3KOR_AWS_BENCH_N S3KOR_BENCH_TIMEOUT; do
	[ -z "${!name:-}" ] || env+=("$(jq -cn --arg n "$name" --arg v "${!name}" '{name: $n, value: $v, type: "PLAINTEXT"}')")
done
env+=("$(jq -cn --arg v "$uri" '{name: "S3KOR_BENCH_RESULT_URI", value: $v, type: "PLAINTEXT"}')")
printf '%s\n' "${env[@]}" | jq -s . >"${RUNNER_TEMP:-/tmp}/codebuild-env.json"

id=$(aws codebuild start-build --project-name "$S3KOR_BENCH_PROJECT" --source-version "$GITHUB_SHA" \
	--environment-variables-override "file://${RUNNER_TEMP:-/tmp}/codebuild-env.json" --query build.id --output text)
echo "codebuild: build $id, results $uri"

status=IN_PROGRESS
deadline=$((SECONDS + minutes * 60))
while [ "$status" = IN_PROGRESS ] && [ "$SECONDS" -lt "$deadline" ]; do
	sleep 30
	status=$(aws codebuild batch-get-builds --ids "$id" --query 'builds[0].buildStatus' --output text) ||
		status=IN_PROGRESS # a failed poll: try again
done
if [ "$status" = IN_PROGRESS ]; then
	echo "::warning::codebuild: build $id still running after $minutes minutes: stopping it"
	aws codebuild stop-build --id "$id" --query build.buildStatus --output text || true
fi
echo "codebuild: build $id $status"

# What the build wrote; its gaps add to this job's.
got=$(mktemp -d)
aws s3 cp --recursive --only-show-errors "$uri" "$got/" || echo "::warning::codebuild: no results at $uri"
for f in run.jsonl confirm.jsonl context.json benchmarks.json benchmarks.md; do
	[ ! -f "$got/$f" ] || cp "$got/$f" bench/
done
[ ! -f "$got/gaps.txt" ] || cat "$got/gaps.txt" >>bench/gaps.txt
rm -rf "$got"
# The project and its compute type go into the run's context (a second look has none of its own).
if [ "$label" = run ]; then
	compute=$(aws codebuild batch-get-builds --ids "$id" --query 'builds[0].environment.computeType' --output text) ||
		compute=unknown
	[ -s bench/context.json ] || jq -n --arg b "$id" '{where: "codebuild", build: $b}' >bench/context.json
	if jq --arg p "$S3KOR_BENCH_PROJECT" --arg c "$compute" '. + {project: $p, compute: $c}' bench/context.json \
		>bench/context.json.new; then
		mv bench/context.json.new bench/context.json
	else
		echo "::warning::codebuild: the build's context.json didn't read: no project or compute type in it"
	fi
fi
[ "$status" = SUCCEEDED ]
