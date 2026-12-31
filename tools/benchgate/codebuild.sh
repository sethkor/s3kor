#!/usr/bin/env bash
# codebuild.sh LABEL MINUTES: runs run-bench.sh in a CodeBuild build instead of on this runner, for
# integration-aws.yml's benchmarks job when bench_where is codebuild (CONTRIBUTING.md, "Benchmarks on CodeBuild").
# Starts a build of GITHUB_SHA in the project S3KOR_BENCH_PROJECT, passing the run's settings, waits for it (polling
# every 30 seconds, at most MINUTES and never past the project's own limits, then stops it), and copies what it wrote
# to S3KOR_BENCH_RESULTS/S3KOR_AWS_RUN/LABEL/ into bench/. LABEL is run, or confirm for a second look, or listing for
# bench-listing.yml's listing benchmark: then the build runs run-bench.sh with S3KOR_BENCH_MODE=listing, timing
# S3KOR_BENCH_REF's build against S3KOR_BENCH_BASE's (both full commits; GITHUB_SHA's scripts), into bench/listing.md
# and listing.json; S3KOR_BENCH_BASELINE=1 (the ref is the old code, so slower doesn't fail) goes to the build too.
# A run or a listing adds the project and the build's compute type to bench/context.json.
#
# The projects and their buildspec are set up outside this repo. This overrides environment variables only (the role
# is denied the compute type, image, source, buildspec and the rest; nothing here sends a timeout or source version),
# and the build fetches the commit named in S3KOR_SHA, a full 40-hex commit; GITHUB_SHA goes too, for the commit the
# results record. Its build timeout is 45 minutes and its queued timeout 5, so this waits at most 52, and
# TestAWSBench's Go timeout (S3KOR_BENCH_TIMEOUT) is at most 35m, leaving the build time for its cleanup and its
# upload. The results must be under the bucket's bench-results/ prefix, or the build stops at once. Each build's ID is
# added to RUNNER_TEMP/codebuild-ids, so the job's cleanup can stop one still running if the job dies.
#
# Needs the aws CLI and jq, with credentials that may start, read and stop builds in that project and read the
# results. Exits 0 only if the build succeeded; what the build wrote is fetched either way.
set -euo pipefail

if [ $# -ne 2 ]; then
	echo "usage: $0 LABEL MINUTES" >&2
	exit 1
fi
label=$1 minutes=$2
case $label in
run | confirm) unset S3KOR_BENCH_MODE S3KOR_BENCH_REF S3KOR_BENCH_BASELINE ;;
listing)
	# shellcheck disable=SC2034 # passed to the build through ${!name} below
	S3KOR_BENCH_MODE=listing
	for name in S3KOR_BENCH_REF S3KOR_BENCH_BASE; do
		if [[ ! ${!name:-} =~ ^[0-9a-f]{40}$ ]]; then
			echo "codebuild: listing: $name '${!name:-}': want a full commit, 40 lowercase hex characters" >&2
			exit 1
		fi
	done
	# Only the listing's settings go to the build.
	unset S3KOR_BENCH_BASE_NAME S3KOR_AWS_BENCH_VERSION S3KOR_AWS_BENCH_OPS S3KOR_AWS_BENCH_N S3KOR_AWS_BENCH_EXTRA
	;;
*)
	echo "codebuild: LABEL '$label': want run, confirm or listing" >&2
	exit 1
	;;
esac
: "${S3KOR_BENCH_PROJECT:?the CodeBuild project (the repository variable S3KOR_BENCH_CODEBUILD_PROJECT)}"
: "${S3KOR_BENCH_RESULTS:?where builds put results, s3://BUCKET/PREFIX (S3KOR_BENCH_RESULT_BUCKET and _PREFIX)}"
: "${S3KOR_AWS_RUN:?}" "${GITHUB_SHA:?}"
if [[ ! $GITHUB_SHA =~ ^[0-9a-f]{40}$ ]]; then
	echo "codebuild: GITHUB_SHA '$GITHUB_SHA': want a full commit, 40 lowercase hex characters" >&2
	exit 1
fi
# The project's limits: its build timeout (45) and queued timeout (5), and a little for the last poll.
max_wait=52 max_go=35
if [[ ! $minutes =~ ^[1-9][0-9]*$ ]]; then
	echo "codebuild: MINUTES '$minutes': want a whole number of minutes" >&2
	exit 1
fi
if [ "$minutes" -gt "$max_wait" ]; then
	echo "::notice::codebuild: waiting $max_wait minutes, not $minutes: the build can't run longer"
	minutes=$max_wait
fi
# Go's timeout: an Nm value from 1m to 35m passes; anything else becomes 35m (0 would mean none).
if [[ ${S3KOR_BENCH_TIMEOUT:-} =~ ^([1-9][0-9]*)m$ ]] && [ "${BASH_REMATCH[1]}" -le "$max_go" ]; then
	:
else
	[ -z "${S3KOR_BENCH_TIMEOUT:-}" ] ||
		echo "::notice::codebuild: TestAWSBench's timeout ${max_go}m, not $S3KOR_BENCH_TIMEOUT: inside the build's 45 minutes"
	S3KOR_BENCH_TIMEOUT=${max_go}m
fi
S3KOR_SHA=$GITHUB_SHA
if [[ ! $S3KOR_BENCH_RESULTS =~ ^s3://[a-z0-9][a-z0-9.-]+/bench-results(/|$) ]]; then
	echo "codebuild: results '$S3KOR_BENCH_RESULTS': set S3KOR_BENCH_RESULT_BUCKET, and _PREFIX to bench-results" >&2
	exit 1
fi
uri=${S3KOR_BENCH_RESULTS%/}/$S3KOR_AWS_RUN/$label/
mkdir -p bench

# Only the settings a run takes, as environment variables (the build's only override); an empty one is left out.
env=()
for name in S3KOR_AWS_RUN S3KOR_SHA GITHUB_SHA S3KOR_BENCH_BASE S3KOR_BENCH_BASE_NAME S3KOR_AWS_BENCH_VERSION \
	S3KOR_AWS_BENCH_OPS S3KOR_AWS_BENCH_N S3KOR_AWS_BENCH_EXTRA S3KOR_BENCH_TIMEOUT S3KOR_BENCH_MODE S3KOR_BENCH_REF \
	S3KOR_BENCH_BASELINE; do
	[ -z "${!name:-}" ] || env+=("$(jq -cn --arg n "$name" --arg v "${!name}" '{name: $n, value: $v, type: "PLAINTEXT"}')")
done
env+=("$(jq -cn --arg v "$uri" '{name: "S3KOR_BENCH_RESULT_URI", value: $v, type: "PLAINTEXT"}')")
printf '%s\n' "${env[@]}" | jq -s . >"${RUNNER_TEMP:-/tmp}/codebuild-env.json"

id=$(aws codebuild start-build --project-name "$S3KOR_BENCH_PROJECT" \
	--environment-variables-override "file://${RUNNER_TEMP:-/tmp}/codebuild-env.json" --query build.id --output text)
echo "$id" >>"${RUNNER_TEMP:-/tmp}/codebuild-ids"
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
for f in run.jsonl confirm.jsonl context.json benchmarks.json benchmarks.md listing.md listing.json; do
	[ ! -f "$got/$f" ] || cp "$got/$f" bench/
done
[ ! -f "$got/gaps.txt" ] || cat "$got/gaps.txt" >>bench/gaps.txt
rm -rf "$got"
# The project and its compute type go into the run's context (a second look has none of its own).
if [ "$label" != confirm ]; then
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
