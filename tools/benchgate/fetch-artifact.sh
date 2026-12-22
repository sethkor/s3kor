#!/usr/bin/env bash
# fetch-artifact.sh RUN NAME DIR: downloads workflow run RUN's artifact NAME into DIR, only if the run's latest attempt
# uploaded it; exits 1 otherwise (no such artifact, or an earlier attempt's), saying why on stderr.
#
# integration-aws.yml uploads test-timings and benchmarks only when an attempt succeeds, with overwrite, so in a run
# whose latest attempt succeeded they come from that attempt. bench-listing.yml uploads benchmarks-listing from a
# failed attempt too, once it has its medians. This checks it, for older artifacts too: an artifact
# belongs to the run, not an attempt, and stays when a re-run's attempt uploads nothing; a re-run's attempt resets
# the run's run_started_at, so an artifact made before it is an earlier attempt's
# (https://github.com/sethkor/s3kor/issues/243).
#
# Needs gh, logged in with read access to the repository. Reads only; writes only DIR.
set -euo pipefail

if [ $# -ne 3 ]; then
	echo "usage: $0 RUN NAME DIR" >&2
	exit 1
fi
run=$1 name=$2 dir=$3
repo=${GITHUB_REPOSITORY:-sethkor/s3kor}

started=$(gh api "repos/$repo/actions/runs/$run" --jq .run_started_at)
created=$(gh api "repos/$repo/actions/runs/$run/artifacts?name=$name" \
	--jq '[.artifacts[] | select(.expired | not)] | first | .created_at // ""')
if [ -z "$created" ]; then
	echo "run $run: no $name artifact (expired, or never uploaded)" >&2
	exit 1
fi
# Both are UTC in the same ISO 8601 form, so they compare as strings.
if [[ "$created" < "$started" ]]; then
	echo "run $run: its $name artifact ($created) is from an attempt before the latest ($started)" >&2
	exit 1
fi
gh run download "$run" --repo "$repo" --name "$name" --dir "$dir"
