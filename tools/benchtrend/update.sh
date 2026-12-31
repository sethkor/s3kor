#!/usr/bin/env bash
# update.sh OUT: brings the benchmark trend page up to date in OUT (history.jsonl, ondemand.jsonl, listing.jsonl
# and index.html), for bench-trend.yml (CONTRIBUTING.md, "The trend page").
#
# There are three histories, one entry a line: history.jsonl, the nightly benchmarks, ondemand.jsonl, the by-hand runs
# of the same workflow, and listing.jsonl, the weekly listing benchmark. Each one so far is the published page's own
# file (S3KOR_TREND_URL, the page's address): nothing is written to the repository. If the page doesn't have it (404:
# before its first deploy, or with Pages off), it is the one in the newest unexpired bench-history artifact of a master
# run that succeeded instead, and with neither it starts empty. Any other answer from the page stops here, and so does a
# file with fewer entries than that artifact's (an empty or cut-short answer), so a history that couldn't be read is
# never replaced by a shorter one.
#
# To history.jsonl are added the successful nightly master runs of integration-aws.yml, to ondemand.jsonl the successful
# by-hand ones on master (never a branch's, which times code that may not merge), and to listing.jsonl the weekly ones
# of bench-listing.yml, failed ones too (a slower listing fails the run, and is what the page is for). Each time it
# looks at the last S3KOR_TREND_RUNS (default 30) and takes those the history doesn't hold yet whose latest attempt kept
# its artifact (tools/benchgate/fetch-artifact.sh). tools/benchtrend skips a weekly or by-hand run whose files it can't
# read, so it doesn't hold up the nights, with a warning while the run is new.
#
# Prints changed=true or changed=false on its last line (and to GITHUB_OUTPUT, if set): whether any history
# differs from the one so far, or was brought back from the artifact, so the page needs deploying.
#
# Needs gh, logged in with read access to the repository's Actions, curl, jq and go. Writes only OUT and a
# temporary folder.
set -euo pipefail

if [ $# -ne 1 ]; then
	echo "usage: $0 OUT" >&2
	exit 1
fi
mkdir -p "$1"
out=$(cd "$1" && pwd)
repo=${GITHUB_REPOSITORY:-sethkor/s3kor}
url=${S3KOR_TREND_URL:?the page\'s address}
runs=${S3KOR_TREND_RUNS:-30}
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# How many entries a history has; none if there is no such file.
entries() { if [ -f "$1" ]; then grep -c . "$1" || true; else echo 0; fi; }

# The newest bench-history artifact of this repository's own master runs: never a fork's pull request's, whose
# workflow could upload one by that name. Only a run that succeeded counts, so its deploy did: the artifact is
# uploaded before the deploy, and one whose deploy failed holds entries the page never got.
id=
gh api "repos/$repo/actions/artifacts?name=bench-history&per_page=100" --jq '[.artifacts[]
	| select((.expired | not) and .workflow_run.head_branch == "master"
		and .workflow_run.head_repository_id == .workflow_run.repository_id)]
	| sort_by(.created_at) | reverse | .[] | "\(.id) \(.workflow_run.id)"' >"$work/artifacts"
while read -r artifact run; do
	# In a variable first, so a call that fails stops here instead of passing over the newest artifact.
	conclusion=$(gh api "repos/$repo/actions/runs/$run" --jq .conclusion)
	if [ "$conclusion" = success ]; then
		id=$artifact
		break
	fi
done <"$work/artifacts"
mkdir "$work/kept" "$work/page" "$work/sofar"
if [ -n "$id" ]; then
	gh api "repos/$repo/actions/artifacts/$id/zip" >"$work/kept.zip"
	unzip -q "$work/kept.zip" -d "$work/kept"
	if [ ! -f "$work/kept/history.jsonl" ]; then
		echo "::error::artifact $id has no history.jsonl" >&2
		exit 1
	fi
fi

restored=false
# sofar FILE: puts the history FILE so far in $work/sofar, an empty file if there is none yet.
sofar() {
	local file=$1 code had kept
	kept=$(entries "$work/kept/$file")
	# The query is there only so Pages' cache, which keeps a file some minutes after a deploy, answers afresh.
	code=$(curl -sSL --retry 3 --max-time 60 -o "$work/page/$file" -w '%{http_code}' \
		"${url%/}/$file?at=$(date +%s)")
	case $code in
		200)
			had=$(entries "$work/page/$file")
			if [ "$had" -lt "$kept" ]; then
				echo "::error::the page's $file has $had entries, fewer than artifact $id's $kept: not updating the" \
					"page. Just after a deploy it may be Pages' cache: run it again. Otherwise the page lost entries:" \
					"CONTRIBUTING.md, 'The trend page'." >&2
				exit 1
			fi
			cp "$work/page/$file" "$work/sofar/$file"
			echo "$file so far: the page's, $had entries"
			;;
		404)
			if [ "$kept" -gt 0 ]; then
				cp "$work/kept/$file" "$work/sofar/$file"
				restored=true
				echo "$file so far: artifact $id's (the page has none), $kept entries"
			else
				: >"$work/sofar/$file"
				echo "$file so far: none (not on the page, nor in a bench-history artifact)"
			fi
			;;
		*)
			echo "::error::${url%/}/$file answered $code: not updating the page" >&2
			exit 1
			;;
	esac
	jq -r .run "$work/sofar/$file" >"$work/known.$file"
}
sofar history.jsonl
sofar ondemand.jsonl
sofar listing.jsonl

args=(-repo "$repo" -gate "$here/../benchgate/gate.json" -out "$out"
	-history "$work/sofar/history.jsonl" -ondemand "$work/sofar/ondemand.jsonl" -listing "$work/sofar/listing.jsonl")

# timed EVENT FILE FLAG WHAT: adds integration-aws.yml's successful EVENT runs on master that FILE doesn't hold.
timed() {
	local event=$1 file=$2 flag=$3 what=$4 run created
	gh run list --repo "$repo" --workflow integration-aws.yml --branch master --event "$event" --status success \
		--limit "$runs" --json databaseId,createdAt --jq '.[] | "\(.databaseId) \(.createdAt)"' >"$work/runs.$event"
	while read -r run created; do
		if grep -qx "$run" "$work/known.$file"; then
			continue
		fi
		if GITHUB_REPOSITORY=$repo "$here/../benchgate/fetch-artifact.sh" "$run" benchmarks "$work/$run" &&
			[ -s "$work/$run/benchmarks.json" ]; then
			echo "$what $run: new"
			args+=("$flag" "$run,$created,$work/$run/benchmarks.json")
		else
			echo "$what $run: skipped"
		fi
	done <"$work/runs.$event"
}
timed schedule history.jsonl -add night
timed workflow_dispatch ondemand.jsonl -add-ondemand "by-hand run"

gh run list --repo "$repo" --workflow bench-listing.yml --branch master --event schedule --status completed \
	--limit "$runs" --json databaseId,createdAt,headSha \
	--jq '.[] | "\(.databaseId) \(.createdAt) \(.headSha)"' >"$work/weeks"
while read -r run created commit; do
	if grep -qx "$run" "$work/known.listing.jsonl"; then
		continue
	fi
	if GITHUB_REPOSITORY=$repo "$here/../benchgate/fetch-artifact.sh" "$run" benchmarks-listing "$work/$run" &&
		[ -s "$work/$run/listing.json" ] && [ -s "$work/$run/context.json" ]; then
		echo "listing week $run: new"
		args+=(-add-listing "$run,$created,$commit,$work/$run/listing.json,$work/$run/context.json")
	else
		echo "listing week $run: skipped"
	fi
done <"$work/weeks"

(cd "$here/../.." && go run ./tools/benchtrend "${args[@]}")

# A history brought back from the artifact is a change too: the page that held it is gone.
changed=true
if [ "$restored" = false ] && cmp -s "$work/sofar/history.jsonl" "$out/history.jsonl" &&
	cmp -s "$work/sofar/ondemand.jsonl" "$out/ondemand.jsonl" &&
	cmp -s "$work/sofar/listing.jsonl" "$out/listing.jsonl"; then
	changed=false
fi
[ -z "${GITHUB_OUTPUT:-}" ] || echo "changed=$changed" >>"$GITHUB_OUTPUT"
echo "changed=$changed"
