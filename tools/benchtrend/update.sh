#!/usr/bin/env bash
# update.sh OUT: brings the benchmark trend page up to date in OUT (history.jsonl and index.html), for
# bench-trend.yml (CONTRIBUTING.md, "The trend page").
#
# The history so far is the published page's own history.jsonl (S3KOR_TREND_URL, the page's address): nothing is
# written to the repository. If the page isn't there (404, before its first deploy or with Pages off), it is the
# newest unexpired bench-history artifact of a master run that succeeded instead, and with neither it starts empty. Any other answer
# from the page stops here, and so does a page with fewer nights than that artifact (an empty or cut-short answer),
# so a history that couldn't be read is never replaced by a shorter one. To it are added the successful nightly
# master runs of integration-aws.yml, among the last S3KOR_TREND_RUNS (default 30), that it doesn't hold yet and
# whose latest attempt kept a benchmarks artifact (tools/benchgate/fetch-artifact.sh).
#
# Prints changed=true or changed=false on its last line (and to GITHUB_OUTPUT, if set): whether history.jsonl
# differs from the history so far, or was brought back from the artifact, so the page needs deploying.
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

nights() { grep -c . "$1" || true; }

# The newest bench-history artifact of this repository's own master runs: never a fork's pull request's, whose
# workflow could upload one by that name. Only a run that succeeded counts, so its deploy did: the artifact is
# uploaded before the deploy, and one whose deploy failed holds nights the page never got.
kept=0
id=
gh api "repos/$repo/actions/artifacts?name=bench-history&per_page=100" --jq '[.artifacts[]
	| select((.expired | not) and .workflow_run.head_branch == "master"
		and .workflow_run.head_repository_id == .workflow_run.repository_id)]
	| sort_by(.created_at) | reverse | .[] | "\(.id) \(.workflow_run.id)"' >"$work/artifacts"
while read -r artifact run; do
	if [ "$(gh api "repos/$repo/actions/runs/$run" --jq .conclusion)" = success ]; then
		id=$artifact
		break
	fi
done <"$work/artifacts"
if [ -n "$id" ]; then
	gh api "repos/$repo/actions/artifacts/$id/zip" >"$work/kept.zip"
	unzip -q "$work/kept.zip" history.jsonl -d "$work/kept"
	kept=$(nights "$work/kept/history.jsonl")
fi

restored=false
# The query is there only so Pages' cache, which keeps a file some minutes after a deploy, answers afresh.
code=$(curl -sSL --retry 3 --max-time 60 -o "$work/page.jsonl" -w '%{http_code}' \
	"${url%/}/history.jsonl?at=$(date +%s)")
case $code in
	200)
		had=$(nights "$work/page.jsonl")
		if [ "$had" -lt "$kept" ]; then
			echo "::error::the page's history has $had nights, fewer than artifact $id's $kept: not updating the" \
				"page. Just after a deploy it may be Pages' cache: run it again. Otherwise the page lost nights:" \
				"CONTRIBUTING.md, 'The trend page'." >&2
			exit 1
		fi
		cp "$work/page.jsonl" "$work/history.jsonl"
		echo "the history so far: the page's, $had nights"
		;;
	404)
		if [ -n "$id" ]; then
			cp "$work/kept/history.jsonl" "$work/history.jsonl"
			restored=true
			echo "the history so far: artifact $id's (the page has none), $kept nights"
		else
			echo "the history so far: none (no page and no bench-history artifact)"
		fi
		;;
	*)
		echo "::error::${url%/}/history.jsonl answered $code: not updating the page" >&2
		exit 1
		;;
esac

args=(-repo "$repo" -gate "$here/../benchgate/gate.json" -out "$out")
if [ -f "$work/history.jsonl" ]; then
	args+=(-history "$work/history.jsonl")
	jq -r .run "$work/history.jsonl" >"$work/known"
else
	: >"$work/history.jsonl"
	: >"$work/known"
fi

gh run list --repo "$repo" --workflow integration-aws.yml --branch master --event schedule --status success \
	--limit "$runs" --json databaseId,createdAt --jq '.[] | "\(.databaseId) \(.createdAt)"' >"$work/runs"
while read -r id created; do
	if grep -qx "$id" "$work/known"; then
		continue
	fi
	if GITHUB_REPOSITORY=$repo "$here/../benchgate/fetch-artifact.sh" "$id" benchmarks "$work/$id" &&
		[ -s "$work/$id/benchmarks.json" ]; then
		echo "run $id: new"
		args+=(-add "$id,$created,$work/$id/benchmarks.json")
	else
		echo "run $id: skipped"
	fi
done <"$work/runs"

(cd "$here/../.." && go run ./tools/benchtrend "${args[@]}")

# A history brought back from the artifact is a change too: the page that held it is gone.
changed=true
if [ "$restored" = false ] && cmp -s "$work/history.jsonl" "$out/history.jsonl"; then
	changed=false
fi
[ -z "${GITHUB_OUTPUT:-}" ] || echo "changed=$changed" >>"$GITHUB_OUTPUT"
echo "changed=$changed"
