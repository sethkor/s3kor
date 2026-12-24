#!/usr/bin/env bash
# A move between two S3 providers, or from one to a local folder, run for real (issue 214; CONTRIBUTING.md, "Any two
# providers"). It makes its own files, uploads them to the source, moves them with sync, and checks the result against
# the originals. It runs nothing but s3kor, with a profile for each side, so another provider needs only its profiles.
#
#   tools/providertest.sh S3KOR SOURCE_PROFILE s3://SOURCE_BUCKET DEST_PROFILE s3://DEST_BUCKET
#   tools/providertest.sh S3KOR SOURCE_PROFILE s3://SOURCE_BUCKET
#
# The second form moves to a local folder. Everything goes under a new prefix, providertest-<time>-<pid>/, in both
# buckets (which can be one bucket), and every version under it is deleted at the end.
#
#   SEED_PROFILE  a profile that may write to the source bucket, to upload and clean up with (default: SOURCE_PROFILE).
#                 With it, SOURCE_PROFILE can be read-only, which shows that a move needs no more.
#   KEYS          how many small objects to move (default 200). A --dest-profile copy has 5 in flight at most, so
#                 thousands take minutes.
#   LIST_KEYS     how many small objects to list, on the source only (default 2500): half in no folder, half in two,
#                 enough for the parallel listing
#   BIG_MIB       the large object's size in MiB (default 48)
#   KEEP=1        leave the objects and the local files
#
# Prints a line per check, and exits 1 if any fails. A line marked "info" says how the provider behaves, which fails
# nothing. The move and the checks of each side's uploads run at the same time: about a minute at the defaults on a
# 20 Mbit/s uplink. Needs disk space for three times BIG_MIB. It costs what the providers charge for the requests and the bytes.
set -euo pipefail

if [ $# -ne 3 ] && [ $# -ne 5 ]; then
	echo "usage: $0 S3KOR SOURCE_PROFILE s3://SOURCE_BUCKET [DEST_PROFILE s3://DEST_BUCKET]" >&2
	exit 2
fi
s3kor=$1 src_profile=$2 seed_profile=${SEED_PROFILE:-$2} dst_profile=${4:-}
keys=${KEYS:-200} list_keys=${LIST_KEYS:-2500} big=${BIG_MIB:-48}
for uri in "$3" "${5:-$3}"; do
	case ${uri%/} in
	s3://*/* | s3:/ | s3: | s3://) uri= ;;
	s3://*) ;;
	*) uri= ;;
	esac
	if [ -z "$uri" ]; then
		echo "$0: give each bucket as s3://BUCKET, with no prefix" >&2
		exit 2
	fi
done
if ! [ "$keys" -ge 4 ] || ! [ "$list_keys" -ge 4 ] || ! [ "$big" -ge 1 ]; then
	echo "$0: KEYS and LIST_KEYS must be at least 4, and BIG_MIB at least 1" >&2
	exit 2
fi
run=providertest-$(date +%Y%m%d%H%M%S)-$$
src=${3%/}/$run/src dst=
[ -z "$dst_profile" ] || dst=${5%/}/$run/dst
# These would apply to both sides, whatever the profiles say.
unset AWS_ENDPOINT_URL AWS_ENDPOINT_URL_S3 AWS_REGION AWS_DEFAULT_REGION AWS_PROFILE
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

work=$(mktemp -d)

# start CMD...: runs a group of checks in the background, in a process group of its own (set -m), which everything the
# group runs is in too, so that stop_jobs can end it all at once. Ctrl-C then reaches only this shell, whose trap calls
# stop_jobs. With set -m, a background job keeps the terminal as its stdin, hence /dev/null.
start() {
	set -m
	"$@" </dev/null &
	pids+=($!)
	set +m
}

# stop_jobs ends the groups still running, the s3kor processes under them too, and waits until they're gone: one still
# writing would leave objects behind after the deletes. A group that has ended waited for what it ran. It kills again
# until ps finds nothing alive in the process group, for one started as the kill went out. jobs -s adds the groups
# stopped by a signal (bash 3.2 has those under -r); jobs -p alone would also list ended ones, whose IDs may be another
# process's by now.
stop_jobs() {
	local p
	for p in $(jobs -rp; jobs -sp); do
		while kill -9 -- "-$p" 2>/dev/null && ps -A -o pgid= -o stat= |
			awk -v p="$p" '$1 == p && $2 !~ /^Z/ { found = 1 } END { exit !found }'; do
			sleep 0.1
		done
	done
	wait 2>/dev/null || true
}

# delete_all deletes every version of everything the run made, on both sides, and aborts its unfinished uploads.
delete_all() {
	local pids=() p failed=0
	for p in "$src/" "$src-list/" "$src-uploads/"; do
		"$s3kor" --profile "$seed_profile" rm -q -r --all-versions --multi-part "$p" &
		pids+=($!)
	done
	for p in ${dst:+"$dst/" "$dst-uploads/"}; do
		"$s3kor" --profile "$dst_profile" rm -q -r --all-versions --multi-part "$p" &
		pids+=($!)
	done
	for p in "${pids[@]}"; do wait "$p" || failed=1; done
	return "$failed"
}

cleanup() {
	local code=$?
	trap - EXIT
	trap '' INT TERM HUP # the deletes run to their end
	stop_jobs 2>/dev/null # without this shell's "Killed" lines (a group's own shell can still print one)
	if [ "${KEEP:-}" = 1 ]; then
		echo "kept: $src*/ ${dst:+$dst*/ }$work"
		exit "$code"
	fi
	delete_all || code=1
	# A request in flight when its s3kor was killed can still be carried out, after the deletes listed what was there.
	if [ "$code" -ge 128 ]; then
		sleep 10
		delete_all || code=1
	fi
	rm -rf "$work"
	exit "$code"
}
trap cleanup EXIT
trap 'exit 130' INT TERM HUP

# check NAME CMD...: runs CMD, and says whether it worked and how long it took. A function it runs isn't stopped by
# set -e, so each returns its own failures. group names the log: groups of checks run at the same time.
group=main
check() {
	local name=$1 start=$SECONDS log=$work/$group.log
	shift
	if "$@" >"$log" 2>&1; then
		echo "ok    $name ($((SECONDS - start))s)"
	else
		echo "FAIL  $name ($((SECONDS - start))s)"
		tail -20 "$log" | sed 's/^/        /'
		touch "$work/failed"
	fi
}

# The files: small ones with their own name as their content, some with names that are awkward in a URL or a listing,
# an empty one, and a large one of random bytes.
small() { # small FOLDER COUNT: half in no folder, half in two
	mkdir -p "$1/two/a" "$1/two/b"
	awk -v n="$2" -v d="$1" 'BEGIN {
		for (i = 0; i < n; i++) {
			f = i < n / 2 ? sprintf("k%06d", i) : sprintf("two/%s/k%06d", i < n * 3 / 4 ? "a" : "b", i)
			print f > (d "/" f)
			close(d "/" f)
		}
	}'
}
tree=$work/tree
small "$work/list" "$list_keys"
small "$tree" "$keys"
mkdir -p "$tree/odd/é ü"
for name in 'a+b' 'a b' "it's" '100%25' 'q?x=1&y' 'star*' '日本' 'é ü/ß'; do
	echo "$name" >"$tree/odd/$name"
done
: >"$tree/odd/empty"
head -c "$((big * 1024 * 1024))" /dev/urandom >"$tree/big.bin"
head -c $((12 * 1024 * 1024)) /dev/urandom >"$work/upload.bin"
total=$(find "$tree" -type f | wc -l | tr -d ' ')
echo "$total objects to move, one of $big MiB, and $list_keys to list: $src/ -> ${dst:-a local folder}${dst:+/}"


counted() { # counted FLAG...: du finds every object
	"$s3kor" --profile "$src_profile" du "$@" "$src-list/" | tee "$work/$group.du" || return 1
	grep -Eq "Total Objects: $list_keys\$" "$work/$group.du"
}
in_order() { # in_order URI COUNT
	"$s3kor" --profile "$src_profile" ls "$1" >"$work/$group.keys" || return 1
	[ "$(wc -l <"$work/$group.keys")" -eq "$2" ] || return 1
	LC_ALL=C sort -c "$work/$group.keys"
}
listing() {
	local pids=() p
	group=listing
	check "upload the objects to list" "$s3kor" --profile "$seed_profile" cp -q -r "$work/list/" "$src-list/"
	(group=parallel check "list in parallel" counted) & pids+=($!)
	(group=serial check "list serially" counted --no-parallel-listing) & pids+=($!)
	(group=order check "every key is listed, in byte order" in_order "$src-list/" "$list_keys") & pids+=($!)
	check "compare the listing with itself" "$s3kor" --profile "$src_profile" compare "$src-list/" "$src-list/"
	for p in "${pids[@]}"; do wait "$p"; done
}

# A copy to a local folder keeps each object's whole key, so the files land under the run's prefix.
if [ -z "$dst" ]; then
	to=("$work/copy/") copy=$work/copy/$run/src
else
	to=("$dst/" --dest-profile "$dst_profile") copy=$work/copy/$run/dst
fi
mkdir "$work/copy"
move() { "$s3kor" --profile "$src_profile" sync --output=json "$@" "$src/" "${to[@]}" | tee "$work/out"; }
nothing() { # a sync that finds nothing to do only skips
	move || return 1
	grep -q '"op":"summary","objects":0,' "$work/out" && ! grep -v '"op":"\(summary\|skip\)"' "$work/out"
}
same() { diff -r "$tree" "$copy"; }
deleted() { # sync --delete deletes the one file that only the destination has
	move --delete --max-delete 1 || return 1
	grep -q '"op":"summary","objects":0,.*"deleted":1,' "$work/out"
}
compare() { "$s3kor" --profile "$src_profile" compare "$@" "$src/" "${to[@]}"; }

the_move() {
	local p
	check "upload to the source" "$s3kor" --profile "$seed_profile" cp -q -r "$tree/" "$src/"
	check "every odd name is listed, in byte order" in_order "$src/" "$total"
	check "sync" move
	check "a second sync copies nothing" nothing
	if [ -n "$dst" ]; then
		(group=strict check "compare --checksum --strict" compare --checksum --strict) & p=$!
		check "download from the destination" "$s3kor" --profile "$dst_profile" cp -q -r "$dst/" "$work/copy/"
		wait "$p"
	fi
	check "every file is the same as the original" same
	if [ -z "$dst" ]; then
		echo extra >"$copy/extra"
	else
		echo extra | "$s3kor" --profile "$dst_profile" cp -q - "$dst/extra"
	fi
	check "sync --delete deletes what only the destination has" deleted
	check "compare finds no difference" compare
}

# Pairs of uploads of one new key at once, each told not to overwrite. When neither finds an object as it
# starts, only If-None-Match can stop the second: both writing it shows that the provider doesn't hold to it. One
# writing it proves nothing, since the other may have found the object at its first look.
race() { # race PROFILE URI
	local pids=() i n both=0 none=0 pairs=10
	for n in $(seq "$pairs"); do
		for i in 1 2; do
			"$s3kor" --profile "$1" cp --output=json --no-clobber "$tree/k000000" "$2/race$n" >"$work/$group.race$n.$i" 2>&1 &
			pids+=($!)
		done
	done
	for i in "${pids[@]}"; do wait "$i" || true; done
	for n in $(seq "$pairs"); do
		i=$(cat "$work/$group.race$n.1" "$work/$group.race$n.2" | grep -c '"op":"upload"' || true)
		case $i in
		1) ;;
		2) both=$((both + 1)) ;;
		*)
			none=$((none + 1))
			sed 's/^/        /' "$work/$group.race$n.1" "$work/$group.race$n.2"
			;;
		esac
	done
	echo "info  $group: of $pairs pairs of --no-clobber uploads at once, both wrote the object in $both, neither in $none"
}

# An upload killed part way leaves a multipart upload behind, which rm --multi-part-only has to find and abort.
# leave_unfinished makes one: it fails if each try's upload ended before it was listed, as on a very fast link.
leave_unfinished() { # leave_unfinished PROFILE URI
	local pid try listed end
	for try in 1 2 3; do
		"$s3kor" --profile "$1" cp -q "$work/upload.bin" "$2/killed$try.bin" >"$work/$group.log" 2>&1 &
		pid=$!
		listed='' end=$((SECONDS + 60))
		while [ -z "$listed" ] && [ "$SECONDS" -lt "$end" ] && kill -0 "$pid" 2>/dev/null; do
			"$s3kor" --profile "$1" ls --multi-part "$2/" >"$work/$group.left" 2>/dev/null || true
			if grep -q "killed$try.bin" "$work/$group.left"; then listed=1; fi
		done
		kill -9 "$pid" 2>/dev/null || true
		wait "$pid" 2>/dev/null || true
		"$s3kor" --profile "$1" ls --multi-part "$2/" >"$work/$group.left" 2>/dev/null || true
		if grep -q killed "$work/$group.left"; then return 0; fi
	done
	return 1
}
abort_unfinished() { # abort_unfinished PROFILE URI
	"$s3kor" --profile "$1" rm -r --multi-part-only "$2/" || return 1
	"$s3kor" --profile "$1" ls --multi-part "$2/" >"$work/$group.left" || return 1
	! grep killed "$work/$group.left"
}
uploads() { # uploads GROUP PROFILE URI
	group=$1
	race "$2" "$3"
	if leave_unfinished "$2" "$3"; then
		check "$group: abort an unfinished multipart upload" abort_unfinished "$2" "$3"
	else
		echo "info  $group: no unfinished multipart upload was listed, so aborting one wasn't tested"
	fi
}

pids=()
start the_move
start listing
start uploads source "$seed_profile" "$src-uploads"
if [ -n "$dst" ]; then
	start uploads destination "$dst_profile" "$dst-uploads"
fi
for p in "${pids[@]}"; do wait "$p" || touch "$work/failed"; done
[ ! -e "$work/failed" ]
