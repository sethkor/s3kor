# Filters and key lists

## Wildcards and filters

`cp`, `mv`, `sync`, `rm`, `undelete`, `restore`, `ls`, `du` and `compare` select keys by pattern as well as by prefix
(https://github.com/sethkor/s3kor/issues/114). Quote a pattern, so the shell leaves it alone.

**Wildcards in an S3 source.** In the key of an `s3://` source:

| Pattern | Matches |
|---|---|
| `*` | any run of characters, none of them `/` (empty too) |
| `**` | any run of characters, `/` included |
| `?` | exactly one character (a whole UTF-8 character, such as `é` or U+202F), not `/` |

Everything else, `#`, `%`, `[`, `\`, spaces and other Unicode included, is a plain character of the key, compared
byte for byte (case matters, nothing is decoded or normalised). The pattern must match the whole key after its folder
(the part up to the last `/` before the first wildcard), and the listing asks S3 only for the literal start of the
pattern, so `s3://bucket/logs/2024-*.gz` lists `logs/2024-` and nothing else. A pattern that can only match keys of that
one level (no `**`, no `/` after the first wildcard, and no `-r`) lists the level alone: a folder in it, `logs/2024-old/`
say, costs one entry however much it holds
([Listing in parallel](concurrency.md#one-level-for-a-wildcard)).

```
s3kor ls 's3://bucket/logs/*.gz'          # logs/a.gz, not logs/old/b.gz or logs.gz
s3kor ls 's3://bucket/logs/**.gz'         # every .gz key under logs/, at any depth
s3kor cp 's3://bucket/report-202?.csv' .  # report-2024.csv, report-2025.csv
s3kor rm -r 's3://bucket/tmp/2024-*'      # every key in each tmp/2024-... folder, and tmp/2024-x itself
```

Without `-r`, a pattern selects the keys it matches and no others; with `-r`, also everything in a folder it matches,
as `rm -r dir/*` does in a shell (`sync` always works as with `-r`, so its `*.gz` also takes everything in a
folder named `x.gz/`). A wildcard source needs no `-r` for several keys: the pattern names them, so
`rm 's3://bucket/*.tmp'` deletes every `.tmp` key at the top of the bucket. A copy names its destinations relative
to the pattern's folder, as for a source ending in `/`: `cp -r 's3://a/logs/2024-*' s3://b/old/` writes
`old/2024-01/...`, and to a local folder `old`, the same files; but `sync` keeps each key's whole path there. `mv` with
a pattern refuses a destination in the same bucket that overlaps the pattern's folder, as `mv -r` does, since `**` could
reach what it has just written.

**`--raw`** takes `*` and `?` in an S3 key as part of the key: `rm --raw 's3://bucket/what?.txt'` deletes the key
`what?.txt` only. A destination's key is never a pattern: a `*` or `?` in it is refused (exit 2) unless `--raw` says
it's part of the key. `--version-id` names one object, so a wildcard there is refused too, and so are wildcards and filters with `cp`'s
`-` (one stream of one object). `head`, `presign` and `cat` take the key as typed. A local source is taken as typed: the shell expands wildcards in a local path, and on Windows a
`*` in it is a file name that doesn't exist.

**`--include` and `--exclude`** (repeatable) filter what a command selects, with `aws s3`'s rules: every key or file is
in until a filter matches it, and the last filter that matches decides. A pattern is matched against the key relative
to the source's folder: for an S3 source, the part after its last `/`; for a local source, the file's path below the
folder, with `/` between folders on Windows too, or a single file's name. In a filter, `*` and `?` match `/` too, as
`aws s3`'s do. `[` is refused: `aws s3` reads `[...]` as a set of characters, which s3kor doesn't support, so the
same filter would select other keys.

With `-r`, for `sync`, and for `cp` without `-r`, an S3 source with filters must end in `/` or have a wildcard, and is
refused otherwise (exit 2), whatever the destination: `aws s3` reads `s3://bucket/logs` as the folder `logs/`, while for
s3kor it is the prefix `logs`, or without `-r` the one key `logs`. `cp --version-id`, which names one key, is exempt.

```
s3kor cp -r --exclude '*' --include '*.jpg' s3://bucket/photos/ ./photos   # only the .jpg keys
s3kor sync --exclude '*.tmp' --exclude '.git/*' ./site s3://bucket/site/
s3kor rm -r --exclude '*' --include '2023-*' s3://bucket/logs/             # logs/2023-... only
```

They apply to every key the command would list, to `rm`'s or `undelete`'s one key without `-r` (an excluded key is left alone, with a
note), to `--multi-part`'s uploads, and to `sync --delete`'s deletes ([Deleting with --delete](commands/sync.md#deleting-with---delete)).

**Size and date: `--min-size`, `--max-size`, `--newer-than` and `--older-than`**
(https://github.com/sethkor/s3kor/issues/191) select by an object's size and `LastModified`, or a local file's size
and modification time, after the wildcards and `--include`/`--exclude` have selected by key. They cost no extra
requests: the listing already gives both.

- `--min-size SIZE` and `--max-size SIZE` keep what is at least or at most SIZE (both inclusive): bytes, or with
  `KB`, `MB`, `GB` or `TB`, 1024-based as `--part-size` reads them (`100MB` and `100MiB` are both 104,857,600 bytes).
- `--newer-than WHEN` and `--older-than WHEN` keep what was modified strictly after or before WHEN: a duration back
  from when the command started (`30d`, `2w`, `12h`, `90m`, `1h30m`; a day is 24 hours) or an RFC 3339 time
  (`2026-12-01T00:00:00Z`).
- Bounds that select nothing (`--min-size` over `--max-size`, `--newer-than` not before `--older-than`) are refused
  (exit 2).

```
s3kor cp -r --min-size 100MB s3://bucket/videos/ ./big            # only objects of 100 MiB or more
s3kor rm -r --older-than 30d --exclude '*' --include '*.tmp' s3://bucket/scratch/  # .tmp keys over 30 days old
s3kor sync --newer-than 7d ./site s3://bucket/site/               # only files changed this week
s3kor ls --max-size 128KiB s3://bucket/archive/                   # objects that cost more in IA than in STANDARD
s3kor rm -r --multi-part --older-than 7d s3://bucket/tmp/          # objects and uploads over a week old
```

`rm` without `-r` reads its one object's size and date with a HeadObject first, which needs `s3:GetObject` on it, or
`s3:GetObjectVersion` with `--version-id`; an object that isn't there is left alone, with a note. A `--version-id`
that names a delete marker is matched by the marker's date, with a size of 0, as `--all-versions` matches one.
`restore` without `-r` reads its one object with a HeadObject too (for its storage class as well), but an object that
isn't there fails (exit 1). `--all-versions` compares each version's own size and date, and a delete marker's date
(its size is 0): deleting a recent delete marker with `--newer-than` makes the version before it current again.
`undelete` compares the date of a key's newest delete marker, and refuses `--min-size` and `--max-size`, as a marker
has no size ([Undelete](commands/undelete.md)).
`--multi-part`'s uploads have no size yet, so only the date filters apply to them, compared with when each started;
`--min-size` or `--max-size` with `--multi-part` is refused (exit 2). For `sync`, they select the source's objects or
files, and `--delete` applies them to the destination too (below). An object or file they leave out is left out of the
summary, as one `--include`/`--exclude` leaves out is; one named on its own (a single local file, `mv` of one key,
`cp --version-id`, `rm`, `undelete` or `restore` without `-r`) gets a note.

**Key range: `--start-after` and `--stop-at`** (https://github.com/sethkor/s3kor/issues/190) bound a command to
the keys after one key and up to another: to resume a large job that stopped part way, or to split one across
several machines or terminals.

- `--start-after KEY` keeps the keys after KEY, not KEY itself. For an S3 source it goes to the listing as
  `ListObjectsV2`'s `StartAfter` (`ListObjectVersions`' `KeyMarker` with `--all-versions` and `undelete`), so the keys before it
  are never listed ([`ls --folders`](commands/ls.md#one-level---folders) may start a little before, at a folder that holds KEY).
- `--stop-at KEY` keeps the keys up to and including KEY, and the listing stops at the first page that goes past it.
  That early stop needs a listing in key order, which a general purpose bucket gives. A directory bucket (S3 Express
  One Zone, a name ending in `--x-s3`, or an access point alias for one, ending in `--xa-s3`) doesn't, so there the
  whole prefix is listed and `--start-after` isn't sent to S3; the range still keeps the same keys. On an
  S3-compatible store that doesn't sort, the listing no longer stops early from the first key out of order on, but it
  can still stop before one shows: there the range is exact only if the store lists in key order.
- KEY is a whole S3 key, the source's folder included (`logs/2024-06/`, not `2024-06/`), or for a local source a
  file's path below the source folder, with `/` (a single local file source: its name). Keys compare byte by byte (UTF-8's binary order), the order a
  general purpose bucket lists them in: `a.txt` sorts before `a/b`.
- The two together split a job with nothing done twice or missed: `--stop-at KEY` on one run, `--start-after KEY` on
  the next. A `--stop-at` that isn't after `--start-after` selects nothing and is refused (exit 2).
- They combine with the wildcards and the other filters (a key must pass all of them), and `sync --delete` deletes
  only the destination objects or files whose source key is inside the range.

```
s3kor sync --stop-at logs/2024-06/ s3://bucket/logs/ s3://backup/logs/             # one machine: before June
s3kor sync --start-after logs/2024-06/ s3://bucket/logs/ s3://backup/logs/         # another: June on
s3kor cp -r --output=chatty s3://bucket/data/ ./data                               # dies part way: the last line
s3kor cp -r --start-after data/part-01234 s3://bucket/data/ ./data                 #   names the key to resume after
```

Copies run in parallel and finish out of order, so keys just before the last one printed may not have finished:
resume from a key a little before it. Copying a key again is harmless, and `sync` copies only what differs. The
range bounds the source's listing, and in `sync` and `compare` an S3 destination's too, which is listed from where the
range's copies start to the first page past their end. A local destination folder is walked whole, and so is the listing of an S3
destination that is held in memory ([Memory and key order](commands/sync.md#memory-and-key-order---no-merge-join)).

**`?`, `#` and `%` in keys.** An `s3://` URI's key is everything after the bucket's `/`, as typed: `#` and `%` are
plain characters (`s3://bucket/a%20b` is the key `a%20b`, not `a b`), and `?` is a wildcard unless `--raw`. A bucket
name with a character a bucket can't have is refused (exit 2).

**Upgrading: `*` and `?` in a key.** Before wildcards, s3kor took a `*` in an S3 key as part of the key, and `?`
too in `du` (the other commands refused it). Now both are wildcards: `rm s3://bucket/a*b`, which deleted the one key
`a*b`, deletes every key the pattern matches, and `du s3://bucket/k*` or `du s3://bucket/k?` counts the keys that
match, not those the prefix `k*` or `k?` starts. A script naming keys that
contain `*` or `?` needs `--raw`. A pattern that matches nothing is not an error: the command does nothing and exits
`0` (`mv` and `rm` included).

## Working from a list of keys (--files-from)

`cp`, `mv`, `rm` and `restore` take `--files-from=FILE` (`-` for stdin) to work on the keys the list names and on
nothing else: to retry what an earlier run failed, to act on a set that a query or another tool chose, or to skip
listing a very large bucket when the keys are already known. Nothing is listed.

```
s3kor cp --files-from keys.txt s3://bucket/photos/ ./photos
s3kor rm --files-from keys.txt s3://bucket/photos/
find . -type f -name '*.jpg' -newer stamp | s3kor cp --files-from - . s3://bucket/photos
```

- **The list** has one key per line, in UTF-8. Each is relative to the source, taken exactly as written: with
  `s3://bucket/photos/`, the line `2026/a.jpg` is the key `photos/2026/a.jpg`. `*` and `?` are part of the key. Blank
  lines (spaces and tabs included) are skipped, the CR of a Windows line end is dropped, and there are no comments and no
  quoting. For a key with a newline in it, or one ending in a CR, give `--from0` and a list with a NUL after each key
  (as `find -print0` writes); then only an item with nothing in it is skipped.
- **An empty list does nothing** and exits `0`, as does one of only blank lines. It never means everything under the
  source. An empty file name (`--files-from ""`, an unset variable) is refused (exit `2`).
- **The source** is the folder the keys are in: a bucket, or a path ending in `/` (`s3://bucket/photos` is refused, as it
  would mean every key starting `photos` elsewhere), or for an upload a local folder. The copies are named as `-r` from
  the same source names them.
- **A listed key that isn't there** fails on its own (exit `1`), and the others go ahead. **But not with `rm`:** S3 answers a
  delete of a missing key as any other, and asking first would need a request, and read access, for each key. So such a
  key counts as deleted, as it does with `rm` of one key and `aws s3 rm`, and a versioned bucket gives it a delete
  marker. A note on stderr says so. If the list may be wrong, check it first: `s3kor --dry-run cp --files-from
  keys.txt s3://bucket/photos/ .` reads each key and fails those that aren't there; `rm`'s own `--dry-run` doesn't look.
- **A list that can't be read** is refused (exit `2`) before anything starts. If reading fails part way, the run fails
  (exit `1`): `cp` and `mv` finish the keys read so far, `rm` has deleted only whole batches of 1,000 before it, and
  `restore` restores nothing. A key the failure cut short is never used. But a command that dies while feeding `-` only
  ends the list early, which s3kor can't tell from its end: use a file, or `set -o pipefail`.
- **A local source's paths** may start with `./`. One that is absolute or goes above the source through `..` fails, as does
  one naming a folder: list the files in it.
- **Symbolic links** in a local source are followed only with `--follow-symlinks`, as with `-r`
  ([Symbolic links](commands/sync.md#symbolic-links---follow-symlinks)). Without it, a listed path that is a link, or goes through one, fails
  (exit `1`) rather than being skipped with a note, since the list names it: `find . -type f` lists none, and a retry of a
  run that had the flag needs it too. A source folder that is itself a link is refused (exit `2`), unless given with a `/`
  after it. With the flag, `mv` removes a listed link to a file, never the file. A file listed through a link to a folder is
  uploaded and stays, and so does that link, with a note, as the list may not name everything in the folder. A source
  folder that is itself a link is such a link too, with a `/` after it or not: `mv` with the flag then removes nothing.
- **A key listed twice:** `cp` skips a repeat while the same key is still being copied, so the two never write one
  file at once; a repeat further down the list, read after that copy ended, is copied again over the first. `mv` moves
  each key once and skips every repeat. For both, a note on stderr counts the repeats skipped, which don't fail the
  run. `restore` restores and counts it once. `rm` deletes it once too, but remembers only the last million keys of
  the list: a repeat further on than that is deleted again, which in a versioned bucket adds a delete marker. To have
  each key worked on exactly once, `sort -u` the list, with each path in it written one way (`./a` and `a` are one
  file).
- **Requests:** `cp`, `mv` and `restore` read each S3 key with a HeadObject first, `--concurrent` at once, billed as a
  GET. A slow `--max-bandwidth` on `cp` or `mv` lowers that ([Limiting bandwidth](transfer-flags.md#limiting-bandwidth---max-bandwidth)).
  `rm` sends only its deletes, up to 1,000 keys in each, but one alone for each key with a control character.
- **Memory** doesn't grow with the list past `rm`'s last million keys (about 60 MB), but for what `mv` and `restore`
  keep: every key they have read, and `mv`'s record of what it moves, as with `-r`, or `restore`'s plan.
- **Refused with it** (exit `2`): `-r`, wildcards in the source (give `--raw` if they're part of its name),
  `--include`, `--exclude`, the size and date filters, `--start-after`, `--stop-at`, `--version-id`, `--all-versions`,
  `--multi-part`, `--multi-part-only`, `--upload-id`, `--tar`, and `-` as `cp`'s source or destination.
  `restore --files-from -` needs `--yes`, `--status` or `--dry-run`, since its question reads stdin too. `sync` doesn't
  take a list: with `--delete`, part of a source would delete the rest of the destination. Nor does `undelete`: to undo an
  `rm` of a wrong list, give it `-r` and `--newer-than` ([Undelete](commands/undelete.md)).

To retry what failed, run with `--output=json` and pick the failed objects from its records with
[jq](https://jqlang.org): an `error` record names the object in `src` for a download, `rm` or `restore`, and in `dst` for
an upload. For an S3 to S3 copy it is `dst`, or `src` where a listed key couldn't be read; a multipart copy gives both
([JSON output](output.md#json-output)).

```
s3kor --output=json cp -r s3://bucket/photos/ ./photos > run.json
jq -r 'select(.op == "error") | .src // empty | ltrimstr("s3://bucket/photos/")' run.json > failed.txt
s3kor cp --files-from failed.txt s3://bucket/photos/ ./photos

s3kor --output=json cp -r ./photos s3://bucket/photos > run.json
jq -r 'select(.op == "error") | .dst // empty | ltrimstr("s3://bucket/photos/")' run.json > failed.txt
s3kor cp --files-from failed.txt ./photos s3://bucket/photos

s3kor --output=json cp -r s3://bucket/photos/ s3://other/backup > run.json
jq -r 'select(.op == "error") | .src // .dst // empty | ltrimstr("s3://bucket/photos/") | ltrimstr("s3://other/backup/")' run.json > failed.txt
s3kor cp --files-from failed.txt s3://bucket/photos/ s3://other/backup
```

Some errors name no object, so look at those yourself: `jq 'select(.op == "error" and .src == null and .dst == null)'
run.json`. They are a file that couldn't be opened, a listed path of a local
source that wasn't there or was refused (a link without `--follow-symlinks`, say), a listing that failed, and a whole request of `rm`'s that failed, one
error for up to 1,000 keys: run `rm` again with the list it had. For keys with newlines, use `jq --raw-output0`
(jq 1.7) and `--from0`.
