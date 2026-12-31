# Output, JSON and exit codes

## Errors and exit codes

Errors go to stderr. The exit code is:

- `0`: success.
- `1`: the command ran, but some or all objects failed (each failure is listed, then how many there were). A source
  file that can't be opened or read counts as a failed object, and so does a link `--follow-symlinks` can't follow.
  Output of `ls`, `du`, `head` or `--output=json` that can't be written (a full disk) exits `1` too, but `compare`'s,
  in any form, exits `2`: its `1` says that the two sides differ.
- `2`: a usage or setup error, found before any object was touched: bad arguments, an AWS profile that can't be
  loaded, a local path that doesn't exist, or a bucket that can't be found while detecting its region; and
  `restore`'s refusals after its plan, before any restore is requested (a missing `--days`, a declined question). A failure
  found later, such as a bucket listing refused or not found with `--region` given, exits `1`.

A run that is interrupted (Ctrl-C, SIGTERM, SIGHUP) ends by that signal, so a shell gives 128 and its number (`130` for
Ctrl-C), but on Windows, once a transfer has started, it exits `1`. It first removes its unfinished downloads ([Downloaded files](transfer-flags.md#downloaded-files))
and aborts the multipart uploads in flight, of uploads and copies, whose parts S3 would otherwise keep, and bill for: up to
about half a minute, if S3 is slow to answer. If S3 refuses an abort, stderr has the `s3kor rm --multi-part-only`
command that does it. A second Ctrl-C ends s3kor at once, and leaves the parts, as `kill -9` does; so can an interrupt at the
moment an upload is being created. `s3kor ls --multi-part` lists them.

A bucket listing that fails part way still copies what was listed before the failure, then exits `1`. `sync` to a
bucket transfers nothing if the destination bucket can't be listed, since there is nothing to compare against. `sync`
from a bucket also counts errors walking the local destination folder as failures. `sync --delete` deletes nothing
after any failure ([Deleting with --delete](commands/sync.md#deleting-with---delete)).

`compare` has its own meaning for them: `0` when the two locations match, `1` when they differ, and `2` for any
error, a failed listing included ([Compare](commands/compare.md)).

An archived source object (`GLACIER`, `DEEP_ARCHIVE`, or an Intelligent-Tiering archive tier) can't be read until it's
restored: S3 refuses it with `InvalidObjectState`. `cp`, `mv` and `sync` count it as a failed object and carry on with
the rest, and `cat` fails. Either way the exit is `1`, with a note on stderr giving how many objects were archived and
in which storage class, from S3's error (`s3kor: 2 objects are archived (DEEP_ARCHIVE: 1, GLACIER: 1) ...`; an
Intelligent-Tiering object as `INTELLIGENT_TIERING (ARCHIVE_ACCESS)`). A store that doesn't give the class in its
error gets the list of classes that can be archived instead; alongside known ones, it counts as `class not given`.
Restore them first ([`s3kor restore`](commands/restore.md); a restore takes hours), then run the
command again. `head` works on an archived object.

`--skip-archived` on `cp`, `mv` and `sync` skips such an object instead: a note on stderr for each one, naming its
class where S3's error gives it (`s3kor: s3://bucket/key: skipped: DEEP_ARCHIVE, ...`, otherwise `skipped: archived,
...`), and nothing written for it (a local file it would have replaced is left as it was), and it isn't a failure, so
the exit is `0` if nothing else failed and `sync --delete` still runs. `mv` keeps its source. The summary counts it
(`1 skipped (archived)`; in `--output=json`, a `skip` record with `"reason":"archived"`, its `storage_class` where
known, and the summary's `archived`). It lets a copy of a bucket that holds a few archived objects succeed. It doesn't
apply to `cp s3://... -`: an empty stream would pass for an empty object.

## Output

`--output` chooses what `cp`, `mv`, `sync`, `rm`, `undelete`, `restore` and `rb --force` print on stdout (`ls` prints its listing, or with
`--output=json` its records; `compare` its differences, or with `--output=json` their records ([Compare](commands/compare.md)); `mb`, `rb`, `du`, `head` and `presign` print their result as described on [each one's page](commands/README.md), and
refuse `--output=json`):

![pretty, chatty, summary and silent output, recorded against a local S3 server](output-demo.gif)

| Mode | Prints | Default |
|---|---|---|
| `pretty` | Progress bars (files, and bytes for `cp`; drawn live on a terminal only), then a summary | when stdout is a terminal |
| `summary` | The summary line only | when stdout isn't a terminal: a pipe, a file, a cron or CI log |
| `chatty` | A line per object, as the aws CLI does, then a summary | with `-v` |
| `silent` | Nothing: errors only, on stderr | with `-q` |
| `json` | A JSON object per line, for scripts ([JSON output](#json-output)) | |

Off a terminal the default is `summary`, not a line per object: a copy of millions of objects would otherwise write
millions of lines into a cron or CI log. Ask for the lines with `-v` or `--output=chatty`.

To keep a record in a file, redirect stdout. That alone gives the summary; add `-v` for a line per object. Errors go
to stderr, so add `2>&1` to put them in the same file, or `2>` a file of their own:

```
s3kor cp -r photos s3://bucket/photos > copy.log                        # the summary line only
s3kor cp -r -v photos s3://bucket/photos > copy.log 2>&1                # a line per object, the summary and any errors
s3kor cp -r -v photos s3://bucket/photos > copy.log 2> copy-errors.log  # errors in a file of their own
```

That file is a record of what was done. To find out why something went wrong, ask for s3kor's own debug log too,
with `--debug`, in a file of its own ([Logging](#logging)):

```
s3kor cp -r -v --debug --log-file=debug.log photos s3://bucket/photos > copy.log 2>&1
```

`-q` (`--quiet`) is `--output=silent` and `-v` (`--verbose`) `--output=chatty`. `--output` wins over both, and `-q`
over `-v`. A debug log is a separate thing, `--debug` ([Logging](#logging)).

chatty's lines:

```
upload: photos/a.jpg to s3://bucket/photos/a.jpg
download: s3://bucket/photos/a.jpg to photos/a.jpg
copy: s3://bucket/photos/a.jpg to s3://other/photos/a.jpg
copy: s3://bucket/photos/a.jpg (version 3HL4kqtJlcpXroDTDmJ.rmSpXd3dIbrHY) to s3://other/photos/a.jpg
delete: s3://bucket/photos/a.jpg
delete: s3://bucket/photos/a.jpg (version 3HL4kqtJlcpXroDTDmJ.rmSpXd3dIbrHY)
undelete: s3://bucket/photos/a.jpg
```

A line names the S3 source's version where one was given: the version `cp --version-id` copied or downloaded, or the
one `rm --all-versions` or `--version-id` deleted.

`sync` prints no line for an object already up to date, nor `cp` for one its `--no-clobber`, `--if-size-differ` or
`--if-source-newer` kept. The summary, in summary, pretty and chatty alike, gives the objects copied, their size, the
time taken and the average speed, then how many were deleted (`sync --delete`), up to date (`sync`), not overwritten
(`cp`) and failed, where there were any. Deletes alone (`rm`) read `Done: 12 objects deleted in 1.2s`:

```
Done: 1204 objects, 3.1 GiB in 42.17s (75.3 MiB/s), 3 deleted, 18 up to date, 2 failed
```

### --dry-run

`--dry-run` (before or after the command) makes `cp`, `sync`, `rm`, `undelete` and `restore` list, compare and report as usual, but copy,
delete, abort, restore and create nothing: not even a missing local destination folder. Chatty lines start `(dryrun)`, as the
aws CLI's do, the summary starts `Dry run` instead of `Done`, says `to delete` for `deleted` and gives no speed, and a note on stderr says nothing will
be changed. `rm --multi-part` counts the uploads it would abort apart from the objects, with their parts and
size (`Dry run: 1 multipart upload to abort (3121 parts, 1.6 TiB) in 420ms`). A dry run still checks what it can without
changing anything (a key that would land outside a local folder still fails), but not what only the write would find,
such as a file that can't be read or a bucket that refuses the write. `mv`, `cp --tar`, `mb` and `rb` refuse `--dry-run` (exit `2`) rather than run for real.

```
s3kor --dry-run sync -v --delete photos s3://bucket/photos
(dryrun) upload: photos/new.jpg to s3://bucket/photos/new.jpg
(dryrun) delete: s3://bucket/photos/gone.jpg
Dry run: 1 object, 2.1 MiB in 310ms, 1 to delete, 1203 up to date
```

The errors themselves go to stderr, then the exit code says how it went ([Errors and exit codes](#errors-and-exit-codes)).
pretty colours the summary's `Done` and failures on a terminal, unless `NO_COLOR` is set (to anything but empty) or
`TERM` is `dumb`. On Windows it turns on the console's virtual terminal processing for that, and leaves colour off
where the console refuses it. Notes such as a flag having no effect go to stderr, except in silent mode.

`rm` and `undelete` delete in batches of up to 1,000 keys or markers; a key S3 refuses within a batch (`AccessDenied`,
say) is reported as a failure with its own error, and exits `1`. A request that fails as a whole deletes none of its
keys, and is a failure of each: stderr has the error once, with the first three keys and how many more there are, and
`--output=json` an `error` record for every one.

### JSON output

`--output=json` prints one JSON object per line ([JSON Lines](https://jsonlines.org)) on stdout, for `cp`, `mv`,
`sync`, `rm`, `undelete`, `restore` and `ls`: one per object (or, for `ls` with no argument, bucket, for `ls --folders`, folder too, and for `ls --multi-part`, upload) listed, aborted (`rm --multi-part`, `--multi-part-only`), copied, moved, skipped, kept, deleted, undeleted or restored (or, with `--dry-run` on `cp`, `sync`, `rm`, `undelete` or `restore`, that would be), one per error, then a summary, always last; `restore` starts with a `plan` record, and `restore --status` gives a `status` record per archived object. Nothing
else goes to stdout: no progress bars, no colour. Errors are also printed on stderr as in every mode, notes go to
stderr, and the exit codes are the same ([Errors and exit codes](#errors-and-exit-codes)).

```
$ s3kor --output=json cp -r s3://bucket/photos/ photos
{"schema":3,"op":"download","src":"s3://bucket/photos/a.jpg","dst":"photos/a.jpg","size":52133}
{"schema":3,"op":"error","src":"s3://bucket/photos/b.jpg","error":"photos/b.jpg operation error S3: GetObject, ... AccessDenied ..."}
{"schema":3,"op":"summary","objects":1,"bytes":52133,"skipped":0,"kept":0,"deleted":0,"failed":1,"seconds":0.412}
$ s3kor --output=json ls s3://bucket/photos/
{"schema":3,"op":"list","src":"s3://bucket/photos/a.jpg","key":"photos/a.jpg","size":52133,"mtime":"2026-12-01T03:04:05Z","etag":"9b2cf535f27731c974343645a3985328","storage_class":"STANDARD"}
{"schema":3,"op":"summary","objects":1,"bytes":52133,"skipped":0,"kept":0,"deleted":0,"failed":0,"seconds":0.087}
```

Every object has `schema` and `op`; a field that doesn't apply is left out.

| Field | In | What |
|---|---|---|
| `schema` | every object | The schema's version, `3` (what changed [from `2`](#upgrading-schema-3), and [from `1`](#upgrading-schema-2)). It goes up when a script that read the old output could now get a wrong answer: a field or an `op` is removed, a field changes meaning, a count covers less or more than it did, a value moves from one `reason` to another, or a kind of record stops being written. New fields, new `op` values and new `reason` values for cases that weren't reported before can be added without it, so ignore what you don't know. |
| `op` | every object | `upload`, `download`, `copy`, `move` (`mv`: copied, checked, source deleted), `skip` (`sync`: already up to date; with a `reason`, skipped for that reason instead), `kept` (`cp`: the destination exists and `--no-clobber` or an `--if-*` flag kept it; `sync --delete`, with `reason` `link`: a key not deleted because a symbolic link in the local source names it or a folder it's under), `delete`, `abort` (`rm --multi-part` or `--multi-part-only`: a multipart upload), `undelete` (`undelete`: a key brought back), `restore` (`restore`: a restore requested), `plan` (`restore`: what it would restore, first, before any), `status` (`restore --status`: one object's state), `list` (`ls`), `folder` (`ls --folders`: a folder, with its `src` and `key` alone), `bucket` (`ls` with no argument), `multipart_upload` (`ls --multi-part`), `error` or `summary` |
| `src` | objects, `error` | What was copied, skipped, deleted or listed: a local path or `s3://bucket/key` (for a `link` record, the link's path). In an `error`, the S3 object a download or multipart copy read, or that `rm` couldn't delete or `undelete` bring back, or a `--files-from` key that couldn't be read, where the failure is one object's |
| `dst` | `upload`, `download`, `copy`, `move`, `kept`, `error` | Where it went (`FILE:name` for `--tar FILE`, `s3://bucket/key:name` for one to S3). In an `error`, the S3 object an upload or copy was writing |
| `size` | objects but `delete` and `undelete` | Bytes (a `kept` object's: the source's; with `reason` `link`, the destination's). Not in a `delete` (rm doesn't know it), an `undelete`, a `skip` with `no_version` or a delete marker |
| `version_id` | `delete`, `copy`, `download`, `kept`, `list`, `error` | The version deleted (`rm --all-versions` or `--version-id`), copied or downloaded (`cp --version-id`), listed (`ls --all-versions`) or refused |
| `key` | `list`, `folder`, `multipart_upload` | The key (a folder's ends in `/`), without the bucket |
| `bucket`, `created`, `region` | `bucket` | The bucket's name, when it was created (RFC 3339 in UTC) and its Region; the last two left out where the server doesn't send them |
| `upload_id`, `started`, `parts` | `multipart_upload`, `abort` | The upload's ID, when it started (RFC 3339 in UTC) and how many parts it has so far; its `size` is their bytes. An `abort` has no `started`, and `parts` and `size` only under `--dry-run`. `parts` and `size` are left out where the parts couldn't be listed |
| `mtime` | `list` | Last modified, RFC 3339 in UTC |
| `etag` | `list` | The ETag, without the quotes S3 puts round it. Not an MD5 for an object uploaded in parts or encrypted with KMS |
| `storage_class` | `list`, `multipart_upload`, `skip`, `restore`, `status` | `STANDARD`, `STANDARD_IA`, … as S3 gives it (on a `restore` or `status` record, or a `skip` with one of `restore`'s reasons, the object's, from its HeadObject); on an archived skip, the class from S3's error (without an Intelligent-Tiering access tier), left out where the error gives none |
| `is_latest` | `list` with `--all-versions` | Whether this is the key's current version |
| `delete_marker` | `list` with `--all-versions` | `true` for a delete marker |
| `error` | `error` | The error, as stderr gives it (a refused `sync --max-delete` is one, with no `src`) |
| `reason` | `skip`, `kept`, `status` | On a `kept` record, `link` (`sync --delete`: kept for a symbolic link in the local source). On a `skip`, why it was skipped when it wasn't up to date: `archived` (`--skip-archived`: S3 won't read it until it's restored; such a record has no `size`), `no_version` (`undelete`: the key has a delete marker but no version left to bring back), or `restore`'s: `already_restored` (a restored copy is there to read), `expiry_extended` (restored between the plan and its `RestoreObject`, whose 200 means S3 moved that copy's expiry to `--days`), `in_progress` (a restore is under way) or `not_archived` (an object that left its archive tier after the plan, its `storage_class` then the one it has now; the plan's own not-archived objects get no record, only the count). On a `status` record, the archived object's state: `already_restored`, `in_progress` or `not_started` |
| `archive_status`, `expiry` | `status` | `restore --status`: an Intelligent-Tiering object's archive tier (`ARCHIVE_ACCESS`, `DEEP_ARCHIVE_ACCESS`), and a restored copy's expiry, RFC 3339 in UTC; each left out where there is none |
| `markers` | `undelete`, `summary` | The delete markers `undelete` removed from the key, and from all of them (to remove, with `dry_run`); in the summary of `ls --all-versions`, those listed, which aren't in `objects`. Left out of the summary when there were none |
| `dry_run` | `upload`, `download`, `copy`, `delete`, `abort`, `undelete`, `restore`, `plan`, `summary` | `true` under `--dry-run`: the object would be copied, deleted, undeleted or restored, and nothing was changed. Never on a skip or kept record, which changes nothing either way; left out otherwise |
| `objects`, `bytes` | `summary`, `plan` | Objects done (listed, for `ls`; restores requested, for `restore`; to restore, in a `plan`) and their bytes; skipped, kept and deleted ones not included |
| `estimate` | `plan` | `--estimate`'s: `{"currency":"USD","region":...,"total":...,"complete":...,"items":[...]}`. Each item has `storage_class` (and `archive_status`), `part` (`retrieval`, `requests` or `restored copy`), `quantity` (GB, or requests), `usage_type` (the one priced, as listed, or the one looked for), and either its `unit`, `price_per_unit` and `cost`, or `no_estimate` and why. `complete` is false when a part has no price, so `total` is a lower bound. Without an estimate at all: `no_estimate` and why, and no `total`. No `estimate` field after a failed listing, or for a restore it refuses (without `--dry-run`) |
| `tier`, `days`, `days_needed`, `classes` | `plan` | `restore`'s plan: the tier and `--days` it would use (`days` left out when not given), how many of the objects need `--days`, and the objects to restore by class: `[{"storage_class":"GLACIER","objects":2,"bytes":128}]`, Intelligent-Tiering's with its `archive_status` |
| `buckets` | `summary` | Buckets listed (`ls` with no argument, whose `objects` and `bytes` are `0`); left out otherwise, and when that is refused before it lists |
| `folders` | `summary` | Folders listed (`ls --folders`, whose `objects` and `bytes` are the objects beside them); left out otherwise, and when that is refused before it lists |
| `uploads` | `summary` | Uploads listed (`ls --multi-part`, whose `objects` is `0` and `bytes` their parts' size); left out otherwise, and when that is refused before it lists |
| `deleted` | `summary` | Objects deleted (`rm`, `sync --delete`; to delete, with `dry_run`) |
| `aborted` | `summary` | Multipart uploads aborted (`rm --multi-part` or `--multi-part-only`; to abort, with `dry_run`); left out when there were none |
| `undeleted`, `no_version` | `summary` | `undelete`'s: keys brought back (to bring back, with `dry_run`; not in `objects`), and keys skipped because they have no version left (not in `skipped`; left out when there were none) |
| `skipped`, `kept`, `failed` | `summary` (`failed` in a `plan` too) | Objects up to date (`sync`), objects not overwritten (`cp --no-clobber`, `--if-*`), and failures (in a `plan`, the objects its HeadObjects couldn't read; left out when none) |
| `archived` | `summary` | Objects `--skip-archived` skipped; left out when there were none. Not in `skipped` or `failed` |
| `linked` | `summary` | Keys `sync --delete` didn't delete because a symbolic link in the local source names them or a folder they're under; left out when there were none. Not in `kept` |
| `requested`, `already_restored`, `expiry_extended`, `in_progress`, `not_archived`, `not_started`, `earliest_expiry` | `summary`, `plan` | `restore`'s summary: restores requested (to request, with `dry_run`; `bytes` is their size), then the objects that needed none: already restored, expiry extended (S3 answered the restore with a 200), a restore in progress, not archived; each left out when there were none. A `plan` has `already_restored`, `in_progress`, `not_archived` and `earliest_expiry`. `--status`'s summary has all but `requested` and `expiry_extended`, with `not_started` (archived, no restore asked for), even when `0`. `earliest_expiry` (RFC 3339, UTC) is when the first restored copy lapses, where there is one |
| `seconds` | `summary` | Time taken |

#### Upgrading: schema 3

`schema` went from `2` to `3` for two counts:

- **The summary of `ls --all-versions`**: its `objects` counts the object versions listed, and its new `markers` the
  delete markers, which `objects` counted too before. Add the two for the old number. Each delete marker still has its own
  `list` record.
- **`rm`, `undelete` and `sync --delete`, when a delete request fails as a whole**: there is an `error` record for each of its up
  to 1,000 keys, with its `src`, and `failed` counts each. Before, there was one record with no `src`, counted once.

Everything else is as it was, so a script that checks `schema == 2` can accept `3` for it unchanged.

#### Upgrading: schema 2

`schema` went from `1` to `2` for `restore`'s records alone; every other command's output
(`cp`, `mv`, `sync`, `rm`, `ls`, `compare`) is as it was, so a script that checks `schema == 1` can accept `2` for
them unchanged. For `restore`:

- An object already restored is a `skip` (`already_restored`), not a `restore`, and restore no longer extends its
  expiry. A `RestoreObject` that S3 answers `200 OK` is a `skip` with its own reason, `expiry_extended`, so the
  summary's `already_restored` no longer counts those.
- An object that isn't archived gets no `skip` record each, only its count in the `plan` and `summary`.
- A `GLACIER` or `DEEP_ARCHIVE` object overwritten or moved to another class since the plan is a `skip`
  (`not_archived`, with the class and size it has now), not an `error`, so `failed` no longer counts it.
- An Intelligent-Tiering object with an archive status is archived even if its `Restore` header says a restore
  finished (it was archived again since): it's restored, not skipped as `already_restored`, and `--status` reports it
  `not_started`.

The first two shipped in v0.15.0 with `schema` still `1`.

An error found before anything starts (exit `2`: a missing local source, say) still gives its `error` and a summary
on stdout. One found while reading the arguments (an unknown flag) or opening `--log-file` gives only its message on
stderr. `--output=json` with `--tar -`, with `-` as `cp`'s destination, and with `cat` is refused (exit `2`): stdout carries the archive or the object there. So is it with `mb`,
`rb` (`--force` too), `du`, `head` and `presign`, which print their own result (`head`'s is JSON already).

## Logging

Logged errors always go to stderr. A log file is written only when you ask for one:

- `--log-file=PATH` appends an info-level log to `PATH` (created, owner-only on Unix, if it doesn't exist).
- `--debug` makes the log debug level: to `--log-file` if given, otherwise to stderr, whatever `--output` is.
  Each retry gets a line, `retry`, with its `operation`, error `code`, the `attempt` that failed and
  the wait before the next (`wait_ms`), which shows whether S3 is throttling. Each request that got a connection
  gets a line too (one that failed before it had one gives only its error, unless it's a listing's): when
  it started (`at_ms`), how long it took with its retries (`ms`: until the response's headers, so a download's
  doesn't count reading the object), and whether its connection was `reused` or new (with its TLS handshake's
  `tls_ms`). A listing's line is `list request`, with its prefix, delimiter, start-after, keys and folders; any
  other's is `s3 request`, with its `operation`.

The AWS SDK's own warnings go to that log only, with messages starting `AWS SDK:`, so without `--log-file` or
`--debug` they aren't shown. They are about requests it carries on with; one that fails still gives its error.

`-v` (`--verbose`) writes no log: it only asks for a line per object ([Output](#output)). Nothing is written to the
temp folder. When a log file is written, s3kor says where on stderr (`s3kor: logging to …`); it can hold bucket names
and object keys, so delete it when you're done.
