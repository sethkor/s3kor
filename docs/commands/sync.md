# Sync

To move a bucket from one provider to another with `sync`, follow [Moving between providers](../moving-between-providers.md).

Features available:

- [X] Sync to S3
- [X] Sync from S3
- [X] Sync S3 to S3
- [X] Copy S3 to S3 in another account with seperate credentials

`sync` copies every source object or file except one whose destination has the same size and a modification time
(Last-Modified on S3) that is newer or, unless both sides are S3, the same; or, from S3 to a local folder, a folder
marker (an empty object whose key ends in `/`) whose folder already exists. `--size-only` or `--checksum` changes that
rule ([Choosing what sync copies](#choosing-what-sync-copies---size-only---checksum)). It deletes nothing from the
destination unless given `--delete`. A file it downloads gets its object's Last-Modified as its modification time
([Modification times in sync](#modification-times-in-sync)).

```
  -q, --[no-]quiet              Print nothing but errors: --output=silent.
  -c, --concurrent=256          Maximum number of objects or files to copy at once: the main tuning knob for many small objects. Capped at 80% of the open file limit (ulimit -n). At the default --part-size, downloads of objects over 5 MiB share at most 5 parts per thread, 200 in all; uploads of files over 5 MiB run at most 28 at once, smaller ones share 512 MiB.
      --[no-]parallel-listing   List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (docs/concurrency.md)
      --sse=AES256|aws:kms      Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms. Without it, the bucket's default encryption applies.
      --sse-kms-key-id=SSE-KMS-KEY-ID
                                The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.
      --acl=ACL                 Object ACL. Without it, none is sent.
      --storage-class=STANDARD  Storage Class
      --dest-profile=DEST-PROFILE
                                Destination bucket AWS credentials/config file profile to use if different from --profile
      --[no-]accelerate         Upload to the destination bucket through S3 Transfer Acceleration, which the bucket must have enabled
      --[no-]delete             Once every copy has succeeded, delete what the destination has and the source doesn't, within the part of the destination the source maps onto (docs/commands/sync.md, Deleting with --delete). Nothing is deleted if anything failed.
      --[no-]size-only          Copy only what differs in size from its destination, whatever the modification times
      --[no-]checksum           Compare same-sized pairs by content (an S3 checksum or ETag, reading local files), not modification times (docs/commands/sync.md, Comparing with --checksum)
      --[no-]skip-archived      Skip a source object S3 won't read until it's restored (GLACIER, DEEP_ARCHIVE, an Intelligent-Tiering archive tier), with a note, rather than failing it (exit 1).
      --[no-]follow-symlinks    Follow the symbolic links in a local source folder: each is taken as the file or folder it points to, under its own name. Without it they are skipped, with a note (docs/commands/sync.md, Symbolic links).
      --include=PATTERN ...     Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (docs/filters.md).
      --exclude=PATTERN ...     Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw                Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE           Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE           Work only on objects or files of at most SIZE.
      --newer-than=WHEN         Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN         Work only on objects or files modified before WHEN.
      --start-after=KEY         Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY             Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.
      --[no-]merge-join         Compare the two sides as they are listed, in key order; --no-merge-join holds the destination's whole listing in memory instead, for a store that doesn't list keys in order (docs/commands/sync.md, Memory and key order)
      --max-bandwidth=RATE      Use at most RATE of the link, in bytes per second, e.g. 20MB/s (powers of 1,024, as sizes are): one limit for the whole run, applied to what it uploads and to what it downloads separately (docs/transfer-flags.md, Limiting bandwidth)
      --max-delete=N            With --delete, delete nothing (and exit 1) if there are more than N to delete

Args:
  <source>       file or s3 location
  <destination>  file or s3 location
```

`sync` also takes the [transfer size](../transfer-flags.md#transfer-sizes---part-size---multipart-threshold) and [object property](../transfer-flags.md#object-properties---content-type---metadata---tags-and-more) flags.

## Choosing what sync copies (--size-only, --checksum)

A source with no destination is always copied, and one whose size differs from its destination's is always copied.
For a pair of the same size:

| Mode | Copies a same-sized pair when | Misses | Costs |
|---|---|---|---|
| default | the destination is older than the source, or as old if both are S3 | an edit that keeps the size, if the destination still isn't older | nothing beyond the listings |
| `--size-only` | never | every edit that keeps the size | nothing beyond the listings |
| `--checksum` | their content differs | only what it can't compare, which falls back to the default rule (below) | a HeadObject per object, and reading the local file |

`--size-only` (as in `aws s3 sync`) suits a destination whose modification times mean nothing, such as files
restored from a backup. `--checksum` catches an edit that keeps the size, and doesn't copy a file again only because it
was touched. They can't be given together (exit `2`). A folder marker is skipped when its folder exists, whatever the
mode. `--exact-timestamps` (as in `aws s3 sync`, where a download is skipped only if the two times are equal) isn't
supported: a file of its object's size that is newer than it is kept.

## Modification times in sync

`sync` from S3 to a local folder gives each file it downloads its object's Last-Modified as its modification time, once
the file is completely written and before it has its name, as `aws s3 sync` does. So the folder shows when its files changed, and syncing it back
up copies only what you have changed since (but for the exceptions below). `cp` and `mv` leave each file the time of its
download.

- An equal time (and size) counts as up to date between S3 and a local folder, in both directions. From S3 to S3 it
  doesn't: a copy has a time of its own, in whole seconds, so an equal one can mean a source written again in the second
  it was copied.
- So a local edit that keeps the size isn't uploaded if it also leaves the file its object's exact time. S3's times are
  whole seconds, so where the file system keeps fractions of a second that takes a tool that sets the time. Where it
  keeps whole seconds (HFS+, ext3) or even ones (FAT), an edit within a second or two of the object's own time can do
  it. `--checksum` catches either.
- Where the file system can't keep the object's time exactly, the file's is rounded up, so it is never older than its
  object: on FAT that is about half of all objects, by a second.
- A file already there and up to date keeps the time it has, and a folder made for a folder marker isn't given one. So
  a file that `cp`, or an older s3kor, downloaded has the time of that download: syncing it back up uploads it.
- If the time can't be set (another user owns the file, say), the file keeps the time of its download, which is up to
  date for another sync down. A note on stderr says so, once, and the exit code isn't affected.
- Synced back up, a file whose time was rounded up or couldn't be set is newer than its object, so it is uploaded
  again. The object is then newer than the file, so in a folder synced both ways the same files can be copied on every
  round: `--checksum` or `--size-only` avoids that.
- With `--delete`, `--newer-than` and `--older-than` go by a local file's modification time: for a file `sync`
  downloaded that is its object's, not the download's.

## Comparing with --checksum

`--checksum` reads both sides of each same-sized pair only: a HeadObject (with checksums) for each object, and the
local file, at most 16 pairs at once (fewer if `--concurrent` is lower), with `--dry-run` too. What it compares, in order, using the first that both sides have:

| What the object has | Compared with | How |
|---|---|---|
| An additional checksum (CRC64NVME, CRC32C, CRC32, SHA1 or SHA256) of the whole object | a local file; an object with the same checksum | the file's checksum, computed; the two values |
| A composite checksum of N parts (`…-N`: CRC32, CRC32C, SHA1 or SHA256 uploaded in parts) | a local file; an object with the same kind | the file's checksum of each part's checksums, in the object's part size; the two values, which can show a difference only when both have the same part size |
| An ETag of 32 hex digits: one PutObject or CopyObject, unencrypted or SSE-S3 | a local file; an object with such an ETag | the file's MD5; the two ETags |
| A multipart ETag (`…-N`), unencrypted or SSE-S3 | a local file; an object with one | the MD5 of the file's part MD5s, in the object's part size; the two ETags, which can show a difference only when both have the same part size |
| SSE-KMS (or DSSE-KMS) or SSE-C, with no additional checksum: its ETag isn't an MD5 | nothing | falls back to the default rule |

Current AWS SDKs and CLIs (s3kor included), and AWS S3 itself since December 2024, give new objects an additional
checksum by default, so most recent objects on AWS S3 compare by one. The part size is read with a HeadObject for
part 1 (`PartNumber=1`), one more request per such object, and every part but the last is taken to be that size. A
file whose part count doesn't fit that size can't be compared that way. Where the values differ, s3kor reads the size of
each other part too, a HeadObject each, since an object can be uploaded in parts of uneven sizes: a difference counts only if
the parts are the same, and otherwise the pair can't be compared.

That is for up to 1,000 parts. Of an object of more, which could take 10,000 requests, only the last 16 or so are read,
and if those are the same the pair counts as different: `sync` copies it and `compare` reports it. That is wrong only for an
object whose uneven parts are all earlier ones: a `sync` from S3 downloads it on each run.

A pair that can't be compared (the table's last row, values that differ only because the part sizes differ, an object
whose HeadObject fails, such as one without `s3:GetObject`) falls back to the default rule, and `sync` prints one warning
on stderr per run naming the first such object. The summary counts each pair as copied or up to date as usual.

### Checksums of objects written in parts

On AWS, s3kor gives every object it writes in parts a CRC64NVME checksum of the whole object: uploads, copies between
accounts with `--dest-profile`, and copies made by S3 in parts (over 5 GiB). It doesn't depend on the part size, so two such
objects compare by content whatever parts each was written in, with SSE-KMS too. These keep the AWS SDK's default, a
composite CRC32, for uploads and `--dest-profile` copies in parts: a custom endpoint (an `endpoint_url`, so a VPC
endpoint's too), which may not know CRC64NVME, and a directory bucket, which doesn't have it. With
`AWS_REQUEST_CHECKSUM_CALCULATION=when_required`, s3kor asks for no particular one, and AWS S3 adds its own.

An object uploaded in parts by an earlier s3kor keeps its composite CRC32, and still compares with a local file by it.
But it shares no checksum with an object that has a CRC64NVME one, and nor does an object in parts on a custom endpoint
or in a directory bucket with one on AWS. Such a pair compares by its multipart ETags: by content when both have the
same part size, but not when either is encrypted with SSE-KMS or its ETags aren't MD5s.

**Upgrading:** in that last case, two copies that both had a composite CRC32 in the same part size could be compared
before, and a new copy of one now can't: `sync --checksum` goes by date for it, with a warning, and
`compare --checksum --strict` exits `2`. Where the older object is on AWS, uploading it again gives it the new
checksum.

## Deleting with --delete

`sync --delete` makes the destination a mirror: once the copies are done, it deletes what the destination has and the
source doesn't, within the part of the destination the source maps onto:

- local folder to S3: every key under the destination path (the whole bucket for `s3://bucket`), except keys ending in
  `/` (folder markers): a local folder walk lists files only, so it can't tell whether a marker's folder is gone.
- S3 to S3: the keys the source's prefix maps to, as the copies name them: `sync s3://a/photos/ s3://b/mirror` covers
  `mirror/`, and `sync s3://a/photos s3://b/mirror` (no trailing `/`, so the prefix is kept) covers `mirror/photos`.
- S3 to a local folder: the files under the source's prefix inside the folder (`sync` keeps each key's whole path there),
  so `sync s3://a/photos/ out` covers `out/photos/` and leaves the rest of `out` alone.

As with the listing, a prefix is plain text: `s3://bucket/photos` covers `photos2/` as well as `photos/`; end it in
`/` to mean the folder only.

Wildcards, `--include` and `--exclude` apply to the destination too ([Wildcards and filters](../filters.md#wildcards-and-filters)):
a key or file at the destination is deleted only if the source's pattern and filters select the name it would be
copied from. So `sync --delete --exclude '*.tmp' dir s3://bucket/m/` never deletes `m/x.tmp`, and
`sync --delete 's3://a/logs/*.gz' s3://b/w/` deletes only `.gz` keys in `w/` (and, as `sync` works as with `-r`,
anything in a folder named like `x.gz/`). A destination key whose source
name can't be worked out exactly (`w//x.gz`, which no copy writes) is kept.

The size and date filters apply to the destination by its own size and date: `sync --delete --older-than 30d` deletes
only destination objects over 30 days old that the source doesn't have. The copy of a source object or file they
leave out is never deleted, whatever its own size and date (and, at a local folder, whatever case or Unicode form
the file system gives its name): the source still has it, so `sync --delete --max-size
1GB` keeps `m/x` though the source's `x` has grown past 1 GiB and the copy hasn't.

The safety rules:

- Deletes start only after every copy has ended, and only if nothing failed: a failed copy, a failed or partial
  listing, or an error walking a local folder means nothing is deleted (a note on stderr says so) and exit `1`.
- From a local folder, each key's file is looked for again shortly before its delete (a batch at a time), as the walk
  may have read its folder some time before: a file moved or written there while the sync ran keeps its key (a note on
  stderr says how many), and one that can't be checked (a folder that can no longer be read, or a source folder that
  has gone) keeps its key too, as a failure. The name has to match exactly, so a file renamed only in case still has
  its old key deleted. `--max-delete` counts such keys, and `--dry-run` leaves them out of its list. The next `sync`
  uploads the file if its key needs it.
- `--max-delete N` counts the deletes first and, if there are more than `N`, deletes none of them, reports one failure
  and exits `1` (the copies have still run). `--max-delete 0` only ever copies. It needs `--delete`.
- Refused before anything is copied (exit `2`): an S3 to S3 sync within one bucket whose source and destination
  overlap (the deletes could take the source), and a local source that is a file, not a folder, or a symbolic link
  (the walk doesn't follow a linked source folder, so it would find nothing and every key in scope would go: give the
  folder it points to, or `--follow-symlinks`). With `--dest-profile`, two buckets of the same name are taken as
  different ones only when their endpoints are clearly different: public host names under different domains (the last two parts of the name),
  with AWS's own endpoints counting as one domain. Otherwise they could be one bucket, and the check applies:
  endpoints under one domain (two regions of a provider), an IP address, a name of one or two parts (`localhost`,
  `nas.lan`), or one under no public top-level domain (`.internal`, `.local`, `.svc`). As one bucket can also be
  reached through two public domains (your own domain in front of a provider, say), s3kor then lists up to 1,000 keys
  of the part that overlaps through both sides, and refuses if any has the same ETag, size and modified time on both,
  or if either listing fails. When the source is a folder inside what the deletes cover (`s3://b/new/` to `s3://b/`)
  and holds nothing, it compares that whole part instead. Two real buckets are refused too if a program wrote the
  same file to both in the same second, or if replication between them keeps modified times. The check lists the
  overlapping prefix itself (and, for an empty source folder, the destination's prefix through the source's side
  too), which a policy that allows exact prefixes only must name. The check is also made where either name is an access point's
  alias (it ends in `-s3alias`), or a directory bucket's access point (`--xa-s3`), and the two would overlap in one bucket,
  as that is another name for its bucket. In a directory bucket up to 10 of the source's objects are looked up in the
  destination by key.
- Bucket deletes go in batches of up to 1,000 keys, like `rm`, each one reported (`delete: s3://bucket/key`); a key
  S3 refuses is a failure of its own. Deleting a key in a versioned bucket adds a delete marker, as `rm` does.
- Local deletes remove regular files only, one at a time, and never through a symbolic link below the destination
  folder (the folder itself may be one): such a file is a failure instead. Folders left empty are kept.
- What a symbolic link in a local source that wasn't followed names is never deleted ([Symbolic
  links](#symbolic-links---follow-symlinks)): a key at a link's path, and every key under it (a linked folder's),
  stays, even where `--exclude` leaves the link out. Each such key gets a `kept` record (`"reason":"link"`, counted as
  the summary's `linked`, and `N not deleted (a link in the source)` in its line), and stderr a note per link.
  `compare` still reports such a key as only in the destination. With `--follow-symlinks`, a followed link's keys are
  the files it leads to, so one with no such file any more is deleted.
- A local file whose name matches, but for case, a source key that had no file of exactly its own name is kept: on a
  case-insensitive file system (macOS and Windows by default) it is the file the download just wrote. A key that had
  one keeps only that file: on a case-sensitive file system, a file `A` beside an `a` the source has is deleted, as it
  would be in a bucket, with or without `--no-merge-join` (unless a filter leaves the source's `a` out: then both
  may be kept). Also kept is a local file that is the same file as a source
  key's path under another name: names aren't Unicode-normalised, so a file whose file system stores its name in
  another form than its key (HFS+ decomposes `é` into `e` and an accent, and APFS finds a file by either form) doesn't
  match its key by name, and `--delete` asks the file system whether the two names reach one file before deleting it.
  The comparison still misses, so each sync downloads such a file again.
- On Windows, a file is stored without the dots and spaces that end its name, so the key `a.` is the file `a`: `sync` compares
  it with that file, and `--delete` keeps it.
- To a local folder, a source key that a download writes under a cleaner path (`a//b` and `a/./b` both go to `a/b`)
  and that `--include`/`--exclude` or a wildcard leaves out of the listing keeps the file at that path:
  `sync --delete --exclude 'a//b'` never deletes `a/b`. A key outside the prefix a wildcard source lists isn't seen
  at all, so it keeps nothing: with `s3://b/a/b*`, the key `a//bx` (listed from `a/b`, so never listed) doesn't keep
  a local `a/bx`, which is deleted.
- The summary counts copies, deletes and up-to-date objects separately ([Output](../output.md#output)), and `--dry-run` lists
  the deletes without making them.

## Symbolic links (--follow-symlinks)

`cp -r`, `mv -r`, `sync` and `compare` skip the symbolic links in a local source folder, and Windows directory
junctions, which are treated as links throughout. If there were any, a note on stderr says how many, and the exit code
isn't affected. A link that `--exclude` leaves out isn't counted, unless an `--include` comes after that `--exclude`: the
link may lead to a folder with files the `--include` selects. `--output=silent` has no note, except from `compare`. A source folder that is
itself a link is skipped too, with a `/` after it or not: give the folder it points to. As nothing would then be left in
the source, `sync --delete` and `compare` refuse one (exit `2`). (`aws s3 cp` and `aws s3 sync` follow links unless
given `--no-follow-symlinks`.)

With `--follow-symlinks` a link is taken as what it points to, under the link's own name: `photos/new`, a link to
`/data/2026`, is copied as `photos/new/...`. The size and date filters go by the file, not the link.

- **Outside the source folder:** a link is followed wherever it points, so a folder that others can write to can send
  any file you can read to the bucket.
- **Loops:** a link to a folder it is itself in, the source folder or one below it, isn't followed, and a note counts
  those. Only that is a loop: a folder that several links lead to is copied once under each name, so many links between
  a few folders can make many copies, and a link to a folder that holds the source folder copies the source again
  under the link's name, once.
- **Dangling links**, and any other that can't be followed, are failures (exit `1`, `2` for `compare`), each named with
  where it points, as a file that can't be read is: the rest is still copied, and `sync --delete` deletes nothing. Leave
  one out with an `--exclude` after any `--include`.
- A link to anything but a file or a folder (a device, a socket) is skipped, as such a file itself is, with a note.
- **`mv`** removes the links, never what they point to: that can be outside the source folder, or in use by something
  else. A link to a file is removed once the file is uploaded and checked. Files reached through a link to a folder all
  stay, and the link is removed once all of them have been moved; if one failed or was left out, the link stays too,
  with a note. Every removal waits until all the uploads have ended, as a link may lead to another file of the source,
  so `mv` keeps a record of each file in memory until then. A source folder that is itself a link is treated the same.
- **A folder that disappears** during the run is a failure with the flag, wherever it is, and so is a file that does in
  a folder behind a link: a link may lead to a disk no longer mounted. Without the flag they are left out.
- **`sync --delete`** keeps the keys under a link that wasn't followed ([above](#deleting-with---delete)), and as after
  any failure, deletes nothing if a folder disappears. But a linked folder that is empty when it is read, such as the
  mount point of a disk that isn't mounted, is an empty folder, whose keys go: `--max-delete` limits that.

`--follow-symlinks` is for a local source: from S3 it has no effect, and a note says so. A local destination folder that
is itself a link is always followed: `sync` and `compare` compare with the files in the folder it leads to, downloads go
there, and `sync --delete` deletes there; one that leads nowhere is a failure. A download still writes through a link in
the destination folder, though what is behind one isn't compared or deleted. Without `-r`, a link given as the source of
`cp` or `mv` is always followed, if it points to a file.

With `--files-from`, a listed path that is a link, or goes through one, needs `--follow-symlinks` too, or fails
([Working from a list of keys](../filters.md#working-from-a-list-of-keys---files-from)). No link is a loop there, as a listed path has
an end.

## Memory and key order (--no-merge-join)

`sync` and `compare` compare the two sides as they list them, rather than holding either side's whole listing first.
S3 lists keys in byte order, and a local folder is walked in that same order (`a.b` before `a/b`, as `.` sorts before
`/`), so the two listings can be joined in one pass: each key is compared once both listings have reached it. Each
side's first page decides how, as the parallel listing decides for `cp` ([Performance](../performance.md)): when it holds
part of the keys and they fall in a few folders, the first level below the source and the destination is listed once
on each side, then each folder either side has is joined by one of up to 16 workers (fewer if `-c` is lower), each
listing that folder on both sides a page at a time by the folder's own prefix (or, where a policy refuses a folder's
prefix, from the side's own). A worker with no folder left to take helps with one still being joined, by key range
(below), so a few huge folders keep all of them busy. That goes on until at least 32 folders have been joined and 3 in
4 of them prove small (under 100 keys), when the rest of the level is listed serially. When the first page holds part
of the keys and they fall in no folder, the two sides are joined by key range (below), as they are when everything on
both sides is in one folder and those keys fall in no folder inside it. Otherwise (small folders, few keys, `-c 1` or
`--no-parallel-listing`) both sides are listed serially, a page at a time each. A local side walked serially has its
next folders read ahead, up to 8 at once (fewer if `-c` is lower, none with `-c 1`).
Memory is then a few pages per worker, whatever the size of the destination, and for a local side walked serially, the
names and sizes of at most about 50,000 files and folders read ahead: at a million destination objects, S3 to S3, about
12 MiB at its peak with 4 workers, where holding the destination's listing took 96 MiB; each further worker
holds a few more pages.

**By key range:** thousands of keys in one level are cut into ranges, each joined on both sides by one of the same
workers. A worker with nothing to do takes the far part of a range being joined, at a guess made from its keys
([Concurrency](../concurrency.md)), or where a folder begins if folders follow the keys, so every key is in exactly one
range whatever the guesses, and no range waits for another. It takes a few more listing requests on each side than one
page at a time. A key range's listing that fails fails the command, and so does a store that turns out not to list in
byte order where two ranges meet. If the store ignores `start-after`, no more ranges are begun, and those that have
joined nothing yet go to the range before where they can. It isn't used with `--start-after` or `--stop-at`, or where a
local side holds a folder beside those files: both sides are then listed serially, or, inside the one folder, that
level's keys a page at a time and its folders each on their own.

A huge folder among several is split into ranges the same way, once it has given two pages and only while no other
folder waits for a worker. It is left to its one worker with `--start-after` or `--stop-at`, where a local side's folder
holds a folder of its own, or once a policy has refused a folder's own prefix. It is split at guesses made from its keys,
not at the folders inside it.

Some memory still grows:

- With `--delete`, and in `compare`, what only the destination has: the keys or files to delete or report.
- With `--delete` to a local folder, the paths of the source keys that had no file of their name yet (the new
  downloads), whose case is folded to keep a file a case-insensitive file system holds under another case
  ([Deleting with --delete](#deleting-with---delete)).
- Into a local folder that ignores case, every source key and its path ([Copy](cp.md)).
- A local folder's own entries, sorted before it is walked: a single folder of a million files holds a million names.

If the destination's listing fails part way, the copies already decided against what it listed so far have been made;
nothing is deleted, and `sync` fails (exit 1).

Some syncs hold the destination's whole listing in memory and look each source up in it, as `sync` did before:

- to or from a directory bucket, which lists its keys in no particular order;
- S3 to S3, when the source has a key just below its folder that starts with `/` (copied without it, so out of order);
- S3 to a local folder, when the source's folder isn't a path as it stands (`a//b/`), or is there under another spelling
  (`P/` for the source's `p/`, on a file system that ignores case);
- from a local source that isn't a folder.

`--no-merge-join` asks for that too, for an S3-compatible store that doesn't list keys in byte order: without it, such
a store fails the sync with "the listing's keys aren't in ascending order". Every key a listing reads is checked, but
a listing that stops early (at the end of a folder, or at `--stop-at`) can't check the keys it never reads: give
`--no-merge-join` for such a store rather than rely on the check, and `--no-parallel-listing` with it, as
`--no-merge-join` alone lists each side in parallel, which needs key order as well ([Concurrency](../concurrency.md)).
Neither flag implies the other: `--no-parallel-listing` alone still joins the two sides, as one listing each rather than folder by
folder or by key range.
