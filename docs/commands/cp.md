# Copy - cp

`--tar`, `--tar-manifest` and `--tar-split` have a page of their own: [Archiving to a tar stream](../archiving.md).

Features available:

- [X] Copy to S3
- [X] Copy from S3
- [X] Copy S3 to S3
- [X] Copy S3 to S3 in another account with seperate credentials

Please raise an issue if theres a specific feature you. would like considered or prioritised.

```
  -q, --[no-]quiet              Print nothing but errors: --output=silent.
  -r, --[no-]recursive          Recursively copy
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
      --[no-]skip-archived      Skip a source object S3 won't read until it's restored (GLACIER, DEEP_ARCHIVE, an Intelligent-Tiering archive tier), with a note, rather than failing it (exit 1).
      --[no-]follow-symlinks    Follow the symbolic links in a local source folder: each is taken as the file or folder it points to, under its own name. Without it they are skipped, with a note (docs/commands/sync.md, Symbolic links).
      --tar=FILE                With -r from S3: write the objects as one tar archive to FILE (- for stdout, or s3://bucket/key to upload it) instead of a folder. No destination argument then.
      --tar-manifest=FILE       With --tar: also write the archive's manifest to FILE (or s3://bucket/key with an S3 --tar, once the archive is uploaded).
      --tar-split=SIZE          With --tar s3://bucket/name.tar: write name-00001.tar, name-00002.tar and on, each a whole archive of up to SIZE, then name-index.json. For a source over 5 TiB, the most for one archive. SIZE needs its unit, from 1GiB to 5TiB: 1TiB is a good start.
      --version-id=ID           Copy this version of the source object rather than its current one: an S3 source naming one object, without -r or --tar
      --expected-size=SIZE      With - as the source: stdin's size, or more, e.g. 200GiB. Parts are sized to fit it in S3's 10,000 parts (without it, a stream from stdin can be 10,000 parts of --part-size, 64MiB for stdin by default: 625 GiB). The S3KOR_OPT_* storage classes choose by this size.
      --include=PATTERN ...     Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (docs/filters.md).
      --exclude=PATTERN ...     Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw                Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE           Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE           Work only on objects or files of at most SIZE.
      --newer-than=WHEN         Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN         Work only on objects or files modified before WHEN.
      --start-after=KEY         Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY             Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.
      --max-bandwidth=RATE      Use at most RATE of the link, in bytes per second, e.g. 20MB/s (powers of 1,024, as sizes are): one limit for the whole run, applied to what it uploads and to what it downloads separately (docs/transfer-flags.md, Limiting bandwidth)
      --files-from=FILE         Work on the keys that FILE lists (- for stdin), and on nothing else: one per line, each relative to the source, * and ? part of the key. An empty list does nothing. A listed key that isn't there fails on its own, and the others go ahead. (docs/filters.md, Working from a list of keys)
      --[no-]from0              The --files-from list has a NUL after each key rather than a newline, so a key can have newlines in it.

Args:
  <source>         file or s3 location, or - for stdin
  [<destination>]  file or s3 location, or - for stdout (none with --tar). Without -r, one object or file is written to this name, or into it under its own name if it is a bucket, ends in / or is an existing folder. With -r, each goes into it by its path below a source that is a local folder or ends in /.
```

`cp` also takes the [transfer size](../transfer-flags.md#transfer-sizes---part-size---multipart-threshold), [object property](../transfer-flags.md#object-properties---content-type---metadata---tags-and-more) and [overwrite](../transfer-flags.md#not-overwriting---no-clobber---if-size-differ---if-source-newer)
flags.

Without `-r`, a single source (one file, or an S3 key with no wildcard that doesn't end in `/`) takes its
destination as `aws s3 cp` does:

- A destination that names an object or file is the copy's own name: `s3kor cp s3://bucket/x.txt s3://bucket/y.txt`
  writes `y.txt`, and `s3kor cp s3://bucket/dir/x.txt ./y.txt` writes `./y.txt` (making `./y.txt`'s folder if it's
  missing).
- A destination that is a bucket, ends in `/` (or `\` on Windows), or is an existing local folder gets the copy under
  its own name: `s3kor cp s3://bucket/dir/x.txt s3://bucket/p/` writes `p/x.txt`, and into `.` writes `./x.txt`. A
  local folder named this way must exist.

From S3, only that key is copied, not others it prefixes (`x.txt.bak`), and a key that doesn't exist fails the copy (exit
1). For all the keys under a prefix, give `-r`, a source that ends in `/`, or a [wildcard](../filters.md#wildcards-and-filters) (`'s3://bucket/x.txt*'`).

**Upgrading:** in v0.30.1 and earlier, a `cp` of one key into a bucket, prefix or folder also copied every other key that it
prefixes: `s3kor cp s3://bucket/logs ./logs/` took `logs/a` and `logs.txt`, and exited 0 if there was nothing. It now copies
the key `logs` alone, as `mv` and `aws s3 cp` do, and fails (exit 1) if there is no such key. A script that relied on it needs `-r`.

Before v0.8.0 the destination was always a folder and an S3 source kept its whole key under it: the first example
wrote `y.txt/x.txt`, and `s3://bucket/dir/x.txt` into `s3://bucket/p/` wrote `p/dir/x.txt`. With `-r`, or a wildcard,
nothing changed: the destination is a folder. A version restore written for v0.7.0 or earlier, which named the bucket
(`s3kor cp --version-id ID s3://bucket/reports/q1.csv s3://bucket/`), now writes `q1.csv` at the bucket's top and
still exits 0, leaving `reports/q1.csv` as it was: name the key itself or its folder, as below.

A recursive copy of a local folder skips its symbolic links, with a note, unless given `--follow-symlinks`
([Symbolic links](sync.md#symbolic-links---follow-symlinks)).

From an S3 source that ends in `/`, a recursive copy (or one with a wildcard, from the pattern's folder) puts each object
under the destination by its path below the source, to a local folder as to S3, as `aws s3 cp --recursive` does: `s3kor cp
-r s3://bucket/photos/ out` writes `out/a.jpg` for the key `photos/a.jpg`, and `s3kor cp -r out s3://bucket/photos/` puts it
back. Without the `/`, the source is a prefix of the key's text and the whole key is kept: `s3kor cp -r s3://bucket/photos out`
writes `out/photos/a.jpg`, and `out/photos2/b.jpg` too if there is one.

An S3 to S3 `cp -r` or `sync` to a prefix inside its own source (`s3kor sync s3://bucket/ s3://bucket/backup/`) is
refused (exit `2`): the source's listing would have the copies too, so each run would copy what the last one wrote a
level deeper, to `backup/backup/`. Leave the destination out (`--exclude 'backup/*'`), or copy to another bucket or
prefix. So is `s3://bucket/photos` to `s3://bucket/photos-old/`, as the prefix `photos` has both: end the source in `/`.
A copy of a prefix onto itself, to change its storage class, say, works as it did, and `mv` refuses any overlap
([Move](mv.md)). v0.30.1 and earlier made the copies. Where the two bucket names differ but one is an access
point's alias (it ends in `-s3alias`), or the name of a directory bucket's access point (`--xa-s3`), s3kor first lists
up to 1,000 keys of the source's prefix through both, and refuses if any has the same ETag, size and modified time in
both. (Through a directory bucket, which lists its keys in no order, it lists the source alone and asks the destination
for up to 10 of its objects.) If the destination can't be listed, a note says so and the copy goes on. An alias of
another bucket that holds the same objects, written in the same second or replicated with their times, is refused too:
give that bucket's own name. `mv -r` makes this check too.

**Upgrading:** in v0.30.1 and earlier, a download by `cp` or `mv` kept each object's whole key: `s3kor cp -r
s3://bucket/photos/ out` wrote `out/photos/a.jpg`. It now writes `out/a.jpg`. So a repeated `cp -r` into a folder that an
earlier version filled downloads everything again, beside the old `out/photos/`, which it neither updates nor removes; and
a file already at `out/a.jpg` is overwritten, unless `--no-clobber` or the like keeps it. To go on with the old layout, name its
folder: `s3kor cp -r s3://bucket/photos/ out/photos`. S3 to S3 copies, `--tar` and `sync` haven't changed.

`sync` and `compare` still keep the whole key in a local folder: `s3kor sync s3://bucket/photos/ out` writes `out/photos/a.jpg`.
So to use them after a `cp -r`, give `cp` the folder they use: `s3kor cp -r s3://bucket/photos/ out/photos`, then `s3kor sync
s3://bucket/photos/ out`.

A recursive copy from S3 to a local folder creates the folder if it doesn't exist yet, as `aws s3 cp --recursive` does.
A folder marker (an empty object whose key ends in `/`, as the S3 console's "Create folder" makes) becomes a folder,
empty if nothing else is under it. `sync` from S3 to a local folder does the same, and skips a marker whose folder
already exists. A key whose `../` segments would put it outside the destination folder isn't copied: it's reported as a
failure (exit 1) and the rest are copied, as `aws s3 cp` does.

Two objects that would land on one destination aren't both copied, by `cp` or `sync`: one gets it, and the other is a
failure (exit 1) that names both, on every run, where `aws s3` leaves whichever came last.

- **Keys that a copy spells the same:** `a//b`, `a/./b` and `a/b` are one file in a local folder, and from S3 to S3
  `dir//a` and `dir/a` are one key when `dir/` is the source. The key spelled the same as its destination (`a/b`) gets
  it, if the source has one and the filters keep it. To find out, each other key (`a//b`) costs a HeadObject, unless the
  source has no such folder, which takes one listing request a folder. One that can't be read, such as an archived
  object, doesn't count: `a//b` is then copied. Folder markers (`dir//` and `dir/`, both empty) are no failure: one is
  copied, and the other is skipped. `mv` still keeps it, as a failure.
- **Keys that differ only in case** are one file in a folder that ignores case, as macOS's and Windows's do by default. The
  key spelled like the file that is already there, folder names included, keeps that file, if the source has the key and the
  filters don't leave it out; so later runs keep to what the first one settled. To find out, a key that differs from its
  file's name costs a HeadObject, unless the source has no such folder, as above. Where there is no file yet, or its name is
  neither key's, and with `--files-from`, the first key to be reached gets it. s3kor looks at the destination folder to see
  whether it ignores case (for one it has yet to make, at the folder that will be in, and for a `--dry-run` into an empty
  one, at the names above it). On Windows it always takes it to, and takes names that differ only by trailing dots or spaces
  (`a.` and `a`) as one too. Keys that differ only in Unicode
  normalisation aren't told apart from others: both are downloaded, and on macOS the last one stays.
- To copy the other one too, give it a name of its own: `s3kor cp 's3://bucket/a//b' ./other-name`.
- As after any failure, `sync --delete` deletes nothing then: leave one of the two out with `--exclude`.
- Into a folder that ignores case, and with `--files-from`, s3kor remembers the destination of every object, about 100
  bytes and its names each: a GB or more for ten million objects. Otherwise it remembers only those of keys such as `a//b`.

`--version-id` copies or downloads one version of one object, by its ID (`s3kor ls --all-versions` lists them):
the source's exact key, not the other keys it prefixes. Copying it over its own key restores it as the current
version, as `aws s3 cp` does: `s3kor cp --version-id ID s3://bucket/reports/q1.csv s3://bucket/reports/q1.csv`
(or into its folder, `s3://bucket/reports/`). `--no-clobber`, `--if-size-differ` and
`--if-source-newer` check the key's current object, not the version (so `--if-source-newer` keeps a current object
newer than the version, which on a restore it always is). Every other read of that object (the copy's source, its
metadata and tags, a download's parts) asks for that version, so the credentials need
`s3:GetObjectVersion`, and `s3:GetObjectVersionTagging` too when the version has tags (with `--no-sign-request`, the
bucket policy has to allow those to anonymous requests). A version that doesn't exist, or is a delete marker, fails
the copy (exit 1). An empty ID (`--version-id ""`) is refused (exit 2). `--all-versions` for `cp` isn't there yet.
`-v` names the version in each line (`copy: s3://bucket/k (version ID) to …`), and `--output=json` in each record's
`version_id`.

How fast this goes depends on `--concurrent` (see [Concurrency](../concurrency.md)), your bandwidth and the performance of the source drive.

If you hit the open file limit, each file that couldn't be opened is reported as a failure, the exit code is 1, and s3kor suggests
lowering `--concurrent` or raising the hard limit (`ulimit -Hn` on Linux, `kern.maxfilesperproc` on macOS): s3kor
already raises its own soft limit to the hard one.

For optimal throughput consider using a S3 VPC Gateway endpoint if you are executing s3kor from within an AWS VPC.

And remember the performance of the source storage device is important, you don't want to choke it reading lots of data at once.  Use an optimized iops device or SAN.

As well as the usual S3 storage classes, `cp` and `mv` (not `sync`) take some additional classes:
* `S3KOR_OPT_IA`: `STANDARD_IA` for objects of 128 KiB or more, `STANDARD` below
* `S3KOR_OPT_GLACIER`: `GLACIER` for objects of 12 KiB or more, `STANDARD` below
* `S3KOR_OPT_DEEPARCHIVE`: `DEEP_ARCHIVE` for objects of 4 KiB or more, `STANDARD` below

These additional storage classes instruct s3kor to optimise the storage class based on the source object/file size.  Doing
this when copying the object/file removes the need for a lifecycle transition event to do the transition for you which can become
very expensive when you have a bucket with a lot of objects.  With stdin (`-`) as the source, they go by
`--expected-size` instead ([Streaming stdin and stdout](#streaming-stdin-and-stdout--)).

## Streaming stdin and stdout (-)

`-` as `cp`'s source uploads stdin to one object, and as its destination writes one object to stdout (as `cat`
does), so s3kor fits in a pipeline:

```
pg_dump mydb | zstd -T0 | s3kor cp - s3://bucket/backups/mydb.sql.zst
s3kor cp s3://bucket/backups/mydb.sql.zst - | zstd -d | psql mydb
```

- **Upload from stdin:** a stream that ends within `--multipart-threshold` (5 MiB by default) goes in one PutObject;
  a longer one goes as a multipart upload as it arrives. Its size isn't known up front, and S3 takes at most 10,000
  parts, so the parts are larger than a file's: **64 MiB by default, so a stream of up to 625 GiB fits**. If you know
  about how large it is, or an upper bound, give `--expected-size` (as with `aws s3 cp -`): the parts are then sized to
  fit it before anything is uploaded, at least 5 MiB (or `--part-size`), up to 5 TiB, s3kor's limit for a stream (a
  larger `--expected-size` is refused). `--part-size` alone sets them yourself:

  | Part size | Largest stream | Memory (about) |
  |---|---|---|
  | 5 MiB (`--part-size 5MiB`) | 48.8 GiB | 110 MiB |
  | 16 MiB | 156 GiB | 128 MiB |
  | 64 MiB (the default for stdin) | 625 GiB | 256 MiB |
  | about 524 MiB (what `--expected-size 5TiB` gives) | 5 TiB | 2.0 GiB |

  Up to `-c` parts are in flight, but no more than 100 MiB of them and at least 2, so memory is about (parts in
  flight + 2) times the part size: the parts being sent, one being filled, and the transfer manager's spare, or more
  with a `--multipart-threshold` above the part size, since the first read holds up to the threshold whole. A stream
  that outgrows 10,000 parts fails when it gets there, and the upload is aborted: stdin can't be read again, so give
  `--expected-size` (or a larger `--part-size`) when it may.
- **Aborted, not left behind:** an upload that fails, or is interrupted (Ctrl-C, SIGTERM, SIGHUP), aborts its
  multipart upload, so no parts are left to pay for; a second Ctrl-C ends s3kor at once. A signal s3kor's parent
  ignores stays ignored if it's SIGHUP or SIGINT, so `nohup` and a script's background jobs aren't aborted by the hangup or a Ctrl-C they were
  shielded from.
- **A stream that ends early is uploaded:** s3kor can't tell a stream that ended early from one that finished. If the
  command feeding it fails (`pg_dump` exits 1), stdin just ends and what it wrote is uploaded, over the object that was
  there. That can happen on Ctrl-C too, if the command feeding it exits and s3kor reads the end of stdin before its own
  interrupt arrives. `set -o pipefail` (bash and zsh) tells you afterwards, too late to keep the old object, so for
  backups write each run to a new key (`backups/mydb-$(date +%F).sql.zst`), add `--no-clobber`, or turn on bucket
  versioning, and check the exit status.
- **Object properties:** `--content-type`, `--metadata`, `--tags`, `--cache-control` and the rest apply as to a
  file's upload, as do `--sse`, `--acl`, `--storage-class`, `--accelerate` and `--dest-profile`. With no file name to
  guess from, the Content-Type is `application/octet-stream` unless `--content-type` gives one; with
  `--no-guess-mime-type` none is sent, so the object gets S3's default, as a file's upload does. The `S3KOR_OPT_*`
  storage classes choose by `--expected-size`, since a stream's own size isn't known up front, and are refused (exit
  `2`) without it. It's an upper bound, so it must be over the size the class starts at (128 KiB for `S3KOR_OPT_IA`,
  12 KiB for `S3KOR_OPT_GLACIER`, 4 KiB for `S3KOR_OPT_DEEPARCHIVE`): at or under that the stream may be too small for
  it, so choose the class yourself. A stream that turns out smaller than that size still gets the class
  `--expected-size` chose.
- **Overwriting:** `--no-clobber` works: a destination that exists is kept without reading stdin, and one created while
  the stream uploads is kept by the conditional write (`If-None-Match`), the upload aborted. An endpoint without
  conditional writes fails the copy then (exit 1): stdin can't be read again to write it without the condition.
  `--if-size-differ` and `--if-source-newer` are refused (exit `2`): stdin has no size or time to compare.
- **Download to stdout:** the object is fetched in ranges of `--part-size` (5 MiB by default), up to `-c` at once but
  no more than 100 MiB of them and at least 2, so memory is about that many ranges (100 MiB at the default, 2 parts
  at a `--part-size` over 50 MiB), each pinned to the ETag a HeadObject gave so they are all of one version, and written in order.
  `--version-id` reads that version. S3 gives no checksum for a byte range, so TLS is the only check in transit. A
  range that fails part way, after its retries, can't take back what stdout already has: the copy fails (exit 1)
  and what was written is truncated. A pipe closed by its reader (`| head`) ends s3kor at once: on Linux and macOS by SIGPIPE (exit 141, which `set -o
  pipefail` reports), on Windows with a write error (exit 1).
- **Output:** with `-` as the destination, stdout carries the object and nothing else: what `--output` prints and every
  message go to stderr, and the default mode follows whether stderr is a terminal. s3kor refuses to write an object to a
  terminal (exit `2`), as binary data can leave it unusable: redirect or pipe it, or use `s3kor cat --force`. `cp` has
  no `--force` (to most, `cp -f` means overwrite). With stdin as the
  source, stdout carries the report as for any upload.

`-` names one object on the other side, `s3://bucket/key` (not a prefix ending in `/`), and is refused (exit `2`) with
`-r`, `--tar`, `--dry-run` (a stream can't be shown without reading or writing it), wildcards, `--include` and
`--exclude` (give `--raw` for a key with `*` or `?`), and `-` on both sides;
`--version-id` is refused with stdin as the source, and `--expected-size` with anything else; with `-` as
the destination, `--no-clobber`, `--if-size-differ`, `--if-source-newer`, `--dest-profile` and `--multipart-threshold`
(the object is always read in ranges of `--part-size`) are refused too. An empty argument (an unset variable, say)
stays an error: only `-` means stdin or stdout. For `cp`, `-` after `--` is stdin or stdout too (`cp -- - s3://…`); to
copy a local file named `-`, give `./-`. `mv` and `sync` don't stream: for them a `-` after `--` is a local file named
`-`.

## Transfer Acceleration
`--accelerate` sends uploads to the destination bucket through its
[S3 Transfer Acceleration](https://docs.aws.amazon.com/AmazonS3/latest/userguide/transfer-acceleration.html) endpoint,
for `cp` and `sync` alike, so the destination bucket must have Transfer Acceleration enabled (which needs a
DNS-compatible bucket name without dots). Downloads from a source
bucket never use it. An S3 to S3 copy with the same credentials for both buckets runs inside AWS, so the flag has no
effect there; with `--dest-profile` the objects are downloaded and uploaded again, and the upload is accelerated. Where
the flag has no effect, s3kor says so on stderr (unless the output is silent).

## Supports different AWS account credentials for source and destination buckets

If you ever need to copy objects to an account which you don't own and need a seperate set of AWS credentials to access it, s3kor is perfect for the job.  For S3 to S3 with different AWS credentials, objects must be downloaded from the source first and then uploaded.  To cater for large objects and to limit memory usage this is done in parts of 5 MiB (or `--part-size`; larger for objects over about 48.8 GiB, to stay within S3's 10,000 parts: about 524 MiB at 5 TiB), up to 20 at once for one object, and all the objects share a budget of 500 MiB of parts, or 5 parts where those are larger ([Concurrency](../concurrency.md)). An object up to the multipart threshold is copied whole instead, up to `--concurrent` at once, and held in memory twice over while it uploads, so these share a budget of 512 MiB ([Concurrency](../concurrency.md)); with a `--multipart-threshold` over 256 MiB, an object larger than that is copied with no other of these beside it, and holds twice its size, briefly about three times. The parts' memory is used again for later parts; what the objects copied whole held is freed by Go's garbage collector, which can lag, so expect a copy of many objects to use more memory than its budgets.

## Progress Bar Behaviour
`cp`'s size bar follows a large object's parts as they move: uploads and downloads of objects over 5 MiB, server-side S3 to S3 copies of objects over 5 GiB, and every S3 to S3 copy with `--dest-profile`. Smaller objects move it once each is done. A part already moved stays on the bar if its object then fails, so after failures the bar can show more than was copied; the summary counts finished objects only. `sync` shows only the files bar.

## S3 to S3 Large objects over 5GB
Large objects S3 to S3 are supported. The copy happens inside S3, which copies each part at about 100 MiB/s whatever its
size, so `s3kor` copies in parts of 128 MiB, up to 64 at once per object. Between two buckets in one region, 5.5 GiB took
2.2 seconds, against 65 with the 5 GiB parts of v0.31.1 (medians of 3 in one run, 2026-12-31). Up to 5 parts at once are
an object's own, and up to 59 more come from a pool of 512 that all the objects being copied share (a smaller one where
the open file limit is low). An object over about 1.2 TiB is copied in larger parts, to stay within S3's 10,000.
`--part-size` doesn't change these copies.

## ACL
Sets the ACL for the object when the command is performed, which needs `s3:PutObjectAcl` ([IAM permissions](../permissions.md#iam-permissions)).  Only accepts values of `private`, `public-read`, `public-read-write`, `authenticated-read`, `aws-exec-read`, `bucket-owner-read` and `bucket-owner-full-control`

Without it no ACL is sent: S3 then makes the object `private`, or in a bucket with ACLs turned off, the default for new buckets, leaves access to the bucket's policy. That holds for a copy too, which doesn't keep the source object's ACL. A [directory bucket](#directory-buckets-s3-express-one-zone) takes no ACL.

## Encryption (--sse, --sse-kms-key-id)
`--sse AES256` encrypts what is written with S3's own keys (SSE-S3), `--sse aws:kms` with the account's AWS-managed KMS key, and `--sse-kms-key-id` with the KMS key it names.

Without either flag no encryption is asked for, so the bucket's default encryption applies: SSE-S3 on AWS unless the bucket is set to another. A copy gets it too, whatever encryption the source object has. A flag takes precedence over the bucket's default, so `--sse AES256` writes SSE-S3 objects to a bucket that defaults to SSE-KMS.

**Upgrading:** earlier versions of s3kor sent `AES256` and the ACL `private` with every write (except to a directory bucket), whether or not the flags were given. `--sse AES256` and `--acl private` still send them. Without the flags:

- In a bucket that defaults to SSE-KMS, new objects are now encrypted with KMS, so writing them needs `kms:GenerateDataKey` on the key (and `kms:Decrypt` for an upload or copy in parts), and reading them `kms:Decrypt`.
- A bucket policy that refuses a write without the `x-amz-server-side-encryption` header (or without `x-amz-acl`) now refuses these: give the flag, or on AWS drop that rule, since AWS S3 encrypts every new object anyway.
- An S3-compatible store that encrypted objects because of that header, but doesn't by default, now stores new objects unencrypted: give `--sse AES256` there to keep them encrypted.

## Storage Class
The type of storage to use for the object. Valid choices are: `STANDARD`, `REDUCED_REDUNDANCY`, `STANDARD_IA`, `ONEZONE_IA`, `INTELLIGENT_TIERING`, `GLACIER`, `DEEP_ARCHIVE`, and for `cp` and `mv` the `S3KOR_OPT_*` classes [above](#copy---cp).

Defaults to `STANDARD`

## Directory buckets (S3 Express One Zone)
`cp`, `mv` and `sync` write to a directory bucket (`--x-s3`) as to any other, but for what S3 doesn't take there:

- No storage class is sent unless you give `--storage-class ONEZONE_IA` (the class of a directory bucket in a Local
  Zone), so an object gets the bucket's own class. Giving `--acl`, `--tags` or any other `--storage-class` is
  refused before anything is written.
- If you give `--sse` or `--sse-kms-key-id`, S3 wants it to match the bucket's default encryption.
- An S3 to S3 copy of an object that has tags fails, since the copy can't keep them. (Where s3kor can't see the tags,
  without `s3:GetObjectTagging` on the source, a `cp` or `sync` that uploads or copies in parts leaves them out.)
- S3 lists a directory bucket only by whole folders. For a source or destination that doesn't end in `/`, one object's
  key included, s3kor lists everything in the folder it is in, subfolders too, and picks out what matches: for
  `s3://bucket--x-s3/file.txt`, the whole bucket (`ls --folders` lists only that folder's own level). That takes longer, and more list requests, the more there is.

The credentials need `s3express:CreateSession` on the bucket ([IAM permissions](../permissions.md#iam-permissions)).
