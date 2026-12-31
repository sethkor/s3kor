# List - ls
`ls` prints the key of every object under the prefix, one per line, all the way down, with no sizes or dates (so a
script can read it): `--long` adds those, and `--folders` lists one level, its folders and the objects beside them. Its output is in key order (S3's UTF-8 binary order; a directory bucket's
listing has none), though it lists a large prefix by several key ranges at once
([Concurrency](../concurrency.md); `--no-parallel-listing` lists one page of 1,000 keys at a time). `--output=json` gives each object's size, date, ETag, storage class and, with
`--all-versions`, version ID ([JSON output](../output.md#json-output)). Remember S3 has prefixes, not directory paths, so `s3://bucket/a` matches
`a/b` and `ab` alike. `ls 's3://bucket/logs/*.gz'` lists only the keys that match
([Wildcards and filters](../filters.md#wildcards-and-filters)).

With no argument, `ls` lists the buckets of the account your credentials are for, one name per line:

```
$ s3kor ls
my-backups
my-photos
```

`--long`, or `--output=json`, adds each bucket's creation date and Region. The flags that select keys (`--all-versions`, `--include`,
`--exclude`, `--raw`, the size and date filters, `--start-after`, `--stop-at`), `--folders` and `--humanize` are refused without a bucket, and so is
`--no-sign-request`, except with a custom endpoint. `-c` and `--detect-region` have no effect there. Any Region gives
the whole list, so with none set `ls` asks `us-east-1`; AWS GovCloud (US) and China credentials don't work there, so
set one of their own Regions ([Tested with](../../README.md#tested-with)). Directory buckets (S3 Express One Zone) aren't in the list: S3
lists those with a separate API and permission.

You can list all versions if you like, the version id is outputted first:

```
      --[no-]all-versions   List all versions
      --[no-]multi-part     List the multipart uploads in progress under the key or prefix, not the objects: when each started, its storage class, parts, size so far, upload ID and key
  -l, --[no-]long           Before each key, its modification time (UTC), size in bytes and storage class, with tabs between (docs/commands/ls.md); without an S3 URL, each bucket's creation date and Region
      --[no-]humanize       With --long, sizes in binary units (KiB, MiB, GiB), rather than bytes
      --[no-]folders        List one level only: the folders directly under the prefix, each ending in /, and the objects beside them
  -c, --concurrent=30       Maximum number of key ranges of a large prefix to list at once, beside the first (never more than 16).
      --[no-]parallel-listing
                            List a large prefix by several key ranges at once, still printed in key order; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (docs/concurrency.md)
      --include=PATTERN ... Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (docs/filters.md).
      --exclude=PATTERN ... Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw            Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE       Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE       Work only on objects or files of at most SIZE.
      --newer-than=WHEN     Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN     Work only on objects or files modified before WHEN.
      --start-after=KEY     Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY         Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.

Args:
  [<S3Uri>]  S3 URL. Without one, ls lists your buckets.
```

### Dates and sizes (--long)

`ls --long` (`-l`) puts the modification time (UTC), the size in bytes (`--humanize`: in binary units, as `du` gives them) and the storage
class before each key, with tabs between. The key is last, as it may hold anything:

```
$ s3kor ls -l --humanize s3://my-photos/2024/
2026-12-01T03:04:05Z	50.9 KiB	STANDARD	2024/a.jpg
2026-12-01T03:04:07Z	1.6 GiB	GLACIER	2024/raw.tar
```

With `--all-versions`, the version ID comes before the key, and a delete marker has `-` for its size and
`DELETE_MARKER` for its storage class. Without an S3 URL, each bucket's creation date and Region come before its name. A `-` also stands
for a date (or Region) the server doesn't send. `--output=json` already has all of it, with sizes in bytes, so `--long` and `--humanize` are refused with it, as they are
with `--multi-part`, whose lines have their own.

### One level (--folders)

`ls --folders` lists what is directly under the prefix, as `aws s3 ls` does: the folders (S3's common prefixes), each
ending in `/`, and the objects beside them. It asks S3 for that level alone, so on a large bucket it is far quicker than listing
everything. Names are whole keys, in key order, one page of 1,000 at a time:

```
$ s3kor ls --folders s3://my-photos/
2023/
2024/
index.html
$ s3kor ls --folders -l s3://my-photos/
-	-	FOLDER	2023/
-	-	FOLDER	2024/
2026-12-01T03:04:05Z	1204	STANDARD	index.html
```

A prefix is matched as plain `ls` matches it, so `s3://my-photos/2024` gives `2024/` itself, and `s3://my-photos/2024/` what is
in it. A folder made in the S3 console is an empty object whose key ends in `/`: `ls --folders s3://my-photos/2024/`
lists `2024/` itself first if it has one, as plain `ls` does. It is an object, not a folder below, and `-l` or `--output=json` tells the two apart.

How it goes with the other flags:

- `--include` and `--exclude` match a folder by its name below the source's folder, with its `/`: `--exclude '2023/*'` leaves `2023/` out, and
  `--exclude '*.html'` leaves out no folder. They don't look inside a folder: `--exclude '*' --include '*.jpg'` leaves
  out every folder, whatever it holds.
- A wildcard matches folders with or without the `/`, so `'s3://my-photos/202?'` lists `2023/` and `2024/`, and
  `'s3://my-photos/*/'` the folders alone. One that looks below the level (`**`, or a `/` with more after it) is refused (exit `2`).
- `--start-after` and `--stop-at` keep a folder that could hold a key inside the range: `--start-after 2024/` still lists `2024/`.
- `--min-size`, `--max-size`, `--newer-than` and `--older-than` are refused, as a folder has no size or date of its own, and
  so are `--all-versions` and `--multi-part` (exit `2`).
- `--output=json` gives a folder a record of its own, `"op":"folder"` with its `src` and `key`, and counts them in the summary's
  `folders`, apart from `objects`.
- In a directory bucket (S3 Express One Zone), the listing is in no order, and S3 also gives a folder that holds only an
  unfinished multipart upload.

It needs `s3:ListBucket` with a delimiter: under a policy that denies it, `ls --folders` fails (exit `1`).

### Unfinished multipart uploads (--multi-part)

A multipart upload that never finished, because s3kor or another tool was killed or its credentials expired, leaves
its parts in the bucket. They're billed as storage until the upload completes or is aborted (for `GLACIER` and
`DEEP_ARCHIVE` at `STANDARD`'s rate, not the archive's), and no listing of objects shows them. [`du
--multi-part`](du.md) adds them up, and `ls --multi-part` lists them, one per line with tabs between: when it started, its storage class, its parts and their size so
far, its upload ID and its key:

```
$ s3kor ls --multi-part s3://my-backups/
2026-12-22T10:41:07Z	DEEP_ARCHIVE	3121 parts	1.6 TiB	2~VmFsdWU...	photos.tar
```

An upload still running is listed too: `--older-than 2d` lists only those that started before then. Wildcards, `--include`,
`--exclude` and the key range work as for objects, but `--min-size`, `--max-size` and `--all-versions` are refused. It
asks for each upload's parts (one request per 1,000 parts, `-c` uploads at once). Where those can't be listed, the upload has
a `-` for its parts and size, and `ls` exits `1`. A
[lifecycle rule](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html)
can abort them for you. `rm --multi-part-only` does too ([Remove](rm.md)); plain
`rm --multi-part` also deletes the objects it selects.
