# Disk usage - du

`s3kor du s3://bucket/prefix` adds up the objects under the prefix, matched as `ls` matches it (`s3://bucket/photos`
counts `photos/` and `photos.txt` alike), and prints the totals as `aws s3 ls --summarize` does:

```
Total Objects: 3
   Total Size: 42
```

It lists a large prefix by folder, or a flat one by key range, 16 at once ([Concurrency](../concurrency.md);
`--no-parallel-listing` lists one page at a time), and every version (`--all-versions`) one
page at a time.

```
      --[no-]humanize       Sizes in binary units (KiB, MiB, GiB), rather than bytes
      --[no-]group-by-storage-class
                            A line for each storage class, then the totals
      --[no-]all-versions   Count every version of each object, not only the current one (delete markers have no size and aren't counted)
      --[no-]multi-part     Count the multipart uploads in progress under the prefix too: how many, and the size of their parts so far, which are billed, on lines of their own after the totals
      --[no-]parallel-listing
                            List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (docs/concurrency.md)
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
  <S3Uri>  s3://bucket or s3://bucket/prefix
```

`--group-by-storage-class` prints a line per storage class, sorted by name, before the totals:
`GLACIER: Objects: 1, Size: 2048`. With `--all-versions`, an object deleted in a versioned bucket (whose current
version is a delete marker) still counts its old versions.

`--multi-part` also counts the [unfinished multipart uploads](ls.md#unfinished-multipart-uploads---multi-part) under the
prefix, whose parts are billed as storage though no listing of objects shows them. The object totals stay as they are,
and two lines follow them:

```
$ s3kor du --multi-part --humanize s3://my-backups/
Total Objects: 3
   Total Size: 4.1 TiB
Unfinished Uploads: 1
        Parts Size: 1.6 TiB
```

For all that a versioned bucket stores, add `--all-versions`. With `--group-by-storage-class` the uploads have a line
per class too (`DEEP_ARCHIVE: Uploads: 1, Size: 1759218604442`), before their totals: it's the class the object will
have, and until then `GLACIER` and `DEEP_ARCHIVE` parts are billed at `STANDARD`'s rate. It lists each upload's parts (one request per
1,000 parts, 16 uploads at once, or one with `--no-parallel-listing`), and where it can't, `du` prints no totals and
exits `1`. `--min-size` and `--max-size` are refused with it, and the date filters compare when an upload started. An
upload that completes while `du` runs may be counted as an object as well.
