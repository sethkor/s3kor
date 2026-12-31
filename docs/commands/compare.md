# Compare - compare

`compare SOURCE DESTINATION` reports what differs between two locations without copying anything: a local folder and
a bucket, either way round, or two buckets (with `--dest-profile` for the destination's credentials). It lists both
sides as `sync` does, maps each source key onto the destination as `sync` would copy it, and reports each key as:

- only in the source,
- only in the destination: what `sync --delete` would delete, within the part of the destination the source maps
  onto,
- differing: a different size, or with `--checksum` different content, compared as [`sync
  --checksum`](sync.md#comparing-with---checksum) compares it (an S3 checksum or ETag, reading local files),
- the same: counted, and printed only with `-v`.

Modification times are never compared: with `--checksum`, a same-sized pair that can't be compared by content (an
SSE-KMS or SSE-C object with no additional checksum, two objects in parts of different sizes with no checksum of the
whole object in common, an object whose part
count doesn't fit its first part's size, a part size the server won't give) is the same by size alone, with a warning
on stderr, where `sync` would fall back to size and modification time. `--strict` (with `--checksum` only) makes each
such pair a failure instead, named on stderr (exit `2`), for a gate that must see every pair's content: a plain
`--checksum` stays usable on an SSE-KMS bucket. A HeadObject that fails, or a local file that can't be read, is a
failure (exit `2`), not a pair called the same, and so is a key that a download would refuse, as `sync` reports it:
one that would land outside the local folder (such as `../x`), or one that doesn't end in a file name (such as
`a/..`). The exit code is `0` when the two match, `1` when they differ and `2` for any error, so a script can use it
as a gate after a migration or a restore:

```
s3kor compare -q photos s3://bucket/photos || echo "photos and the bucket differ, or compare failed"
```

It prints a line for each difference in every text mode (summary, pretty and chatty: no progress bars), then a
summary:

```
differs: photos/a.jpg and s3://bucket/photos/a.jpg (size 4096, 2048)
only in source: photos/new.jpg
only in destination: s3://bucket/photos/old.jpg
Compared 120 keys in 1.2s: 117 the same, 1 differ (4.0 KiB), 1 only in source (3.1 KiB), 1 only in destination (2.0 KiB)
```

`-q` prints nothing on stdout; errors and warnings, such as `--checksum`'s fallback, still go to stderr. `--output=json` gives a record for each difference (`op` `differs`, `only_source` or
`only_dest`; with `-v`, `same` too), with `size` (a pair's is the source's) and, for `differs`, `dst_size`, then a
summary: the fields every summary has (`objects` and `bytes` count every key compared; `skipped`, `kept` and
`deleted` are 0), and `same`, `differs`, `only_source` and `only_dest` with the bytes of each (`same_bytes` and so on).
Wildcards, `--include`/`--exclude`, the size and date filters and `--start-after`/`--stop-at` select keys as they do
for `sync` ([Wildcards and filters](../filters.md#wildcards-and-filters)). Give it `--follow-symlinks` if the copy had it. A local
source must be a folder. After any failure other than a `--strict` one, nothing is reported as only in the destination, since the source may not have been
listed in full. `--dry-run` is refused: `compare` changes nothing.

```
  -q, --[no-]quiet              Print nothing but errors: --output=silent. The exit code still says whether they match.
  -c, --concurrent=30           Maximum number of objects to work on at once; --checksum compares at most 16 at once.
      --[no-]parallel-listing   List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (docs/concurrency.md)
      --dest-profile=DEST-PROFILE
                                Destination bucket AWS credentials/config file profile to use if different from --profile
      --[no-]checksum           Compare same-sized pairs by content (an S3 checksum or ETag, reading local files), as sync --checksum does; without it, pairs are compared by size alone
      --[no-]strict             With --checksum, a same-sized pair that can't be compared by content (docs/commands/sync.md, Comparing with --checksum) is a failure, exit 2, rather than the same by size alone
      --[no-]merge-join         Compare the two sides as they are listed, in key order; --no-merge-join holds the destination's whole listing in memory instead, for a store that doesn't list keys in order (docs/commands/sync.md, Memory and key order)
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

Args:
  <source>       file or s3 location
  <destination>  file or s3 location
```
