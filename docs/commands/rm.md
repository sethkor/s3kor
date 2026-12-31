# Remove - rm
```
  -q, --[no-]quiet          Print nothing but errors: --output=silent.
  -r, --[no-]recursive      Delete every key that starts with the one given: s3://bucket/logs takes logs.txt and logs-archive/ too, s3://bucket/logs/ only what is in the folder
      --[no-]all-versions   Delete all versions and delete markers
      --[no-]yes            Don't ask before -r --all-versions deletes a whole bucket's contents; it asks only on a terminal
      --[no-]multi-part     Also abort the in-progress multipart uploads of the keys rm selects
      --[no-]multi-part-only
                            Only abort the multipart uploads in progress that rm selects, and delete no object
      --upload-id=ID        With --multi-part-only, abort the upload with this ID alone (ls --multi-part gives them)
  -c, --concurrent=30       With -r, --all-versions or a wildcard: for deletes, the most requests, each of up to 1,000 objects, at once, starting at 3 and adapting to S3's throttling. A value below 16 also lists fewer folders or key ranges at once (docs/concurrency.md).
      --[no-]parallel-listing
                            List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (docs/concurrency.md)
      --version-id=ID       Delete this version of the object for good (or this delete marker: if it's the current version, the version before it becomes current), rather than adding a delete marker; without -r or --all-versions
      --include=PATTERN ... Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (docs/filters.md).
      --exclude=PATTERN ... Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw            Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE       Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE       Work only on objects or files of at most SIZE.
      --newer-than=WHEN     Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN     Work only on objects or files modified before WHEN.
      --start-after=KEY     Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY         Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.
      --files-from=FILE     Work on the keys that FILE lists (- for stdin), and on nothing else: one per line, each relative to the source, * and ? part of the key. An empty list does nothing. A listed key that isn't there counts as deleted, as S3 doesn't say. (docs/filters.md, Working from a list of keys)
      --[no-]from0          The --files-from list has a NUL after each key rather than a newline, so a key can have newlines in it.

Args:
  <S3Uri>  S3 URL
```

It is possible to remove all versions of an object recursively in a single command which is not possible with the AWS cli.
Without `-r`, `rm` deletes the one key given (with `--all-versions`, every version of that exact key); with `-r`,
every key that starts with the one given. That is as text, as for `aws s3 rm --recursive`: `rm -r s3://bucket/logs`
deletes `logs.txt` and `logs-archive/a` as well as what is in `logs/`, and `rm -r s3://bucket/logs/` only the last.
Wildcards, `--include`, `--exclude` and `--raw` narrow either ([Wildcards and filters](../filters.md#wildcards-and-filters)): `rm
's3://bucket/logs/*.gz'` deletes the `.gz` keys in `logs/` and nothing below it. `--files-from` deletes exactly the
keys a list names ([Working from a list of keys](../filters.md#working-from-a-list-of-keys---files-from)). A bucket that isn't a
bucket name is refused (exit 2). `--dry-run` lists what it would delete ([--dry-run](../output.md#--dry-run)).

`rm -r --all-versions` of a whole bucket, with no wildcard or filter, leaves nothing to bring back with `undelete`, so
on a terminal it asks first, before anything is deleted: `y` or `yes` goes on, and anything else deletes nothing (exit
`2`). `--yes` skips the question, a dry run doesn't ask, and without a terminal as stdin (a script, cron) there is no
question and the delete goes ahead. `rb --force` never asks.

`--multi-part` also aborts the in-progress multipart uploads of the keys
`rm` selects (under its prefix with `-r`, the one key without, and matching its wildcards and filters): their parts are billed until they're aborted. `rm -r
--multi-part s3://bucket/` aborts every one in the bucket. For one key (without `-r`, `--all-versions` or a wildcard), the uploads
go first: if one can't be aborted, the object stays, and if there is no object at the key, as after an upload that never finished, none is
deleted, so a versioned bucket gets no delete marker. It can't go with `--version-id` (exit `2`).

`--multi-part-only` aborts them and deletes no object. To clean up after failed uploads, look first
([`ls --multi-part`](ls.md#unfinished-multipart-uploads---multi-part)), then leave out those that may still be running:

```
s3kor --dry-run rm -r --multi-part-only --older-than 2d s3://bucket/
s3kor rm -r --multi-part-only --older-than 2d s3://bucket/
s3kor rm --multi-part-only --upload-id 2~VmFsdWU... s3://bucket/photos.tar
```

The date filters compare an upload's start. An upload ID that isn't among those selected aborts nothing, and a note says so; an
empty one is refused (exit `2`).

`--version-id` deletes one version of one object for good, as `aws s3api delete-object --version-id` does; the output
names it as `delete: s3://bucket/key (version ID)`. It needs `s3:DeleteObjectVersion` (not `s3:DeleteObject`). Given a
delete marker's ID, it removes the marker; when that marker is the key's current version, the version before it becomes
current again (for many keys, use [`undelete`](undelete.md)), but removing an older marker changes nothing that's read. An empty ID (`--version-id ""`,
say from an unset variable) is refused (exit 2), rather than taken as no flag, which would delete the current object.

Deletes go in requests of up to 1,000 objects, 3 at once to begin with: more, up to `-c`, while S3 keeps up, and fewer
when it throttles ([Concurrency](../concurrency.md)). So there is no need to lower `-c` to avoid throttling, and raising it rarely helps.

Remember when using `--all-versions` to delete all versions of an object at once, the eventual consistency model of S3 applies.

When deleting a large number of objects, the final outcome may not be reflected by `ls` immediately due to eventual consistency.
