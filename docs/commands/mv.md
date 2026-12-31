# Move - mv

`mv` is `cp` (in every direction: up, down, and S3 to S3 server-side), and then, object by object, it checks the copy
and deletes the source: the copy must have the source's size (a HeadObject of an S3 destination, the file's size on
disk for a download). In a versioned bucket the delete adds a delete marker, as `aws s3 mv` does, so older versions
stay. A recursive move from a folder deletes its files but leaves its folders.

```
  -q, --[no-]quiet              Print nothing but errors: --output=silent.
  -r, --[no-]recursive          Recursively move
  -c, --concurrent=256          Maximum number of objects or files to copy at once: the main tuning knob for many small objects. Capped at 80% of the open file limit (ulimit -n). At the default --part-size, downloads of objects over 5 MiB share at most 5 parts per thread, 200 in all; uploads of files over 5 MiB run at most 28 at once, smaller ones share 512 MiB.
      --[no-]parallel-listing   List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (docs/concurrency.md)
      --sse=AES256|aws:kms      Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms. Without it, the bucket's default encryption applies.
      --sse-kms-key-id=SSE-KMS-KEY-ID
                                The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.
      --acl=ACL                 Object ACL. Without it, none is sent.
      --storage-class=STANDARD  Storage Class
      --include=PATTERN ...     Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (docs/filters.md).
      --exclude=PATTERN ...     Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw                Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE           Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE           Work only on objects or files of at most SIZE.
      --newer-than=WHEN         Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN         Work only on objects or files modified before WHEN.
      --start-after=KEY         Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY             Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.
      --[no-]no-clobber         Never overwrite: a destination that exists is kept (an atomic conditional write to S3).
      --[no-]if-size-differ     Overwrite a destination that exists only if its size differs from the source's.
      --[no-]if-source-newer    Overwrite a destination that exists only if the source was modified after it.
      --[no-]skip-archived      Skip a source object S3 won't read until it's restored (GLACIER, DEEP_ARCHIVE, an Intelligent-Tiering archive tier), with a note, rather than failing it (exit 1).
      --[no-]follow-symlinks    Follow the symbolic links in a local source folder: each is taken as the file or folder it points to, under its own name. Without it they are skipped, with a note (docs/commands/sync.md, Symbolic links).
      --version-id=VERSION-ID   Refused (exit 2): a move of one version would delete it for good. Run cp --version-id, then rm --version-id.
      --max-bandwidth=RATE      Use at most RATE of the link, in bytes per second, e.g. 20MB/s (powers of 1,024, as sizes are): one limit for the whole run, applied to what it uploads and to what it downloads separately (docs/transfer-flags.md, Limiting bandwidth)
      --files-from=FILE         Work on the keys that FILE lists (- for stdin), and on nothing else: one per line, each relative to the source, * and ? part of the key. An empty list does nothing. A listed key that isn't there fails on its own, and the others go ahead. (docs/filters.md, Working from a list of keys)
      --[no-]from0              The --files-from list has a NUL after each key rather than a newline, so a key can have newlines in it.

Args:
  <source>       file or s3 location
  <destination>  file or s3 location. Without -r, one object or file is written to this name, or into it under its own name if it is a bucket, ends in / or is an existing folder. With -r, each goes into it by its path below a source that is a local folder or ends in /.
```

`mv` also takes the [transfer size](../transfer-flags.md#transfer-sizes---part-size---multipart-threshold), [object property](../transfer-flags.md#object-properties---content-type---metadata---tags-and-more) and [overwrite](../transfer-flags.md#not-overwriting---no-clobber---if-size-differ---if-source-newer) flags.

Where each object goes is as `cp` puts it. Differences from `cp`, for safety:

- Without `-r`, an S3 source moves that one key only, or with wildcards the keys they match
  ([Wildcards and filters](../filters.md#wildcards-and-filters)). A bucket or a key ending in `/` without `-r` or a wildcard is refused (exit 2).
- Two sources that would land on one destination aren't both moved: the first to be reached gets it, and the other is
  reported as a failure and kept. That's keys a local path makes one file (`a//b` and `a/b`), and, for a download, keys differing only
  in case (one file on macOS's and Windows' default file systems) or by a name's trailing dots and spaces (`a.` and `a`,
  one file on Windows); both are compared that way on every OS, so on Linux a few safe moves are refused. Keys differing
  only in Unicode normalisation (`é` as one character or as `e` and an accent) are one file on macOS but aren't compared
  that way: moving both to a Mac loses the first. mv keeps every destination it has claimed until it ends, about 100
  bytes plus both names per object, so a move of ten million objects needs a GB or more for them.
- An S3 URI's key is taken as typed: `#` and `%` are part of it, and `?` and `*` are wildcards unless `--raw`, so
  `mv 's3://bucket/report?.csv' .` moves every key that matches. A bucket that isn't a bucket name is refused (exit 2).
- Without `-r`, a key that doesn't exist fails (exit 1), as with `aws s3 mv`; a wildcard pattern that matches
  nothing moves nothing and exits `0`.
- An object that would be copied onto itself (`mv s3://bucket/k s3://bucket/`) is neither copied nor deleted: it's
  reported as a failure (exit 1), so flags that change the object (`--metadata-directive REPLACE`, `--metadata`,
  `--tags`, `--storage-class`, `--sse`) don't rewrite it. This compares bucket names as typed, so an access point alias
  for the source's bucket gets past it, and the copy is made. Then, for a move between two bucket names, mv heads the
  source before deleting it, and keeps it (a failure, exit 1) if its version is the one the copy made (a versioned
  bucket) or it has been written since it was listed (to the second): the copy landed on the source itself, or
  someone else replaced it. In a bucket without versioning, a copy within the same second as the source's own last
  write isn't caught. That check costs one HeadObject of the source per object moved between two bucket names. It is
  sent at the same time as the HeadObject that checks the copy, so the two take one round trip, and the delete waits
  for both.
- An S3 to S3 move copies headers and tags as `cp` does, and an object changed during its copy fails (412) and is kept.
  An object over 5 GiB is copied in parts, which carry its tags only if they can be read: S3 gives the tag count only
  to a caller with `s3:GetObjectTagging` on the source, so mv reads the tags of every such object (one
  GetObjectTagging more for an untagged one), and if that read is refused the object isn't copied and its source is
  kept (a failure, exit 1). Give mv that permission, or `--tags`. An endpoint without tagging (501) has none to lose.
- A recursive move, or one with wildcards, within one bucket whose source and destination prefixes overlap
  (`s3://bucket/a/` into `s3://bucket/a/sub/`, or into the bucket's root; for a pattern, its folder) is refused
  (exit 2) before anything is copied.
- A copy that fails, or that the check finds the wrong size or can't read, keeps its source and counts as a failure,
  as does an uploaded file whose size or modification time has changed since it was opened (an edit within the file
  system's timestamp resolution, a second or two on HFS+ and FAT, that keeps the size isn't seen). A symbolic link
  given as the source uploads its target, and the link is removed; the target stays. `mv -r` skips the links in a
  folder, or with `--follow-symlinks` does the same for each ([Symbolic links](sync.md#symbolic-links---follow-symlinks)).
- An S3 source's delete is conditional on the version copied: it sends `If-Match` with the ETag of the version read (a
  download) or copied (S3 to S3), so an object overwritten between its copy and the delete isn't deleted. It's kept as
  it is now and reported as a failure (`412 Precondition Failed`; exit 1), and its copy, of the older data, stays at the
  destination; run mv again to move the new one. One being written at the same moment fails too
  (`409 ConditionalRequestConflict`); any other error is reported as it is. On AWS the condition is checked against the
  object's current version, the one the delete marks deleted in a versioned bucket, and it needs `s3:GetObject` on the
  source as well as `s3:DeleteObject` (mv's copy needs that read anyway). An S3-compatible endpoint that doesn't
  implement `If-Match` on deletes (`501 Not Implemented`) gets the delete again without it, as `--no-clobber`'s write
  does; unlike that, mv then sends no more conditions for the rest of the run, and says so once (not with `-q`), except
  for a source already found gone (next item). Without the condition, or on an endpoint that ignores the header, an object
  overwritten in between loses the newer data, as with `aws s3 mv` (in a versioned bucket it stays as an older version).
- An S3 source that is already gone when mv comes to delete it counts as moved: its copy has been checked, and usually
  mv's own first delete worked but its answer was lost, so it was sent again. mv can't tell that from someone else
  deleting the object during the move, or overwriting it and then deleting it, so it doesn't report those: the copy is of
  the version mv read, and newer data written in between is gone (in a versioned bucket it stays as an older version).
  If the delete is answered 412, mv sends a HeadObject to see whether the source is still there. A `404` for anything but
  the key (its bucket is gone, say) is still a failure, and so is a source found gone by the check above, between two
  bucket names, where the delete can't be conditional (no ETag, or a `501`): mv never sends that key a delete without
  `If-Match`, which could delete an object written there since. An endpoint that ignores the header can't be told
  apart, and does delete one.
- `--version-id` is refused (exit 2): a move of one version would copy it and then delete that version for good. Run
  `cp --version-id` to copy it, check the copy, then `rm --version-id` to delete it.
- `--no-clobber`, `--if-size-differ` and `--if-source-newer` work as for `cp`, but an object they keep isn't moved:
  it's reported as a failure (exit 1), naming the destination that was kept, and its source is kept too.
- No `--dest-profile`, `--accelerate` or `--tar`.
- With `--no-sign-request`, each delete is unsigned too: from a bucket that doesn't allow anonymous deletes, every
  object is copied and then kept, and mv exits 1.

`-v` (or `--output=chatty`) prints `move: <source> to <destination>` for each object moved.
