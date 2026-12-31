# Highlights

- **Many small objects, fast:** each object is mostly a round trip, and s3kor runs 256 at once by default (`-c`).
- **Huge objects, fast:** up to 20 parts of one object at once, or 64 for a copy inside S3, which copied 5.5 GiB in about
  2 seconds ([Performance](performance.md)).
- **Large prefixes listed in parallel:** `cp`, `mv`, `rm`, `rb --force`, `sync` (both sides), `restore` and `du` list a large prefix by folder
  (or, without folders, by key range),
  up to 16 at once: `du` of 100,000 keys in 16 folders takes under 1 s rather than about 7 s
  ([Performance](performance.md)). `ls` lists one by key range too, and still prints in key order.
- **Memory stays bounded** in `cp`, whatever the bucket size or `-c`: objects stream, and part buffers are capped
  (about 1 GB for downloads, 1.5 GB for uploads, 1 GB with `--dest-profile`, at the default part size). See [Concurrency](concurrency.md). `sync`
  and `compare` join the two sides as they list them rather than holding the destination's listing: about 12 MiB at a
  million destination objects, where holding it took 96 MiB (about 100 B an object). With `--delete` or in `compare`
  they also hold what only the destination has ([Memory and key order](commands/sync.md#memory-and-key-order---no-merge-join)).
- **Cross-account copy and sync** with `--dest-profile`: the destination bucket gets its own credentials, region and
  endpoint.
- **Server-side copy of objects over 5 GiB** between buckets with the same credentials, in 128 MiB parts, up to 64 at once;
  nothing passes through your machine (with `--dest-profile`, every object does).
- **Archives of sources over 5 TiB:** `cp -r --tar s3://...` streams a bucket into a tar archive in S3 with no disk, and
  `--tar-split` makes a numbered, indexed set of a source over 5 TiB, in memory that doesn't grow with it
  ([guide](large-archives.md)).
- **Consistent copies:** an S3 to S3 copy, or a tar archive, takes each object from the version that was listed: one
  overwritten mid-copy fails rather than mixing two versions. An S3 to S3 copy keeps metadata, headers and tags, or
  sets them from flags (`--metadata-directive REPLACE`, `--tags`). `cp --no-clobber`, `--if-size-differ` and
  `--if-source-newer` keep a destination that exists rather than overwrite it.
- **Built to keep going:** a request the server throttles (SlowDown, any other 503 of S3's own but a restore's
  `GlacierExpeditedRetrievalNotAvailable`) is retried 30 times, backing off up to 5 minutes (a batch of deletes 119
  times, up to 5 seconds: [Concurrency](concurrency.md)), with no shared retry quota, so a burst of errors across
  thousands of parallel transfers doesn't leave later requests without retries. Other
  transient errors (a 500, a dropped connection) get 9 retries, backing off about 25 seconds in all, so a server that
  fails every write ends the copy with its error rather than leaving it running for most of an hour. The other side of
  that: a network outage longer than about half a minute fails the files in flight (run the sync again).
- **The whole AWS SDK for Go v2 configuration:** every credential source it knows (SSO, assume-role and
  `credential_process` profiles, web identity, container credentials including EKS Pod Identity, instance roles),
  renewed as they expire on [long runs](permissions.md#long-runs-and-expiring-credentials) where they can be, plus a profile's `endpoint_url` and `AWS_ENDPOINT_URL_S3`.
- **S3-compatible storage, not just AWS:** point s3kor at any S3 API with `--custom-endpoint-url`, a profile's
  `endpoint_url` or `AWS_ENDPOINT_URL_S3`, addressed path-style; `--no-verify-ssl` accepts a self-signed certificate.
  CI runs every command end to end against [SeaweedFS](https://github.com/seaweedfs/seaweedfs) and
  [moto](https://github.com/getmoto/moto) through a custom endpoint.
- **`--detect-region`** finds each bucket's region for you.
- **`--max-bandwidth=RATE`** keeps a run to part of your link ([Limiting bandwidth](transfer-flags.md#limiting-bandwidth---max-bandwidth)).
- **Archive a bucket to one tar stream** (`cp -r --tar FILE|-|s3://bucket/key`), with a SHA-256 manifest of every object;
  straight into S3, another account's too, without touching a disk.
- **Pipelines:** `cp - s3://bucket/key` uploads stdin in parts as it arrives, and `cat` (or `cp s3://bucket/key -`)
  writes an object to stdout from parallel ranged GETs, in order, in bounded memory.
- **Size-optimised storage classes** (`S3KOR_OPT_IA`, `S3KOR_OPT_GLACIER`, `S3KOR_OPT_DEEPARCHIVE`): small objects
  stay in `STANDARD` where the cheaper class would cost more, with no lifecycle transitions to pay for.
- **Versioned buckets and clean-up:** `rm --all-versions` deletes every version and delete marker, `rm --multi-part`
  aborts the unfinished multipart uploads of what it deletes, and `rm --multi-part-only` aborts them and deletes nothing.
- **Undo a mistaken `rm -r`** in a versioned bucket: `undelete -r --newer-than 1h` removes the delete markers of the
  last hour from a whole prefix, and never an object version ([Undelete](commands/undelete.md)).
- **Wildcards and filters** for `cp`, `mv`, `sync`, `rm`, `undelete`, `restore`, `ls`, `du` and `compare`: `*`, `**` and `?` in an S3 source, `aws s3`'s
  repeatable `--include`/`--exclude`, `--raw` for keys with `*` or `?` in them, `--min-size`, `--max-size`,
  `--newer-than` and `--older-than` by size and age, and `--start-after`/`--stop-at` to resume or split a job by key
  range. Keys with spaces, `#`, `%` and any
  Unicode are taken exactly as typed ([Wildcards and filters](filters.md#wildcards-and-filters)).
- **A list of keys** (`--files-from`, `-` for stdin) for `cp`, `mv`, `rm` and `restore`: retry just what failed, or act on
  the keys another tool chose, with no listing ([Working from a list of keys](filters.md#working-from-a-list-of-keys---files-from)).
- **Checksums:** uploads send CRC32 checksums, or on AWS a [CRC64NVME one of the whole object](commands/sync.md#checksums-of-objects-written-in-parts)
  for one uploaded in parts, and a download of an object of up to 5 MiB is checked against S3's
  checksum where it has one.
- **Scriptable:** errors on stderr, exit codes `0`/`1`/`2`, `--output` modes from silent to a line per object,
  `--output=json` for scripts, and `--log-file`. A key that would write outside the destination folder (`../`) is refused.
- **An agent skill** for AI coding tools ([Using s3kor with AI tools](../README.md#using-s3kor-with-ai-tools)).
