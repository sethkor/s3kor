# Highlights

## Speed and memory

- **Many small objects:** 256 at once by default (`-c`), since each is mostly a round trip.
- **Huge objects:** up to 20 parts of one object at once, or 64 for a copy inside S3, which copied 5.5 GiB in about 2 seconds
  ([Performance](performance.md)).
- **Large prefixes are listed in parallel,** up to 16 folders or key ranges at once: `du` of 100,000 keys in 16 folders takes
  under 1 s rather than about 7 s. `ls` does it too, and still prints in key order
  ([Listing in parallel](concurrency.md#listing-in-parallel)).
- **Memory stays bounded** in `cp`, whatever the bucket size or `-c`: about 1 GB for downloads, 1.5 GB for uploads and 1 GB with
  `--dest-profile`, at the default part size ([Concurrency](concurrency.md)). `sync` and `compare` join the two sides as they
  list them: about 12 MiB at a million destination objects, where holding the listing took 96 MiB. With `--delete` or in
  `compare` they also hold what only the destination has
  ([Memory and key order](commands/sync.md#memory-and-key-order---no-merge-join)).
- **`--max-bandwidth=RATE`** keeps a run to part of your link
  ([Limiting bandwidth](transfer-flags.md#limiting-bandwidth---max-bandwidth)).

## Copies you can rely on

- **Consistent:** an S3 to S3 copy, or a tar archive, takes each object from the version that was listed, so one overwritten
  mid-copy fails rather than mixing two versions. An S3 to S3 copy keeps metadata, headers and tags, or sets them from flags
  (`--metadata-directive REPLACE`, `--tags`).
- **You choose what is overwritten:** `cp --no-clobber`, `--if-size-differ` and `--if-source-newer`.
- **Checksums:** uploads send CRC32, or on AWS a
  [CRC64NVME checksum of the whole object](commands/sync.md#checksums-of-objects-written-in-parts) for one uploaded in parts. A
  download of an object of up to 5 MiB is checked against S3's checksum, where it has one.
- **Built to keep going:** a request that S3 throttles (SlowDown, or any other 503 of S3's own but a restore's
  `GlacierExpeditedRetrievalNotAvailable`) is retried 30 times, backing off up to 5 minutes (a batch of deletes 119 times, up to
  5 seconds). Other transient errors (a 500, a dropped connection) get 9 retries, about 25 seconds in all. No retry quota is
  shared, so a burst of errors in some transfers doesn't leave the others without retries. A network outage longer than about
  half a minute therefore fails the files in flight: run the sync again.
- **Safe names:** a key that would write outside the destination folder (`../`) is refused.
- **Undo a mistaken `rm -r`** in a versioned bucket: `undelete -r --newer-than 1h` removes the last hour's delete markers from a
  whole prefix, and never an object version ([Undelete](commands/undelete.md)).

## Accounts, providers and storage classes

- **Between accounts:** with `--dest-profile` the destination bucket gets its own credentials, region and endpoint.
- **Objects over 5 GiB** are copied inside S3 between buckets with the same credentials, in 128 MiB parts: nothing passes through
  your machine (with `--dest-profile`, every object does).
- **The whole AWS SDK for Go v2 configuration:** SSO, assume-role and `credential_process` profiles, web identity, container
  credentials (EKS Pod Identity included) and instance roles, renewed on
  [long runs](permissions.md#long-runs-and-expiring-credentials) where they can be, and a profile's `endpoint_url` and
  `AWS_ENDPOINT_URL_S3`.
- **S3-compatible storage:** any S3 API, addressed path-style, with `--custom-endpoint-url`, a profile's `endpoint_url` or
  `AWS_ENDPOINT_URL_S3`. `--no-verify-ssl` accepts a self-signed certificate. CI runs every command end to end against
  [SeaweedFS](https://github.com/seaweedfs/seaweedfs) and [moto](https://github.com/getmoto/moto).
- **`--detect-region`** finds each bucket's region for you.
- **Size-optimised storage classes** (`S3KOR_OPT_IA`, `S3KOR_OPT_GLACIER`, `S3KOR_OPT_DEEPARCHIVE`): small objects stay in
  `STANDARD` where the cheaper class would cost more, with no lifecycle transitions to pay for.

## Archives and pipelines

- **A bucket as one tar stream** (`cp -r --tar FILE|-|s3://bucket/key`), with a SHA-256 manifest of every object. Straight into S3,
  another account's too, it needs no disk for the data ([Archiving](archiving.md)).
- **Sources over 5 TiB:** `--tar-split` makes a numbered, indexed set, in memory that doesn't grow with the source
  ([guide](large-archives.md)).
- **stdin and stdout:** `cp - s3://bucket/key` uploads stdin in parts as it arrives, and `cat` (or `cp s3://bucket/key -`) writes
  an object to stdout from parallel ranged GETs, in order, in bounded memory.

## Choosing objects, and scripts

- **Wildcards and filters** for `cp`, `mv`, `sync`, `rm`, `undelete`, `restore`, `ls`, `du` and `compare`: `*`, `**` and `?`,
  `--include` and `--exclude` as in `aws s3`, size and age, and `--start-after`/`--stop-at` to resume or split a job by key range.
  Keys with spaces, `#`, `%` and any Unicode are taken exactly as typed, and `--raw` takes `*` and `?` that way too
  ([Wildcards and filters](filters.md#wildcards-and-filters)).
- **A list of keys** (`--files-from`, `-` for stdin) for `cp`, `mv`, `rm` and `restore`: retry just what failed, or act on keys
  that another tool chose, with no listing
  ([Working from a list of keys](filters.md#working-from-a-list-of-keys---files-from)).
- **Clean-up:** `rm --all-versions` deletes every version and delete marker, `rm --multi-part` also aborts the unfinished multipart
  uploads of what it deletes, and `rm --multi-part-only` aborts them and deletes nothing.
- **Scriptable:** errors on stderr, exit codes `0`/`1`/`2`, `--output` from silent to a line per object, `--output=json`, and
  `--log-file` ([Output](output.md)).
- **An agent skill** for AI coding tools ([Using s3kor with AI tools](../README.md#using-s3kor-with-ai-tools)).
