# Moving between providers

`sync --dest-profile` moves a bucket from one S3-compatible provider to another: each side has a profile of its own,
with its own credentials and endpoint ([Custom Endpoints](endpoints.md#custom-endpoints)).

1. Give each provider a profile with its `endpoint_url` and its own region in `~/.aws/config`, and its keys in
   `~/.aws/credentials`. Use the region the provider gives you, not `us-east-1` as is: Backblaze B2's, for example,
   must match its endpoint (`us-west-004` for `https://s3.us-west-004.backblazeb2.com`). Unset `AWS_ENDPOINT_URL`
   and `AWS_ENDPOINT_URL_S3`, which would apply to both sides.

   Moving to AWS S3 itself, leave out its `endpoint_url`. If the old provider has read-only keys, use one for `old`:
   nothing before step 5 writes to the old bucket.

   `~/.aws/config`:

   ```
   [profile old]
   region = us-west-004
   endpoint_url = https://s3.us-west-004.backblazeb2.com

   [profile new]
   region = us-east-1
   endpoint_url = https://s3.new-provider.example
   ```

   `~/.aws/credentials` (no `profile` before the name here):

   ```
   [old]
   aws_access_key_id = <old provider's key ID>
   aws_secret_access_key = <old provider's secret key>

   [new]
   aws_access_key_id = <new provider's key ID>
   aws_secret_access_key = <new provider's secret key>
   ```

   Then create the destination bucket, if it doesn't exist yet
   ([Make and remove a bucket](commands/mb-rb.md)):

   ```
   s3kor --profile new mb s3://new-bucket
   ```

2. Copy while the old bucket is still in use, as often as you like: each run copies only what is new or changed.
   With many small objects, a higher `-c` can make it faster ([Concurrency](concurrency.md)), as far as both providers'
   request limits allow.

   ```
   s3kor --profile old sync s3://old-bucket/ s3://new-bucket/ --dest-profile new
   ```

3. Cutover. From here until step 4 is complete, nothing may write to either bucket: stop every app that
   writes to the old one, and don't point anything at the new one yet. Then run the sync again with `--delete`, so
   that the new bucket has only what the old one has ([Deleting with --delete](commands/sync.md#deleting-with---delete)). `--delete`
   removes anything in the new bucket that the old one lacks, including anything an app has already written there.
   `--max-delete N` stops it if there is more to delete than you expect.

   ```
   s3kor --profile old sync --delete --max-delete 100 s3://old-bucket/ s3://new-bucket/ --dest-profile new
   ```

   Both buckets can have the same name, as long as the two endpoints are clearly different, such as two providers'
   public host names. If they aren't (one is an IP address or a private name, or both are under one domain), or a file
   has the same modified time on both sides, `sync --delete` is refused (exit `2`), since the two could be one bucket
   ([the safety rules](commands/sync.md#deleting-with---delete)).
   If you are sure they are two, run the sync without `--delete`, then `compare` (step 4), which has no such check:
   each `only in destination: s3://bucket/key` line is a key the old bucket lacks. Delete each one with `s3kor
   --profile new rm --raw 's3://bucket/key'` ([Remove](commands/rm.md)). The `--raw` and the quotes matter: without them
   a key containing `*` or `?` is a pattern that deletes every key it matches, and the shell splits a key containing a
   space. For a key that itself contains `'`, write each one as `'\''` in a Unix shell, or `''` in PowerShell; Windows'
   cmd.exe takes double quotes instead. On Windows, don't type a key containing `"` or `%`: it can reach s3kor as
   another key. `compare --output=json` gives each key exactly, for a script to pass on without a shell.
4. Finish with a `--checksum` pass, which compares same-sized pairs by content rather than by modification time
   ([Comparing with --checksum](commands/sync.md#comparing-with---checksum)), then check with `compare --strict`, which exits `0` only
   when the two match and every pair was compared by content. Move your apps to the new bucket only once it exits `0`,
   or you have checked by hand every pair it couldn't compare (below) and it reports nothing else.

   ```
   s3kor --profile old sync --checksum s3://old-bucket/ s3://new-bucket/ --dest-profile new
   s3kor --profile old compare --checksum --strict s3://old-bucket/ s3://new-bucket/ --dest-profile new
   ```

   Watch stderr. A pair can't be compared by content when the two sides share no checksum and their ETags aren't
   both MD5s (SSE-KMS or SSE-C objects, or a provider whose ETags aren't MD5s), or when they were uploaded in
   parts of different sizes and have no checksum of the whole object in common. Such a pair falls back, with a
   warning, to the date rule in `sync`; `compare --strict` names it and exits `2` (without `--strict`, `compare` goes
   by its size alone and can exit `0`). A copy
   with `--dest-profile` uploads large objects in 5 MiB parts ([Supports different AWS account
   credentials](commands/cp.md#supports-different-aws-account-credentials-for-source-and-destination-buckets)), so an object the
   source holds in parts of another size usually can't be compared by content, unless both sides are on AWS and the
   source's has a [CRC64NVME checksum](commands/sync.md#checksums-of-objects-written-in-parts) too. Check each one `--strict` names by
   hand: download it from both sides and compare the two files (`cmp`). In `compare`, a HeadObject that fails is a
   failure too (exit `2`); `sync` falls back for it, as for any pair it can't compare.
5. Once your apps run on the new bucket and you no longer need the old one, empty it. This can't be undone, and it
   needs a key that may delete. It also deletes the older versions, which `sync` didn't copy: download any you need
   first. In a versioned bucket, which every Backblaze B2 bucket is, a plain `rm` leaves the old versions stored (and
   billed), so delete every version ([Remove](commands/rm.md)), after a dry run whose `-v` lists each one:

   ```
   s3kor --profile old rm -r --all-versions --dry-run -v s3://old-bucket/
   s3kor --profile old rm -r --all-versions s3://old-bucket/
   ```

   Unfinished multipart uploads stay, and can be billed too: `--multi-part` aborts them as well.

Before you start:

- There is no server-side copy between providers: every byte is downloaded to the machine running s3kor and uploaded
  again ([Supports different AWS account
  credentials](commands/cp.md#supports-different-aws-account-credentials-for-source-and-destination-buckets)), so run it close to
  the data.
- At most 5 objects, or parts of large ones, are in flight at once, whatever `-c` is, so many small objects take a
  while: 2,510 of them took 6 minutes between two folders on B2 (2026-12-23, from Australia to `us-west-004`), about 7
  a second. Running several syncs at once, each on its own prefix, gives each its own 5.
- Check the source provider's egress pricing, and any free allowance or cap, first. Backblaze B2's egress is free up to
  3 times the average data stored that month, then US$0.01 per GB ([its pricing
  page](https://www.backblaze.com/cloud-storage/pricing), read 2026-12-22). B2 refuses every download and HeadObject
  (403) once an account's daily request limit is reached, which can stop a move part way. On 2026-12-22,
  an account with no payment card was limited to 2,500 Class B requests (and 1 GB of downloads) a day. An object up to 5
  MiB takes one to copy, a larger one takes one per 5 MiB (plus one when copying to another bucket), and each
  `--checksum` pass (step 4 has two) takes at least one per object compared. Adding a card removed the request limit
  within minutes, but also the account's spending caps: set your own on B2's Caps & Alerts page, and raise them if a
  move reaches them. Then, or after the daily reset (midnight GMT), run the same `sync` again, which copies what is
  left.
- Objects are copied as they are: s3kor doesn't encrypt them itself before uploading. For that, use a tool such as
  restic or rclone's crypt.
- `sync` compares the two sides as it lists them, so a destination of millions of objects needs no more memory than a
  small one, if the other provider lists keys in byte order as S3 does; if it doesn't, give `--no-merge-join`
  ([Memory and key order](commands/sync.md#memory-and-key-order---no-merge-join)).
- Only each object's current version is copied: older versions and delete markers stay behind.
- Bucket settings aren't copied: set up versioning, lifecycle rules, the bucket policy and CORS on the new bucket
  yourself.
- The source object's own ACL, encryption and storage class aren't kept. An ACL is sent only with `--acl`,
  and encryption only with `--sse` or `--sse-kms-key-id`, so without them the provider applies its own; a provider may reject or ignore one you give. Every upload
  sends a storage class, `STANDARD` unless `--storage-class` gives another, so a provider that rejects it fails every
  upload.
- A feature a provider doesn't support may fail, such as object tags, which a copy sends whenever the source object
  has them: Backblaze B2 refuses an upload with tags.

Moves tested (https://github.com/sethkor/s3kor/issues/214):

| From | To | s3kor | Date | What was tested |
|---|---|---|---|---|
| Backblaze B2 | AWS S3 | 0.15.0, 0.19.0 | 2026-12-22 | 480 objects, 79 MiB, the largest 30 MiB: `sync`, `sync --delete`, `compare --checksum` (one object, uploaded in other part sizes, by size alone; `--strict` not run) |
| Backblaze B2 | A local folder | 0.15.0, 0.19.0 | 2026-12-22 | The same objects: `sync`, and every file compared with the original (a restic repository with `restic check --read-data`) |
| Backblaze B2 | A local folder | 0.25.0 | 2026-12-23 | 210 objects, the largest 48 MiB: `sync`, `sync --delete`, and every file compared with the original; also a 256 MiB object with `cp` |
| Backblaze B2 | Backblaze B2 | 0.25.0 | 2026-12-23 | 2,510 objects, the largest 48 MiB, with a read-only key for the source: `sync`, `sync --delete`, `compare --checksum --strict`, and every file compared with the original |

On B2 itself, `cp` and `sync` uploads, `sync --delete`, `mv` and `rm -r --all-versions` of a prefix worked too, and
`compare --checksum --strict` between two folders named the object uploaded in other part sizes (exit `2`). B2 lists
keys in byte order, and `du` found all 20,000 objects of one folder both with and without `--parallel-listing`. Two
`--no-clobber` uploads of one new key at the same moment can both write it on B2, unlike on AWS S3
([Not overwriting](transfer-flags.md#not-overwriting---no-clobber---if-size-differ---if-source-newer)).

CI runs against AWS S3, SeaweedFS and moto. It also tests `sync --delete` and `compare` both ways between AWS S3 and
B2, and a move of 200 small objects and one of 100 MiB from B2 to AWS S3. Any other provider is untested: run
[tools/providertest.sh](../tools/providertest.sh) with a profile for each side
([CONTRIBUTING.md](../CONTRIBUTING.md#real-s3-integration-tests)), and an issue saying what worked helps others.
