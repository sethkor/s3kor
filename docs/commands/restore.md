# Restore archived objects - restore

An object in `GLACIER` (Glacier Flexible Retrieval), `DEEP_ARCHIVE`, or an Intelligent-Tiering archive tier can't be
read until it's restored ([Errors and exit codes](../output.md#errors-and-exit-codes)). `s3kor restore s3://bucket/key` asks S3 to
restore it, as `aws s3api restore-object` does; with `-r`, every archived object under the prefix, `--concurrent` at a
time, selected with the same wildcards and filters as `rm` ([Wildcards and filters](../filters.md#wildcards-and-filters)).
`--version-id` restores one version of one object, and `--files-from` the keys a list names
([Working from a list of keys](../filters.md#working-from-a-list-of-keys---files-from)).

A restore costs money, and the cost grows with the data, so `restore` always plans first, in one walk, and asks before
it sends any request:

```
$ s3kor restore -r -v --tier Bulk --days 7 s3://bucket/2019/
Plan: 2 objects to restore, 3.9 GiB, at tier Bulk for 7 days
  DEEP_ARCHIVE: 1 object, 3.5 GiB
  GLACIER: 1 object, 400.0 MiB
  Skipped: 12 not archived, 1 already restored (earliest expiry 2026-12-27 00:00 UTC), 1 in progress
Restore 2 objects (3.9 GiB) at tier Bulk? [y/N] y
restore: s3://bucket/2019/a.tar
restore: s3://bucket/2019/b.tar
Done: 2 objects restore requested, 3.9 GiB in 410ms, 1 already restored, 1 in progress, 12 not archived
```

Then, once S3 has restored them, `cp`, `mv` or `sync` reads them as usual.

- **The plan** lists and filters, then reads each archived object with a HeadObject (objects of other classes need
  none) and skips what needs no restore: objects not archived (any other class, `GLACIER_IR` included, and
  Intelligent-Tiering objects not in an archive tier), ones already restored (with the earliest expiry), and ones with
  a restore in progress. An Intelligent-Tiering object with an archive status is archived, whatever its `Restore`
  header says: S3 gives that status only while the object is in an archive tier, so it was archived again after an
  earlier restore. The rest are broken down by storage class (Intelligent-Tiering's by archive tier), in
  objects and bytes, with the tier and `--days` that would be used. Only those are billed, and only those are
  restored: the restore sends exactly what the plan showed, with no second walk. So a re-run is safe, and restores
  only what's still needed. The HeadObjects need `s3:GetObject` on the objects, the restores `s3:RestoreObject`. The
  plan keeps only the archived objects in memory, and counts the rest, so a `-r` over a bucket of mostly other classes
  stays small, while one over millions of archived keys still needs memory in proportion (narrow it with a prefix or
  filters). The listing isn't held back for the HeadObjects, though: on a bucket with many archived objects it can
  run ahead of them, holding listed pages in memory until they're read. It prints nothing until the walk ends.
- **The question** is `Restore N objects (X GiB) at tier T? [y/N]`, on stderr; `y` or `yes` restores, anything else
  restores nothing (exit `2`). `--yes` skips it. When stdin isn't a terminal (a script, cron), `restore` refuses at
  once, before the walk (exit `2`), unless `--yes` is given: it never assumes yes. With nothing to restore it asks
  nothing.
- **`--dry-run`** prints the same plan, a `(dryrun)` line per object with `-v`, and stops. It needs no `--days`, so you
  can see the sizes before choosing one; the plan says what a restore would refuse, such as a missing `--days`.
- **`--days N`** has no default: it's required whenever a `GLACIER` or `DEEP_ARCHIVE` object is to be restored, and a
  restore without it is refused after the plan, before the question (exit `2`), naming how many objects need it. It
  sets how long each restored copy stays readable, counted from when the restore finishes, and so how long you pay to
  store it as `STANDARD`. Intelligent-Tiering takes no days, so none are sent, and the plan says so: its object moves
  back to the Frequent Access tier for good.
- **`--tier`**: in `Standard` (the default) a restore takes 3 to 5 hours for `GLACIER` and up to 12 for
  `DEEP_ARCHIVE`; in `Bulk`, the cheapest, 5 to 12 hours for `GLACIER` and up to 48 for `DEEP_ARCHIVE`; `Expedited`,
  1 to 5 minutes, only for `GLACIER` and Intelligent-Tiering's Archive Access tier. A plan with `--tier Expedited`
  and any `DEEP_ARCHIVE` object (or one in Intelligent-Tiering's Deep Archive Access tier) is refused before anything
  is sent (exit `2`).
- **It costs money.** `GLACIER` and `DEEP_ARCHIVE` charge per GB retrieved and per request, by tier (`Bulk` is free for
  `GLACIER`), and the restored copy is billed as `STANDARD` storage for `--days`, on top of the archived object. From
  Intelligent-Tiering, `Standard` and `Bulk` are free. The plan's HeadObjects are billed as GET requests. See
  [Amazon S3 pricing](https://aws.amazon.com/s3/pricing/), or add `--estimate` (below).
- **`--estimate`** adds what the restore would cost to the plan, at list price in USD, itemised by storage class:
  the retrieval per GB, the restore requests, and storing the restored copy as `STANDARD` for `--days` (a month taken
  as 30 days, at the first tier's price; none for Intelligent-Tiering, whose object moves back to Frequent Access).
  The prices are looked up when it runs, from the
  [AWS Price List Query API](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/using-price-list-query-api.html)
  (`GetProducts`, no charge) for the bucket's region, through the nearest Region that serves it (`us-east-1`,
  `eu-central-1` or `ap-south-1`), so no price in s3kor goes stale. It needs `pricing:GetProducts` in your IAM
  policy, and credentials: with `--no-sign-request` there's no estimate, nor for a bucket in GovCloud (US), a China
  Region or another partition, whose credentials can't call it there; each prints `no estimate (reason)`. After a
  failed listing, or for a restore it refuses (without `--dry-run`), the plan has no estimate line at all (and no
  `estimate` field in JSON): nothing would be restored. It's an estimate: it can't see discounts, credits, Savings
  Plans or private pricing, data transfer, or the plan's own HeadObjects. A lookup that fails, or a price the Price
  List doesn't carry, prints `no estimate (reason)` for the estimate or that part, and the total becomes `at least`
  the parts it could price; it never stops a restore or a dry run. With `-q` (`--output=silent`), which prints no
  plan, `--estimate` is refused (exit `2`). The Price List carries no price for `DEEP_ARCHIVE` restore requests
  (`Requests-GDA-Tier3` and `-Tier5`), so that part always says `no estimate`; see the pricing page for it.
  `--no-verify-ssl` doesn't apply to the Price List endpoints: their TLS certificates are always verified, so no one on
  the path can change the prices. Behind a TLS-intercepting proxy, a CA bundle (`AWS_CA_BUNDLE` or a profile's
  `ca_bundle`) is used for them too.

  ```
  Estimate at list price, USD, ap-southeast-2: at least 0.04, with parts unpriced
    DEEP_ARCHIVE retrieval: 3.500 GB at 0.005/GB = 0.02
    DEEP_ARCHIVE requests: no estimate (no Requests-GDA-Tier5 price in the Price List for ap-southeast-2)
    DEEP_ARCHIVE restored copy: 3.500 GB as STANDARD for 7 days at 0.025/GB-month = 0.02
    GLACIER retrieval: 0.391 GB at 0/GB = 0.00
    ...
    It can't see discounts, credits, private pricing or data transfer.
  ```
- **s3kor doesn't wait** for the restore. **`--status`** reads each matching object as the plan does and reports how
  many are restored (with the earliest expiry), in progress, not started and not archived; `-v` adds a line per
  archived object, and `--output=json` a `status` record per archived object (those not archived are only
  counted). It restores nothing and asks nothing, so run it until everything is restored, then copy.
- **What it reports:** a restore that another got to first, after the plan read the object, is counted as in
  progress (`409 RestoreAlreadyInProgress`), not as a failure; one restored since then, whose `RestoreObject` S3
  answers `200 OK` by moving that copy's expiry to `--days`, is counted as `expiry extended`. An object that can't be
  read for the plan, or whose restore S3 refuses, fails (exit `1`) and the rest carry on, as with `rm`; a failed
  listing restores nothing. `SlowDown` is retried, as every request is, but not `503
  GlacierExpeditedRetrievalNotAvailable` (S3 has no Expedited capacity just then): that object fails at once, so
  try again later or at another tier. `--output=json` gives a `plan` record, then a
  `restore` record per restore requested and a `skip` record, with its reason, for each archived object that needed
  none (already restored, in progress or expiry extended, or not archived for an object that left its archive tier
  since the plan: an Intelligent-Tiering one moved to an access tier, or a `GLACIER` or `DEEP_ARCHIVE` one overwritten
  or moved to another class, which a fresh HeadObject confirms); objects not archived get no record each, only their
  count in the `plan` and `summary` ([JSON output](../output.md#json-output)). Both changed after v0.14.1, which reported a `200 OK`
  as `already_restored` and gave a `skip` record, `not_archived`, for every object not archived; `schema` went to `2` for
  these changes ([Upgrading: schema 2](../output.md#upgrading-schema-2)).

```
  -q, --[no-]quiet          Print nothing but errors and the question: --output=silent.
  -r, --[no-]recursive      Restore every archived object under the prefix
      --days=N              How many days a restored GLACIER or DEEP_ARCHIVE object stays readable (billed as STANDARD storage meanwhile); no default: required when any is to be restored. Not sent for Intelligent-Tiering, whose objects move back to its Frequent Access tier
      --tier=Standard       Retrieval tier: Standard, Bulk (cheapest, slowest) or Expedited (not for DEEP_ARCHIVE)
      --[no-]yes            Restore what the plan shows without asking; needed when stdin isn't a terminal
      --[no-]status         Report how many objects are restored, in progress, not started or not archived, and restore nothing
      --[no-]estimate       Add an estimate of the restore's cost at list price, in USD, to the plan, looked up from the AWS Price List (needs pricing:GetProducts); never stops the restore
  -c, --concurrent=30       Maximum number of objects to work on at once.
      --[no-]parallel-listing
                            List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (docs/concurrency.md)
      --version-id=ID       Restore this version of the object; without -r
      --include=PATTERN ... Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (docs/filters.md).
      --exclude=PATTERN ... Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw            Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE       Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE       Work only on objects or files of at most SIZE.
      --newer-than=WHEN     Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN     Work only on objects or files modified before WHEN.
      --start-after=KEY     Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY         Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.
      --files-from=FILE     Work on the keys that FILE lists (- for stdin), and on nothing else: one per line, each relative to the source, * and ? part of the key. An empty list does nothing. A listed key that isn't there fails on its own, and the others go ahead. (docs/filters.md, Working from a list of keys)
      --[no-]from0          The --files-from list has a NUL after each key rather than a newline, so a key can have newlines in it.

Args:
  <S3Uri>  s3://bucket/key, or with -r s3://bucket/prefix
```
