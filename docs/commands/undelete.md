# Undelete - undelete
```
  -q, --[no-]quiet          Print nothing but errors: --output=silent.
  -r, --[no-]recursive      Undelete every deleted key under the prefix. --newer-than and --older-than go by when its newest delete marker was made; --min-size and --max-size are refused, as a marker has no size
  -c, --concurrent=30       With -r or a wildcard: the most requests, each removing up to 1,000 delete markers, at once, starting at 3 and adapting to S3's throttling.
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
  <S3Uri>  S3 URL
```

Deleting an object in a versioned bucket only puts a delete marker on top of its versions. `undelete` removes the
marker, so the newest version is current again: of one key, or with `-r` of every deleted key under the prefix.
[Wildcards and filters](../filters.md#wildcards-and-filters) narrow either. To undo a mistaken `rm -r`, look first:

```
s3kor --dry-run undelete -r -v --newer-than 1h s3://bucket/photos/
(dryrun) undelete: s3://bucket/photos/a.jpg
(dryrun) undelete: s3://bucket/photos/b.jpg (2 delete markers)
Dry run: 2 objects to undelete in 210ms (3 delete markers to remove), 1 skipped (no version left)
s3kor undelete -r --newer-than 1h s3://bucket/photos/
```

- It never deletes an object version, only delete markers.
- A key deleted several times over has several markers on top of its newest version. All of them go, since with one left the
  key would still be deleted. A marker below the newest version, from an earlier delete, hides nothing and stays.
- `--newer-than` and `--older-than` go by the date of the key's newest marker, and the key's other markers go
  with it, whatever their dates: with `--newer-than 1h`, a key deleted a month ago and again just now comes back.
  `--min-size` and `--max-size` are refused (exit `2`): a marker has no size.
- A key with a marker but no version left has nothing to bring back. It is skipped and counted, and isn't a failure.
- A key that isn't deleted is left alone. For one key, named without `-r`, a note says so; one that has neither a
  version nor a marker is a failure (exit `1`).
- A bucket whose versioning is suspended makes delete markers with the version ID `null`, the ID an object uploaded there
  gets too. Removing such a marker could delete an object uploaded since the listing, so `undelete` fails that key
  (exit `1`) and changes nothing on it. If nothing else is writing to the key, `rm --version-id null` removes the marker; then run
  `undelete` again.
- It needs `s3:ListBucketVersions` and `s3:DeleteObjectVersion`, as `rm --all-versions` does. A directory bucket keeps no
  versions, so one is refused (exit `2`).
- If the listing fails part way, the keys listed in full before that are still undeleted, and the exit is `1`. Running it
  again is harmless.
- If S3 refuses to remove some of a key's markers, that key fails. Its newest marker may be gone by then, and
  `--newer-than` would go by the next one: undelete such a key again by name, without the date filter.

Which markers are on top comes from the order S3 lists them in. A store that lists a page's versions apart from its
markers leaves only their dates to go by; there, a marker as old as the newest version, to the second, is left alone
unless it's the current one, and a note says to run `undelete` again if the key is still deleted (it is counted as
undeleted all the same). If such a store dates an object uploaded in parts from the start of its upload, a marker
below it with a later date is removed too.
