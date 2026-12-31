---
name: s3kor
description: Work with Amazon S3 or S3-compatible storage using the s3kor CLI - list, size, copy, sync, move, delete, undelete, compare or restore objects. Use when the user mentions s3kor, or for an S3 task where s3kor is installed, above all many objects, copies between accounts, checking a copy, undoing a delete, or restoring from Glacier. s3kor looks like aws s3, but some flags, paths and defaults differ.
---

# s3kor

s3kor is a fast S3 command line tool. Its commands look like `aws s3`'s, but don't assume that a flag or default is the same.

1. Run `s3kor --version`, then `s3kor COMMAND --help` for each command you're about to use. **The installed help wins over
   this page**, which may be newer. For more detail, read the command's page in
   [docs/commands](https://github.com/sethkor/s3kor/tree/master/docs/commands).
2. Not installed? Say so and point to the README's install steps. Don't install it unasked.
3. s3kor uses the usual AWS credentials (`--profile`, environment, SSO). It handles objects, and making and removing buckets;
   for a bucket's policy, lifecycle, versioning or encryption, use something else.

## Which command

| To | Use |
|---|---|
| List buckets | `s3kor ls` (0.24.0) |
| List keys | `s3kor ls s3://bucket/prefix/`: keys only, all the way down. `--long` adds date, size and class; `--folders` lists one level (both 0.30.0) |
| Size a prefix | `s3kor du --group-by-storage-class --humanize s3://bucket/prefix/`; `--all-versions` counts old versions too |
| One object's metadata, class, checksums, tags | `s3kor head s3://bucket/key` (JSON) |
| Read an object | `s3kor cat s3://bucket/key` |
| Copy, upload, download | `s3kor cp`, with `-r` for a folder or prefix |
| Copy only what changed | `s3kor sync`; `--checksum` compares content, `--delete` removes extras |
| Copy between accounts | `cp` or `sync` with `--profile` for the source and `--dest-profile` for the destination; the data passes through this machine |
| Check a copy | `s3kor compare`; `--checksum` for content, plus `--strict` to fail on a pair it can't compare |
| Move, delete | `s3kor mv`, `s3kor rm` |
| Bring back deleted objects (versioned bucket) | `s3kor undelete`, with `-r` for a prefix (0.30.0) |
| Read archived objects | `s3kor restore`, then `cp` once `--status` says they're restored |
| Work on an exact list of keys | `--files-from FILE` with `cp`, `mv`, `rm` or `restore` (0.30.0) |
| Find or abort unfinished uploads | `s3kor ls --multi-part`, `s3kor rm -r --multi-part-only` (both 0.25.0) |
| Make a temporary URL | `s3kor presign`; `--put` for an upload |

A version in brackets is the first with that feature.

## Not the same as aws s3

- **Flags:** `--dry-run`, not `--dryrun`. `--quiet` prints only errors, not `--only-show-errors`. `--custom-endpoint-url`, not
  `--endpoint-url`. `ls` lists everything below the prefix, so it has no `--recursive`; for sizes, `--long` and `--humanize`,
  not `--human-readable`, and `du` for totals, not `--summarize`.
- **A prefix isn't a folder.** `s3://bucket/logs` with `-r` also takes `logs.txt` and `logs-archive/`. End it with `/` to mean
  the folder, above all with `rm -r`.
- **`sync` and `compare` keep the whole key in a local folder:** `s3kor sync s3://bucket/photos/ out` writes
  `out/photos/a.jpg`, while `s3kor cp -r s3://bucket/photos/ out` writes `out/a.jpg` (before 0.31.0, `out/photos/a.jpg`
  too). So to check a download with `compare`, download it with `sync`:

  ```sh
  s3kor sync s3://bucket/photos/ out
  s3kor compare --checksum s3://bucket/photos/ out
  ```

- **`cp` of one key before 0.31.0** also copies every other key that starts with it (`x.txt.bak` with `x.txt`).

- **`compare` exits 0 for the same, 1 for different and 2 for an error.** A local source must be a folder. Without
  `--checksum` it compares names and sizes only.
- **Other commands exit** 0 for success, 1 if any object failed and 2 for a usage or setup error. Check it: a run can copy
  most objects and still exit 1.
- **Quote wildcards** (`'s3://bucket/logs/*.gz'`). In the S3 source, `*` stops at `/` and `**` doesn't. **In `--include` and
  `--exclude`, `*` matches `/` too**, so `--include '*.tmp'` takes keys at every depth. With them, end the S3 source in `/`.
  The last filter that matches decides, so to take only some keys give `--exclude '*'` first.
- **`cp`, `mv`, `sync` and `compare` skip the symbolic links in a local folder,** so `compare` doesn't notice that a copy lacks
  them. Give `--follow-symlinks` (0.30.0) to the copy and to `compare` to take what they point to.

## Before you delete, move or restore

Show the user what would change, and get their go-ahead unless they've already asked for exactly that.

- **`--dry-run` works with `cp` (not with `--tar` or `-`), `sync`, `rm`, `undelete` and `restore`.** Add `-v` for a line per object. `mv`, `mb` and `rb`
  refuse it: for `mv`, run `cp` with `--dry-run` and the same source, destination and filters.

  ```sh
  s3kor --dry-run rm -r -v s3://bucket/tmp/
  s3kor --dry-run sync --delete -v ./site s3://bucket/site/
  ```

- **These can't be undone:** `rm --all-versions`, `rm --version-id`, `rb --force`, any delete or overwrite in a bucket without
  versioning, and `sync --delete` or an overwrite in a local folder. Without a terminal, as when an agent runs them, **they
  don't ask first**. `--no-clobber` stops `cp` and `mv` overwriting anything.
- **`rm --multi-part-only`** also aborts uploads that are still running: add `--older-than 2d`.
- **`sync --delete`:** add `--max-delete N`, a little above the dry run's count: over it, nothing is deleted.
  The copies have run by then, so a wrong path can still overwrite objects.
- **`rm --files-from`** counts a key that isn't there as deleted. Check the list first:
  `s3kor --dry-run cp --files-from keys.txt s3://bucket/photos/ .`
- **Undoing a delete:** limit it to the mistake with `--newer-than`:
  `s3kor --dry-run undelete -r -v --newer-than 1h s3://bucket/photos/`
- **`restore` costs money** and takes minutes to days, by tier. Show the plan and its cost, and let the user choose `--tier`
  and `--days`. Without a terminal the restore itself needs `--yes`: give it only once they've agreed.

  ```sh
  s3kor --dry-run restore -r --estimate --tier Bulk --days 7 s3://bucket/2019/
  s3kor restore -r --yes --tier Bulk --days 7 s3://bucket/2019/
  s3kor restore -r --status s3://bucket/2019/
  ```

  The estimate needs `pricing:GetProducts`, and says so when it can't price a part.

## Scripts and long output

- `--output=json` gives a JSON object per line, the last one a summary, for `cp`, `mv`, `sync`, `rm`, `undelete`, `restore`, `ls`
  and `compare`. `ls` gives sizes and dates in it already, and refuses `--long` with it. `du` doesn't have it, and `head`
  always prints JSON.
- On a big prefix, start with `du` or `ls --folders`: `ls` prints every key, in key order. Where its
  `--help` shows `--no-parallel-listing`, it lists several key ranges at once, and can fail on a store that doesn't list
  keys in byte order: give that flag there.
- To retry only what failed, make a list of the failed keys from the JSON `error` records and give it to `--files-from`,
  each without the source's prefix ([Working from a list of keys](https://github.com/sethkor/s3kor/blob/master/docs/filters.md#working-from-a-list-of-keys---files-from)).
- The default concurrency is already high. Lower `-c` if the machine struggles, or give `--max-bandwidth 20MB/s` (bytes, not
  bits; 0.30.0) to leave room on the link.
