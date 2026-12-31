# s3kor

[![CI](https://github.com/sethkor/s3kor/actions/workflows/ci.yml/badge.svg)](https://github.com/sethkor/s3kor/actions/workflows/ci.yml)
[![CodeQL](https://github.com/sethkor/s3kor/actions/workflows/codeql.yml/badge.svg)](https://github.com/sethkor/s3kor/actions/workflows/codeql.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/sethkor/s3kor/badge)](https://scorecard.dev/viewer/?uri=github.com/sethkor/s3kor)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/18184/badge)](https://www.bestpractices.dev/projects/18184)
[![Go Reference](https://pkg.go.dev/badge/github.com/sethkor/s3kor.svg)](https://pkg.go.dev/github.com/sethkor/s3kor)
[![Release](https://img.shields.io/github/v/release/sethkor/s3kor)](https://github.com/sethkor/s3kor/releases/latest)
[![License: GPL-3.0](https://img.shields.io/badge/license-GPL--3.0-blue)](LICENSE)

**Up to 13 times faster than the aws CLI** on buckets of many small objects (11 times at the default settings; see [Performance](#performance)).

Fast AWS S3 command line tools built in [Go](https://golang.org/) using multiparts and multiple threads for fast parallel actions like copy, list and remove to AWS S3 and S3-compatible storage.  Also supported is copying or syncing to a destination bucket with a separate set of credentials which is not a feature of the aws cli.  It follows the [aws cli s3](https://docs.aws.amazon.com/cli/latest/reference/s3/cp.html) commands (`cp`, `sync`, `rm`, `ls`) and their common flags, with a few new ones; see [Not supported yet](#not-supported-yet) for what it doesn't do.

## Highlights

- **Many small objects, fast:** each object is mostly a round trip, and s3kor runs 256 at once by default (`-c`).
- **Huge objects, fast:** up to 20 parts of one object at once, or 64 for a copy inside S3, which copied 5.5 GiB in about
  2 seconds ([Performance](#performance)).
- **Large prefixes listed in parallel:** `cp`, `mv`, `rm`, `rb --force`, `sync` (both sides), `restore` and `du` list a large prefix by folder
  (or, without folders, by key range),
  up to 16 at once: `du` of 100,000 keys in 16 folders takes under 1 s rather than about 7 s
  ([Performance](#performance)). `ls` lists one by key range too, and still prints in key order.
- **Memory stays bounded** in `cp`, whatever the bucket size or `-c`: objects stream, and part buffers are capped
  (about 1 GB for downloads, 1.5 GB for uploads, 1 GB with `--dest-profile`, at the default part size). See [Concurrency](#concurrency). `sync`
  and `compare` join the two sides as they list them rather than holding the destination's listing: about 12 MiB at a
  million destination objects, where holding it took 96 MiB (about 100 B an object). With `--delete` or in `compare`
  they also hold what only the destination has ([Memory and key order](#memory-and-key-order---no-merge-join)).
- **Cross-account copy and sync** with `--dest-profile`: the destination bucket gets its own credentials, region and
  endpoint.
- **Server-side copy of objects over 5 GiB** between buckets with the same credentials, in 128 MiB parts, up to 64 at once;
  nothing passes through your machine (with `--dest-profile`, every object does).
- **Archives of sources over 5 TiB:** `cp -r --tar s3://...` streams a bucket into a tar archive in S3 with no disk, and
  `--tar-split` makes a numbered, indexed set of a source over 5 TiB, in memory that doesn't grow with it
  ([guide](docs/large-archives.md)).
- **Consistent copies:** an S3 to S3 copy, or a tar archive, takes each object from the version that was listed: one
  overwritten mid-copy fails rather than mixing two versions. An S3 to S3 copy keeps metadata, headers and tags, or
  sets them from flags (`--metadata-directive REPLACE`, `--tags`). `cp --no-clobber`, `--if-size-differ` and
  `--if-source-newer` keep a destination that exists rather than overwrite it.
- **Built to keep going:** a request the server throttles (SlowDown, any other 503 of S3's own but a restore's
  `GlacierExpeditedRetrievalNotAvailable`) is retried 30 times, backing off up to 5 minutes (a batch of deletes 119
  times, up to 5 seconds: [Concurrency](#concurrency)), with no shared retry quota, so a burst of errors across
  thousands of parallel transfers doesn't leave later requests without retries. Other
  transient errors (a 500, a dropped connection) get 9 retries, backing off about 25 seconds in all, so a server that
  fails every write ends the copy with its error rather than leaving it running for most of an hour. The other side of
  that: a network outage longer than about half a minute fails the files in flight (run the sync again).
- **The whole AWS SDK for Go v2 configuration:** every credential source it knows (SSO, assume-role and
  `credential_process` profiles, web identity, container credentials including EKS Pod Identity, instance roles),
  renewed as they expire on [long runs](#long-runs-and-expiring-credentials) where they can be, plus a profile's `endpoint_url` and `AWS_ENDPOINT_URL_S3`.
- **S3-compatible storage, not just AWS:** point s3kor at any S3 API with `--custom-endpoint-url`, a profile's
  `endpoint_url` or `AWS_ENDPOINT_URL_S3`, addressed path-style; `--no-verify-ssl` accepts a self-signed certificate.
  CI runs every command end to end against [SeaweedFS](https://github.com/seaweedfs/seaweedfs) and
  [moto](https://github.com/getmoto/moto) through a custom endpoint.
- **`--detect-region`** finds each bucket's region for you.
- **`--max-bandwidth=RATE`** keeps a run to part of your link ([Limiting bandwidth](#limiting-bandwidth---max-bandwidth)).
- **Archive a bucket to one tar stream** (`cp -r --tar FILE|-|s3://bucket/key`), with a SHA-256 manifest of every object;
  straight into S3, another account's too, without touching a disk.
- **Pipelines:** `cp - s3://bucket/key` uploads stdin in parts as it arrives, and `cat` (or `cp s3://bucket/key -`)
  writes an object to stdout from parallel ranged GETs, in order, in bounded memory.
- **Size-optimised storage classes** (`S3KOR_OPT_IA`, `S3KOR_OPT_GLACIER`, `S3KOR_OPT_DEEPARCHIVE`): small objects
  stay in `STANDARD` where the cheaper class would cost more, with no lifecycle transitions to pay for.
- **Versioned buckets and clean-up:** `rm --all-versions` deletes every version and delete marker, `rm --multi-part`
  aborts the unfinished multipart uploads of what it deletes, and `rm --multi-part-only` aborts them and deletes nothing.
- **Undo a mistaken `rm -r`** in a versioned bucket: `undelete -r --newer-than 1h` removes the delete markers of the
  last hour from a whole prefix, and never an object version ([Undelete](#undelete---undelete)).
- **Wildcards and filters** for `cp`, `mv`, `sync`, `rm`, `undelete`, `restore`, `ls`, `du` and `compare`: `*`, `**` and `?` in an S3 source, `aws s3`'s
  repeatable `--include`/`--exclude`, `--raw` for keys with `*` or `?` in them, `--min-size`, `--max-size`,
  `--newer-than` and `--older-than` by size and age, and `--start-after`/`--stop-at` to resume or split a job by key
  range. Keys with spaces, `#`, `%` and any
  Unicode are taken exactly as typed ([Wildcards and filters](#wildcards-and-filters)).
- **A list of keys** (`--files-from`, `-` for stdin) for `cp`, `mv`, `rm` and `restore`: retry just what failed, or act on
  the keys another tool chose, with no listing ([Working from a list of keys](#working-from-a-list-of-keys---files-from)).
- **Checksums:** uploads send CRC32 checksums, or on AWS a [CRC64NVME one of the whole object](#checksums-of-objects-written-in-parts)
  for one uploaded in parts, and a download of an object of up to 5 MiB is checked against S3's
  checksum where it has one.
- **Scriptable:** errors on stderr, exit codes `0`/`1`/`2`, `--output` modes from silent to a line per object,
  `--output=json` for scripts, and `--log-file`. A key that would write outside the destination folder (`../`) is refused.
- **An agent skill** for AI coding tools ([Using s3kor with AI tools](#using-s3kor-with-ai-tools)).

## Performance

**Many small objects:** s3kor is fastest: 4.1 s at `-c 400`, 13 times as fast as the aws CLI, where
[s5cmd](https://github.com/peak/s5cmd)'s best was 5.5 s. At their default settings, now 256 workers each, s3kor is
faster too: 4.8 s against 6.3 s.

**Larger objects:** over a home connection, s3kor and s5cmd are level, all about twice as fast as the aws CLI: the link
is full, so the setting makes little difference.

**One huge object, close to the bucket:** from v0.31.2, one large object has more parts in flight at once. Against
s3kor v0.31.1, not another tool:

| One object | v0.31.1 | v0.31.2 | Peak memory |
|---|---:|---:|---:|
| 5.5 GiB, S3 to S3 | 65.5 s | **2.2 s** | under 40 MiB |
| 4 GiB upload | 11.3 s | **3.8 s** | 88 to 213 MiB |
| 4 GiB download | 9.6 s | **3.6 s** | 87 to 158 MiB |
| 4 GiB, S3 to S3 with `--dest-profile` | 24.0 s | **6.2 s** | 90 to 216 MiB |

The first is copied inside S3, so your own link hardly matters. The others need a link that 5 parts at once don't fill,
such as an EC2 instance's in the bucket's region; over a home connection expect little change. Medians of 3, each row
from its own pull request's build taking turns with v0.31.1, on a 4 vCPU CodeBuild machine beside the buckets in
ap-southeast-2. No disk is in the way: the upload is of an empty (sparse) file and the download goes to `/dev/null`
(2026-12-31, pull requests
[441](https://github.com/sethkor/s3kor/pull/441), [445](https://github.com/sethkor/s3kor/pull/445) and
[446](https://github.com/sethkor/s3kor/pull/446)).

**Small objects between two profiles:** `cp -r` with `--dest-profile` copied 1,000 objects of 1 KiB between two buckets
in 0.52 s, against 0.82 s on v0.31.0, by keeping more idle connections for reuse. Measured beside the buckets (CodeBuild
in ap-southeast-2), medians of 5 (2026-12-31, https://github.com/sethkor/s3kor/pull/432).

**Deleting many objects:** `rm -r` deleted 100,000 objects in 38 s at its default settings, 8.7 times as fast as
`aws s3 rm --recursive` ([below](#deleting-many-objects)).

**Night by night:** every night `master` is timed against the newest release on real S3; each benchmark's medians
over time are on the [benchmark trend page](https://sethkor.github.io/s3kor/).

**Listing large prefixes:** `ls` of 100,000 keys takes about 1 s, not 7 s, from v0.32.0: it lists several key ranges at
once and still prints in key order ([its times](#listing-with-ls)).

For the other commands, a prefix whose keys sit in big folders lists about 8 times as fast as one page at a
time, by listing its folders in parallel ([Concurrency](#concurrency)); with that change other layouts listed as fast
as before (their differences below are within the spread between runs). `du` times, beside the buckets (CodeBuild in ap-southeast-2),
median of 3, before and after the change that brought parallel listing (2026-12-21,
https://github.com/sethkor/s3kor/pull/194):

| Layout | Keys | One page at a time | In parallel |
|---|---:|---:|---:|
| 16 folders of 6,250 | 100,000 | 6.9 s | **0.86 s** |
| No folders | 20,000 | 1.36 s | 1.16 s |
| 1 folder of 2,000, then 3,000 of 1 | 5,000 | 0.31 s | 0.37 s |
| 5,000 folders of 2 | 10,000 | 0.62 s | 0.53 s |

Since then a prefix with no folders is listed by several key ranges at once: `du` of the same 20,000 keys took 0.60 s
rather than 1.46 s (same place, median of 3, 2026-12-22, https://github.com/sethkor/s3kor/pull/282).

`compare` lists both sides as `sync` does, so its times are those of a `sync` with nothing to copy. Each layout compared
with itself, in the same place, before (v0.18.0) and after the change that lists each folder by its own prefix, median of
4 runs' medians of 3 (2026-12-21, https://github.com/sethkor/s3kor/pull/263):

| Layout | Keys | Before | After |
|---|---:|---:|---:|
| 1 folder of 2,000, 12 of 1, then 24 of 1,000 | 26,012 | 1.44 s | **0.49 s** |
| 1 folder of 2,000, then 200 of 150 | 32,000 | 2.30 s | **0.65 s** |
| 1 folder of 2,000, then 3,000 of 1 | 5,000 | 0.64 s | 0.44 s |
| 16 folders of 6,250 | 100,000 | 1.46 s | 1.34 s |

The other two layouts above take as long as before.

### Listing with ls

`ls` lists by key range from v0.32.0 (https://github.com/sethkor/s3kor/pull/449), and one page at a time before that, as
`ls --no-parallel-listing` still does. Both ways, from the same build, in the same place, median of 3, taking turns
(2026-12-31):

| Layout | Keys | One page at a time | In parallel |
|---|---:|---:|---:|
| 16 folders of 6,250 | 100,000 | 7.13 s | **1.02 s** |
| 2 folders of 20,000 | 40,000 | 3.00 s | **0.82 s** |
| 1 folder of 2,000, then 200 of 150 | 32,000 | 2.17 s | **0.42 s** |
| No folders | 20,000 | 1.08 s | **0.51 s** |
| 5,000 folders of 2 | 10,000 | 0.76 s | 0.39 s |
| 1 folder of 2,000, then 3,000 of 1 | 5,000 | 0.38 s | 0.30 s |

### Downloading a bucket

1,973 small objects, 37 MB:

| Tool | Setting | Time | vs aws CLI |
|---|---|---|---|
| s3kor | `-c 400` | **4.1 s, fastest** | 13x |
| s3kor | default, `-c 256` | 4.8 s | 11x |
| s5cmd | `--numworkers 400` | 5.5 s | 10x |
| s5cmd | default, 256 workers | 6.3 s | 8x |
| aws CLI | default | 53.2 s | 1x |

264 larger objects, 110 MB:

| Tool | Setting | Time | vs aws CLI |
|---|---|---|---|
| s3kor | `-c 200` | **5.0 s, fastest** | 2x |
| s5cmd | `--numworkers 200` | 5.2 s | 2x |
| s3kor | default, `-c 256` | 5.5 s | 1.9x |
| s5cmd | default, 256 workers | 5.8 s | 1.8x |
| aws CLI | default | 10.3 s | 1x |

Everything above the aws CLI here is within the spread between runs. How it was measured: whole-bucket downloads from S3 (us-east-1)
to a Mac over a home connection in Australia, s3kor v0.4.1, s5cmd v2.3.0, median of 3 runs each, the tools taking turns
run by run (2026-12-18). The `-c 256` rows are from later runs that day, of the build that made 256 the default: on the
small objects, median of 3 taking turns with `-c 100` (8.0 s in that run, 7.5 s above); on the larger ones, median of
10 in a sweep taking turns with `-c 100`, 150, 200 and 400 (5.6 s, 6.1 s, 5.0 s and 5.6 s; see
[Concurrency](#concurrency)).

The more objects and the smaller they are, the bigger the gain: each one is mostly a round trip, and s3kor runs many at
once. `-c` (`--concurrent`) is the knob to turn; see [Concurrency](#concurrency). Larger objects soon fill the link, so
more workers add little there.

### Deleting many objects

100,000 one-byte objects in 16 folders. This is synthetic data, made for the test; a delete request
carries only the objects' keys, not their content:

| Tool | Setting | Median | Range | vs aws CLI |
|---|---|---:|---:|---:|
| s3kor `rm -r` | `-c 3` | **32.4 s** | 31.5 to 58.7 s | 10.2x |
| s3kor `rm -r` | default, `-c 30` | 38.0 s | 37.5 to 45.8 s | 8.7x |
| `aws s3 rm --recursive` | default | 330.7 s | 329.0 to 331.7 s | 1x |

s3kor sends up to 1,000 objects a request; the aws CLI sends a request per object, 10 at once by default. S3's own
limit is what holds s3kor back here: it throttled some requests at the default `-c`, and s3kor adapts to that
([Concurrency](#concurrency)). v0.28.0 didn't, and took about 252 s at the default (median of 4 runs the same day,
https://github.com/sethkor/s3kor/issues/342).

How it was measured: s3kor v0.29.0 and aws CLI 2.44.7, from a Mac 14.5 ms from an unversioned bucket in
ap-southeast-2, median of 3 runs each, the tools taking turns, each run on its own identical copy of the objects
(2026-12-24, `tools/benchrm.sh`).

### At scale

A bucket of 3.7 million small objects (66 GB) took 1 hour 31 minutes to download at `-c 200` (v0.2.2, from
us-east-1 to Australia), about 680 objects a second. Memory no longer grows with the number of objects (v0.3.0 used
about 1.7 GB at 500,000; [issue 85](https://github.com/sethkor/s3kor/issues/85)): an object of up to 5 MiB streams to
its file through a small buffer, so a download of 200,000 small objects at `-c 200` held under 50 MB of heap in a local
test. An object over 5 MiB downloads in 5 MiB parts, 5 at once (up to 20 while others leave room), and downloads of such objects share at most 5
parts per `-c` and never more than 200 parts across the whole copy: about 1 GB of part buffers at most (about 300 to 500 MB
estimated). So past `-c 40` a higher `-c` adds no parallelism for objects over 20 MiB (the 200 parts fit more smaller
ones: up to 100 objects of 6 to 10 MiB), and their memory stops growing there; before this cap, `-c 200` held about 2.5 GB
([issue 87](https://github.com/sethkor/s3kor/issues/87)).

## Requirements

- AWS credentials s3kor can find the usual way (the AWS SDK for Go v2's default chain): the `aws` CLI's `credentials`
  and `config` files (`--profile`, SSO, assume-role and `credential_process` profiles included), environment
  variables, web identity, or a container (ECS task, EKS Pod Identity) or instance role.
- To build it yourself, Go 1.26 or later.

A read-only first check, once installed: `s3kor ls` lists your buckets, and `s3kor ls s3://<a bucket you can read>/`
what's in one, without changing anything.

Easiest way to install if you're on a Mac or Linux (amd64 or arm64)  is to use [Homebrew](https://brew.sh/)

Type:

```
brew update
brew trust --cask sethkor/tap/s3kor
brew install --cask sethkor/tap/s3kor
```

It's a cask (GoReleaser deprecated formulas). Homebrew loads a cask from a tap outside Homebrew's own only once you
trust it, hence `brew trust` (for this cask only; `--tap sethkor/tap` trusts the whole tap). Installed it before as a
formula? Trust the cask as above and the next `brew update` moves it to the cask; if it has already run without the
trust, `brew uninstall s3kor` and install the cask as above. The macOS binary isn't notarised, so the cask clears its
quarantine flag on install.

On Windows (amd64 or arm64), use [Scoop](https://scoop.sh/). Its bucket is in the same repository as the tap:

```
scoop bucket add sethkor https://github.com/sethkor/homebrew-tap
scoop install sethkor/s3kor
```

`scoop update s3kor` upgrades it. The Windows binary isn't code-signed: installed by Scoop it runs without a
SmartScreen prompt, while a zip downloaded in a browser may get one.

Or, once Microsoft has accepted the package into [winget](https://learn.microsoft.com/windows/package-manager/)'s
repository (releases' manifests go there as pull requests, and Microsoft's checks take hours to days), with
nothing to add first:

```
winget install sethkor.s3kor
```

`winget upgrade sethkor.s3kor` upgrades it.

For other platforms take a look at the releases in Github.  I build binaries for:

|OS            | Architecture                             |
|:------------ |:---------------------------------------- |
|Mac (Darwin)  | amd64 (aka x86_64), arm64                |
|Linux         | amd64, arm64, 386 (32 bit), arm (v6, v7) |
|Windows       | amd64, arm64                             |

Let me know if you would like a particular os/arch binary regularly built.

### Verifying a download

Each release from the one after v0.0.37 on has `checksums.txt` (SHA-256 of every archive) and a signed build provenance attestation, made by the
release workflow on `master`. To check an archive, with the [GitHub CLI](https://cli.github.com/):

```
sha256sum --ignore-missing -c checksums.txt        # macOS: shasum -a 256 --ignore-missing -c checksums.txt
gh attestation verify s3kor_1.2.3_Linux_amd64.tar.gz --repo sethkor/s3kor \
  --signer-workflow sethkor/s3kor/.github/workflows/release.yml --source-ref refs/heads/master
```

The same attestation is attached to the release as `s3kor.sigstore.json`, so
`gh attestation verify --bundle s3kor.sigstore.json …` can check it without querying GitHub's attestation API. That
still fetches Sigstore's trusted root unless you also give it one with `--custom-trusted-root`.

Or build it yourself (Go 1.26 or later):
```
go install github.com/sethkor/s3kor@latest
```


The cli emulates the [aws cli s3](https://aws.amazon.com/cli/) commands as close as possible so as to be a drop in replacement.  Supported s3 operations:

- [X] Copy - cp
- [X] Remove - rm
- [X] Undelete - undelete
- [X] List - ls
- [X] Syncronize - sync
- [X] Make and remove a bucket - mb, rb
- [X] Disk usage - du
- [X] Object metadata - head
- [X] Presigned URLs - presign
- [X] Restore archived objects - restore
- [X] Move - mv
- [X] Compare two locations - compare
- [X] Print an object to stdout - cat

Use `--help` or `-h` on the command line to help you along the way; after a command it lists that command's flags too (`s3kor cp -h`). The blocks under each command below show only its own flags, not the global ones above; the groups `cp`, `mv` and `sync` share are under [Flag groups for cp, mv and sync](#flag-groups-for-cp-mv-and-sync).

```
usage: s3kor [<flags>] <command> [<args> ...]

s3 tools using golang concurency


Flags:
  -h, --[no-]help           Show context-sensitive help (also try --help-long and --help-man).
      --custom-endpoint-url=CUSTOM-ENDPOINT-URL
                            AWS S3 Custom Endpoint URL
      --profile=PROFILE     AWS credentials/config file profile to use
      --region=REGION       AWS region
      --[no-]detect-region  Auto detect region for the buckets
  -v, --[no-]verbose        For cp, mv, sync, rm, undelete, restore and rb --force, a line per object (chatty), unless --output or -q is given; for compare, a line for each key that is the same too
      --[no-]debug          Write a debug-level log: to --log-file if given, otherwise to stderr
      --log-file=PATH       Write a log to this file (appended to; debug level with --debug, info level without)
      --request-payer=requester
                            Agree to pay for requests to a Requester Pays bucket: requester.
      --[no-]no-sign-request
                            Send requests unsigned, without credentials, as for a public bucket.
      --[no-]no-verify-ssl  Don't verify S3's TLS certificate, for an S3-compatible endpoint with a self-signed one (warns on stderr).
      --output=MODE         What cp, mv, sync, rm, undelete, restore, rb --force and cat print (cat prints nothing but errors unless asked): silent (nothing but errors), summary (a summary line; the default when stdout isn't a terminal), pretty (progress bars and a summary; the default on a terminal), chatty (a line per object and a summary) or json (a JSON object per line, for scripts: cp, mv, sync, rm, undelete, restore, ls and compare only). -q is silent, -v chatty.
      --[no-]dry-run        For cp (not with - or --tar), sync, rm, undelete and restore, print what would be done (chatty marks each line (dryrun)) and change nothing
      --[no-]version        Show application version.

Commands:
help [<command>...]
    Show help.

rm [<flags>] <S3Uri>
    remove

undelete [<flags>] <S3Uri>
    Bring back deleted objects in a versioned bucket, by removing the delete
    markers on top of their newest version

ls [<flags>] [<S3Uri>]
    list

cp [<flags>] <source> [<destination>]
    copy

cat [<flags>] <S3Uri>
    Write an object to stdout, fetched in ranges of --part-size, several at once

sync [<flags>] <source> <destination>
    sync

compare [<flags>] <source> <destination>
    Report what differs between two locations, S3 or local, copying nothing: exit 0 if they match, 1 if they differ

mb <S3Uri>
    Make a bucket, in --region (or the profile's region)

rb [<flags>] <S3Uri>
    Remove a bucket. It must be empty, unless --force is given

du [<flags>] <S3Uri>
    Print the total size and number of the objects under a prefix

head [<flags>] <S3Uri>
    Print an object's metadata, size, ETag, checksums, storage class and tags as
    JSON

mv [<flags>] <source> <destination>
    move: copy, then delete each source once its copy is checked, if the source
    hasn't changed since

presign [<flags>] <S3Uri>
    Print a presigned URL that downloads (GET) the object, or uploads it with
    --put

restore [<flags>] <S3Uri>
    Ask S3 to restore archived objects (GLACIER, DEEP_ARCHIVE,
    Intelligent-Tiering archive tiers) so they can be read; it doesn't wait
```

`--profile` will always look in the usual place for your aws `credentials` or `config` file. SSO (IAM Identity Center)
profiles work too: sign in with `aws sso login --profile <name>` first. A profile's own `endpoint_url`, or the
`AWS_ENDPOINT_URL` / `AWS_ENDPOINT_URL_S3` environment variables, work like `--custom-endpoint-url` (path-style
addressing included). Unlike `--custom-endpoint-url`, the variables apply to the `--dest-profile` side too.

`--request-payer requester` agrees to pay for the requests to a [Requester Pays](https://docs.aws.amazon.com/AmazonS3/latest/userguide/RequesterPaysBuckets.html)
bucket: s3kor then sends `x-amz-request-payer: requester` with every request, which a bucket without Requester Pays
ignores (`presign` puts it in the URL's query string instead: [Presigned URLs](#presigned-urls---presign)). `--no-sign-request` sends every request unsigned, with no credentials, for a public bucket such as those of
the [Registry of Open Data on AWS](https://registry.opendata.aws/). With `--dest-profile` it applies to the source
side only, so a public bucket can be copied into one of your own. A directory bucket takes only signed requests, so
with the flag anything on one fails. `--no-verify-ssl` doesn't check the TLS certificate
of the endpoint (both sides), for an S3-compatible endpoint with a self-signed certificate; anyone on the path can then
read and change what is sent, so s3kor prints a warning on stderr every time it is used.

### IAM permissions

What the credentials must allow, by command, from the S3 calls s3kor makes. Unless the table says otherwise, an object action
(`s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and the rest) is on the objects (`arn:aws:s3:::bucket/*`), and
`s3:ListBucket`, `s3:ListBucketVersions`, `s3:ListBucketMultipartUploads`, `s3:GetBucketLocation`,
`s3:GetBucketVersioning`, `s3:CreateBucket` and `s3:DeleteBucket` are on the bucket (`arn:aws:s3:::bucket`).

| Command or flag | IAM actions |
|---|---|
| Any command on a bucket, when no Region is set (by `--region`, the profile or the environment) or with `--detect-region` | `s3:GetBucketLocation`, to find the bucket's Region (not a directory bucket's, which is in its name). Without it s3kor asks with an unsigned `HeadBucket`, which needs no permission ([Automatic region detection](#automatic-region-detection-for-your-buckets)) |
| `ls`, `du`, `compare`; any S3 source of `cp`, `sync` or `mv`, even one key (except with `--version-id` or `--files-from`); `sync`'s S3 destination; `rm -r`, `restore -r` and wildcards | `s3:ListBucket`, with and without a delimiter and on the prefixes below the one given, for a large prefix listed in parallel ([Concurrency](#concurrency)): refused with a delimiter or below the prefix given, the listing goes on one page at a time (`ls`, by key ranges that don't begin at folders), except `ls --folders`, which always sends a delimiter and fails. `sync --delete` between two buckets of one name (`--dest-profile`) also lists the prefix that overlaps, on both sides |
| `ls` with no argument | `s3:ListAllMyBuckets` (on `*`) |
| `ls --multi-part`, `du --multi-part` | `s3:ListBucketMultipartUploads`, and `s3:ListMultipartUploadParts` on the objects for each upload's parts and size |
| `--all-versions` (`ls`, `du`, `rm`), `undelete` | `s3:ListBucketVersions`, with a delimiter for a wildcard of one level: refused with it, everything under the prefix is listed |
| Reading objects: `cp`, `sync` and `mv` from S3, `cat`, `head`, `--tar` | `s3:GetObject` (the `HeadObject` calls need it too) |
| `head` | `s3:GetObjectTagging` too, for the tags; without it, `head` prints the rest |
| An S3 to S3 `cp -r`, `sync` or `mv -r` that might be into its own source, one of the two named by an access point alias | `s3:ListBucket` on the source's prefix, on both sides ([Copy](#copy---cp)); `cp` and `mv` go on without it, with a note |
| Writing objects: `cp`, `sync` and `mv` to S3, uploads from stdin, `--tar` (and `--tar-manifest`) to S3 | `s3:PutObject` (covers multipart uploads), `s3:PutObjectAcl` with `--acl` only (without it no ACL is sent), and `s3:AbortMultipartUpload` to clean up a multipart upload that fails |
| Not overwriting (`--no-clobber`, `--if-size-differ`, `--if-source-newer`), `sync --checksum` | `s3:GetObject` on the destination too, and `s3:ListBucket` there: without it S3 answers a missing key with 403, not 404, which fails the object under `--if-size-differ`, `--if-source-newer` and `--dry-run --no-clobber` |
| `--tar-split` | `s3:GetObject` and `s3:ListBucket` on the destination too, to look for an earlier run's index and archives. Without `s3:ListBucket` the set is still written (with `--no-clobber` it isn't), and a note says that archives left behind weren't looked for |
| S3-to-S3 copies, tags | Tags are copied when the source has some: `s3:GetObjectTagging` on the source (without it, a multipart copy or a download-and-upload skips the tags silently, and `mv` fails rather than lose them) and `s3:PutObjectTagging` on the destination. `--tags` needs `s3:PutObjectTagging` |
| `mv` | Those of `cp`, plus `s3:DeleteObject` on the source and `s3:GetObject` on an S3 destination (each copy is checked before its source goes) |
| `rm`, `sync --delete` | `s3:DeleteObject`; `rm` of one key with a size or date filter, `s3:GetObject` too |
| `--files-from` | No listing. `cp` and `mv` from S3, and `restore`, read each key with a `HeadObject`: `s3:GetObject`, and `s3:ListBucket` on the bucket, without which a key that isn't there fails as access denied (403) rather than missing |
| `rm --multi-part`, `--multi-part-only` | `s3:ListBucketMultipartUploads` and `s3:AbortMultipartUpload`; with `--dry-run`, `s3:ListMultipartUploadParts` for their size (without it, a note says so). `--multi-part` on one key also reads whether its object is there: `s3:GetObject`, and `s3:ListBucket`, without which it deletes as if it were |
| `--version-id` | `s3:GetObjectVersion` (`cp`, `cat`, `head`, `restore`, and `rm`'s filters), `s3:GetObjectVersionTagging` (`head`, and `cp` of a version with tags), `s3:DeleteObjectVersion` (`rm`) |
| `rm --all-versions`, `undelete` | `s3:ListBucketVersions` and `s3:DeleteObjectVersion` |
| `mb`, `rb` | `s3:CreateBucket`, `s3:DeleteBucket`. `rb --force` empties the bucket first: those of `rm -r --multi-part`, plus `s3:GetBucketVersioning`, and `--all-versions`' unless the bucket has never had versioning; they're needed too when its versioning can't be read |
| `restore` | `s3:ListBucket` (with `-r` or a wildcard), `s3:GetObject` (the plan's `HeadObject`s), `s3:RestoreObject`. `--estimate` adds `pricing:GetProducts` (on `*`) |
| `presign` | None to make the URL, which works only if the identity that signed it has the action itself (`s3:GetObject`, or `s3:PutObject` for `--put`) |
| SSE-KMS (a bucket whose default encryption is SSE-KMS, `--sse aws:kms` or `--sse-kms-key-id`) | On the KMS key: `kms:Decrypt` to read; `kms:GenerateDataKey` to write, and `kms:Decrypt` too for a multipart upload or copy |
| A directory bucket (S3 Express One Zone), read or written | `s3express:CreateSession` on the bucket (`arn:aws:s3express:region:account:bucket/name`), instead of the `s3:` object and listing actions there |
| `--dest-profile` | The source profile needs the reading actions above on the source, and the destination profile the writing ones on the destination, since s3kor downloads with one and uploads with the other (`compare` only reads, with both) |
| Transfer Acceleration (`--accelerate`), `--request-payer` | None of their own |

Two examples, for one bucket (replace `my-bucket`, and `arn:aws:` in [GovCloud or China](#tested-with)). Read only (`ls`, `du`, `cat`, `head`, `compare`, and `cp` or `sync`
from it):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": "arn:aws:s3:::my-bucket"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:GetObjectTagging"],
      "Resource": "arn:aws:s3:::my-bucket/*"
    }
  ]
}
```

Read and write, without creating or deleting the bucket (adds `cp`, `sync`, `mv` and `rm` into it, `rm --multi-part`
and `sync --delete`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"],
      "Resource": "arn:aws:s3:::my-bucket"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject", "s3:GetObjectTagging",
        "s3:PutObject", "s3:PutObjectTagging",
        "s3:DeleteObject", "s3:AbortMultipartUpload"
      ],
      "Resource": "arn:aws:s3:::my-bucket/*"
    }
  ]
}
```

Add `s3:PutObjectAcl` for `--acl`, the `*Version` actions for `--version-id`, `--all-versions` and `undelete`, `s3:ListMultipartUploadParts` on the objects (and,
to the read-only policy, `s3:ListBucketMultipartUploads` on the bucket) for `ls --multi-part`, `du --multi-part` and a `--dry-run` of `rm --multi-part`, `s3:RestoreObject`
for `restore`, and the KMS actions on the key for an SSE-KMS bucket.

The tests keep this section true to the code: `iam_test.go` lists every AWS API call s3kor makes with the IAM actions
it can need, fails when the code makes a call that list lacks, and fails when this section leaves out an action from the
list or names one that isn't in it. A pull request that changes only Markdown outside `skills/` skips the tests, so a change to this
section alone is checked by the next run that tests code (a code pull request, or the push to `master`).

### Long runs and expiring credentials

A run that outlasts its credentials needs new ones part way. The AWS SDK gets them where it can, which depends on where
they come from:

| Credentials | On a long run |
|---|---|
| Access key of an IAM user | Don't expire |
| Role of an EC2 instance, ECS task or EKS pod | Renewed |
| Profile that assumes a role | Renewed for as long as the source profile's own credentials work |
| `credential_process` | Renewed by running it again, if it gives an `Expiration` and can answer with nobody there. Objects whose turn comes while it fails, even briefly, count as failed |
| SSO (IAM Identity Center) | Renewed until the sign-in session ends. A new `aws sso login` during the run isn't picked up |
| Temporary keys in the environment (`AWS_SESSION_TOKEN`) or pasted into a profile | **Never renewed** |

With `--dest-profile`, each side has its own, and either can run out first. An S3 Express One Zone (directory) bucket
doesn't get the early stop below: each request there still has its 10 attempts.

When they expire and there are no new ones, s3kor stops: what is left isn't tried, and counts as failed (exit `1`). It
says whose credentials they were and what to do:

```
s3kor: error: d/f020.bin operation error S3: PutObject, get identity: get credentials: the credentials of --profile work have expired (ExpiredToken), and there are no new ones
s3kor: error: 179 more failed as the credentials of --profile work have expired
s3kor: 180 failed
s3kor: the credentials of --profile work have expired: sign in again with aws sso login --profile work, then run this again
```

(`--output=json` still has a record for each object.) A multipart upload under way can't be aborted without credentials,
so S3 keeps its parts, and bills for them. The error then ends with the `s3kor rm --multi-part-only --upload-id` command
that aborts it, to run once you've signed in again. It's quoted for a Unix shell, or for PowerShell on Windows. If the
key has a `"` in it, use PowerShell 7.3 or later: an older one, Windows PowerShell 5.1 included, doesn't pass s3kor
the key as it is, so nothing is aborted and the parts stay.

For a run that may take hours, above all [`--tar` to S3](#archiving-to-s3---tar-s3bucketkey), which starts again from the
beginning if it fails:

- Use credentials that are renewed, such as an instance's role, or make the session longer than the run: an SSO sign-in
  session's length is set in IAM Identity Center. Sign in again just before you start.
- Split the work, by prefix or with `--start-after` and `--stop-at`. For a copy, use `sync`: run again, it copies only
  what is left.
- Give the destination bucket a
  [lifecycle rule](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html)
  that aborts incomplete multipart uploads after a few days, so that parts left behind don't stay for good.

### Errors and exit codes

Errors go to stderr. The exit code is:

- `0`: success.
- `1`: the command ran, but some or all objects failed (each failure is listed, then how many there were). A source
  file that can't be opened or read counts as a failed object, and so does a link `--follow-symlinks` can't follow.
  Output of `ls`, `du`, `head` or `--output=json` that can't be written (a full disk) exits `1` too, but `compare`'s,
  in any form, exits `2`: its `1` says that the two sides differ.
- `2`: a usage or setup error, found before any object was touched: bad arguments, an AWS profile that can't be
  loaded, a local path that doesn't exist, or a bucket that can't be found while detecting its region; and
  `restore`'s refusals after its plan, before any restore is requested (a missing `--days`, a declined question). A failure
  found later, such as a bucket listing refused or not found with `--region` given, exits `1`.

A run that is interrupted (Ctrl-C, SIGTERM, SIGHUP) ends by that signal, so a shell gives 128 and its number (`130` for
Ctrl-C), but on Windows, once a transfer has started, it exits `1`. It first removes its unfinished downloads ([Downloaded files](#downloaded-files))
and aborts the multipart uploads in flight, of uploads and copies, whose parts S3 would otherwise keep, and bill for: up to
about half a minute, if S3 is slow to answer. If S3 refuses an abort, stderr has the `s3kor rm --multi-part-only`
command that does it. A second Ctrl-C ends s3kor at once, and leaves the parts, as `kill -9` does; so can an interrupt at the
moment an upload is being created. `s3kor ls --multi-part` lists them.

A bucket listing that fails part way still copies what was listed before the failure, then exits `1`. `sync` to a
bucket transfers nothing if the destination bucket can't be listed, since there is nothing to compare against. `sync`
from a bucket also counts errors walking the local destination folder as failures. `sync --delete` deletes nothing
after any failure ([Deleting with --delete](#deleting-with---delete)).

`compare` has its own meaning for them: `0` when the two locations match, `1` when they differ, and `2` for any
error, a failed listing included ([Compare](#compare---compare)).

An archived source object (`GLACIER`, `DEEP_ARCHIVE`, or an Intelligent-Tiering archive tier) can't be read until it's
restored: S3 refuses it with `InvalidObjectState`. `cp`, `mv` and `sync` count it as a failed object and carry on with
the rest, and `cat` fails. Either way the exit is `1`, with a note on stderr giving how many objects were archived and
in which storage class, from S3's error (`s3kor: 2 objects are archived (DEEP_ARCHIVE: 1, GLACIER: 1) ...`; an
Intelligent-Tiering object as `INTELLIGENT_TIERING (ARCHIVE_ACCESS)`). A store that doesn't give the class in its
error gets the list of classes that can be archived instead; alongside known ones, it counts as `class not given`.
Restore them first ([`s3kor restore`](#restore-archived-objects---restore); a restore takes hours), then run the
command again. `head` works on an archived object.

`--skip-archived` on `cp`, `mv` and `sync` skips such an object instead: a note on stderr for each one, naming its
class where S3's error gives it (`s3kor: s3://bucket/key: skipped: DEEP_ARCHIVE, ...`, otherwise `skipped: archived,
...`), and nothing written for it (a local file it would have replaced is left as it was), and it isn't a failure, so
the exit is `0` if nothing else failed and `sync --delete` still runs. `mv` keeps its source. The summary counts it
(`1 skipped (archived)`; in `--output=json`, a `skip` record with `"reason":"archived"`, its `storage_class` where
known, and the summary's `archived`). It lets a copy of a bucket that holds a few archived objects succeed. It doesn't
apply to `cp s3://... -`: an empty stream would pass for an empty object.

### Output

`--output` chooses what `cp`, `mv`, `sync`, `rm`, `undelete`, `restore` and `rb --force` print on stdout (`ls` prints its listing, or with
`--output=json` its records; `compare` its differences, or with `--output=json` their records ([Compare](#compare---compare)); `mb`, `rb`, `du`, `head` and `presign` print their result as described under each, and
refuse `--output=json`):

![pretty, chatty, summary and silent output, recorded against a local S3 server](docs/output-demo.gif)

| Mode | Prints | Default |
|---|---|---|
| `pretty` | Progress bars (files, and bytes for `cp`; drawn live on a terminal only), then a summary | when stdout is a terminal |
| `summary` | The summary line only | when stdout isn't a terminal: a pipe, a file, a cron or CI log |
| `chatty` | A line per object, as the aws CLI does, then a summary | with `-v` |
| `silent` | Nothing: errors only, on stderr | with `-q` |
| `json` | A JSON object per line, for scripts ([JSON output](#json-output)) | |

Off a terminal the default is `summary`, not a line per object: a copy of millions of objects would otherwise write
millions of lines into a cron or CI log. Ask for the lines with `-v` or `--output=chatty`.

To keep a record in a file, redirect stdout. That alone gives the summary; add `-v` for a line per object. Errors go
to stderr, so add `2>&1` to put them in the same file, or `2>` a file of their own:

```
s3kor cp -r photos s3://bucket/photos > copy.log                        # the summary line only
s3kor cp -r -v photos s3://bucket/photos > copy.log 2>&1                # a line per object, the summary and any errors
s3kor cp -r -v photos s3://bucket/photos > copy.log 2> copy-errors.log  # errors in a file of their own
```

That file is a record of what was done. To find out why something went wrong, ask for s3kor's own debug log too,
with `--debug`, in a file of its own ([Logging](#logging)):

```
s3kor cp -r -v --debug --log-file=debug.log photos s3://bucket/photos > copy.log 2>&1
```

`-q` (`--quiet`) is `--output=silent` and `-v` (`--verbose`) `--output=chatty`. `--output` wins over both, and `-q`
over `-v`. A debug log is a separate thing, `--debug` ([Logging](#logging)).

chatty's lines:

```
upload: photos/a.jpg to s3://bucket/photos/a.jpg
download: s3://bucket/photos/a.jpg to photos/a.jpg
copy: s3://bucket/photos/a.jpg to s3://other/photos/a.jpg
copy: s3://bucket/photos/a.jpg (version 3HL4kqtJlcpXroDTDmJ.rmSpXd3dIbrHY) to s3://other/photos/a.jpg
delete: s3://bucket/photos/a.jpg
delete: s3://bucket/photos/a.jpg (version 3HL4kqtJlcpXroDTDmJ.rmSpXd3dIbrHY)
undelete: s3://bucket/photos/a.jpg
```

A line names the S3 source's version where one was given: the version `cp --version-id` copied or downloaded, or the
one `rm --all-versions` or `--version-id` deleted.

`sync` prints no line for an object already up to date, nor `cp` for one its `--no-clobber`, `--if-size-differ` or
`--if-source-newer` kept. The summary, in summary, pretty and chatty alike, gives the objects copied, their size, the
time taken and the average speed, then how many were deleted (`sync --delete`), up to date (`sync`), not overwritten
(`cp`) and failed, where there were any. Deletes alone (`rm`) read `Done: 12 objects deleted in 1.2s`:

```
Done: 1204 objects, 3.1 GiB in 42.17s (75.3 MiB/s), 3 deleted, 18 up to date, 2 failed
```

#### --dry-run

`--dry-run` (before or after the command) makes `cp`, `sync`, `rm`, `undelete` and `restore` list, compare and report as usual, but copy,
delete, abort, restore and create nothing: not even a missing local destination folder. Chatty lines start `(dryrun)`, as the
aws CLI's do, the summary starts `Dry run` instead of `Done`, says `to delete` for `deleted` and gives no speed, and a note on stderr says nothing will
be changed. `rm --multi-part` counts the uploads it would abort apart from the objects, with their parts and
size (`Dry run: 1 multipart upload to abort (3121 parts, 1.6 TiB) in 420ms`). A dry run still checks what it can without
changing anything (a key that would land outside a local folder still fails), but not what only the write would find,
such as a file that can't be read or a bucket that refuses the write. `mv`, `cp --tar`, `mb` and `rb` refuse `--dry-run` (exit `2`) rather than run for real.

```
s3kor --dry-run sync -v --delete photos s3://bucket/photos
(dryrun) upload: photos/new.jpg to s3://bucket/photos/new.jpg
(dryrun) delete: s3://bucket/photos/gone.jpg
Dry run: 1 object, 2.1 MiB in 310ms, 1 to delete, 1203 up to date
```

The errors themselves go to stderr, then the exit code says how it went ([Errors and exit codes](#errors-and-exit-codes)).
pretty colours the summary's `Done` and failures on a terminal, unless `NO_COLOR` is set (to anything but empty) or
`TERM` is `dumb`. On Windows it turns on the console's virtual terminal processing for that, and leaves colour off
where the console refuses it. Notes such as a flag having no effect go to stderr, except in silent mode.

`rm` and `undelete` delete in batches of up to 1,000 keys or markers; a key S3 refuses within a batch (`AccessDenied`,
say) is reported as a failure with its own error, and exits `1`. A request that fails as a whole deletes none of its
keys, and is a failure of each: stderr has the error once, with the first three keys and how many more there are, and
`--output=json` an `error` record for every one.

#### JSON output

`--output=json` prints one JSON object per line ([JSON Lines](https://jsonlines.org)) on stdout, for `cp`, `mv`,
`sync`, `rm`, `undelete`, `restore` and `ls`: one per object (or, for `ls` with no argument, bucket, for `ls --folders`, folder too, and for `ls --multi-part`, upload) listed, aborted (`rm --multi-part`, `--multi-part-only`), copied, moved, skipped, kept, deleted, undeleted or restored (or, with `--dry-run` on `cp`, `sync`, `rm`, `undelete` or `restore`, that would be), one per error, then a summary, always last; `restore` starts with a `plan` record, and `restore --status` gives a `status` record per archived object. Nothing
else goes to stdout: no progress bars, no colour. Errors are also printed on stderr as in every mode, notes go to
stderr, and the exit codes are the same ([Errors and exit codes](#errors-and-exit-codes)).

```
$ s3kor --output=json cp -r s3://bucket/photos/ photos
{"schema":3,"op":"download","src":"s3://bucket/photos/a.jpg","dst":"photos/a.jpg","size":52133}
{"schema":3,"op":"error","src":"s3://bucket/photos/b.jpg","error":"photos/b.jpg operation error S3: GetObject, ... AccessDenied ..."}
{"schema":3,"op":"summary","objects":1,"bytes":52133,"skipped":0,"kept":0,"deleted":0,"failed":1,"seconds":0.412}
$ s3kor --output=json ls s3://bucket/photos/
{"schema":3,"op":"list","src":"s3://bucket/photos/a.jpg","key":"photos/a.jpg","size":52133,"mtime":"2026-12-01T03:04:05Z","etag":"9b2cf535f27731c974343645a3985328","storage_class":"STANDARD"}
{"schema":3,"op":"summary","objects":1,"bytes":52133,"skipped":0,"kept":0,"deleted":0,"failed":0,"seconds":0.087}
```

Every object has `schema` and `op`; a field that doesn't apply is left out.

| Field | In | What |
|---|---|---|
| `schema` | every object | The schema's version, `3` (what changed [from `2`](#upgrading-schema-3), and [from `1`](#upgrading-schema-2)). It goes up when a script that read the old output could now get a wrong answer: a field or an `op` is removed, a field changes meaning, a count covers less or more than it did, a value moves from one `reason` to another, or a kind of record stops being written. New fields, new `op` values and new `reason` values for cases that weren't reported before can be added without it, so ignore what you don't know. |
| `op` | every object | `upload`, `download`, `copy`, `move` (`mv`: copied, checked, source deleted), `skip` (`sync`: already up to date; with a `reason`, skipped for that reason instead), `kept` (`cp`: the destination exists and `--no-clobber` or an `--if-*` flag kept it; `sync --delete`, with `reason` `link`: a key not deleted because a symbolic link in the local source names it or a folder it's under), `delete`, `abort` (`rm --multi-part` or `--multi-part-only`: a multipart upload), `undelete` (`undelete`: a key brought back), `restore` (`restore`: a restore requested), `plan` (`restore`: what it would restore, first, before any), `status` (`restore --status`: one object's state), `list` (`ls`), `folder` (`ls --folders`: a folder, with its `src` and `key` alone), `bucket` (`ls` with no argument), `multipart_upload` (`ls --multi-part`), `error` or `summary` |
| `src` | objects, `error` | What was copied, skipped, deleted or listed: a local path or `s3://bucket/key` (for a `link` record, the link's path). In an `error`, the S3 object a download or multipart copy read, or that `rm` couldn't delete or `undelete` bring back, or a `--files-from` key that couldn't be read, where the failure is one object's |
| `dst` | `upload`, `download`, `copy`, `move`, `kept`, `error` | Where it went (`FILE:name` for `--tar FILE`, `s3://bucket/key:name` for one to S3). In an `error`, the S3 object an upload or copy was writing |
| `size` | objects but `delete` and `undelete` | Bytes (a `kept` object's: the source's; with `reason` `link`, the destination's). Not in a `delete` (rm doesn't know it), an `undelete`, a `skip` with `no_version` or a delete marker |
| `version_id` | `delete`, `copy`, `download`, `kept`, `list`, `error` | The version deleted (`rm --all-versions` or `--version-id`), copied or downloaded (`cp --version-id`), listed (`ls --all-versions`) or refused |
| `key` | `list`, `folder`, `multipart_upload` | The key (a folder's ends in `/`), without the bucket |
| `bucket`, `created`, `region` | `bucket` | The bucket's name, when it was created (RFC 3339 in UTC) and its Region; the last two left out where the server doesn't send them |
| `upload_id`, `started`, `parts` | `multipart_upload`, `abort` | The upload's ID, when it started (RFC 3339 in UTC) and how many parts it has so far; its `size` is their bytes. An `abort` has no `started`, and `parts` and `size` only under `--dry-run`. `parts` and `size` are left out where the parts couldn't be listed |
| `mtime` | `list` | Last modified, RFC 3339 in UTC |
| `etag` | `list` | The ETag, without the quotes S3 puts round it. Not an MD5 for an object uploaded in parts or encrypted with KMS |
| `storage_class` | `list`, `multipart_upload`, `skip`, `restore`, `status` | `STANDARD`, `STANDARD_IA`, … as S3 gives it (on a `restore` or `status` record, or a `skip` with one of `restore`'s reasons, the object's, from its HeadObject); on an archived skip, the class from S3's error (without an Intelligent-Tiering access tier), left out where the error gives none |
| `is_latest` | `list` with `--all-versions` | Whether this is the key's current version |
| `delete_marker` | `list` with `--all-versions` | `true` for a delete marker |
| `error` | `error` | The error, as stderr gives it (a refused `sync --max-delete` is one, with no `src`) |
| `reason` | `skip`, `kept`, `status` | On a `kept` record, `link` (`sync --delete`: kept for a symbolic link in the local source). On a `skip`, why it was skipped when it wasn't up to date: `archived` (`--skip-archived`: S3 won't read it until it's restored; such a record has no `size`), `no_version` (`undelete`: the key has a delete marker but no version left to bring back), or `restore`'s: `already_restored` (a restored copy is there to read), `expiry_extended` (restored between the plan and its `RestoreObject`, whose 200 means S3 moved that copy's expiry to `--days`), `in_progress` (a restore is under way) or `not_archived` (an object that left its archive tier after the plan, its `storage_class` then the one it has now; the plan's own not-archived objects get no record, only the count). On a `status` record, the archived object's state: `already_restored`, `in_progress` or `not_started` |
| `archive_status`, `expiry` | `status` | `restore --status`: an Intelligent-Tiering object's archive tier (`ARCHIVE_ACCESS`, `DEEP_ARCHIVE_ACCESS`), and a restored copy's expiry, RFC 3339 in UTC; each left out where there is none |
| `markers` | `undelete`, `summary` | The delete markers `undelete` removed from the key, and from all of them (to remove, with `dry_run`); in the summary of `ls --all-versions`, those listed, which aren't in `objects`. Left out of the summary when there were none |
| `dry_run` | `upload`, `download`, `copy`, `delete`, `abort`, `undelete`, `restore`, `plan`, `summary` | `true` under `--dry-run`: the object would be copied, deleted, undeleted or restored, and nothing was changed. Never on a skip or kept record, which changes nothing either way; left out otherwise |
| `objects`, `bytes` | `summary`, `plan` | Objects done (listed, for `ls`; restores requested, for `restore`; to restore, in a `plan`) and their bytes; skipped, kept and deleted ones not included |
| `estimate` | `plan` | `--estimate`'s: `{"currency":"USD","region":...,"total":...,"complete":...,"items":[...]}`. Each item has `storage_class` (and `archive_status`), `part` (`retrieval`, `requests` or `restored copy`), `quantity` (GB, or requests), `usage_type` (the one priced, as listed, or the one looked for), and either its `unit`, `price_per_unit` and `cost`, or `no_estimate` and why. `complete` is false when a part has no price, so `total` is a lower bound. Without an estimate at all: `no_estimate` and why, and no `total`. No `estimate` field after a failed listing, or for a restore it refuses (without `--dry-run`) |
| `tier`, `days`, `days_needed`, `classes` | `plan` | `restore`'s plan: the tier and `--days` it would use (`days` left out when not given), how many of the objects need `--days`, and the objects to restore by class: `[{"storage_class":"GLACIER","objects":2,"bytes":128}]`, Intelligent-Tiering's with its `archive_status` |
| `buckets` | `summary` | Buckets listed (`ls` with no argument, whose `objects` and `bytes` are `0`); left out otherwise, and when that is refused before it lists |
| `folders` | `summary` | Folders listed (`ls --folders`, whose `objects` and `bytes` are the objects beside them); left out otherwise, and when that is refused before it lists |
| `uploads` | `summary` | Uploads listed (`ls --multi-part`, whose `objects` is `0` and `bytes` their parts' size); left out otherwise, and when that is refused before it lists |
| `deleted` | `summary` | Objects deleted (`rm`, `sync --delete`; to delete, with `dry_run`) |
| `aborted` | `summary` | Multipart uploads aborted (`rm --multi-part` or `--multi-part-only`; to abort, with `dry_run`); left out when there were none |
| `undeleted`, `no_version` | `summary` | `undelete`'s: keys brought back (to bring back, with `dry_run`; not in `objects`), and keys skipped because they have no version left (not in `skipped`; left out when there were none) |
| `skipped`, `kept`, `failed` | `summary` (`failed` in a `plan` too) | Objects up to date (`sync`), objects not overwritten (`cp --no-clobber`, `--if-*`), and failures (in a `plan`, the objects its HeadObjects couldn't read; left out when none) |
| `archived` | `summary` | Objects `--skip-archived` skipped; left out when there were none. Not in `skipped` or `failed` |
| `linked` | `summary` | Keys `sync --delete` didn't delete because a symbolic link in the local source names them or a folder they're under; left out when there were none. Not in `kept` |
| `requested`, `already_restored`, `expiry_extended`, `in_progress`, `not_archived`, `not_started`, `earliest_expiry` | `summary`, `plan` | `restore`'s summary: restores requested (to request, with `dry_run`; `bytes` is their size), then the objects that needed none: already restored, expiry extended (S3 answered the restore with a 200), a restore in progress, not archived; each left out when there were none. A `plan` has `already_restored`, `in_progress`, `not_archived` and `earliest_expiry`. `--status`'s summary has all but `requested` and `expiry_extended`, with `not_started` (archived, no restore asked for), even when `0`. `earliest_expiry` (RFC 3339, UTC) is when the first restored copy lapses, where there is one |
| `seconds` | `summary` | Time taken |

##### Upgrading: schema 3

`schema` went from `2` to `3` for two counts:

- **The summary of `ls --all-versions`**: its `objects` counts the object versions listed, and its new `markers` the
  delete markers, which `objects` counted too before. Add the two for the old number. Each delete marker still has its own
  `list` record.
- **`rm`, `undelete` and `sync --delete`, when a delete request fails as a whole**: there is an `error` record for each of its up
  to 1,000 keys, with its `src`, and `failed` counts each. Before, there was one record with no `src`, counted once.

Everything else is as it was, so a script that checks `schema == 2` can accept `3` for it unchanged.

##### Upgrading: schema 2

`schema` went from `1` to `2` for `restore`'s records alone; every other command's output
(`cp`, `mv`, `sync`, `rm`, `ls`, `compare`) is as it was, so a script that checks `schema == 1` can accept `2` for
them unchanged. For `restore`:

- An object already restored is a `skip` (`already_restored`), not a `restore`, and restore no longer extends its
  expiry. A `RestoreObject` that S3 answers `200 OK` is a `skip` with its own reason, `expiry_extended`, so the
  summary's `already_restored` no longer counts those.
- An object that isn't archived gets no `skip` record each, only its count in the `plan` and `summary`.
- A `GLACIER` or `DEEP_ARCHIVE` object overwritten or moved to another class since the plan is a `skip`
  (`not_archived`, with the class and size it has now), not an `error`, so `failed` no longer counts it.
- An Intelligent-Tiering object with an archive status is archived even if its `Restore` header says a restore
  finished (it was archived again since): it's restored, not skipped as `already_restored`, and `--status` reports it
  `not_started`.

The first two shipped in v0.15.0 with `schema` still `1`.

An error found before anything starts (exit `2`: a missing local source, say) still gives its `error` and a summary
on stdout. One found while reading the arguments (an unknown flag) or opening `--log-file` gives only its message on
stderr. `--output=json` with `--tar -`, with `-` as `cp`'s destination, and with `cat` is refused (exit `2`): stdout carries the archive or the object there. So is it with `mb`,
`rb` (`--force` too), `du`, `head` and `presign`, which print their own result (`head`'s is JSON already).

### Logging

Logged errors always go to stderr. A log file is written only when you ask for one:

- `--log-file=PATH` appends an info-level log to `PATH` (created, owner-only on Unix, if it doesn't exist).
- `--debug` makes the log debug level: to `--log-file` if given, otherwise to stderr, whatever `--output` is.
  Each retry gets a line, `retry`, with its `operation`, error `code`, the `attempt` that failed and
  the wait before the next (`wait_ms`), which shows whether S3 is throttling. Each request that got a connection
  gets a line too (one that failed before it had one gives only its error, unless it's a listing's): when
  it started (`at_ms`), how long it took with its retries (`ms`: until the response's headers, so a download's
  doesn't count reading the object), and whether its connection was `reused` or new (with its TLS handshake's
  `tls_ms`). A listing's line is `list request`, with its prefix, delimiter, start-after, keys and folders; any
  other's is `s3 request`, with its `operation`.

The AWS SDK's own warnings go to that log only, with messages starting `AWS SDK:`, so without `--log-file` or
`--debug` they aren't shown. They are about requests it carries on with; one that fails still gives its error.

`-v` (`--verbose`) writes no log: it only asks for a line per object ([Output](#output)). Nothing is written to the
temp folder. When a log file is written, s3kor says where on stderr (`s3kor: logging to …`); it can hold bucket names
and object keys, so delete it when you're done.

### Automatic region detection for your buckets
All commands can take the `--detect-region` flag to automatically detect the right region for your bucket operation, rather than you passing the specific region with `--region`.

An S3 to S3 `cp`, `mv` or `sync` between buckets in different regions needs it when a region is configured: each
bucket is then reached in its own region, and the copy still runs inside S3 (CopyObject, or UploadPartCopy over
5 GiB), sent to the destination bucket's region. Without it, both buckets are reached in `--region`, and any bucket
elsewhere answers with a redirect (301). With no region configured at all, each bucket's region is found anyway,
by asking `us-east-1`, which can't answer for AWS GovCloud (US) or China accounts: they need one of their own regions set. A
[directory bucket](#directory-buckets-s3-express-one-zone)'s region is read from the zone in its name. With a
[custom endpoint](#custom-endpoints), only that endpoint is asked, never AWS.

### Concurrency
Every command (`cp`, `mv`, `sync`, `rm`, `undelete`, `restore` and `ls`) takes `-c` or `--concurrent`, with a default of 256 for `cp`, `mv` and
`sync` and 30 for `rm`, `undelete`, `restore` and `ls`. For `cp`, `mv` and `sync` it is the most objects or files copied at once; for `rm`, `undelete` and `sync --delete` to S3, the most delete
requests (each of up to 1,000 objects) at once, which adapts to S3 (**Deletes**, below); for `restore`, the most RestoreObject requests at once. For `ls` it is the most
key ranges of a large prefix listed at once, beside the first (never more than 16). Where `ls` lists one page at a time, it is how many pages are buffered. The other commands list a large prefix in parallel too, by folder or by key range (below).

`-c` is the main tuning knob for a copy of many small objects: each one is mostly a round trip, so the copy keeps getting
faster well past 100. Measured from S3 in us-east-1 to a Mac over a home connection (2026-12-18), each figure the
median of 3 runs: downloading 1,973 small objects (37 MB) took 8.0 s at `-c 100`, 4.8 s at the default 256 and 4.1 s at
`-c 400` (that last figure from [Performance](#performance)). Larger objects soon fill the link instead, and then `-c`
makes little difference: 264 of them (110 MB, about 420 KB each) took 5.6 s at `-c 100`, 6.1 s at 150, 5.0 s at 200,
5.5 s at 256 and 5.6 s at 400 (medians of 10, taking turns; each setting's runs spread over a second or more). 256 is
[s5cmd](https://github.com/peak/s5cmd)'s default number of workers.

What `-c` means differs by object size when downloading from S3 (the figures here are at the default part size;
[Transfer sizes](#transfer-sizes---part-size---multipart-threshold) says how `--part-size` changes them). An object of up to 5 MiB is one request, so `-c` is
how many download at once. An object over 5 MiB downloads in 5 MiB parts, 5 at once, and those downloads share
a cap of 5 parts per `-c`, never more than 200 parts across the whole copy (about 1 GB of part buffers at most, about
300 to 500 MB estimated). So `-c 8` allows 40 parts, and from `-c 40` up, including the default 256, the cap is 200 parts: up to 40
objects over 20 MiB at once (fewer while some have more than 5 parts, below), more of smaller ones (up to 100 of 6 to 10 MiB). Past that a higher `-c` adds no
parallelism or memory for large objects, while still helping small ones. A large object waiting for its parts takes
none of the `-c` places until its parts are free, so small objects later in the listing keep downloading meanwhile
(until 1,000 large objects are waiting), and objects can finish in a different order from the listing. `sync` from S3
downloads the same way, up to `-c` objects at once.

One large object, or a few, would leave most of that room idle, so a large download or upload that starts while less than
half of it is taken gets more parts at once, up to 20, for as long as it runs. The other half is left for objects that start
later, and the memory limits here stay as they are. In AWS, beside the bucket, one 4 GiB object downloaded in 3.6 s with 20
parts at once and 9.6 s with 5, and uploaded in 3.8 s and 11.3 s; in a sweep, 40 was no faster than 20. On a slower link that 5 parts already
fill it changes nothing. It is 5 as before with `--max-bandwidth`, at `-c 1` or 2 (or 3, for uploads), for uploads with a
`--part-size` over about 35 MiB, and for uploads of fewer than 10 parts.

Uploads from disk work alike. A file of up to 5 MiB is one request, which s3kor reads into memory whole first, so these
share a budget of 512 MiB by size: every file of up to 2 MiB uploads at the default 256 at once, but only about 100
files close to 5 MiB do. A file over 5 MiB uploads in 5 MiB parts, 5 at once, and holds 7 part buffers (about 35
MiB) for as long as it uploads, whatever its size (up to 22, and more of that room, where it gets 20 parts); at most 28 such files upload at once (fewer if `-c` is lower), 196
part buffers, under 1 GB. So uploads hold about 1.5 GB at most, whatever `-c` is. A file waiting for room takes none of
the `-c` places, and a large one waiting doesn't hold up smaller ones. A file that has grown past what it was given room
for since the folder was walked waits for room for its new size. `sync` to S3 uploads the same way.

An S3 to S3 copy with `--dest-profile` goes through s3kor, with a limit for each size. An object of up to the multipart
threshold (`--multipart-threshold`, 5 MiB by default) is copied whole and is in memory twice while it uploads (briefly
about three times, as the upload starts), so these share a budget of 512 MiB by twice their size: every object of up to
1 MiB copies at the default 256 at once, but only about 50 close to 5 MiB do. Larger objects go in parts, up to 20 at
once for one object (5 per `-c` below `-c 4`, and 5 with `--max-bandwidth`), and share a budget of 500 MiB: 100 parts of
5 MiB, fewer of larger ones, but always room for 5. The memory for these parts is used again for later ones and kept until
the copy ends, so many large objects followed by many small ones can hold both budgets, about 1 GB. In AWS, beside the
buckets, one 4 GiB object took 6.2 s with 20 parts at once and 24 s with 5, and s3kor's memory peaked at 216 MiB, against
90; 40 parts were no faster. An object waiting for room keeps its `-c` place.

Each one in flight holds at least one open file descriptor (its network connection, and for `cp`, `mv` and `sync` to or from
disk the local file too), and walking the local file system holds more, so the value is limited by the open file limit
per process: check it with `ulimit -n`. Go raises that limit to the hard limit when s3kor starts (on macOS, to
`kern.maxfilesperproc`), so the shell's value can be lower than s3kor's. There is no 1 to 1 relation between that limit
and `--concurrent`, so keep `--concurrent` at least 20% below it: `cp`, `mv` and `sync` lower a higher value to 80% of the
limit, and say so; raising the limit itself differs between operating systems and is not described
here. Past the limit, opening files and connections fails ("too many open files"). Beyond that, a higher value helps
only while your bandwidth, the source drive and S3's request rates keep up.

**Deletes.** `rm -r`, `rb --force` and `sync --delete` to S3 delete up to 1,000 objects a request. S3 gives each
partitioned prefix about 3,500 writes a second, and each object in such a request seems to count as one, so a few at
once are enough to be throttled. s3kor therefore starts with 3 requests at once (fewer if `-c` is lower), allows one
more each time it has had as many succeed as it allows at once, up to `-c`, and halves the number when S3 throttles one.
A bucket that S3 has split into more partitions gets more at once that way. A throttled delete request waits at most 5 seconds
before it's tried again, up to 119 times (about 5 minutes on average), then fails. `--debug` logs each retry
([Logging](#logging)). `mv` deletes each source object on its own, after its copy, so how many run at once follows
its copies, but a throttled one waits and is tried again as here.

**Listing in parallel.** `cp`, `mv`, `rm`, `rb --force`, `sync` (both sides), `restore` and `du` list a large prefix by folder,
up to 16 folders at once (fewer if `-c` is lower). Their objects then arrive in no particular order, as transfers
already finish in none. `ls`, which prints in key order, has a way of its own (**`ls` in key order**, below). How s3kor
decides for the others:

- It lists the first page of 1,000 keys. If that is the whole listing, or its keys fall in more than 4 folders one
  level down (many small folders, where a request per folder would cost more than it saves), it carries on one page at
  a time, as before. If they fall in none, it lists by key range (below).
- Otherwise it carries on one page at a time all the same, never waiting for anything else, and alongside that lists
  the level's folders it hasn't reached yet, each in full, found by listing the level once with `/` as the delimiter.
  It drops the keys of the folders taken that way (their own listings give them), and once a run of them has been
  listed it jumps past them (`start-after`) instead of paging through them. So it makes no more requests one after
  another than listing one page at a time would (but one for each huge folder it hands over, next), and fewer where
  folders listed alongside save it pages. A folder it has already reached is never taken, only handed over from the last
  key it gave (next), so nothing is missed or listed twice. A folder taken whose first page hasn't come back by the time
  the listing one page at a time reaches it is given back: that listing gives its keys, and the folder's own request is
  cancelled, so the listing never waits for the first page of a folder it has already passed.
- Once every folder has been given out, a listing with none left to take helps with one of more than a page still being
  listed, by key range (below), so a few huge folders are shared out too. The listing one page at a time then jumps past
  such folders without waiting for them. If it is inside a huge folder itself, it asks for the rest by the folder's own
  prefix, from the last key it gave (`start-after`), hands that to a listing with nothing to do, and jumps past the
  folder. If that request fails or gives no keys, or the store ignores `start-after`, it keeps the folder and goes on;
  if the store refuses such a jump, or answers it with nothing where the listing with `/` as the delimiter found more, it
  pages through the folder, dropping its keys. Either way it makes no more jumps.
- A level of a single folder (the prefix `data` without its `/`, or a bucket whose keys are all under one folder) is
  gone down into, up to 4 levels, to find folders to list alongside. If that folder starts with a page of 1,000 keys in
  no folder, and more follow, the listing goes on by key range instead (below).
- Once at least 32 of the folders listed alongside have been listed and 3 in 4 of them were small (one page of under
  100 keys), no more are: a small folder listed on its own costs a request and saves nothing. A folder given back
  counts as small too: it saved nothing either.
- Keys that come back out of order (as S3 never gives them) fail the listing rather than risk a key missed or listed
  twice; `--no-parallel-listing` (below) lists such a store. The jumps past a run of folders trust the listing with `/` as the delimiter to have no key between them, so
  they are made only once that listing has read the whole level in order; until then, or if it reads only part of it,
  the listing jumps past one folder at a time. Pages of that listing out of order, or repeating an entry, stop the
  folders listed alongside, as its failure does (next).
- The listings alongside use HTTP connections of their own, so the listing one page at a time doesn't compete with
  them for its connection, which would cost it a new one, or one that has carried only small replies and is still slow
  to send a full page. Theirs close 10 seconds after the listing is done with them.
- If the listing with `/` as the delimiter fails (refused by an IAM policy with an `s3:delimiter` condition, a server
  that doesn't take a delimiter, throttling, any other error), no more folders are listed alongside, and the listing
  goes on one page at a time (`--debug` says so).
- If a folder's own listing is refused before it gives a key (`AccessDenied`: an IAM policy that limits
  `s3:ListBucket` to exactly the prefix given, with an `s3:prefix` condition and `StringEquals`), no more folders are
  listed alongside. The listing one page at a time gives that folder's keys; the command goes on as it would one page
  at a time (`--debug` says so). A folder listed alongside that fails in any other way fails the command,
  unless it was given back first.

**A flat key space,** thousands of keys in one level with no folders to share out, is listed by several key ranges at
once, up to 16 beside the listing one page at a time (fewer if `-c` is lower), and one request for where folders begin:

- It starts once two pages of 1,000 keys have been listed and more follow, so a smaller listing makes no extra request.
- The ranges start at guesses made from the keys of the last page: its last key with one character changed for a later
  one (after `k01999`: `k03`, `k05`, `k1`, `k2` and so on). That suits names that count up, dates, hashes and UUIDs. A
  range is split again when there is a request to spare, so a poor guess, or most keys in one range, costs speed only.
- A range is used only once its first page has come back with keys, and only if the listing before it hasn't got that
  far. That listing goes on until it reaches the range, never waiting for it. So whatever the guesses, every key is in
  exactly one range: none is missed or listed twice.
- It costs more requests than one page at a time: guesses that find little, and the last page of each range. At most 8
  such requests, plus one for every 4 pages of keys (and, but for `sync` and `compare`, 8 more once it has split at a
  folder that proved big), are made before it stops guessing; each range still being listed then may make one more. Where keys are written or deleted as they are listed (`rm`, `mv`), checking where two ranges
  meet can take one or two small requests more.
- If a range's first request fails (refused, throttled, any other error), or the store ignores `start-after`, no more
  ranges are begun and the listing goes on (`--debug` says so). A range that fails later fails the command.
- A store that lists keys out of byte order is listed one page at a time if its first pages show it. If it shows only
  once ranges are in use, on a page or where one range meets the next, the command fails rather than miss a key: give
  `--no-parallel-listing` for such a store. If a request that checks where two ranges meet fails, after its retries,
  the command fails too: a join that couldn't be checked may be one where keys were missed.
- It works the same through the one folder that holds every key (`s3://bucket`, or `s3://bucket/logs`, with everything
  right under `logs/`), if that folder starts with a full page of keys in no folder of its own, and more follow.
- Only the first page of keys decides, but for a huge folder being shared out (above), where each is split at
  guesses, with a budget of requests of its own.
  Flat keys that come after a folder, or beside many small ones, aren't split.
  Folders that come after a page of flat keys are listed by key range too: once a page runs into one, the ranges are
  split where the folders after it begin. That takes one more request, with `/` as the delimiter (up to 3, if a later
  folder is reached first; `sync` and `compare` make them on each side). The ranges are split at guesses instead if
  that request fails, if more than a page of keys and folders is left in the level, or once one of the folders turns
  out small.
- `sync` and `compare`, where they join the two sides as they list them, as most do, join a flat side by key range in
  their own way ([Memory and key order](#memory-and-key-order---no-merge-join)), through the one folder that holds
  everything too. With a key beside that folder, such as a folder marker `a/` where everything else is in `a/logs/`,
  they go folder by folder, and share out a huge folder's keys as they do for one of several.

**`ls` in key order.** `ls` lists any prefix of more than two pages of keys by key range, whatever its folders, and prints
each range after the one before it, so its output is the same as one page at a time gives. It keeps every rule above that
makes each key come once and that fails a store out of byte order. What differs:

- Its workers always take the earliest page there is to list, and begin new ranges a few pages ahead of the ones being
  listed, rather than far ahead. So what waits in memory for its turn is what is printed next.
- At most 16 MiB of lines wait (and what the up to 17 requests then in flight bring). After that, only the range being
  printed goes on, and only when it has nothing waiting: `ls` piped to a pager that isn't reading stops listing. A closed
  pipe (`ls … | head`) ends it at once, with its requests in flight cancelled.
- It splits at the folders it finds, asking for a level's folders with `/` as the delimiter as it gets into them: up to 3
  such requests, and one more for every 4 pages of keys. If one is refused, it splits at guesses only.
- If a range fails, everything before it is still printed, then the error: the output stops where it would have one page at
  a time, and never has a gap.

**One level, for a wildcard that can't match below it** (`rm 's3://bucket/logs/*.tmp'`, and the same for `cp`, `mv`,
`restore`, `ls` and `du`, without `-r`), is listed with `/` as the delimiter, so what is in the folders below isn't listed at all.
Where the level has more than two pages of keys, its keys are shared out by key range as a flat key space's are. If the first such request fails (an IAM policy with an `s3:delimiter` condition, a server
that doesn't take a delimiter), everything under the prefix is listed as it would be with `-r` (`--debug` says so).
`--all-versions` and `undelete` list one level's versions the same way, one page at a time. `sync`, `compare` and
directory buckets always list everything under the prefix.

**`--no-parallel-listing`** turns all of this off: each listing goes one page at a time, while copies, deletes and
restores still run `-c` at once. It is for a store that doesn't list keys in byte order, which can fail a listing in
parallel, or for making fewer requests at once. With it, `cp` and `mv` of one key list on until they find it, and `rm --all-versions`
of one key lists everything the key is a prefix of, rather than stop where key order says that the key is past. `cp`, `mv`, `rm`, `rb` (for `--force`), `sync`,
`compare`, `restore`, `du` and `ls` take it.
`sync` and `compare` list the two sides at the same time, a page at a time each, and still join them as they list them,
which needs key order too: for a store without it, give `--no-merge-join` as well
([Memory and key order](#memory-and-key-order---no-merge-join)).

`--no-parallel-listing`, `-c 1`, `mv` of a single object, `cp --version-id`, every version listing (`--all-versions`, `undelete`),
a listing bounded by `--start-after` or `--stop-at` (but for `sync --delete` and `compare` to a local folder, which list every key and keep
the range themselves), and S3 Express One Zone directory buckets (`--x-s3`, `--xa-s3`) always list one page at a time, and so does `ls --folders`. A listing (`ls`'s limit is above) runs no more than about `-c` pages ahead of the transfers or deletes using it (plus
one page for each folder or key range being listed, up to 16, and one for the serial listing), so a bucket of millions
of keys isn't held in memory while they catch up.

One exception: an S3 to S3 `cp` or `sync` that uses the same credentials for both buckets copies server-side, without
holding the data locally, and allows 1,000 times `--concurrent` copies at once, but no more than 30,000 (what the old
default of 30 gave) and 80% of the open file limit. S3 takes about 3,500 copies a second per prefix, so more in flight
would only add retries.

Whatever `-c` is, each of s3kor's S3 clients (one for the source, one for the destination) has at most 2,048 connections
at once to one host, and requests above that wait for one. A parallel listing has a few more of its own. On macOS it is
a quarter of the threads the system allows a process (`sysctl kern.num_taskthreads`), up to the same 2,048: 1,024 each
where that limit is 4,096, and 512 where it is 2,048. Checking a new connection's certificate there holds a thread.
A connection that goes idle is kept for the next request, up to that same number, and closed after 90 seconds unused
(10 in a parallel listing's own).

### Custom Endpoints

All commands can take the `--custom-endpoint-url=CUSTOM-ENDPOINT-URL` to use a custom endpoint. This has been tested with an AWS SnowBall ( https://aws.amazon.com/snowball/ ) and also AWS VPC S3 Endpoint ( https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html ).

Example with a Snowball:

`s3kor --custom-endpoint-url=http://10.20.30.40:8080 --profile=snowball ls s3://name-of-the-snowball-bucket/`

Requests are signed for the region of `--region`, else `AWS_REGION`, else the profile's; with none of them, for a
placeholder, `customendpoint`, which a server that checks the region refuses.

With `--dest-profile`, the destination bucket is reached through the destination profile's own endpoint, if its config
has one (`endpoint_url`), otherwise through AWS, in that profile's region: `--custom-endpoint-url` and `--region` apply
to the source only. The `AWS_ENDPOINT_URL` / `AWS_ENDPOINT_URL_S3` environment variables, if set, apply to both sides
and take precedence over the profile's `endpoint_url`, so unset them for a copy between two different endpoints.

Uploads to a custom endpoint, whole or in parts, send CRC32 checksums, the AWS SDK's default; on AWS, objects written
in parts get [another one](#checksums-of-objects-written-in-parts). For an S3-compatible server that rejects them, set
`AWS_REQUEST_CHECKSUM_CALCULATION=when_required`: checksums then go only with requests that require one (such as
`rm`'s DeleteObjects), and those are CRC32 too, never Content-MD5. `--accelerate` can't be used with a custom endpoint.

Listings ask for URL-encoded key names. At a custom endpoint, the first page with a name that this changes is asked for
once more without it, to see that the server does encode them: one that only says so would have `a+b` read as `a b`.



## Copy - cp
Features available:

- [X] Copy to S3
- [X] Copy from S3
- [X] Copy S3 to S3
- [X] Copy S3 to S3 in another account with seperate credentials

Please raise an issue if theres a specific feature you. would like considered or prioritised.

```
  -q, --[no-]quiet              Print nothing but errors: --output=silent.
  -r, --[no-]recursive          Recursively copy
  -c, --concurrent=256          Maximum number of objects or files to copy at once: the main tuning knob for many small objects. Capped at 80% of the open file limit (ulimit -n). At the default --part-size, downloads of objects over 5 MiB share at most 5 parts per thread, 200 in all; uploads of files over 5 MiB run at most 28 at once, smaller ones share 512 MiB.
      --[no-]parallel-listing   List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (README: Concurrency)
      --sse=AES256|aws:kms      Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms. Without it, the bucket's default encryption applies.
      --sse-kms-key-id=SSE-KMS-KEY-ID
                                The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.
      --acl=ACL                 Object ACL. Without it, none is sent.
      --storage-class=STANDARD  Storage Class
      --dest-profile=DEST-PROFILE
                                Destination bucket AWS credentials/config file profile to use if different from --profile
      --[no-]accelerate         Upload to the destination bucket through S3 Transfer Acceleration, which the bucket must have enabled
      --[no-]skip-archived      Skip a source object S3 won't read until it's restored (GLACIER, DEEP_ARCHIVE, an Intelligent-Tiering archive tier), with a note, rather than failing it (exit 1).
      --[no-]follow-symlinks    Follow the symbolic links in a local source folder: each is taken as the file or folder it points to, under its own name. Without it they are skipped, with a note (README: Symbolic links).
      --tar=FILE                With -r from S3: write the objects as one tar archive to FILE (- for stdout, or s3://bucket/key to upload it) instead of a folder. No destination argument then.
      --tar-manifest=FILE       With --tar: also write the archive's manifest to FILE (or s3://bucket/key with an S3 --tar, once the archive is uploaded).
      --tar-split=SIZE          With --tar s3://bucket/name.tar: write name-00001.tar, name-00002.tar and on, each a whole archive of up to SIZE, then name-index.json. For a source over 5 TiB, the most for one archive. SIZE needs its unit, from 1GiB to 5TiB: 1TiB is a good start.
      --version-id=ID           Copy this version of the source object rather than its current one: an S3 source naming one object, without -r or --tar
      --expected-size=SIZE      With - as the source: stdin's size, or more, e.g. 200GiB. Parts are sized to fit it in S3's 10,000 parts (without it, a stream from stdin can be 10,000 parts of --part-size, 64MiB for stdin by default: 625 GiB). The S3KOR_OPT_* storage classes choose by this size.
      --include=PATTERN ...     Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (README: Wildcards and filters).
      --exclude=PATTERN ...     Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw                Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE           Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE           Work only on objects or files of at most SIZE.
      --newer-than=WHEN         Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN         Work only on objects or files modified before WHEN.
      --start-after=KEY         Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY             Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.
      --max-bandwidth=RATE      Use at most RATE of the link, in bytes per second, e.g. 20MB/s (powers of 1,024, as sizes are): one limit for the whole run, applied to what it uploads and to what it downloads separately (README: Limiting bandwidth)
      --files-from=FILE         Work on the keys that FILE lists (- for stdin), and on nothing else: one per line, each relative to the source, * and ? part of the key. An empty list does nothing. A listed key that isn't there fails on its own, and the others go ahead. (README: Working from a list of keys)
      --[no-]from0              The --files-from list has a NUL after each key rather than a newline, so a key can have newlines in it.

Args:
  <source>         file or s3 location, or - for stdin
  [<destination>]  file or s3 location, or - for stdout (none with --tar). Without -r, one object or file is written to this name, or into it under its own name if it is a bucket, ends in / or is an existing folder. With -r, each goes into it by its path below a source that is a local folder or ends in /.
```

`cp` also takes the [transfer size](#transfer-sizes---part-size---multipart-threshold), [object property](#object-properties---content-type---metadata---tags-and-more) and [overwrite](#not-overwriting---no-clobber---if-size-differ---if-source-newer)
flags.

Without `-r`, a single source (one file, or an S3 key with no wildcard that doesn't end in `/`) takes its
destination as `aws s3 cp` does:

- A destination that names an object or file is the copy's own name: `s3kor cp s3://bucket/x.txt s3://bucket/y.txt`
  writes `y.txt`, and `s3kor cp s3://bucket/dir/x.txt ./y.txt` writes `./y.txt` (making `./y.txt`'s folder if it's
  missing).
- A destination that is a bucket, ends in `/` (or `\` on Windows), or is an existing local folder gets the copy under
  its own name: `s3kor cp s3://bucket/dir/x.txt s3://bucket/p/` writes `p/x.txt`, and into `.` writes `./x.txt`. A
  local folder named this way must exist.

From S3, only that key is copied, not others it prefixes (`x.txt.bak`), and a key that doesn't exist fails the copy (exit
1). For all the keys under a prefix, give `-r`, a source that ends in `/`, or a [wildcard](#wildcards-and-filters) (`'s3://bucket/x.txt*'`).

**Upgrading:** in v0.30.1 and earlier, a `cp` of one key into a bucket, prefix or folder also copied every other key that it
prefixes: `s3kor cp s3://bucket/logs ./logs/` took `logs/a` and `logs.txt`, and exited 0 if there was nothing. It now copies
the key `logs` alone, as `mv` and `aws s3 cp` do, and fails (exit 1) if there is no such key. A script that relied on it needs `-r`.

Before v0.8.0 the destination was always a folder and an S3 source kept its whole key under it: the first example
wrote `y.txt/x.txt`, and `s3://bucket/dir/x.txt` into `s3://bucket/p/` wrote `p/dir/x.txt`. With `-r`, or a wildcard,
nothing changed: the destination is a folder. A version restore written for v0.7.0 or earlier, which named the bucket
(`s3kor cp --version-id ID s3://bucket/reports/q1.csv s3://bucket/`), now writes `q1.csv` at the bucket's top and
still exits 0, leaving `reports/q1.csv` as it was: name the key itself or its folder, as below.

A recursive copy of a local folder skips its symbolic links, with a note, unless given `--follow-symlinks`
([Symbolic links](#symbolic-links---follow-symlinks)).

From an S3 source that ends in `/`, a recursive copy (or one with a wildcard, from the pattern's folder) puts each object
under the destination by its path below the source, to a local folder as to S3, as `aws s3 cp --recursive` does: `s3kor cp
-r s3://bucket/photos/ out` writes `out/a.jpg` for the key `photos/a.jpg`, and `s3kor cp -r out s3://bucket/photos/` puts it
back. Without the `/`, the source is a prefix of the key's text and the whole key is kept: `s3kor cp -r s3://bucket/photos out`
writes `out/photos/a.jpg`, and `out/photos2/b.jpg` too if there is one.

An S3 to S3 `cp -r` or `sync` to a prefix inside its own source (`s3kor sync s3://bucket/ s3://bucket/backup/`) is
refused (exit `2`): the source's listing would have the copies too, so each run would copy what the last one wrote a
level deeper, to `backup/backup/`. Leave the destination out (`--exclude 'backup/*'`), or copy to another bucket or
prefix. So is `s3://bucket/photos` to `s3://bucket/photos-old/`, as the prefix `photos` has both: end the source in `/`.
A copy of a prefix onto itself, to change its storage class, say, works as it did, and `mv` refuses any overlap
([Move](#move---mv)). v0.30.1 and earlier made the copies. Where the two bucket names differ but one is an access
point's alias (it ends in `-s3alias`), or the name of a directory bucket's access point (`--xa-s3`), s3kor first lists
up to 1,000 keys of the source's prefix through both, and refuses if any has the same ETag, size and modified time in
both. (Through a directory bucket, which lists its keys in no order, it lists the source alone and asks the destination
for up to 10 of its objects.) If the destination can't be listed, a note says so and the copy goes on. An alias of
another bucket that holds the same objects, written in the same second or replicated with their times, is refused too:
give that bucket's own name. `mv -r` makes this check too.

**Upgrading:** in v0.30.1 and earlier, a download by `cp` or `mv` kept each object's whole key: `s3kor cp -r
s3://bucket/photos/ out` wrote `out/photos/a.jpg`. It now writes `out/a.jpg`. So a repeated `cp -r` into a folder that an
earlier version filled downloads everything again, beside the old `out/photos/`, which it neither updates nor removes; and
a file already at `out/a.jpg` is overwritten, unless `--no-clobber` or the like keeps it. To go on with the old layout, name its
folder: `s3kor cp -r s3://bucket/photos/ out/photos`. S3 to S3 copies, `--tar` and `sync` haven't changed.

`sync` and `compare` still keep the whole key in a local folder: `s3kor sync s3://bucket/photos/ out` writes `out/photos/a.jpg`.
So to use them after a `cp -r`, give `cp` the folder they use: `s3kor cp -r s3://bucket/photos/ out/photos`, then `s3kor sync
s3://bucket/photos/ out`.

A recursive copy from S3 to a local folder creates the folder if it doesn't exist yet, as `aws s3 cp --recursive` does.
A folder marker (an empty object whose key ends in `/`, as the S3 console's "Create folder" makes) becomes a folder,
empty if nothing else is under it. `sync` from S3 to a local folder does the same, and skips a marker whose folder
already exists. A key whose `../` segments would put it outside the destination folder isn't copied: it's reported as a
failure (exit 1) and the rest are copied, as `aws s3 cp` does.

Two objects that would land on one destination aren't both copied, by `cp` or `sync`: one gets it, and the other is a
failure (exit 1) that names both, on every run, where `aws s3` leaves whichever came last.

- **Keys that a copy spells the same:** `a//b`, `a/./b` and `a/b` are one file in a local folder, and from S3 to S3
  `dir//a` and `dir/a` are one key when `dir/` is the source. The key spelled the same as its destination (`a/b`) gets
  it, if the source has one and the filters keep it. To find out, each other key (`a//b`) costs a HeadObject, unless the
  source has no such folder, which takes one listing request a folder. One that can't be read, such as an archived
  object, doesn't count: `a//b` is then copied. Folder markers (`dir//` and `dir/`, both empty) are no failure: one is
  copied, and the other is skipped. `mv` still keeps it, as a failure.
- **Keys that differ only in case** are one file in a folder that ignores case, as macOS's and Windows's do by default. The
  key spelled like the file that is already there, folder names included, keeps that file, if the source has the key and the
  filters don't leave it out; so later runs keep to what the first one settled. To find out, a key that differs from its
  file's name costs a HeadObject, unless the source has no such folder, as above. Where there is no file yet, or its name is
  neither key's, and with `--files-from`, the first key to be reached gets it. s3kor looks at the destination folder to see
  whether it ignores case (for one it has yet to make, at the folder that will be in, and for a `--dry-run` into an empty
  one, at the names above it). On Windows it always takes it to, and takes names that differ only by trailing dots or spaces
  (`a.` and `a`) as one too. Keys that differ only in Unicode
  normalisation aren't told apart from others: both are downloaded, and on macOS the last one stays.
- To copy the other one too, give it a name of its own: `s3kor cp 's3://bucket/a//b' ./other-name`.
- As after any failure, `sync --delete` deletes nothing then: leave one of the two out with `--exclude`.
- Into a folder that ignores case, and with `--files-from`, s3kor remembers the destination of every object, about 100
  bytes and its names each: a GB or more for ten million objects. Otherwise it remembers only those of keys such as `a//b`.

`--version-id` copies or downloads one version of one object, by its ID (`s3kor ls --all-versions` lists them):
the source's exact key, not the other keys it prefixes. Copying it over its own key restores it as the current
version, as `aws s3 cp` does: `s3kor cp --version-id ID s3://bucket/reports/q1.csv s3://bucket/reports/q1.csv`
(or into its folder, `s3://bucket/reports/`). `--no-clobber`, `--if-size-differ` and
`--if-source-newer` check the key's current object, not the version (so `--if-source-newer` keeps a current object
newer than the version, which on a restore it always is). Every other read of that object (the copy's source, its
metadata and tags, a download's parts) asks for that version, so the credentials need
`s3:GetObjectVersion`, and `s3:GetObjectVersionTagging` too when the version has tags (with `--no-sign-request`, the
bucket policy has to allow those to anonymous requests). A version that doesn't exist, or is a delete marker, fails
the copy (exit 1). An empty ID (`--version-id ""`) is refused (exit 2). `--all-versions` for `cp` isn't there yet.
`-v` names the version in each line (`copy: s3://bucket/k (version ID) to …`), and `--output=json` in each record's
`version_id`.

How fast this goes depends on `--concurrent` (see [Concurrency](#concurrency)), your bandwidth and the performance of the source drive.

If you hit the open file limit, each file that couldn't be opened is reported as a failure, the exit code is 1, and s3kor suggests
lowering `--concurrent` or raising the hard limit (`ulimit -Hn` on Linux, `kern.maxfilesperproc` on macOS): s3kor
already raises its own soft limit to the hard one.

For optimal throughput consider using a S3 VPC Gateway endpoint if you are executing s3kor from within an AWS VPC.

And remember the performance of the source storage device is important, you don't want to choke it reading lots of data at once.  Use an optimized iops device or SAN.

As well as the usual S3 storage classes, `cp` and `mv` (not `sync`) take some additional classes:
* `S3KOR_OPT_IA`: `STANDARD_IA` for objects of 128 KiB or more, `STANDARD` below
* `S3KOR_OPT_GLACIER`: `GLACIER` for objects of 12 KiB or more, `STANDARD` below
* `S3KOR_OPT_DEEPARCHIVE`: `DEEP_ARCHIVE` for objects of 4 KiB or more, `STANDARD` below

These additional storage classes instruct s3kor to optimise the storage class based on the source object/file size.  Doing
this when copying the object/file removes the need for a lifecycle transition event to do the transition for you which can become
very expensive when you have a bucket with a lot of objects.  With stdin (`-`) as the source, they go by
`--expected-size` instead ([Streaming stdin and stdout](#streaming-stdin-and-stdout--)).

### Archiving to a tar stream (--tar)

`cp -r` from S3 with `--tar FILE` writes the objects as one tar archive instead of a folder of files, so archiving a
bucket takes one pass and no disk for the loose files. `-` is stdout, so compression or anything else is a pipe:

```
s3kor cp -r s3://bucket/prefix/ --tar prefix.tar
s3kor cp -r s3://bucket --tar - | zstd -T0 > bucket.tar.zst
```

With `--tar -` (or another name for stdout, such as `/dev/stdout`), stdout carries the archive and nothing else: what `--output` prints (bars, lines, the summary) and every message go to stderr, and the default mode follows whether stderr is a terminal. With `--output=chatty`, each object is listed as `download: s3://bucket/key to FILE:name` (`stdout:name` with `--tar -`). As
with `tar`, s3kor refuses to write an archive to a terminal: redirect or pipe it (to a tape, give its path to `--tar`).

- **Names:** each entry is named by its key, as a download to a folder would place it (a leading `/`, and empty and
  `.` segments, are dropped; the PAX record `user.s3.key` keeps the key when the name differs). A key with a `..`
  segment (`/` or `\`), or one ending in `/` or `\` that isn't an empty folder marker, isn't archived and is reported (exit 1),
  wherever the archive may be extracted, and so is a key named `s3kor-manifest.jsonl` at the top, which the manifest
  would replace. Keys that differ only in what is dropped (`a//b` and `a/b`, `/x` and `x`) get the same name: both are archived and listed in the manifest, and extracting keeps whichever came later, as a download to a folder overwrites. A folder marker becomes a directory entry; a marker for the top folder itself (the key `/`) adds
  no entry, though it is counted and listed (`--output=chatty`) as done.
- **Order:** entries are written as their downloads finish, not sorted: a sorted archive would have to hold back
  every object that finished early. The manifest gives the archive's order.
- **Metadata:** each entry's time is the object's Last-Modified, and PAX records carry its ETag, storage class,
  Last-Modified, Content-Type, Cache-Control, Content-Disposition, Content-Encoding, Content-Language and user metadata
  (`x-amz-meta-*`), plus a tag count when S3 reports the object has tags. Tags themselves aren't archived: they take a
  request per object. The records are named as extended attributes in the user namespace (`SCHILY.xattr.user.s3.etag`,
  `...user.s3.meta.<name>`), which every tar reads without a warning. GNU tar restores them as extended attributes with
  `tar --xattrs -xf`, and bsdtar with `--xattrs`; Python's `tarfile` (`pax_headers`) and Go's `archive/tar` read them.
- **Manifest:** the archive's last entry, `s3kor-manifest.jsonl`, has one JSON line per entry in archive order:
  `name`, `key`, `size`, `etag`, `last_modified`, `storage_class` and the SHA-256 s3kor computed while writing it.
  `--tar-manifest FILE` writes a copy beside the archive. While the archive is written, the manifest is spooled to a
  file `.s3kor-manifest-*.jsonl` beside it (when the archive isn't a regular file, such as stdout or a tape, beside
  `--tar-manifest`'s file, else in `TMPDIR`; where a folder can't take it, such as a read-only one holding a
  writable archive, the next is tried), about 250 bytes per object, so it takes room where the output goes rather
  than in memory. On Linux and macOS it is unlinked at once, so it never shows; Windows can't unlink an open file, so
  there it is removed at the end, and an interrupted run leaves it behind. The ETag of an object uploaded in parts isn't an MD5, so the
  SHA-256 is what to check the archive against. It is of the bytes as received: an object of up to 5 MiB is fetched
  whole with S3's checksum checked, where it has one, but S3 gives no checksum for the byte ranges a larger object is
  streamed in, so for those TLS is the only check in transit. After extracting it:

  ```
  jq -r 'select(.sha256) | "\(.sha256)  \(.name)"' s3kor-manifest.jsonl | shasum -a 256 -c --quiet
  ```

  Where two keys share a name (see Names), extraction keeps the later one, so the earlier one's line reports FAILED
  although the archive holds both.

- **Memory:** an object of up to 5 MiB is downloaded whole into memory and written in one go; together they hold at
  most 256 MiB, whatever `--concurrent` is. A larger object is streamed straight into the archive, one at a time, its
  5 MiB parts fetched up to 20 at once (100 MiB) ahead of the archive; other downloads wait for the archive meanwhile.
  A bucket of large objects therefore gets 20 parts in flight, where a download to a folder gets up to 200 across
  objects: on a link faster than 20 connections fill, the folder download is quicker.
- **Failures:** an object that fails before its entry starts is left out and reported (exit 1); the rest are archived.
  That includes a large object that can be headed but not read (GLACIER without a restore, SSE-KMS without
  `kms:Decrypt`): its first part is fetched before its entry starts. With `--skip-archived`, an archived one is
  skipped instead (no failure).
  A large object whose download fails part way, after its retries, can't take back the entry already started: the rest
  of it is zeros, its manifest line has an `error` instead of a `sha256`, and it's reported (exit 1). If the archive
  itself can't be written (a full disk, or a pipe whose reader has gone), s3kor stops downloading and listing, and
  reports once that the archive is incomplete, and how much went into it (exit 1). `FILE` is written only once the
  archive is whole ([Downloaded files](#downloaded-files)), so then, or if the listing fails, or the run is interrupted,
  an archive that was there and its `--tar-manifest` file stay as they were, and a `--tar-manifest` file that the run made
  is removed. So they do if there is nothing to archive:
  no object under the source (a mistyped prefix, say; exit 2), or none left once the failed and skipped ones are out
  (exit 1). A stream (`-`) with nothing to archive gets nothing written to it, not an empty archive, and exits the same.
  A stream (`-`, a tape) can't be taken back: after a failure to write it, the `--tar-manifest` file lists
  the objects written until then and ends with a line that no complete one has: `{"incomplete":true,"error":"..."}`.
  The last objects it lists may be missing from the archive: up to about 1 MiB of it was still in memory, and a pipe
  holds some more. If the manifest's own disk is full, it may have that line alone, or be empty; a whole archive's is emptied
  too if it can't all be written (exit 1). A manifest without that line is
  a whole archive's only if s3kor exited `0`: objects left out (above) are reported, not marked in it. An interrupted run (Ctrl-C) can't resume, and
  leaves a stream's `--tar-manifest` file empty, or removes it if the run made it: run it again.
- **Size:** expect about 2 KB per object on top of the data: tar's 512-byte header and padding, a PAX header for the
  metadata, and the object's manifest line (2.1 KB measured on buckets of 2,000 and 264 objects).
- **Compression** isn't built in: pipe it. It pays only for text (logs, CSV, JSON, templates, source code), which
  typically shrinks 70 to 97%. Data that's already compressed or dense (images, video, `.gz`/`.zip`/`.zst`,
  Parquet, most binaries and packages) saves 0 to 1%, and gzip made archives of small result files slightly bigger.
  gzip runs on one core and can take longer than the download (35 minutes of gzip for a 15-minute download of 72 GB
  that it didn't shrink at all; https://github.com/sethkor/s3kor/issues/74). If unsure, try `zstd -T0` (multi-threaded)
  on a sample first.

`--tar` needs `-r` and an `s3://` source, and takes no destination argument. An empty `--tar ""` (an unset variable,
say) is refused: only `-` means stdout. To a file or stdout, `--dest-profile` is refused (nothing is uploaded), and the
upload flags (`--sse`, `--acl`, `--storage-class`, `--accelerate`) are ignored, as for any download.

#### Archiving to S3 (--tar s3://bucket/key)

`--tar` can name an S3 object, and `--tar-manifest` another (or a file). The archive is uploaded as it is made, with no
disk but the manifest's temporary file (about 250 bytes per object, in `--tar-manifest`'s folder if that is a file, else
in `TMPDIR`), and across accounts with `--dest-profile`:

```
s3kor cp -r s3://src-bucket/ --profile src --dest-profile dest --storage-class S3KOR_OPT_IA \
  --tar s3://dest-bucket/src-bucket.tar --tar-manifest s3://dest-bucket/src-bucket.tar.manifest
```

**One archive can be at most 5 TiB; `--tar-split` writes several.** S3 takes objects up to 48.8 TiB, but in at most
10,000 parts, which s3kor holds in memory, so a larger archive would need several times the memory. A source that could
make a bigger one, by its size when the run starts, is refused before anything is uploaded (exit `2`). One that grows
during the run can take the archive to about 5.5 TiB (**Size**, below). For a larger source, split it:

```
s3kor cp -r s3://src-bucket/ --tar s3://dest-bucket/src.tar --tar-split 1TiB
```

This writes `src-00001.tar`, `src-00002.tar` and on, each a whole archive of up to 1 TiB, and last `src-index.json`, which
lists them and says that the set is complete. The size needs its unit and has no default: `1TiB` is a good start, for
about 820 MiB of memory whatever the source's size. **[Archiving very large sources](docs/large-archives.md) is the guide:**
choosing the size, how much memory and time it takes, going on after a failure, and getting the data back. What follows
is true of each archive of a set, except that:

- `--skip-archived`: `GLACIER` and `DEEP_ARCHIVE` objects do count towards an archive's size, so if they are skipped it is
  smaller than the split size.
- `--no-clobber`: a set whose index says it is complete is kept (exit `0`). Part of a set is an error (exit `1`).
- An `S3KOR_OPT_*` class goes by the split size (or the whole source's, if smaller), for every archive of the set.

The archive is the same as one written to a file, but for failures:

- **Whole or not at all:** the object appears only once every object listed is in it. If one can't be archived, or fails
  part way, or the listing fails, or the run is interrupted (Ctrl-C, SIGTERM, SIGHUP), s3kor stops there, aborts the
  upload and exits `1`: there is no archive, an object already at that key stays as it was, and no manifest is written.
  So it reports the first failure (and any in flight with it), not every one the source has. Objects `--skip-archived`
  skips aren't failures. The lines and counts of objects archived before the failure are of what was sent, not of
  anything kept. If the abort itself fails, or s3kor is killed (a second Ctrl-C), S3 keeps the parts, and bills for
  them, until they're aborted: the error gives the command for it where the abort failed, and a lifecycle rule for
  incomplete multipart uploads does it too. There is one moment when
  s3kor can't tell: interrupted, or cut off, after the whole archive was read and before S3 confirmed it. S3 may then
  finish it, so the error says it may have been written (exit `1`, no manifest): check the key.
- **The manifest comes last,** after the archive's upload has completed. If it can't be written, s3kor says so and
  exits `1`; the archive stays, and has the same manifest as its last entry. A manifest already there is then an older
  archive's, or empty, for a file whose writing failed part way.
- **Size:** the source is listed twice: once to size the archive (headers, padding and manifest included, and 4 KiB an
  object for metadata that a listing doesn't give), then to archive it. The first costs a request per 1,000 objects and
  keeps nothing in memory. It sets the size of the parts, with a tenth to spare, so there is no `--expected-size`, and
  `--part-size` and `--multipart-threshold` are refused. The second listing is what is
  archived, so objects added or grown since the first are in it; if they outgrow the parts, the upload is aborted when
  it gets there and the error says so. A key that no archive can hold (one with a `..` segment, say) stops the run before
  the upload starts. With `--skip-archived`, objects in `GLACIER` and `DEEP_ARCHIVE` don't count towards the 5 TiB or an
  `S3KOR_OPT_*` class, since a listing doesn't say which are restored. They do
  count towards the size of the parts, in case they are, so the upload can take more memory (below) than the archive's
  size suggests; if so many are restored that the archive outgrows the parts, it is aborted and the error says so. An
  object replaced after it was listed fails, as with a file.
- **Memory:** the archive's own, above (up to 356 MiB), plus the upload's: about 110 MiB, or about four parts where that is more, for an
  archive over about 230 GiB (an archive of 1 TiB, about 460 MiB; of 5 TiB, 2.3 GiB).
- **Where:** a key that the source itself would take is refused (exit `2`), for the manifest too, since the next run
  would archive this one's archive: write it outside the source's prefix, or `--exclude` it. Buckets are compared by
  name, so an access point's alias isn't recognised.
- **Nothing to archive** is an error, so a mistyped prefix never replaces an archive with an empty one: exit `2` where
  the source's listing gives no object, `1` where `--skip-archived` skips them all.
- **Flags:** `--sse`, `--sse-kms-key-id`, `--acl`, `--metadata`, `--tags` and `--accelerate` apply to the archive and to
  a manifest in S3. `--storage-class` is the archive's alone, an `S3KOR_OPT_*` class going by its size as the listing
  gives it: the manifest is always in `STANDARD` (in a directory bucket, its own class), so that what is in the archive can be read without a restore.
  `--content-type` (`application/x-tar` without it), `--content-encoding`, `--content-disposition`,
  `--cache-control` and `--expires` are the archive's alone.
- **Overwriting:** as `cp` does, by default. With `--no-clobber`, an archive that exists is kept (exit `0`) without
  listing the source, and one created during the run is kept by the conditional write; neither writes a manifest (its
  own is its last entry). If only the manifest exists, nothing is written (exit `1`), so an archive is never left beside another one's manifest.
  An endpoint without conditional writes (501) fails the run at its end. `--if-size-differ` and `--if-source-newer` are
  refused.

### Streaming stdin and stdout (-)

`-` as `cp`'s source uploads stdin to one object, and as its destination writes one object to stdout (as `cat`
does), so s3kor fits in a pipeline:

```
pg_dump mydb | zstd -T0 | s3kor cp - s3://bucket/backups/mydb.sql.zst
s3kor cp s3://bucket/backups/mydb.sql.zst - | zstd -d | psql mydb
```

- **Upload from stdin:** a stream that ends within `--multipart-threshold` (5 MiB by default) goes in one PutObject;
  a longer one goes as a multipart upload as it arrives. Its size isn't known up front, and S3 takes at most 10,000
  parts, so the parts are larger than a file's: **64 MiB by default, so a stream of up to 625 GiB fits**. If you know
  about how large it is, or an upper bound, give `--expected-size` (as with `aws s3 cp -`): the parts are then sized to
  fit it before anything is uploaded, at least 5 MiB (or `--part-size`), up to 5 TiB, s3kor's limit for a stream (a
  larger `--expected-size` is refused). `--part-size` alone sets them yourself:

  | Part size | Largest stream | Memory (about) |
  |---|---|---|
  | 5 MiB (`--part-size 5MiB`) | 48.8 GiB | 110 MiB |
  | 16 MiB | 156 GiB | 128 MiB |
  | 64 MiB (the default for stdin) | 625 GiB | 256 MiB |
  | about 524 MiB (what `--expected-size 5TiB` gives) | 5 TiB | 2.0 GiB |

  Up to `-c` parts are in flight, but no more than 100 MiB of them and at least 2, so memory is about (parts in
  flight + 2) times the part size: the parts being sent, one being filled, and the transfer manager's spare, or more
  with a `--multipart-threshold` above the part size, since the first read holds up to the threshold whole. A stream
  that outgrows 10,000 parts fails when it gets there, and the upload is aborted: stdin can't be read again, so give
  `--expected-size` (or a larger `--part-size`) when it may.
- **Aborted, not left behind:** an upload that fails, or is interrupted (Ctrl-C, SIGTERM, SIGHUP), aborts its
  multipart upload, so no parts are left to pay for; a second Ctrl-C ends s3kor at once. A signal s3kor's parent
  ignores stays ignored if it's SIGHUP or SIGINT, so `nohup` and a script's background jobs aren't aborted by the hangup or a Ctrl-C they were
  shielded from.
- **A stream that ends early is uploaded:** s3kor can't tell a stream that ended early from one that finished. If the
  command feeding it fails (`pg_dump` exits 1), stdin just ends and what it wrote is uploaded, over the object that was
  there. That can happen on Ctrl-C too, if the command feeding it exits and s3kor reads the end of stdin before its own
  interrupt arrives. `set -o pipefail` (bash and zsh) tells you afterwards, too late to keep the old object, so for
  backups write each run to a new key (`backups/mydb-$(date +%F).sql.zst`), add `--no-clobber`, or turn on bucket
  versioning, and check the exit status.
- **Object properties:** `--content-type`, `--metadata`, `--tags`, `--cache-control` and the rest apply as to a
  file's upload, as do `--sse`, `--acl`, `--storage-class`, `--accelerate` and `--dest-profile`. With no file name to
  guess from, the Content-Type is `application/octet-stream` unless `--content-type` gives one; with
  `--no-guess-mime-type` none is sent, so the object gets S3's default, as a file's upload does. The `S3KOR_OPT_*`
  storage classes choose by `--expected-size`, since a stream's own size isn't known up front, and are refused (exit
  `2`) without it. It's an upper bound, so it must be over the size the class starts at (128 KiB for `S3KOR_OPT_IA`,
  12 KiB for `S3KOR_OPT_GLACIER`, 4 KiB for `S3KOR_OPT_DEEPARCHIVE`): at or under that the stream may be too small for
  it, so choose the class yourself. A stream that turns out smaller than that size still gets the class
  `--expected-size` chose.
- **Overwriting:** `--no-clobber` works: a destination that exists is kept without reading stdin, and one created while
  the stream uploads is kept by the conditional write (`If-None-Match`), the upload aborted. An endpoint without
  conditional writes fails the copy then (exit 1): stdin can't be read again to write it without the condition.
  `--if-size-differ` and `--if-source-newer` are refused (exit `2`): stdin has no size or time to compare.
- **Download to stdout:** the object is fetched in ranges of `--part-size` (5 MiB by default), up to `-c` at once but
  no more than 100 MiB of them and at least 2, so memory is about that many ranges (100 MiB at the default, 2 parts
  at a `--part-size` over 50 MiB), each pinned to the ETag a HeadObject gave so they are all of one version, and written in order.
  `--version-id` reads that version. S3 gives no checksum for a byte range, so TLS is the only check in transit. A
  range that fails part way, after its retries, can't take back what stdout already has: the copy fails (exit 1)
  and what was written is truncated. A pipe closed by its reader (`| head`) ends s3kor at once: on Linux and macOS by SIGPIPE (exit 141, which `set -o
  pipefail` reports), on Windows with a write error (exit 1).
- **Output:** with `-` as the destination, stdout carries the object and nothing else: what `--output` prints and every
  message go to stderr, and the default mode follows whether stderr is a terminal. s3kor refuses to write an object to a
  terminal (exit `2`), as binary data can leave it unusable: redirect or pipe it, or use `s3kor cat --force`. `cp` has
  no `--force` (to most, `cp -f` means overwrite). With stdin as the
  source, stdout carries the report as for any upload.

`-` names one object on the other side, `s3://bucket/key` (not a prefix ending in `/`), and is refused (exit `2`) with
`-r`, `--tar`, `--dry-run` (a stream can't be shown without reading or writing it), wildcards, `--include` and
`--exclude` (give `--raw` for a key with `*` or `?`), and `-` on both sides;
`--version-id` is refused with stdin as the source, and `--expected-size` with anything else; with `-` as
the destination, `--no-clobber`, `--if-size-differ`, `--if-source-newer`, `--dest-profile` and `--multipart-threshold`
(the object is always read in ranges of `--part-size`) are refused too. An empty argument (an unset variable, say)
stays an error: only `-` means stdin or stdout. For `cp`, `-` after `--` is stdin or stdout too (`cp -- - s3://…`); to
copy a local file named `-`, give `./-`. `mv` and `sync` don't stream: for them a `-` after `--` is a local file named
`-`.

### Transfer Acceleration
`--accelerate` sends uploads to the destination bucket through its
[S3 Transfer Acceleration](https://docs.aws.amazon.com/AmazonS3/latest/userguide/transfer-acceleration.html) endpoint,
for `cp` and `sync` alike, so the destination bucket must have Transfer Acceleration enabled (which needs a
DNS-compatible bucket name without dots). Downloads from a source
bucket never use it. An S3 to S3 copy with the same credentials for both buckets runs inside AWS, so the flag has no
effect there; with `--dest-profile` the objects are downloaded and uploaded again, and the upload is accelerated. Where
the flag has no effect, s3kor says so on stderr (unless the output is silent).

### Supports different AWS account credentials for source and destination buckets

If you ever need to copy objects to an account which you don't own and need a seperate set of AWS credentials to access it, s3kor is perfect for the job.  For S3 to S3 with different AWS credentials, objects must be downloaded from the source first and then uploaded.  To cater for large objects and to limit memory usage this is done in parts of 5 MiB (or `--part-size`; larger for objects over about 48.8 GiB, to stay within S3's 10,000 parts: about 524 MiB at 5 TiB), up to 20 at once for one object, and all the objects share a budget of 500 MiB of parts, or 5 parts where those are larger ([Concurrency](#concurrency)). An object up to the multipart threshold is copied whole instead, up to `--concurrent` at once, and held in memory twice over while it uploads, so these share a budget of 512 MiB ([Concurrency](#concurrency)); with a `--multipart-threshold` over 256 MiB, an object larger than that is copied with no other of these beside it, and holds twice its size, briefly about three times. The parts' memory is used again for later parts; what the objects copied whole held is freed by Go's garbage collector, which can lag, so expect a copy of many objects to use more memory than its budgets.

### Progress Bar Behaviour
`cp`'s size bar follows a large object's parts as they move: uploads and downloads of objects over 5 MiB, server-side S3 to S3 copies of objects over 5 GiB, and every S3 to S3 copy with `--dest-profile`. Smaller objects move it once each is done. A part already moved stays on the bar if its object then fails, so after failures the bar can show more than was copied; the summary counts finished objects only. `sync` shows only the files bar.

### S3 to S3 Large objects over 5GB
Large objects S3 to S3 are supported. The copy happens inside S3, which copies each part at about 100 MiB/s whatever its
size, so `s3kor` copies in parts of 128 MiB, up to 64 at once per object. Between two buckets in one region, 5.5 GiB took
2.2 seconds, against 65 with the 5 GiB parts of v0.31.1 (medians of 3 in one run, 2026-12-31). Up to 5 parts at once are
an object's own, and up to 59 more come from a pool of 512 that all the objects being copied share (a smaller one where
the open file limit is low). An object over about 1.2 TiB is copied in larger parts, to stay within S3's 10,000.
`--part-size` doesn't change these copies.

### ACL
Sets the ACL for the object when the command is performed, which needs `s3:PutObjectAcl` ([IAM permissions](#iam-permissions)).  Only accepts values of `private`, `public-read`, `public-read-write`, `authenticated-read`, `aws-exec-read`, `bucket-owner-read` and `bucket-owner-full-control`

Without it no ACL is sent: S3 then makes the object `private`, or in a bucket with ACLs turned off, the default for new buckets, leaves access to the bucket's policy. That holds for a copy too, which doesn't keep the source object's ACL. A [directory bucket](#directory-buckets-s3-express-one-zone) takes no ACL.

### Encryption (--sse, --sse-kms-key-id)
`--sse AES256` encrypts what is written with S3's own keys (SSE-S3), `--sse aws:kms` with the account's AWS-managed KMS key, and `--sse-kms-key-id` with the KMS key it names.

Without either flag no encryption is asked for, so the bucket's default encryption applies: SSE-S3 on AWS unless the bucket is set to another. A copy gets it too, whatever encryption the source object has. A flag takes precedence over the bucket's default, so `--sse AES256` writes SSE-S3 objects to a bucket that defaults to SSE-KMS.

**Upgrading:** earlier versions of s3kor sent `AES256` and the ACL `private` with every write (except to a directory bucket), whether or not the flags were given. `--sse AES256` and `--acl private` still send them. Without the flags:

- In a bucket that defaults to SSE-KMS, new objects are now encrypted with KMS, so writing them needs `kms:GenerateDataKey` on the key (and `kms:Decrypt` for an upload or copy in parts), and reading them `kms:Decrypt`.
- A bucket policy that refuses a write without the `x-amz-server-side-encryption` header (or without `x-amz-acl`) now refuses these: give the flag, or on AWS drop that rule, since AWS S3 encrypts every new object anyway.
- An S3-compatible store that encrypted objects because of that header, but doesn't by default, now stores new objects unencrypted: give `--sse AES256` there to keep them encrypted.

### Storage Class
The type of storage to use for the object. Valid choices are: `STANDARD`, `REDUCED_REDUNDANCY`, `STANDARD_IA`, `ONEZONE_IA`, `INTELLIGENT_TIERING`, `GLACIER`, `DEEP_ARCHIVE`, and for `cp` and `mv` the `S3KOR_OPT_*` classes [above](#copy---cp).

Defaults to `STANDARD`

### Directory buckets (S3 Express One Zone)
`cp`, `mv` and `sync` write to a directory bucket (`--x-s3`) as to any other, but for what S3 doesn't take there:

- No storage class is sent unless you give `--storage-class ONEZONE_IA` (the class of a directory bucket in a Local
  Zone), so an object gets the bucket's own class. Giving `--acl`, `--tags` or any other `--storage-class` is
  refused before anything is written.
- If you give `--sse` or `--sse-kms-key-id`, S3 wants it to match the bucket's default encryption.
- An S3 to S3 copy of an object that has tags fails, since the copy can't keep them. (Where s3kor can't see the tags,
  without `s3:GetObjectTagging` on the source, a `cp` or `sync` that uploads or copies in parts leaves them out.)
- S3 lists a directory bucket only by whole folders. For a source or destination that doesn't end in `/`, one object's
  key included, s3kor lists everything in the folder it is in, subfolders too, and picks out what matches: for
  `s3://bucket--x-s3/file.txt`, the whole bucket (`ls --folders` lists only that folder's own level). That takes longer, and more list requests, the more there is.

The credentials need `s3express:CreateSession` on the bucket ([IAM permissions](#iam-permissions)).

## Move - mv

`mv` is `cp` (in every direction: up, down, and S3 to S3 server-side), and then, object by object, it checks the copy
and deletes the source: the copy must have the source's size (a HeadObject of an S3 destination, the file's size on
disk for a download). In a versioned bucket the delete adds a delete marker, as `aws s3 mv` does, so older versions
stay. A recursive move from a folder deletes its files but leaves its folders.

```
  -q, --[no-]quiet              Print nothing but errors: --output=silent.
  -r, --[no-]recursive          Recursively move
  -c, --concurrent=256          Maximum number of objects or files to copy at once: the main tuning knob for many small objects. Capped at 80% of the open file limit (ulimit -n). At the default --part-size, downloads of objects over 5 MiB share at most 5 parts per thread, 200 in all; uploads of files over 5 MiB run at most 28 at once, smaller ones share 512 MiB.
      --[no-]parallel-listing   List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (README: Concurrency)
      --sse=AES256|aws:kms      Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms. Without it, the bucket's default encryption applies.
      --sse-kms-key-id=SSE-KMS-KEY-ID
                                The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.
      --acl=ACL                 Object ACL. Without it, none is sent.
      --storage-class=STANDARD  Storage Class
      --include=PATTERN ...     Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (README: Wildcards and filters).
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
      --[no-]follow-symlinks    Follow the symbolic links in a local source folder: each is taken as the file or folder it points to, under its own name. Without it they are skipped, with a note (README: Symbolic links).
      --version-id=VERSION-ID   Refused (exit 2): a move of one version would delete it for good. Run cp --version-id, then rm --version-id.
      --max-bandwidth=RATE      Use at most RATE of the link, in bytes per second, e.g. 20MB/s (powers of 1,024, as sizes are): one limit for the whole run, applied to what it uploads and to what it downloads separately (README: Limiting bandwidth)
      --files-from=FILE         Work on the keys that FILE lists (- for stdin), and on nothing else: one per line, each relative to the source, * and ? part of the key. An empty list does nothing. A listed key that isn't there fails on its own, and the others go ahead. (README: Working from a list of keys)
      --[no-]from0              The --files-from list has a NUL after each key rather than a newline, so a key can have newlines in it.

Args:
  <source>       file or s3 location
  <destination>  file or s3 location. Without -r, one object or file is written to this name, or into it under its own name if it is a bucket, ends in / or is an existing folder. With -r, each goes into it by its path below a source that is a local folder or ends in /.
```

`mv` also takes the [transfer size](#transfer-sizes---part-size---multipart-threshold), [object property](#object-properties---content-type---metadata---tags-and-more) and [overwrite](#not-overwriting---no-clobber---if-size-differ---if-source-newer) flags.

Where each object goes is as `cp` puts it. Differences from `cp`, for safety:

- Without `-r`, an S3 source moves that one key only, or with wildcards the keys they match
  ([Wildcards and filters](#wildcards-and-filters)). A bucket or a key ending in `/` without `-r` or a wildcard is refused (exit 2).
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
  folder, or with `--follow-symlinks` does the same for each ([Symbolic links](#symbolic-links---follow-symlinks)).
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

## Remove - rm
```
  -q, --[no-]quiet          Print nothing but errors: --output=silent.
  -r, --[no-]recursive      Delete every key that starts with the one given: s3://bucket/logs takes logs.txt and logs-archive/ too, s3://bucket/logs/ only what is in the folder
      --[no-]all-versions   Delete all versions and delete markers
      --[no-]yes            Don't ask before -r --all-versions deletes a whole bucket's contents; it asks only on a terminal
      --[no-]multi-part     Also abort the in-progress multipart uploads of the keys rm selects
      --[no-]multi-part-only
                            Only abort the multipart uploads in progress that rm selects, and delete no object
      --upload-id=ID        With --multi-part-only, abort the upload with this ID alone (ls --multi-part gives them)
  -c, --concurrent=30       With -r, --all-versions or a wildcard: for deletes, the most requests, each of up to 1,000 objects, at once, starting at 3 and adapting to S3's throttling. A value below 16 also lists fewer folders or key ranges at once (README: Concurrency).
      --[no-]parallel-listing
                            List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (README: Concurrency)
      --version-id=ID       Delete this version of the object for good (or this delete marker: if it's the current version, the version before it becomes current), rather than adding a delete marker; without -r or --all-versions
      --include=PATTERN ... Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (README: Wildcards and filters).
      --exclude=PATTERN ... Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw            Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE       Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE       Work only on objects or files of at most SIZE.
      --newer-than=WHEN     Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN     Work only on objects or files modified before WHEN.
      --start-after=KEY     Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY         Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.
      --files-from=FILE     Work on the keys that FILE lists (- for stdin), and on nothing else: one per line, each relative to the source, * and ? part of the key. An empty list does nothing. A listed key that isn't there counts as deleted, as S3 doesn't say. (README: Working from a list of keys)
      --[no-]from0          The --files-from list has a NUL after each key rather than a newline, so a key can have newlines in it.

Args:
  <S3Uri>  S3 URL
```

It is possible to remove all versions of an object recursively in a single command which is not possible with the AWS cli.
Without `-r`, `rm` deletes the one key given (with `--all-versions`, every version of that exact key); with `-r`,
every key that starts with the one given. That is as text, as for `aws s3 rm --recursive`: `rm -r s3://bucket/logs`
deletes `logs.txt` and `logs-archive/a` as well as what is in `logs/`, and `rm -r s3://bucket/logs/` only the last.
Wildcards, `--include`, `--exclude` and `--raw` narrow either ([Wildcards and filters](#wildcards-and-filters)): `rm
's3://bucket/logs/*.gz'` deletes the `.gz` keys in `logs/` and nothing below it. `--files-from` deletes exactly the
keys a list names ([Working from a list of keys](#working-from-a-list-of-keys---files-from)). A bucket that isn't a
bucket name is refused (exit 2). `--dry-run` lists what it would delete ([--dry-run](#--dry-run)).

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
([`ls --multi-part`](#unfinished-multipart-uploads---multi-part)), then leave out those that may still be running:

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
current again (for many keys, use [`undelete`](#undelete---undelete)), but removing an older marker changes nothing that's read. An empty ID (`--version-id ""`,
say from an unset variable) is refused (exit 2), rather than taken as no flag, which would delete the current object.

Deletes go in requests of up to 1,000 objects, 3 at once to begin with: more, up to `-c`, while S3 keeps up, and fewer
when it throttles ([Concurrency](#concurrency)). So there is no need to lower `-c` to avoid throttling, and raising it rarely helps.

Remember when using `--all-versions` to delete all versions of an object at once, the eventual consistency model of S3 applies.

When deleting a large number of objects, the final outcome may not be reflected by `ls` immediately due to eventual consistency.

## Undelete - undelete
```
  -q, --[no-]quiet          Print nothing but errors: --output=silent.
  -r, --[no-]recursive      Undelete every deleted key under the prefix. --newer-than and --older-than go by when its newest delete marker was made; --min-size and --max-size are refused, as a marker has no size
  -c, --concurrent=30       With -r or a wildcard: the most requests, each removing up to 1,000 delete markers, at once, starting at 3 and adapting to S3's throttling.
      --include=PATTERN ... Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (README: Wildcards and filters).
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
[Wildcards and filters](#wildcards-and-filters) narrow either. To undo a mistaken `rm -r`, look first:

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

## List - ls
`ls` prints the key of every object under the prefix, one per line, all the way down, with no sizes or dates (so a
script can read it): `--long` adds those, and `--folders` lists one level, its folders and the objects beside them. Its output is in key order (S3's UTF-8 binary order; a directory bucket's
listing has none), though it lists a large prefix by several key ranges at once
([Concurrency](#concurrency); `--no-parallel-listing` lists one page of 1,000 keys at a time). `--output=json` gives each object's size, date, ETag, storage class and, with
`--all-versions`, version ID ([JSON output](#json-output)). Remember S3 has prefixes, not directory paths, so `s3://bucket/a` matches
`a/b` and `ab` alike. `ls 's3://bucket/logs/*.gz'` lists only the keys that match
([Wildcards and filters](#wildcards-and-filters)).

With no argument, `ls` lists the buckets of the account your credentials are for, one name per line:

```
$ s3kor ls
my-backups
my-photos
```

`--long`, or `--output=json`, adds each bucket's creation date and Region. The flags that select keys (`--all-versions`, `--include`,
`--exclude`, `--raw`, the size and date filters, `--start-after`, `--stop-at`), `--folders` and `--humanize` are refused without a bucket, and so is
`--no-sign-request`, except with a custom endpoint. `-c` and `--detect-region` have no effect there. Any Region gives
the whole list, so with none set `ls` asks `us-east-1`; AWS GovCloud (US) and China credentials don't work there, so
set one of their own Regions ([Tested with](#tested-with)). Directory buckets (S3 Express One Zone) aren't in the list: S3
lists those with a separate API and permission.

You can list all versions if you like, the version id is outputted first:

```
      --[no-]all-versions   List all versions
      --[no-]multi-part     List the multipart uploads in progress under the key or prefix, not the objects: when each started, its storage class, parts, size so far, upload ID and key
  -l, --[no-]long           Before each key, its modification time (UTC), size in bytes and storage class, with tabs between (README: List); without an S3 URL, each bucket's creation date and Region
      --[no-]humanize       With --long, sizes in binary units (KiB, MiB, GiB), rather than bytes
      --[no-]folders        List one level only: the folders directly under the prefix, each ending in /, and the objects beside them
  -c, --concurrent=30       Maximum number of key ranges of a large prefix to list at once, beside the first (never more than 16).
      --[no-]parallel-listing
                            List a large prefix by several key ranges at once, still printed in key order; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (README: Concurrency)
      --include=PATTERN ... Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (README: Wildcards and filters).
      --exclude=PATTERN ... Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw            Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE       Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE       Work only on objects or files of at most SIZE.
      --newer-than=WHEN     Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN     Work only on objects or files modified before WHEN.
      --start-after=KEY     Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY         Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.

Args:
  [<S3Uri>]  S3 URL. Without one, ls lists your buckets.
```

#### Dates and sizes (--long)

`ls --long` (`-l`) puts the modification time (UTC), the size in bytes (`--humanize`: in binary units, as `du` gives them) and the storage
class before each key, with tabs between. The key is last, as it may hold anything:

```
$ s3kor ls -l --humanize s3://my-photos/2024/
2026-12-01T03:04:05Z	50.9 KiB	STANDARD	2024/a.jpg
2026-12-01T03:04:07Z	1.6 GiB	GLACIER	2024/raw.tar
```

With `--all-versions`, the version ID comes before the key, and a delete marker has `-` for its size and
`DELETE_MARKER` for its storage class. Without an S3 URL, each bucket's creation date and Region come before its name. A `-` also stands
for a date (or Region) the server doesn't send. `--output=json` already has all of it, with sizes in bytes, so `--long` and `--humanize` are refused with it, as they are
with `--multi-part`, whose lines have their own.

#### One level (--folders)

`ls --folders` lists what is directly under the prefix, as `aws s3 ls` does: the folders (S3's common prefixes), each
ending in `/`, and the objects beside them. It asks S3 for that level alone, so on a large bucket it is far quicker than listing
everything. Names are whole keys, in key order, one page of 1,000 at a time:

```
$ s3kor ls --folders s3://my-photos/
2023/
2024/
index.html
$ s3kor ls --folders -l s3://my-photos/
-	-	FOLDER	2023/
-	-	FOLDER	2024/
2026-12-01T03:04:05Z	1204	STANDARD	index.html
```

A prefix is matched as plain `ls` matches it, so `s3://my-photos/2024` gives `2024/` itself, and `s3://my-photos/2024/` what is
in it. A folder made in the S3 console is an empty object whose key ends in `/`: `ls --folders s3://my-photos/2024/`
lists `2024/` itself first if it has one, as plain `ls` does. It is an object, not a folder below, and `-l` or `--output=json` tells the two apart.

How it goes with the other flags:

- `--include` and `--exclude` match a folder by its name below the source's folder, with its `/`: `--exclude '2023/*'` leaves `2023/` out, and
  `--exclude '*.html'` leaves out no folder. They don't look inside a folder: `--exclude '*' --include '*.jpg'` leaves
  out every folder, whatever it holds.
- A wildcard matches folders with or without the `/`, so `'s3://my-photos/202?'` lists `2023/` and `2024/`, and
  `'s3://my-photos/*/'` the folders alone. One that looks below the level (`**`, or a `/` with more after it) is refused (exit `2`).
- `--start-after` and `--stop-at` keep a folder that could hold a key inside the range: `--start-after 2024/` still lists `2024/`.
- `--min-size`, `--max-size`, `--newer-than` and `--older-than` are refused, as a folder has no size or date of its own, and
  so are `--all-versions` and `--multi-part` (exit `2`).
- `--output=json` gives a folder a record of its own, `"op":"folder"` with its `src` and `key`, and counts them in the summary's
  `folders`, apart from `objects`.
- In a directory bucket (S3 Express One Zone), the listing is in no order, and S3 also gives a folder that holds only an
  unfinished multipart upload.

It needs `s3:ListBucket` with a delimiter: under a policy that denies it, `ls --folders` fails (exit `1`).

#### Unfinished multipart uploads (--multi-part)

A multipart upload that never finished, because s3kor or another tool was killed or its credentials expired, leaves
its parts in the bucket. They're billed as storage until the upload completes or is aborted (for `GLACIER` and
`DEEP_ARCHIVE` at `STANDARD`'s rate, not the archive's), and no listing of objects shows them. [`du
--multi-part`](#disk-usage---du) adds them up, and `ls --multi-part` lists them, one per line with tabs between: when it started, its storage class, its parts and their size so
far, its upload ID and its key:

```
$ s3kor ls --multi-part s3://my-backups/
2026-12-22T10:41:07Z	DEEP_ARCHIVE	3121 parts	1.6 TiB	2~VmFsdWU...	photos.tar
```

An upload still running is listed too: `--older-than 2d` lists only those that started before then. Wildcards, `--include`,
`--exclude` and the key range work as for objects, but `--min-size`, `--max-size` and `--all-versions` are refused. It
asks for each upload's parts (one request per 1,000 parts, `-c` uploads at once). Where those can't be listed, the upload has
a `-` for its parts and size, and `ls` exits `1`. A
[lifecycle rule](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html)
can abort them for you. `rm --multi-part-only` does too ([Remove](#remove---rm)); plain
`rm --multi-part` also deletes the objects it selects.

## Make and remove a bucket - mb, rb

`s3kor mb s3://bucket` creates the bucket in `--region` (or the profile's region; with neither it exits 2, and
`--detect-region` has nothing to detect) and prints `make_bucket: bucket`;
`s3kor rb s3://bucket` deletes it and prints `remove_bucket: bucket`, as `aws s3 mb` and `aws s3 rb` do. Either fails
(exit 1) if S3 refuses, such as a bucket name already taken, or `rb` of a bucket that isn't empty. A bucket name with
characters no bucket can have (anything but letters, digits, `.`, `-` and `_`) is refused (exit 2) by these commands,
`du`, `head` and `presign`.

```
  -q, --[no-]quiet          With --force, report no deletes, only errors: --output=silent. remove_bucket is still printed.
      --[no-]force          Empty the bucket first: delete every object, object version and delete marker, and abort its multipart uploads, as rm -r --all-versions --multi-part does
  -c, --concurrent=30       With --force: for deletes, the most requests at once, starting at 3 and adapting to S3's throttling. A value below 16 also lists fewer folders or key ranges at once (README: Concurrency).
      --[no-]parallel-listing
                            List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (README: Concurrency)

Args:
  <S3Uri>  s3://bucket
```

`rb --force` empties the bucket as `rm -r --all-versions --multi-part` would, reporting its deletes as `rm` does (see
[Output](#output)), then deletes the bucket. Unlike `aws s3 rb --force`, it deletes old versions and delete markers
too, so it empties a versioned bucket. A bucket that has never had versioning is emptied as `rm -r --multi-part` would
(no version listing). If anything can't be deleted, the bucket is left, with what wasn't, and `rb` exits 1.

## Disk usage - du

`s3kor du s3://bucket/prefix` adds up the objects under the prefix, matched as `ls` matches it (`s3://bucket/photos`
counts `photos/` and `photos.txt` alike), and prints the totals as `aws s3 ls --summarize` does:

```
Total Objects: 3
   Total Size: 42
```

It lists a large prefix by folder, or a flat one by key range, 16 at once ([Concurrency](#concurrency);
`--no-parallel-listing` lists one page at a time), and every version (`--all-versions`) one
page at a time.

```
      --[no-]humanize       Sizes in binary units (KiB, MiB, GiB), rather than bytes
      --[no-]group-by-storage-class
                            A line for each storage class, then the totals
      --[no-]all-versions   Count every version of each object, not only the current one (delete markers have no size and aren't counted)
      --[no-]multi-part     Count the multipart uploads in progress under the prefix too: how many, and the size of their parts so far, which are billed, on lines of their own after the totals
      --[no-]parallel-listing
                            List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (README: Concurrency)
      --include=PATTERN ... Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (README: Wildcards and filters).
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

`--multi-part` also counts the [unfinished multipart uploads](#unfinished-multipart-uploads---multi-part) under the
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

## Write an object to stdout - cat

`s3kor cat s3://bucket/key` writes the object to stdout, as `cp s3://bucket/key -` does (see
[Streaming stdin and stdout](#streaming-stdin-and-stdout--)): in ranges of `--part-size` fetched `-c` at once (20 by
default, no more than 100 MiB of them), written in order. Unlike `cp`, it prints nothing but errors unless
`--output` asks; `--output=json` and `--dry-run` are refused (exit `2`), and so is a terminal as stdout without
`--force`. Its key is taken as typed, `*` and `?` included ([Wildcards and filters](#wildcards-and-filters)).

```
s3kor cat s3://bucket/logs/app.log.gz | gunzip | grep ERROR
s3kor cat --version-id ID s3://bucket/config.json | jq .
```

```
  -c, --concurrent=20       Ranges of the object fetched at once: at most 100 MiB of them (20 at the default --part-size), at least 2, so over a 50MiB --part-size 2 ranges hold twice the part size.
      --part-size=SIZE      Size of the ranges the object is fetched in: 5MiB (the default) to 5GiB, e.g. 64MiB.
      --version-id=ID       Write this version of the object rather than its current one
      --[no-]force          Write to stdout even when it's a terminal.
      --max-bandwidth=RATE  Use at most RATE of the link, in bytes per second, e.g. 20MB/s (powers of 1,024, as sizes are): one limit for the whole run, applied to what it uploads and to what it downloads separately (README: Limiting bandwidth)

Args:
  <S3Uri>  s3://bucket/key
```

## Object metadata - head

`s3kor head s3://bucket/key` prints the object's metadata as JSON, its fields named and ordered as
`aws s3api head-object` prints them (size as `ContentLength`, `ETag`, `LastModified`, `ContentType`, user `Metadata`,
the checksums S3 has for it, `StorageClass`, encryption, object lock and so on), followed by its tags as `TagSet`.
S3 leaves the storage class out for `STANDARD`; `head` shows it. If the tags can't be read (no
`s3:GetObjectTagging` permission, or `s3:GetObjectVersionTagging` with `--version-id`), it prints the rest with an
empty `TagSet`, says why on stderr and still exits 0.

```
      --version-id=ID       The version of the object to show, rather than its current one

Args:
  <S3Uri>  s3://bucket/key
```

## Presigned URLs - presign

`s3kor presign s3://bucket/key` prints a URL that downloads the object without credentials until it expires, as
`aws s3 presign` does. With `--put`, the URL uploads it instead: `curl -T file '<url>'`. Signing makes no request
(unless the bucket's region has to be found: `--detect-region`, or no region configured), so it works for an object
that doesn't exist yet, and the URL's permissions are those of the credentials that signed it. `--request-payer
requester` goes into the URL, so it works on a Requester Pays bucket; `--no-sign-request` is refused (exit 2), as
there is nothing to sign with. A URL can't outlive the credentials that signed it: when they expire before `--expires-in`,
as temporary ones often do, a note on stderr says when. Credentials that don't say when they expire (`AWS_SESSION_TOKEN` in
the environment) get no note.

```
      --expires-in=3600     Seconds until the URL expires: 3600 (an hour) by default, 604800 (7 days) at most. A URL signed with temporary credentials stops working when they expire, whichever is sooner.
      --[no-]put            A URL for uploading the object with an HTTP PUT, rather than downloading it

Args:
  <S3Uri>  s3://bucket/key
```

## Restore archived objects - restore

An object in `GLACIER` (Glacier Flexible Retrieval), `DEEP_ARCHIVE`, or an Intelligent-Tiering archive tier can't be
read until it's restored ([Errors and exit codes](#errors-and-exit-codes)). `s3kor restore s3://bucket/key` asks S3 to
restore it, as `aws s3api restore-object` does; with `-r`, every archived object under the prefix, `--concurrent` at a
time, selected with the same wildcards and filters as `rm` ([Wildcards and filters](#wildcards-and-filters)).
`--version-id` restores one version of one object, and `--files-from` the keys a list names
([Working from a list of keys](#working-from-a-list-of-keys---files-from)).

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
  count in the `plan` and `summary` ([JSON output](#json-output)). Both changed after v0.14.1, which reported a `200 OK`
  as `already_restored` and gave a `skip` record, `not_archived`, for every object not archived; `schema` went to `2` for
  these changes ([Upgrading: schema 2](#upgrading-schema-2)).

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
                            List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (README: Concurrency)
      --version-id=ID       Restore this version of the object; without -r
      --include=PATTERN ... Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (README: Wildcards and filters).
      --exclude=PATTERN ... Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw            Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE       Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE       Work only on objects or files of at most SIZE.
      --newer-than=WHEN     Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN     Work only on objects or files modified before WHEN.
      --start-after=KEY     Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY         Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.
      --files-from=FILE     Work on the keys that FILE lists (- for stdin), and on nothing else: one per line, each relative to the source, * and ? part of the key. An empty list does nothing. A listed key that isn't there fails on its own, and the others go ahead. (README: Working from a list of keys)
      --[no-]from0          The --files-from list has a NUL after each key rather than a newline, so a key can have newlines in it.

Args:
  <S3Uri>  s3://bucket/key, or with -r s3://bucket/prefix
```

## Sync
Features available:

- [X] Sync to S3
- [X] Sync from S3
- [X] Sync S3 to S3
- [X] Copy S3 to S3 in another account with seperate credentials

`sync` copies every source object or file except one whose destination has the same size and a modification time
(Last-Modified on S3) that is newer or, unless both sides are S3, the same; or, from S3 to a local folder, a folder
marker (an empty object whose key ends in `/`) whose folder already exists. `--size-only` or `--checksum` changes that
rule ([Choosing what sync copies](#choosing-what-sync-copies---size-only---checksum)). It deletes nothing from the
destination unless given `--delete`. A file it downloads gets its object's Last-Modified as its modification time
([Modification times in sync](#modification-times-in-sync)).

```
  -q, --[no-]quiet              Print nothing but errors: --output=silent.
  -c, --concurrent=256          Maximum number of objects or files to copy at once: the main tuning knob for many small objects. Capped at 80% of the open file limit (ulimit -n). At the default --part-size, downloads of objects over 5 MiB share at most 5 parts per thread, 200 in all; uploads of files over 5 MiB run at most 28 at once, smaller ones share 512 MiB.
      --[no-]parallel-listing   List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (README: Concurrency)
      --sse=AES256|aws:kms      Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms. Without it, the bucket's default encryption applies.
      --sse-kms-key-id=SSE-KMS-KEY-ID
                                The AWS KMS key ID that should be used to server-side encrypt the object in S3. Implies --sse=aws:kms.
      --acl=ACL                 Object ACL. Without it, none is sent.
      --storage-class=STANDARD  Storage Class
      --dest-profile=DEST-PROFILE
                                Destination bucket AWS credentials/config file profile to use if different from --profile
      --[no-]accelerate         Upload to the destination bucket through S3 Transfer Acceleration, which the bucket must have enabled
      --[no-]delete             Once every copy has succeeded, delete what the destination has and the source doesn't, within the part of the destination the source maps onto (README: Deleting with --delete). Nothing is deleted if anything failed.
      --[no-]size-only          Copy only what differs in size from its destination, whatever the modification times
      --[no-]checksum           Compare same-sized pairs by content (an S3 checksum or ETag, reading local files), not modification times (README: Comparing with --checksum)
      --[no-]skip-archived      Skip a source object S3 won't read until it's restored (GLACIER, DEEP_ARCHIVE, an Intelligent-Tiering archive tier), with a note, rather than failing it (exit 1).
      --[no-]follow-symlinks    Follow the symbolic links in a local source folder: each is taken as the file or folder it points to, under its own name. Without it they are skipped, with a note (README: Symbolic links).
      --include=PATTERN ...     Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (README: Wildcards and filters).
      --exclude=PATTERN ...     Leave out the keys or files that match PATTERN; repeatable, the last --include or --exclude that matches decides.
      --[no-]raw                Take * and ? in an S3 key as part of the key, not as wildcards.
      --min-size=SIZE           Work only on objects or files of at least SIZE: bytes, or with KB, MB, GB or TB (1024-based, as --part-size: 100MB, 5GiB).
      --max-size=SIZE           Work only on objects or files of at most SIZE.
      --newer-than=WHEN         Work only on objects or files modified after WHEN: a duration back from now (30d, 12h) or an RFC 3339 time.
      --older-than=WHEN         Work only on objects or files modified before WHEN.
      --start-after=KEY         Work only on keys after KEY (not KEY itself): an S3 source's whole key, or a local source's path below its folder, compared byte by byte as S3 sorts keys. Resumes a job after the last key it did.
      --stop-at=KEY             Work only on keys up to and including KEY; the S3 listing stops there. Splits a job: --stop-at KEY on one run, --start-after KEY on the next.
      --[no-]merge-join         Compare the two sides as they are listed, in key order; --no-merge-join holds the destination's whole listing in memory instead, for a store that doesn't list keys in order (README: Memory and key order)
      --max-bandwidth=RATE      Use at most RATE of the link, in bytes per second, e.g. 20MB/s (powers of 1,024, as sizes are): one limit for the whole run, applied to what it uploads and to what it downloads separately (README: Limiting bandwidth)
      --max-delete=N            With --delete, delete nothing (and exit 1) if there are more than N to delete

Args:
  <source>       file or s3 location
  <destination>  file or s3 location
```

`sync` also takes the [transfer size](#transfer-sizes---part-size---multipart-threshold) and [object property](#object-properties---content-type---metadata---tags-and-more) flags.

### Choosing what sync copies (--size-only, --checksum)

A source with no destination is always copied, and one whose size differs from its destination's is always copied.
For a pair of the same size:

| Mode | Copies a same-sized pair when | Misses | Costs |
|---|---|---|---|
| default | the destination is older than the source, or as old if both are S3 | an edit that keeps the size, if the destination still isn't older | nothing beyond the listings |
| `--size-only` | never | every edit that keeps the size | nothing beyond the listings |
| `--checksum` | their content differs | only what it can't compare, which falls back to the default rule (below) | a HeadObject per object, and reading the local file |

`--size-only` (as in `aws s3 sync`) suits a destination whose modification times mean nothing, such as files
restored from a backup. `--checksum` catches an edit that keeps the size, and doesn't copy a file again only because it
was touched. They can't be given together (exit `2`). A folder marker is skipped when its folder exists, whatever the
mode. `--exact-timestamps` (as in `aws s3 sync`, where a download is skipped only if the two times are equal) isn't
supported: a file of its object's size that is newer than it is kept.

### Modification times in sync

`sync` from S3 to a local folder gives each file it downloads its object's Last-Modified as its modification time, once
the file is completely written and before it has its name, as `aws s3 sync` does. So the folder shows when its files changed, and syncing it back
up copies only what you have changed since (but for the exceptions below). `cp` and `mv` leave each file the time of its
download.

- An equal time (and size) counts as up to date between S3 and a local folder, in both directions. From S3 to S3 it
  doesn't: a copy has a time of its own, in whole seconds, so an equal one can mean a source written again in the second
  it was copied.
- So a local edit that keeps the size isn't uploaded if it also leaves the file its object's exact time. S3's times are
  whole seconds, so where the file system keeps fractions of a second that takes a tool that sets the time. Where it
  keeps whole seconds (HFS+, ext3) or even ones (FAT), an edit within a second or two of the object's own time can do
  it. `--checksum` catches either.
- Where the file system can't keep the object's time exactly, the file's is rounded up, so it is never older than its
  object: on FAT that is about half of all objects, by a second.
- A file already there and up to date keeps the time it has, and a folder made for a folder marker isn't given one. So
  a file that `cp`, or an older s3kor, downloaded has the time of that download: syncing it back up uploads it.
- If the time can't be set (another user owns the file, say), the file keeps the time of its download, which is up to
  date for another sync down. A note on stderr says so, once, and the exit code isn't affected.
- Synced back up, a file whose time was rounded up or couldn't be set is newer than its object, so it is uploaded
  again. The object is then newer than the file, so in a folder synced both ways the same files can be copied on every
  round: `--checksum` or `--size-only` avoids that.
- With `--delete`, `--newer-than` and `--older-than` go by a local file's modification time: for a file `sync`
  downloaded that is its object's, not the download's.

### Comparing with --checksum

`--checksum` reads both sides of each same-sized pair only: a HeadObject (with checksums) for each object, and the
local file, at most 16 pairs at once (fewer if `--concurrent` is lower), with `--dry-run` too. What it compares, in order, using the first that both sides have:

| What the object has | Compared with | How |
|---|---|---|
| An additional checksum (CRC64NVME, CRC32C, CRC32, SHA1 or SHA256) of the whole object | a local file; an object with the same checksum | the file's checksum, computed; the two values |
| A composite checksum of N parts (`…-N`: CRC32, CRC32C, SHA1 or SHA256 uploaded in parts) | a local file; an object with the same kind | the file's checksum of each part's checksums, in the object's part size; the two values, which can show a difference only when both have the same part size |
| An ETag of 32 hex digits: one PutObject or CopyObject, unencrypted or SSE-S3 | a local file; an object with such an ETag | the file's MD5; the two ETags |
| A multipart ETag (`…-N`), unencrypted or SSE-S3 | a local file; an object with one | the MD5 of the file's part MD5s, in the object's part size; the two ETags, which can show a difference only when both have the same part size |
| SSE-KMS (or DSSE-KMS) or SSE-C, with no additional checksum: its ETag isn't an MD5 | nothing | falls back to the default rule |

Current AWS SDKs and CLIs (s3kor included), and AWS S3 itself since December 2024, give new objects an additional
checksum by default, so most recent objects on AWS S3 compare by one. The part size is read with a HeadObject for
part 1 (`PartNumber=1`), one more request per such object, and every part but the last is taken to be that size. A
file whose part count doesn't fit that size can't be compared that way. Where the values differ, s3kor reads the size of
each other part too, a HeadObject each, since an object can be uploaded in parts of uneven sizes: a difference counts only if
the parts are the same, and otherwise the pair can't be compared.

That is for up to 1,000 parts. Of an object of more, which could take 10,000 requests, only the last 16 or so are read,
and if those are the same the pair counts as different: `sync` copies it and `compare` reports it. That is wrong only for an
object whose uneven parts are all earlier ones: a `sync` from S3 downloads it on each run.

A pair that can't be compared (the table's last row, values that differ only because the part sizes differ, an object
whose HeadObject fails, such as one without `s3:GetObject`) falls back to the default rule, and `sync` prints one warning
on stderr per run naming the first such object. The summary counts each pair as copied or up to date as usual.

#### Checksums of objects written in parts

On AWS, s3kor gives every object it writes in parts a CRC64NVME checksum of the whole object: uploads, copies between
accounts with `--dest-profile`, and copies made by S3 in parts (over 5 GiB). It doesn't depend on the part size, so two such
objects compare by content whatever parts each was written in, with SSE-KMS too. These keep the AWS SDK's default, a
composite CRC32, for uploads and `--dest-profile` copies in parts: a custom endpoint (an `endpoint_url`, so a VPC
endpoint's too), which may not know CRC64NVME, and a directory bucket, which doesn't have it. With
`AWS_REQUEST_CHECKSUM_CALCULATION=when_required`, s3kor asks for no particular one, and AWS S3 adds its own.

An object uploaded in parts by an earlier s3kor keeps its composite CRC32, and still compares with a local file by it.
But it shares no checksum with an object that has a CRC64NVME one, and nor does an object in parts on a custom endpoint
or in a directory bucket with one on AWS. Such a pair compares by its multipart ETags: by content when both have the
same part size, but not when either is encrypted with SSE-KMS or its ETags aren't MD5s.

**Upgrading:** in that last case, two copies that both had a composite CRC32 in the same part size could be compared
before, and a new copy of one now can't: `sync --checksum` goes by date for it, with a warning, and
`compare --checksum --strict` exits `2`. Where the older object is on AWS, uploading it again gives it the new
checksum.

### Deleting with --delete

`sync --delete` makes the destination a mirror: once the copies are done, it deletes what the destination has and the
source doesn't, within the part of the destination the source maps onto:

- local folder to S3: every key under the destination path (the whole bucket for `s3://bucket`), except keys ending in
  `/` (folder markers): a local folder walk lists files only, so it can't tell whether a marker's folder is gone.
- S3 to S3: the keys the source's prefix maps to, as the copies name them: `sync s3://a/photos/ s3://b/mirror` covers
  `mirror/`, and `sync s3://a/photos s3://b/mirror` (no trailing `/`, so the prefix is kept) covers `mirror/photos`.
- S3 to a local folder: the files under the source's prefix inside the folder (`sync` keeps each key's whole path there),
  so `sync s3://a/photos/ out` covers `out/photos/` and leaves the rest of `out` alone.

As with the listing, a prefix is plain text: `s3://bucket/photos` covers `photos2/` as well as `photos/`; end it in
`/` to mean the folder only.

Wildcards, `--include` and `--exclude` apply to the destination too ([Wildcards and filters](#wildcards-and-filters)):
a key or file at the destination is deleted only if the source's pattern and filters select the name it would be
copied from. So `sync --delete --exclude '*.tmp' dir s3://bucket/m/` never deletes `m/x.tmp`, and
`sync --delete 's3://a/logs/*.gz' s3://b/w/` deletes only `.gz` keys in `w/` (and, as `sync` works as with `-r`,
anything in a folder named like `x.gz/`). A destination key whose source
name can't be worked out exactly (`w//x.gz`, which no copy writes) is kept.

The size and date filters apply to the destination by its own size and date: `sync --delete --older-than 30d` deletes
only destination objects over 30 days old that the source doesn't have. The copy of a source object or file they
leave out is never deleted, whatever its own size and date (and, at a local folder, whatever case or Unicode form
the file system gives its name): the source still has it, so `sync --delete --max-size
1GB` keeps `m/x` though the source's `x` has grown past 1 GiB and the copy hasn't.

The safety rules:

- Deletes start only after every copy has ended, and only if nothing failed: a failed copy, a failed or partial
  listing, or an error walking a local folder means nothing is deleted (a note on stderr says so) and exit `1`.
- From a local folder, each key's file is looked for again shortly before its delete (a batch at a time), as the walk
  may have read its folder some time before: a file moved or written there while the sync ran keeps its key (a note on
  stderr says how many), and one that can't be checked (a folder that can no longer be read, or a source folder that
  has gone) keeps its key too, as a failure. The name has to match exactly, so a file renamed only in case still has
  its old key deleted. `--max-delete` counts such keys, and `--dry-run` leaves them out of its list. The next `sync`
  uploads the file if its key needs it.
- `--max-delete N` counts the deletes first and, if there are more than `N`, deletes none of them, reports one failure
  and exits `1` (the copies have still run). `--max-delete 0` only ever copies. It needs `--delete`.
- Refused before anything is copied (exit `2`): an S3 to S3 sync within one bucket whose source and destination
  overlap (the deletes could take the source), and a local source that is a file, not a folder, or a symbolic link
  (the walk doesn't follow a linked source folder, so it would find nothing and every key in scope would go: give the
  folder it points to, or `--follow-symlinks`). With `--dest-profile`, two buckets of the same name are taken as
  different ones only when their endpoints are clearly different: public host names under different domains (the last two parts of the name),
  with AWS's own endpoints counting as one domain. Otherwise they could be one bucket, and the check applies:
  endpoints under one domain (two regions of a provider), an IP address, a name of one or two parts (`localhost`,
  `nas.lan`), or one under no public top-level domain (`.internal`, `.local`, `.svc`). As one bucket can also be
  reached through two public domains (your own domain in front of a provider, say), s3kor then lists up to 1,000 keys
  of the part that overlaps through both sides, and refuses if any has the same ETag, size and modified time on both,
  or if either listing fails. When the source is a folder inside what the deletes cover (`s3://b/new/` to `s3://b/`)
  and holds nothing, it compares that whole part instead. Two real buckets are refused too if a program wrote the
  same file to both in the same second, or if replication between them keeps modified times. The check lists the
  overlapping prefix itself (and, for an empty source folder, the destination's prefix through the source's side
  too), which a policy that allows exact prefixes only must name. The check is also made where either name is an access point's
  alias (it ends in `-s3alias`), or a directory bucket's access point (`--xa-s3`), and the two would overlap in one bucket,
  as that is another name for its bucket. In a directory bucket up to 10 of the source's objects are looked up in the
  destination by key.
- Bucket deletes go in batches of up to 1,000 keys, like `rm`, each one reported (`delete: s3://bucket/key`); a key
  S3 refuses is a failure of its own. Deleting a key in a versioned bucket adds a delete marker, as `rm` does.
- Local deletes remove regular files only, one at a time, and never through a symbolic link below the destination
  folder (the folder itself may be one): such a file is a failure instead. Folders left empty are kept.
- What a symbolic link in a local source that wasn't followed names is never deleted ([Symbolic
  links](#symbolic-links---follow-symlinks)): a key at a link's path, and every key under it (a linked folder's),
  stays, even where `--exclude` leaves the link out. Each such key gets a `kept` record (`"reason":"link"`, counted as
  the summary's `linked`, and `N not deleted (a link in the source)` in its line), and stderr a note per link.
  `compare` still reports such a key as only in the destination. With `--follow-symlinks`, a followed link's keys are
  the files it leads to, so one with no such file any more is deleted.
- A local file whose name matches, but for case, a source key that had no file of exactly its own name is kept: on a
  case-insensitive file system (macOS and Windows by default) it is the file the download just wrote. A key that had
  one keeps only that file: on a case-sensitive file system, a file `A` beside an `a` the source has is deleted, as it
  would be in a bucket, with or without `--no-merge-join` (unless a filter leaves the source's `a` out: then both
  may be kept). Also kept is a local file that is the same file as a source
  key's path under another name: names aren't Unicode-normalised, so a file whose file system stores its name in
  another form than its key (HFS+ decomposes `é` into `e` and an accent, and APFS finds a file by either form) doesn't
  match its key by name, and `--delete` asks the file system whether the two names reach one file before deleting it.
  The comparison still misses, so each sync downloads such a file again.
- On Windows, a file is stored without the dots and spaces that end its name, so the key `a.` is the file `a`: `sync` compares
  it with that file, and `--delete` keeps it.
- To a local folder, a source key that a download writes under a cleaner path (`a//b` and `a/./b` both go to `a/b`)
  and that `--include`/`--exclude` or a wildcard leaves out of the listing keeps the file at that path:
  `sync --delete --exclude 'a//b'` never deletes `a/b`. A key outside the prefix a wildcard source lists isn't seen
  at all, so it keeps nothing: with `s3://b/a/b*`, the key `a//bx` (listed from `a/b`, so never listed) doesn't keep
  a local `a/bx`, which is deleted.
- The summary counts copies, deletes and up-to-date objects separately ([Output](#output)), and `--dry-run` lists
  the deletes without making them.

### Symbolic links (--follow-symlinks)

`cp -r`, `mv -r`, `sync` and `compare` skip the symbolic links in a local source folder, and Windows directory
junctions, which are treated as links throughout. If there were any, a note on stderr says how many, and the exit code
isn't affected. A link that `--exclude` leaves out isn't counted, unless an `--include` comes after that `--exclude`: the
link may lead to a folder with files the `--include` selects. `--output=silent` has no note, except from `compare`. A source folder that is
itself a link is skipped too, with a `/` after it or not: give the folder it points to. As nothing would then be left in
the source, `sync --delete` and `compare` refuse one (exit `2`). (`aws s3 cp` and `aws s3 sync` follow links unless
given `--no-follow-symlinks`.)

With `--follow-symlinks` a link is taken as what it points to, under the link's own name: `photos/new`, a link to
`/data/2026`, is copied as `photos/new/...`. The size and date filters go by the file, not the link.

- **Outside the source folder:** a link is followed wherever it points, so a folder that others can write to can send
  any file you can read to the bucket.
- **Loops:** a link to a folder it is itself in, the source folder or one below it, isn't followed, and a note counts
  those. Only that is a loop: a folder that several links lead to is copied once under each name, so many links between
  a few folders can make many copies, and a link to a folder that holds the source folder copies the source again
  under the link's name, once.
- **Dangling links**, and any other that can't be followed, are failures (exit `1`, `2` for `compare`), each named with
  where it points, as a file that can't be read is: the rest is still copied, and `sync --delete` deletes nothing. Leave
  one out with an `--exclude` after any `--include`.
- A link to anything but a file or a folder (a device, a socket) is skipped, as such a file itself is, with a note.
- **`mv`** removes the links, never what they point to: that can be outside the source folder, or in use by something
  else. A link to a file is removed once the file is uploaded and checked. Files reached through a link to a folder all
  stay, and the link is removed once all of them have been moved; if one failed or was left out, the link stays too,
  with a note. Every removal waits until all the uploads have ended, as a link may lead to another file of the source,
  so `mv` keeps a record of each file in memory until then. A source folder that is itself a link is treated the same.
- **A folder that disappears** during the run is a failure with the flag, wherever it is, and so is a file that does in
  a folder behind a link: a link may lead to a disk no longer mounted. Without the flag they are left out.
- **`sync --delete`** keeps the keys under a link that wasn't followed ([above](#deleting-with---delete)), and as after
  any failure, deletes nothing if a folder disappears. But a linked folder that is empty when it is read, such as the
  mount point of a disk that isn't mounted, is an empty folder, whose keys go: `--max-delete` limits that.

`--follow-symlinks` is for a local source: from S3 it has no effect, and a note says so. A local destination folder that
is itself a link is always followed: `sync` and `compare` compare with the files in the folder it leads to, downloads go
there, and `sync --delete` deletes there; one that leads nowhere is a failure. A download still writes through a link in
the destination folder, though what is behind one isn't compared or deleted. Without `-r`, a link given as the source of
`cp` or `mv` is always followed, if it points to a file.

With `--files-from`, a listed path that is a link, or goes through one, needs `--follow-symlinks` too, or fails
([Working from a list of keys](#working-from-a-list-of-keys---files-from)). No link is a loop there, as a listed path has
an end.

### Memory and key order (--no-merge-join)

`sync` and `compare` compare the two sides as they list them, rather than holding either side's whole listing first.
S3 lists keys in byte order, and a local folder is walked in that same order (`a.b` before `a/b`, as `.` sorts before
`/`), so the two listings can be joined in one pass: each key is compared once both listings have reached it. Each
side's first page decides how, as the parallel listing decides for `cp` ([Performance](#performance)): when it holds
part of the keys and they fall in a few folders, the first level below the source and the destination is listed once
on each side, then each folder either side has is joined by one of up to 16 workers (fewer if `-c` is lower), each
listing that folder on both sides a page at a time by the folder's own prefix (or, where a policy refuses a folder's
prefix, from the side's own). A worker with no folder left to take helps with one still being joined, by key range
(below), so a few huge folders keep all of them busy. That goes on until at least 32 folders have been joined and 3 in
4 of them prove small (under 100 keys), when the rest of the level is listed serially. When the first page holds part
of the keys and they fall in no folder, the two sides are joined by key range (below), as they are when everything on
both sides is in one folder and those keys fall in no folder inside it. Otherwise (small folders, few keys, `-c 1` or
`--no-parallel-listing`) both sides are listed serially, a page at a time each. A local side walked serially has its
next folders read ahead, up to 8 at once (fewer if `-c` is lower, none with `-c 1`).
Memory is then a few pages per worker, whatever the size of the destination, and for a local side walked serially, the
names and sizes of at most about 50,000 files and folders read ahead: at a million destination objects, S3 to S3, about
12 MiB at its peak with 4 workers, where holding the destination's listing took 96 MiB; each further worker
holds a few more pages.

**By key range:** thousands of keys in one level are cut into ranges, each joined on both sides by one of the same
workers. A worker with nothing to do takes the far part of a range being joined, at a guess made from its keys
([Concurrency](#concurrency)), or where a folder begins if folders follow the keys, so every key is in exactly one
range whatever the guesses, and no range waits for another. It takes a few more listing requests on each side than one
page at a time. A key range's listing that fails fails the command, and so does a store that turns out not to list in
byte order where two ranges meet. If the store ignores `start-after`, no more ranges are begun, and those that have
joined nothing yet go to the range before where they can. It isn't used with `--start-after` or `--stop-at`, or where a
local side holds a folder beside those files: both sides are then listed serially, or, inside the one folder, that
level's keys a page at a time and its folders each on their own.

A huge folder among several is split into ranges the same way, once it has given two pages and only while no other
folder waits for a worker. It is left to its one worker with `--start-after` or `--stop-at`, where a local side's folder
holds a folder of its own, or once a policy has refused a folder's own prefix. It is split at guesses made from its keys,
not at the folders inside it.

Some memory still grows:

- With `--delete`, and in `compare`, what only the destination has: the keys or files to delete or report.
- With `--delete` to a local folder, the paths of the source keys that had no file of their name yet (the new
  downloads), whose case is folded to keep a file a case-insensitive file system holds under another case
  ([Deleting with --delete](#deleting-with---delete)).
- Into a local folder that ignores case, every source key and its path ([Copy](#copy---cp)).
- A local folder's own entries, sorted before it is walked: a single folder of a million files holds a million names.

If the destination's listing fails part way, the copies already decided against what it listed so far have been made;
nothing is deleted, and `sync` fails (exit 1).

Some syncs hold the destination's whole listing in memory and look each source up in it, as `sync` did before:

- to or from a directory bucket, which lists its keys in no particular order;
- S3 to S3, when the source has a key just below its folder that starts with `/` (copied without it, so out of order);
- S3 to a local folder, when the source's folder isn't a path as it stands (`a//b/`), or is there under another spelling
  (`P/` for the source's `p/`, on a file system that ignores case);
- from a local source that isn't a folder.

`--no-merge-join` asks for that too, for an S3-compatible store that doesn't list keys in byte order: without it, such
a store fails the sync with "the listing's keys aren't in ascending order". Every key a listing reads is checked, but
a listing that stops early (at the end of a folder, or at `--stop-at`) can't check the keys it never reads: give
`--no-merge-join` for such a store rather than rely on the check, and `--no-parallel-listing` with it, as
`--no-merge-join` alone lists each side in parallel, which needs key order as well ([Concurrency](#concurrency)).
Neither flag implies the other: `--no-parallel-listing` alone still joins the two sides, as one listing each rather than folder by
folder or by key range.

### Moving between providers

`sync --dest-profile` moves a bucket from one S3-compatible provider to another: each side has a profile of its own,
with its own credentials and endpoint ([Custom Endpoints](#custom-endpoints)).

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
   ([Make and remove a bucket](#make-and-remove-a-bucket---mb-rb)):

   ```
   s3kor --profile new mb s3://new-bucket
   ```

2. Copy while the old bucket is still in use, as often as you like: each run copies only what is new or changed.
   With many small objects, a higher `-c` can make it faster ([Concurrency](#concurrency)), as far as both providers'
   request limits allow.

   ```
   s3kor --profile old sync s3://old-bucket/ s3://new-bucket/ --dest-profile new
   ```

3. Cutover. From here until step 4 is complete, nothing may write to either bucket: stop every app that
   writes to the old one, and don't point anything at the new one yet. Then run the sync again with `--delete`, so
   that the new bucket has only what the old one has ([Deleting with --delete](#deleting-with---delete)). `--delete`
   removes anything in the new bucket that the old one lacks, including anything an app has already written there.
   `--max-delete N` stops it if there is more to delete than you expect.

   ```
   s3kor --profile old sync --delete --max-delete 100 s3://old-bucket/ s3://new-bucket/ --dest-profile new
   ```

   Both buckets can have the same name, as long as the two endpoints are clearly different, such as two providers'
   public host names. If they aren't (one is an IP address or a private name, or both are under one domain), or a file
   has the same modified time on both sides, `sync --delete` is refused (exit `2`), since the two could be one bucket
   ([the safety rules](#deleting-with---delete)).
   If you are sure they are two, run the sync without `--delete`, then `compare` (step 4), which has no such check:
   each `only in destination: s3://bucket/key` line is a key the old bucket lacks. Delete each one with `s3kor
   --profile new rm --raw 's3://bucket/key'` ([Remove](#remove---rm)). The `--raw` and the quotes matter: without them
   a key containing `*` or `?` is a pattern that deletes every key it matches, and the shell splits a key containing a
   space. For a key that itself contains `'`, write each one as `'\''` in a Unix shell, or `''` in PowerShell; Windows'
   cmd.exe takes double quotes instead. On Windows, don't type a key containing `"` or `%`: it can reach s3kor as
   another key. `compare --output=json` gives each key exactly, for a script to pass on without a shell.
4. Finish with a `--checksum` pass, which compares same-sized pairs by content rather than by modification time
   ([Comparing with --checksum](#comparing-with---checksum)), then check with `compare --strict`, which exits `0` only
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
   credentials](#supports-different-aws-account-credentials-for-source-and-destination-buckets)), so an object the
   source holds in parts of another size usually can't be compared by content, unless both sides are on AWS and the
   source's has a [CRC64NVME checksum](#checksums-of-objects-written-in-parts) too. Check each one `--strict` names by
   hand: download it from both sides and compare the two files (`cmp`). In `compare`, a HeadObject that fails is a
   failure too (exit `2`); `sync` falls back for it, as for any pair it can't compare.
5. Once your apps run on the new bucket and you no longer need the old one, empty it. This can't be undone, and it
   needs a key that may delete. It also deletes the older versions, which `sync` didn't copy: download any you need
   first. In a versioned bucket, which every Backblaze B2 bucket is, a plain `rm` leaves the old versions stored (and
   billed), so delete every version ([Remove](#remove---rm)), after a dry run whose `-v` lists each one:

   ```
   s3kor --profile old rm -r --all-versions --dry-run -v s3://old-bucket/
   s3kor --profile old rm -r --all-versions s3://old-bucket/
   ```

   Unfinished multipart uploads stay, and can be billed too: `--multi-part` aborts them as well.

Before you start:

- There is no server-side copy between providers: every byte is downloaded to the machine running s3kor and uploaded
  again ([Supports different AWS account
  credentials](#supports-different-aws-account-credentials-for-source-and-destination-buckets)), so run it close to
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
  ([Memory and key order](#memory-and-key-order---no-merge-join)).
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
([Not overwriting](#not-overwriting---no-clobber---if-size-differ---if-source-newer)).

CI runs against AWS S3, SeaweedFS and moto. It also tests `sync --delete` and `compare` both ways between AWS S3 and
B2, and a move of 200 small objects and one of 100 MiB from B2 to AWS S3. Any other provider is untested: run
[tools/providertest.sh](tools/providertest.sh) with a profile for each side
([CONTRIBUTING.md](CONTRIBUTING.md#real-s3-integration-tests)), and an issue saying what worked helps others.

## Compare - compare

`compare SOURCE DESTINATION` reports what differs between two locations without copying anything: a local folder and
a bucket, either way round, or two buckets (with `--dest-profile` for the destination's credentials). It lists both
sides as `sync` does, maps each source key onto the destination as `sync` would copy it, and reports each key as:

- only in the source,
- only in the destination: what `sync --delete` would delete, within the part of the destination the source maps
  onto,
- differing: a different size, or with `--checksum` different content, compared as [`sync
  --checksum`](#comparing-with---checksum) compares it (an S3 checksum or ETag, reading local files),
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
for `sync` ([Wildcards and filters](#wildcards-and-filters)). Give it `--follow-symlinks` if the copy had it. A local
source must be a folder. After any failure other than a `--strict` one, nothing is reported as only in the destination, since the source may not have been
listed in full. `--dry-run` is refused: `compare` changes nothing.

```
  -q, --[no-]quiet              Print nothing but errors: --output=silent. The exit code still says whether they match.
  -c, --concurrent=30           Maximum number of objects to work on at once; --checksum compares at most 16 at once.
      --[no-]parallel-listing   List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (README: Concurrency)
      --dest-profile=DEST-PROFILE
                                Destination bucket AWS credentials/config file profile to use if different from --profile
      --[no-]checksum           Compare same-sized pairs by content (an S3 checksum or ETag, reading local files), as sync --checksum does; without it, pairs are compared by size alone
      --[no-]strict             With --checksum, a same-sized pair that can't be compared by content (README: Comparing with --checksum) is a failure, exit 2, rather than the same by size alone
      --[no-]merge-join         Compare the two sides as they are listed, in key order; --no-merge-join holds the destination's whole listing in memory instead, for a store that doesn't list keys in order (README: Memory and key order)
      --[no-]follow-symlinks    Follow the symbolic links in a local source folder: each is taken as the file or folder it points to, under its own name. Without it they are skipped, with a note (README: Symbolic links).
      --include=PATTERN ...     Work on the keys or files that match PATTERN after all, even if an earlier --exclude left them out; repeatable, the last one that matches decides (README: Wildcards and filters).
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

## Flag groups for cp, mv and sync
Flags that `cp`, `mv` and `sync` share come in groups, each added to a command as one.

### Transfer sizes (--part-size, --multipart-threshold)
`cp`, `mv` and `sync`.

```
      --part-size=SIZE          Size of the parts that uploads and downloads go in: 5MiB (the default) to 5GiB, e.g. 64MiB. Larger parts run fewer large uploads at once, to keep their memory the same.
      --multipart-threshold=SIZE
                                Files and objects over this size go in parts (default 5MiB, at most 5GiB), e.g. 64MiB.
```

Uploads and downloads go in parts of 5 MiB by default, for objects over 5 MiB, 5 parts at once per object. An object
uploaded from or downloaded to disk has up to 20 while few are being copied, and one in a `--dest-profile` copy up to 20
too ([Concurrency](#concurrency)).
`cp`, `mv` and `sync` take `--part-size` (5 MiB to 5 GiB) and `--multipart-threshold` (up to 5 GiB) to change both, for
uploads, downloads and `--dest-profile` copies: sizes are bytes, or a whole number with `KB`, `MB`, `GB` or `TB` (or
`KiB` and so on; all powers of 1,024, as in the aws CLI's `multipart_chunksize`), e.g. `--part-size 64MiB`. Larger parts
mean fewer requests, and faster single large files where only 5 parts go at once, but more memory per transfer, so s3kor keeps the memory caps of [Concurrency](#concurrency)
the same in bytes: with 64 MiB parts, 2 large uploads run at once instead of 28, and large downloads share 125 parts
instead of 200 (a download part's buffer stops at 8 MiB). A `--dest-profile` copy has up to 7 parts of 64 MiB in flight
instead of 100 of 5 MiB. One upload always runs, so 5 GiB parts hold about 35 GiB.
An upload that would need more than S3's 10,000 parts uses larger ones. A stream from stdin, whose size isn't known,
goes in 64 MiB parts unless `--part-size` or `--expected-size` says otherwise ([Streaming stdin and stdout](#streaming-stdin-and-stdout--)). A file under the threshold is read into memory
whole, so a high threshold uses more memory too. Server-side S3 to S3 copies (no `--dest-profile`) and `--tar` keep
their own part sizes. At the default part size, downloads from S3 also share a cap of 200 parts in flight (5 per `-c`, so fewer below `-c 40`), and uploads share caps too; see [Concurrency](#concurrency).

### Limiting bandwidth (--max-bandwidth)
`cp`, `mv`, `sync` and `cat`.

```
s3kor sync --max-bandwidth=2MB/s ./photos s3://bucket/photos
s3kor cat --max-bandwidth=500KB/s s3://bucket/logs/app.log.gz | gunzip | grep ERROR
```

`--max-bandwidth=RATE` keeps a run from filling a link that others use. The rate is in **bytes** per second: a size as
`--part-size` takes it (`20MB`, `20mb`, `500KiB`, powers of 1,024), with or without `/s`. A rate in bits (`100Mbit/s`, `100Mb/s`,
`100Mbps`) is refused, so divide a link's advertised speed by 8: 20 megabits per second is about `2400KB/s`. The least is
`8KB/s`.

- **One limit for the whole run:** every object, part and retry shares it. What a run uploads and what it downloads are
  limited separately, each to the rate, so a copy with `--dest-profile`, which downloads each object and uploads it again,
  can use the rate both ways at once.
- **What counts** is the content of requests and responses, listings included, but not the headers and encryption
  around them, which add a few percent for large objects and more for very small ones. The average keeps to the rate, but
  the operating system sends in bursts.
- **No effect on an S3 to S3 copy that runs inside AWS** (without `--dest-profile`), which doesn't use your link. s3kor
  says so on stderr, unless the output is silent.
- **Fewer objects at once on a slow limit:** S3 closes a connection that sends nothing for about 20 seconds, so s3kor
  copies at most one object at once for each 80 KB/s of the limit, whatever `-c` says, and at least one: 12 at `1MB/s`,
  and the default 256 from `20MB/s` up. A large object still goes in up to 5 parts at once. `cat`, `cp` to `-` and the large
  objects of `--tar` fetch one range at once for each 1 MB/s, and at least 2, so that the first of an object isn't
  held up by the ranges after it.

### Object properties (--content-type, --metadata, --tags and more)
`cp`, `mv` and `sync`.

```
      --content-type=TYPE       Content-Type of the objects written, instead of one guessed from each file's extension.
      --[no-]no-guess-mime-type Don't guess a Content-Type from the file's extension: objects without --content-type get S3's default.
      --cache-control=CACHE-CONTROL
                                Cache-Control header of the objects written.
      --content-encoding=CONTENT-ENCODING
                                Content-Encoding header of the objects written.
      --content-disposition=CONTENT-DISPOSITION
                                Content-Disposition header of the objects written.
      --expires=TIME            Expires header of the objects written: a date and time, e.g. 2027-01-31T00:00:00Z.
      --metadata-directive=COPY|REPLACE
                                S3 to S3: COPY (the default, unless --metadata is given) keeps each source object's metadata and headers, REPLACE sets them from these flags alone.
      --metadata=KEY=VALUE ...  User metadata of the objects written, KEY=VALUE (repeatable, or comma-separated).
      --tags=KEY=VALUE ...      Tags of the objects written, KEY=VALUE (repeatable, or comma-separated); on an S3 to S3 copy they replace the source's.
```

An upload from disk (`cp`, `mv` and `sync`) sets each object's Content-Type from its file's extension, in any case: a
built-in table for common web types (`.html`, `.css`, `.js`, `.json`, `.svg`, images, fonts and so on), then the
system's MIME types; text types say `; charset=utf-8`, and a file with an extension neither knows gets S3's default.
`--content-type` sets one type for every object instead, and `--no-guess-mime-type` turns the guess off. Only an object
written by this version of s3kor gets the guessed type: `sync` skips files that haven't changed, so objects an older
s3kor uploaded keep the type they had (often S3's default) through later syncs. To fix an existing site's types,
upload it again with `cp -r`, which writes every file.

Uploads from disk (`cp`, `mv` and `sync`) also take `--cache-control`, `--content-encoding`,
`--content-disposition`, `--expires`, `--metadata KEY=VALUE` and `--tags KEY=VALUE`, sent with the PutObject or, for a
file in parts, the CreateMultipartUpload. `--metadata` and `--tags` can be repeated, or take several pairs separated
by commas as the aws CLI's shorthand does (so a value can't hold a comma); JSON isn't read. `--expires` takes
RFC 3339 (`2027-01-31T00:00:00Z`), ISO 8601 without a zone (UTC), a date alone (midnight UTC), seconds since 1970
(from 946684800, the start of 2000, so a compact date such as `20270131` is refused rather than read as 1970) or an
HTTP date. `--tags` needs `s3:PutObjectTagging` on the destination. Downloads ignore these flags, as they do
`--sse` and `--acl`.

An S3 to S3 copy keeps each object's user metadata (`x-amz-meta-*`), its Content-Type, Cache-Control,
Content-Disposition, Content-Encoding, Content-Language and Expires, and its tags, with or without `--dest-profile`.
Tags need `s3:GetObjectTagging` on the source (`s3:GetObjectVersionTagging` with `--version-id`): without it S3 doesn't say an object has tags, so they're skipped
silently. Setting them needs `s3:PutObjectTagging` on the destination. Each object is copied from the version that was
listed: if it is overwritten during the copy, that object fails (412 Precondition Failed) rather than mixing two
versions or copying a newer one; copy it again.

`--metadata-directive REPLACE` gives an S3 to S3 copy (with or without `--dest-profile`) the flags' metadata and
headers instead of the source's: the whole set, so anything not given is dropped, and a Content-Type from
`--content-type` or else guessed from the key (unless `--no-guess-mime-type`). `--metadata` without `--metadata-directive` means REPLACE, as in `aws s3 cp`.
Otherwise, without REPLACE (or with `COPY`, the default) the source's are kept, and s3kor refuses `--content-type`,
`--cache-control`, `--content-encoding`, `--content-disposition` and `--expires`, which `aws s3 cp` would
ignore. `--tags` needs no directive: the copy gets those tags instead of the source's.

### Downloaded files

`cp`, `mv` and `sync` write each download to a temporary file in the destination's folder, `.s3kor-<16 hex digits>.tmp`,
and rename it to its own name once it is whole; `--tar FILE` writes its archive the same way. So a download that fails,
or a run that is interrupted or killed, leaves the file that was there as it was, or none, never part of an object that a
later `sync` could take as up to date. A power cut or a system crash is different: s3kor doesn't wait for the disk to have
the file before the rename, so a file just written can still be lost or damaged.

- The old file stays until then, so replacing one takes room for both. With `--concurrent`, that is so of each file being
  downloaded at the time.
- A failed download, and an interrupted run (Ctrl-C, SIGTERM, SIGHUP), remove their temporary files. One that is killed
  (`kill -9`, a power cut, a second Ctrl-C) can't: s3kor never uploads, compares or deletes a file with such a name that it finds in a
  folder, and you can delete it when no s3kor is running.
- The new file has the old one's permissions, but is another file: it doesn't keep another owner, an ACL, extended
  attributes or hard links (the other names keep the old contents). A symbolic link stays, and the file it leads to is
  replaced.
- A file you may not write to is refused, as is a folder. On Windows, so is one that another program has open, usually;
  the old file stays.
- A device or a named pipe is written where it is, and so is a file in a folder that takes no new files. A download that
  fails part way then leaves such a file empty, and one killed part way can leave part of the object.
- A file that can't be renamed over, such as one mounted into a container by itself, fails, and stays as it was:
  `s3kor cp s3://bucket/key - > file` writes into it.

### Not overwriting (--no-clobber, --if-size-differ, --if-source-newer)
`cp` and `mv` (where an object kept is a failure, its source kept: [Move](#move---mv)).

```
      --[no-]no-clobber         Never overwrite: a destination that exists is kept (an atomic conditional write to S3).
      --[no-]if-size-differ     Overwrite a destination that exists only if its size differs from the source's.
      --[no-]if-source-newer    Overwrite a destination that exists only if the source was modified after it.
```

By default `cp` overwrites a destination that exists. A local file is replaced only once its download is whole
([Downloaded files](#downloaded-files)). These flags keep the destination instead, so a big copy can be run again safely
without `sync`; the summary counts what they kept as "not overwritten". They work for uploads, downloads and S3 to S3
copies, with or without `--dest-profile`. `--tar` to a file or stdout refuses them; to S3 it takes `--no-clobber` only
([Archiving to S3](#archiving-to-s3---tar-s3bucketkey)).

- `--no-clobber` never overwrites. s3kor heads the destination first (so an existing object costs no transfer), then
  writes with `If-None-Match: *` (on the PutObject, CopyObject or CompleteMultipartUpload): S3 refuses the write if
  the object appeared in between, so nothing is overwritten even by a copy running at the same time. An S3-compatible
  endpoint that answers 501 Not Implemented to the condition gets the destination headed again and, if it isn't there,
  the write again without the condition, so only that check protects the object there; an endpoint that ignores the header is the same. S3's 409
  ConditionalRequestConflict (another write of the key in flight at the same moment) fails the object, and the
  message says so. A local file takes its name only if no file has it by then, so one made while the object downloads
  is kept too.
- `--if-size-differ` overwrites only a destination whose size differs from the source's.
- `--if-source-newer` overwrites only a destination modified before the source (a file's modification time, an
  object's Last-Modified).

The check before the write is a HeadObject, which needs `s3:GetObject` on the destination; without `s3:ListBucket`
too, S3 answers 403 rather than 404 for an object that isn't there. Under `--no-clobber`, on AWS S3 itself, that 403
is taken as unknown and the write's `If-None-Match` decides: a missing object is written, and one that exists but
can't be headed is refused with 412 and counts as kept, except for an S3-to-S3 copy without `--dest-profile`, whose
412 may be its source's (the source changed since it was listed), so it fails. A `--dry-run` sends no write to decide,
so it reports such an object as a failure whose message says so. With a custom endpoint
(`--custom-endpoint-url` or a profile's `endpoint_url`), which may ignore the condition, a 403 fails the object.
`--if-size-differ` and `--if-source-newer` need the answer, so the copy of it fails. Given together, each must allow
the overwrite. A destination that doesn't exist is always written. With any of them, each object to S3
costs one HeadObject more (two on an endpoint that answers 501 to `If-None-Match`).

One miscount is accepted: if a conditional write succeeds but its response is lost, the SDK retries it, S3 answers the
retry 412 (the object now exists), and s3kor counts the object as "not overwritten" although it wrote it. The object
is right; only the summary's count (and, for `mv`, a failure whose source is kept) is off. s3kor can't tell that from
another writer creating the object at the same moment.

## Wildcards and filters

`cp`, `mv`, `sync`, `rm`, `undelete`, `restore`, `ls`, `du` and `compare` select keys by pattern as well as by prefix
(https://github.com/sethkor/s3kor/issues/114). Quote a pattern, so the shell leaves it alone.

**Wildcards in an S3 source.** In the key of an `s3://` source:

| Pattern | Matches |
|---|---|
| `*` | any run of characters, none of them `/` (empty too) |
| `**` | any run of characters, `/` included |
| `?` | exactly one character (a whole UTF-8 character, such as `é` or U+202F), not `/` |

Everything else, `#`, `%`, `[`, `\`, spaces and other Unicode included, is a plain character of the key, compared
byte for byte (case matters, nothing is decoded or normalised). The pattern must match the whole key after its folder
(the part up to the last `/` before the first wildcard), and the listing asks S3 only for the literal start of the
pattern, so `s3://bucket/logs/2024-*.gz` lists `logs/2024-` and nothing else. A pattern that can only match keys of that
one level (no `**`, no `/` after the first wildcard, and no `-r`) lists the level alone: a folder in it, `logs/2024-old/`
say, costs one entry however much it holds
([Listing in parallel](#concurrency)).

```
s3kor ls 's3://bucket/logs/*.gz'          # logs/a.gz, not logs/old/b.gz or logs.gz
s3kor ls 's3://bucket/logs/**.gz'         # every .gz key under logs/, at any depth
s3kor cp 's3://bucket/report-202?.csv' .  # report-2024.csv, report-2025.csv
s3kor rm -r 's3://bucket/tmp/2024-*'      # every key in each tmp/2024-... folder, and tmp/2024-x itself
```

Without `-r`, a pattern selects the keys it matches and no others; with `-r`, also everything in a folder it matches,
as `rm -r dir/*` does in a shell (`sync` always works as with `-r`, so its `*.gz` also takes everything in a
folder named `x.gz/`). A wildcard source needs no `-r` for several keys: the pattern names them, so
`rm 's3://bucket/*.tmp'` deletes every `.tmp` key at the top of the bucket. A copy names its destinations relative
to the pattern's folder, as for a source ending in `/`: `cp -r 's3://a/logs/2024-*' s3://b/old/` writes
`old/2024-01/...`, and to a local folder `old`, the same files; but `sync` keeps each key's whole path there. `mv` with
a pattern refuses a destination in the same bucket that overlaps the pattern's folder, as `mv -r` does, since `**` could
reach what it has just written.

**`--raw`** takes `*` and `?` in an S3 key as part of the key: `rm --raw 's3://bucket/what?.txt'` deletes the key
`what?.txt` only. A destination's key is never a pattern: a `*` or `?` in it is refused (exit 2) unless `--raw` says
it's part of the key. `--version-id` names one object, so a wildcard there is refused too, and so are wildcards and filters with `cp`'s
`-` (one stream of one object). `head`, `presign` and `cat` take the key as typed. A local source is taken as typed: the shell expands wildcards in a local path, and on Windows a
`*` in it is a file name that doesn't exist.

**`--include` and `--exclude`** (repeatable) filter what a command selects, with `aws s3`'s rules: every key or file is
in until a filter matches it, and the last filter that matches decides. A pattern is matched against the key relative
to the source's folder: for an S3 source, the part after its last `/`; for a local source, the file's path below the
folder, with `/` between folders on Windows too, or a single file's name. In a filter, `*` and `?` match `/` too, as
`aws s3`'s do. `[` is refused: `aws s3` reads `[...]` as a set of characters, which s3kor doesn't support, so the
same filter would select other keys.

With `-r`, for `sync`, and for `cp` without `-r`, an S3 source with filters must end in `/` or have a wildcard, and is
refused otherwise (exit 2), whatever the destination: `aws s3` reads `s3://bucket/logs` as the folder `logs/`, while for
s3kor it is the prefix `logs`, or without `-r` the one key `logs`. `cp --version-id`, which names one key, is exempt.

```
s3kor cp -r --exclude '*' --include '*.jpg' s3://bucket/photos/ ./photos   # only the .jpg keys
s3kor sync --exclude '*.tmp' --exclude '.git/*' ./site s3://bucket/site/
s3kor rm -r --exclude '*' --include '2023-*' s3://bucket/logs/             # logs/2023-... only
```

They apply to every key the command would list, to `rm`'s or `undelete`'s one key without `-r` (an excluded key is left alone, with a
note), to `--multi-part`'s uploads, and to `sync --delete`'s deletes ([Deleting with --delete](#deleting-with---delete)).

**Size and date: `--min-size`, `--max-size`, `--newer-than` and `--older-than`**
(https://github.com/sethkor/s3kor/issues/191) select by an object's size and `LastModified`, or a local file's size
and modification time, after the wildcards and `--include`/`--exclude` have selected by key. They cost no extra
requests: the listing already gives both.

- `--min-size SIZE` and `--max-size SIZE` keep what is at least or at most SIZE (both inclusive): bytes, or with
  `KB`, `MB`, `GB` or `TB`, 1024-based as `--part-size` reads them (`100MB` and `100MiB` are both 104,857,600 bytes).
- `--newer-than WHEN` and `--older-than WHEN` keep what was modified strictly after or before WHEN: a duration back
  from when the command started (`30d`, `2w`, `12h`, `90m`, `1h30m`; a day is 24 hours) or an RFC 3339 time
  (`2026-12-01T00:00:00Z`).
- Bounds that select nothing (`--min-size` over `--max-size`, `--newer-than` not before `--older-than`) are refused
  (exit 2).

```
s3kor cp -r --min-size 100MB s3://bucket/videos/ ./big            # only objects of 100 MiB or more
s3kor rm -r --older-than 30d --exclude '*' --include '*.tmp' s3://bucket/scratch/  # .tmp keys over 30 days old
s3kor sync --newer-than 7d ./site s3://bucket/site/               # only files changed this week
s3kor ls --max-size 128KiB s3://bucket/archive/                   # objects that cost more in IA than in STANDARD
s3kor rm -r --multi-part --older-than 7d s3://bucket/tmp/          # objects and uploads over a week old
```

`rm` without `-r` reads its one object's size and date with a HeadObject first, which needs `s3:GetObject` on it, or
`s3:GetObjectVersion` with `--version-id`; an object that isn't there is left alone, with a note. A `--version-id`
that names a delete marker is matched by the marker's date, with a size of 0, as `--all-versions` matches one.
`restore` without `-r` reads its one object with a HeadObject too (for its storage class as well), but an object that
isn't there fails (exit 1). `--all-versions` compares each version's own size and date, and a delete marker's date
(its size is 0): deleting a recent delete marker with `--newer-than` makes the version before it current again.
`undelete` compares the date of a key's newest delete marker, and refuses `--min-size` and `--max-size`, as a marker
has no size ([Undelete](#undelete---undelete)).
`--multi-part`'s uploads have no size yet, so only the date filters apply to them, compared with when each started;
`--min-size` or `--max-size` with `--multi-part` is refused (exit 2). For `sync`, they select the source's objects or
files, and `--delete` applies them to the destination too (below). An object or file they leave out is left out of the
summary, as one `--include`/`--exclude` leaves out is; one named on its own (a single local file, `mv` of one key,
`cp --version-id`, `rm`, `undelete` or `restore` without `-r`) gets a note.

**Key range: `--start-after` and `--stop-at`** (https://github.com/sethkor/s3kor/issues/190) bound a command to
the keys after one key and up to another: to resume a large job that stopped part way, or to split one across
several machines or terminals.

- `--start-after KEY` keeps the keys after KEY, not KEY itself. For an S3 source it goes to the listing as
  `ListObjectsV2`'s `StartAfter` (`ListObjectVersions`' `KeyMarker` with `--all-versions` and `undelete`), so the keys before it
  are never listed ([`ls --folders`](#one-level---folders) may start a little before, at a folder that holds KEY).
- `--stop-at KEY` keeps the keys up to and including KEY, and the listing stops at the first page that goes past it.
  That early stop needs a listing in key order, which a general purpose bucket gives. A directory bucket (S3 Express
  One Zone, a name ending in `--x-s3`, or an access point alias for one, ending in `--xa-s3`) doesn't, so there the
  whole prefix is listed and `--start-after` isn't sent to S3; the range still keeps the same keys. On an
  S3-compatible store that doesn't sort, the listing no longer stops early from the first key out of order on, but it
  can still stop before one shows: there the range is exact only if the store lists in key order.
- KEY is a whole S3 key, the source's folder included (`logs/2024-06/`, not `2024-06/`), or for a local source a
  file's path below the source folder, with `/` (a single local file source: its name). Keys compare byte by byte (UTF-8's binary order), the order a
  general purpose bucket lists them in: `a.txt` sorts before `a/b`.
- The two together split a job with nothing done twice or missed: `--stop-at KEY` on one run, `--start-after KEY` on
  the next. A `--stop-at` that isn't after `--start-after` selects nothing and is refused (exit 2).
- They combine with the wildcards and the other filters (a key must pass all of them), and `sync --delete` deletes
  only the destination objects or files whose source key is inside the range.

```
s3kor sync --stop-at logs/2024-06/ s3://bucket/logs/ s3://backup/logs/             # one machine: before June
s3kor sync --start-after logs/2024-06/ s3://bucket/logs/ s3://backup/logs/         # another: June on
s3kor cp -r --output=chatty s3://bucket/data/ ./data                               # dies part way: the last line
s3kor cp -r --start-after data/part-01234 s3://bucket/data/ ./data                 #   names the key to resume after
```

Copies run in parallel and finish out of order, so keys just before the last one printed may not have finished:
resume from a key a little before it. Copying a key again is harmless, and `sync` copies only what differs. The
range bounds the source's listing, and in `sync` and `compare` an S3 destination's too, which is listed from where the
range's copies start to the first page past their end. A local destination folder is walked whole, and so is the listing of an S3
destination that is held in memory ([Memory and key order](#memory-and-key-order---no-merge-join)).

**`?`, `#` and `%` in keys.** An `s3://` URI's key is everything after the bucket's `/`, as typed: `#` and `%` are
plain characters (`s3://bucket/a%20b` is the key `a%20b`, not `a b`), and `?` is a wildcard unless `--raw`. A bucket
name with a character a bucket can't have is refused (exit 2).

**Upgrading: `*` and `?` in a key.** Before wildcards, s3kor took a `*` in an S3 key as part of the key, and `?`
too in `du` (the other commands refused it). Now both are wildcards: `rm s3://bucket/a*b`, which deleted the one key
`a*b`, deletes every key the pattern matches, and `du s3://bucket/k*` or `du s3://bucket/k?` counts the keys that
match, not those the prefix `k*` or `k?` starts. A script naming keys that
contain `*` or `?` needs `--raw`. A pattern that matches nothing is not an error: the command does nothing and exits
`0` (`mv` and `rm` included).

## Working from a list of keys (--files-from)

`cp`, `mv`, `rm` and `restore` take `--files-from=FILE` (`-` for stdin) to work on the keys the list names and on
nothing else: to retry what an earlier run failed, to act on a set that a query or another tool chose, or to skip
listing a very large bucket when the keys are already known. Nothing is listed.

```
s3kor cp --files-from keys.txt s3://bucket/photos/ ./photos
s3kor rm --files-from keys.txt s3://bucket/photos/
find . -type f -name '*.jpg' -newer stamp | s3kor cp --files-from - . s3://bucket/photos
```

- **The list** has one key per line, in UTF-8. Each is relative to the source, taken exactly as written: with
  `s3://bucket/photos/`, the line `2026/a.jpg` is the key `photos/2026/a.jpg`. `*` and `?` are part of the key. Blank
  lines (spaces and tabs included) are skipped, the CR of a Windows line end is dropped, and there are no comments and no
  quoting. For a key with a newline in it, or one ending in a CR, give `--from0` and a list with a NUL after each key
  (as `find -print0` writes); then only an item with nothing in it is skipped.
- **An empty list does nothing** and exits `0`, as does one of only blank lines. It never means everything under the
  source. An empty file name (`--files-from ""`, an unset variable) is refused (exit `2`).
- **The source** is the folder the keys are in: a bucket, or a path ending in `/` (`s3://bucket/photos` is refused, as it
  would mean every key starting `photos` elsewhere), or for an upload a local folder. The copies are named as `-r` from
  the same source names them.
- **A listed key that isn't there** fails on its own (exit `1`), and the others go ahead. **But not with `rm`:** S3 answers a
  delete of a missing key as any other, and asking first would need a request, and read access, for each key. So such a
  key counts as deleted, as it does with `rm` of one key and `aws s3 rm`, and a versioned bucket gives it a delete
  marker. A note on stderr says so. If the list may be wrong, check it first: `s3kor --dry-run cp --files-from
  keys.txt s3://bucket/photos/ .` reads each key and fails those that aren't there; `rm`'s own `--dry-run` doesn't look.
- **A list that can't be read** is refused (exit `2`) before anything starts. If reading fails part way, the run fails
  (exit `1`): `cp` and `mv` finish the keys read so far, `rm` has deleted only whole batches of 1,000 before it, and
  `restore` restores nothing. A key the failure cut short is never used. But a command that dies while feeding `-` only
  ends the list early, which s3kor can't tell from its end: use a file, or `set -o pipefail`.
- **A local source's paths** may start with `./`. One that is absolute or goes above the source through `..` fails, as does
  one naming a folder: list the files in it.
- **Symbolic links** in a local source are followed only with `--follow-symlinks`, as with `-r`
  ([Symbolic links](#symbolic-links---follow-symlinks)). Without it, a listed path that is a link, or goes through one, fails
  (exit `1`) rather than being skipped with a note, since the list names it: `find . -type f` lists none, and a retry of a
  run that had the flag needs it too. A source folder that is itself a link is refused (exit `2`), unless given with a `/`
  after it. With the flag, `mv` removes a listed link to a file, never the file. A file listed through a link to a folder is
  uploaded and stays, and so does that link, with a note, as the list may not name everything in the folder. A source
  folder that is itself a link is such a link too, with a `/` after it or not: `mv` with the flag then removes nothing.
- **A key listed twice:** `cp` skips a repeat while the same key is still being copied, so the two never write one
  file at once; a repeat further down the list, read after that copy ended, is copied again over the first. `mv` moves
  each key once and skips every repeat. For both, a note on stderr counts the repeats skipped, which don't fail the
  run. `restore` restores and counts it once. `rm` deletes it once too, but remembers only the last million keys of
  the list: a repeat further on than that is deleted again, which in a versioned bucket adds a delete marker. To have
  each key worked on exactly once, `sort -u` the list, with each path in it written one way (`./a` and `a` are one
  file).
- **Requests:** `cp`, `mv` and `restore` read each S3 key with a HeadObject first, `--concurrent` at once, billed as a
  GET. A slow `--max-bandwidth` on `cp` or `mv` lowers that ([Limiting bandwidth](#limiting-bandwidth---max-bandwidth)).
  `rm` sends only its deletes, up to 1,000 keys in each, but one alone for each key with a control character.
- **Memory** doesn't grow with the list past `rm`'s last million keys (about 60 MB), but for what `mv` and `restore`
  keep: every key they have read, and `mv`'s record of what it moves, as with `-r`, or `restore`'s plan.
- **Refused with it** (exit `2`): `-r`, wildcards in the source (give `--raw` if they're part of its name),
  `--include`, `--exclude`, the size and date filters, `--start-after`, `--stop-at`, `--version-id`, `--all-versions`,
  `--multi-part`, `--multi-part-only`, `--upload-id`, `--tar`, and `-` as `cp`'s source or destination.
  `restore --files-from -` needs `--yes`, `--status` or `--dry-run`, since its question reads stdin too. `sync` doesn't
  take a list: with `--delete`, part of a source would delete the rest of the destination. Nor does `undelete`: to undo an
  `rm` of a wrong list, give it `-r` and `--newer-than` ([Undelete](#undelete---undelete)).

To retry what failed, run with `--output=json` and pick the failed objects from its records with
[jq](https://jqlang.org): an `error` record names the object in `src` for a download, `rm` or `restore`, and in `dst` for
an upload. For an S3 to S3 copy it is `dst`, or `src` where a listed key couldn't be read; a multipart copy gives both
([JSON output](#json-output)).

```
s3kor --output=json cp -r s3://bucket/photos/ ./photos > run.json
jq -r 'select(.op == "error") | .src // empty | ltrimstr("s3://bucket/photos/")' run.json > failed.txt
s3kor cp --files-from failed.txt s3://bucket/photos/ ./photos

s3kor --output=json cp -r ./photos s3://bucket/photos > run.json
jq -r 'select(.op == "error") | .dst // empty | ltrimstr("s3://bucket/photos/")' run.json > failed.txt
s3kor cp --files-from failed.txt ./photos s3://bucket/photos

s3kor --output=json cp -r s3://bucket/photos/ s3://other/backup > run.json
jq -r 'select(.op == "error") | .src // .dst // empty | ltrimstr("s3://bucket/photos/") | ltrimstr("s3://other/backup/")' run.json > failed.txt
s3kor cp --files-from failed.txt s3://bucket/photos/ s3://other/backup
```

Some errors name no object, so look at those yourself: `jq 'select(.op == "error" and .src == null and .dst == null)'
run.json`. They are a file that couldn't be opened, a listed path of a local
source that wasn't there or was refused (a link without `--follow-symlinks`, say), a listing that failed, and a whole request of `rm`'s that failed, one
error for up to 1,000 keys: run `rm` again with the list it had. For keys with newlines, use `jq --raw-output0`
(jq 1.7) and `--from0`.

## Not supported yet

- Character classes (`[0-9]`) in wildcards and filters: `[` is a plain character in a source key, and refused in
  `--include` and `--exclude` ([Wildcards and filters](#wildcards-and-filters)).
- Wildcards in a local source (the shell expands those) or in a destination.
- Streams from stdin with an `--expected-size` over 5 TiB. (An archive of a source over that is split, with
  [`--tar-split`](docs/large-archives.md).)
- Going on by itself with a `--tar-split` set that stopped part way: [the guide](docs/large-archives.md#if-a-run-stops)
  has how to do it by hand.
- `--accelerate` with a custom endpoint, for downloads, or for S3 to S3 copies with the same credentials (they run server-side).

Please raise an issue for anything you'd like added.

## Tested with

CI runs the tests on Linux, macOS and Windows. s3kor has been used against AWS S3, AWS Snowball, S3 through a VPC
endpoint (see Custom Endpoints) and Backblaze B2 ([what was tested](#moving-between-providers)). If you run it against
another S3-compatible store, an issue saying whether it worked helps others.

s3kor is untested in AWS GovCloud (US) and the AWS China Regions: they need accounts of their own, which the maintainer
doesn't have. It should work there, since the AWS SDK picks the endpoints from the Region, but:

- Set the Region (`--region`, the profile or `AWS_REGION`), such as `us-gov-west-1` or `cn-north-1`. That goes
  for every command, `ls` with no argument included.
- In IAM policies, such as the examples in [IAM permissions](#iam-permissions), write `arn:aws-us-gov:s3:::` or
  `arn:aws-cn:s3:::` in place of `arn:aws:s3:::`.
- `restore --estimate` gives no estimate there.

If you use it in either, an issue saying what worked and what didn't helps others.

## Using s3kor with AI tools

AI coding tools know `aws s3` and tend to use it, or its flags, even where s3kor is installed. The skill in
[skills/s3kor](skills/s3kor/SKILL.md) tells them when to use s3kor, where it differs from `aws s3`, and what to check
before a delete, a move or a restore. It's one page in the [Agent Skills](https://agentskills.io) format; s3kor itself
is installed separately ([Requirements](#requirements)).

In Claude Code:

```
/plugin marketplace add sethkor/s3kor
/plugin install s3kor@s3kor
```

To update it, run `/plugin marketplace update s3kor`, then `claude plugin update s3kor@s3kor` in a shell. For another tool
that reads Agent Skills, copy the `skills/s3kor` folder to where that tool looks for them.

It's advice to a model, not a safeguard: what a tool can do to your buckets is up to the credentials you give it, so
give it [only the permissions it needs](#iam-permissions).

## Contributing

Bug reports and feature requests are welcome (pull requests are limited to collaborators for now): see
[CONTRIBUTING.md](CONTRIBUTING.md). Report
security problems privately, as [SECURITY.md](SECURITY.md) describes.

## AI assistance

AI tools have helped write this repo, its code and tests included. Every change is reviewed and tested before it's
merged.

## Sponsoring

If it's useful to you, you can [sponsor me on GitHub](https://github.com/sponsors/sethkor). Thank you.
