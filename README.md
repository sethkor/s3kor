# s3kor

[![CI](https://github.com/sethkor/s3kor/actions/workflows/ci.yml/badge.svg)](https://github.com/sethkor/s3kor/actions/workflows/ci.yml)
[![CodeQL](https://github.com/sethkor/s3kor/actions/workflows/codeql.yml/badge.svg)](https://github.com/sethkor/s3kor/actions/workflows/codeql.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/sethkor/s3kor/badge)](https://scorecard.dev/viewer/?uri=github.com/sethkor/s3kor)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/18184/badge)](https://www.bestpractices.dev/projects/18184)
[![Go Reference](https://pkg.go.dev/badge/github.com/sethkor/s3kor.svg)](https://pkg.go.dev/github.com/sethkor/s3kor)
[![Release](https://img.shields.io/github/v/release/sethkor/s3kor)](https://github.com/sethkor/s3kor/releases/latest)
[![License: GPL-3.0](https://img.shields.io/badge/license-GPL--3.0-blue)](LICENSE)

**Up to 13 times faster than the aws CLI** on buckets of many small objects (11 times at the default settings; see [Performance](docs/performance.md)).

Fast AWS S3 command line tools built in [Go](https://golang.org/) using multiparts and multiple threads for fast parallel actions like copy, list and remove to AWS S3 and S3-compatible storage.  Also supported is copying or syncing to a destination bucket with a separate set of credentials which is not a feature of the aws cli.  It follows the [aws cli s3](https://docs.aws.amazon.com/cli/latest/reference/s3/cp.html) commands (`cp`, `sync`, `rm`, `ls`) and their common flags, with a few new ones; see [Not supported yet](#not-supported-yet) for what it doesn't do.

## Highlights

- **Fast on many small objects:** 256 at once by default (`-c`), and large prefixes are listed in parallel.
- **Fast on huge ones:** up to 20 parts of one object at once, or 64 for a copy inside S3.
- **Memory stays bounded** in `cp`, whatever the size of the bucket.
- **Two sets of credentials:** copy, sync or compare between accounts, or between S3-compatible providers, with
  `--dest-profile`.
- **Careful with data:** an interrupted download never leaves part of a file under its name, `mv` checks each copy before it deletes the source,
  `compare` reports what differs between two locations, and `undelete` undoes a mistaken `rm -r` in a versioned bucket.
- **Archives:** a bucket as one tar stream, to a file, a pipe or S3, split into a set where it is over 5 TiB.
- **Scriptable:** wildcards and filters, lists of keys, JSON output, exit codes, stdin and stdout.

[All the highlights](docs/highlights.md) has the details.

## Performance

Downloading a bucket of 1,973 small objects (37 MB) from us-east-1 to a Mac over a home connection in Australia:

| Tool | Setting | Time | vs aws CLI |
|---|---|---|---|
| s3kor | `-c 400` | **4.1 s, fastest** | 13x |
| s3kor | default, `-c 256` | 4.8 s | 11x |
| s5cmd | `--numworkers 400` | 5.5 s | 10x |
| s5cmd | default, 256 workers | 6.3 s | 8x |
| aws CLI | default | 53.2 s | 1x |

s3kor v0.4.1, s5cmd v2.3.0, medians of 3 (2026-12-18). [Performance](docs/performance.md) says how it was measured, and has
larger objects, huge ones, listing and deleting. Every night `master` is timed against the newest release on real S3: the
[benchmark trend page](https://sethkor.github.io/s3kor/).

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

## Commands

`s3kor --help` lists the commands, and `s3kor cp -h` one command's flags. [Commands](docs/commands/README.md) has the flags that
every command takes; each command below has a page with its own.

### Copy - cp

```
s3kor cp -r photos s3://bucket/photos              # a folder to S3
s3kor cp -r s3://bucket/photos/ photos             # and back
s3kor cp -r s3://bucket/ s3://other/ --dest-profile other-account
```

[cp](docs/commands/cp.md)

### Move - mv

```
s3kor mv -r s3://bucket/inbox/ s3://bucket/done/   # copies, checks each copy, then deletes its source
```

[mv](docs/commands/mv.md)

### Remove - rm

```
s3kor --dry-run rm -r s3://bucket/tmp/             # what it would delete
s3kor rm -r --older-than 30d s3://bucket/tmp/
```

[rm](docs/commands/rm.md)

### Undelete - undelete

```
s3kor undelete -r --newer-than 1h s3://bucket/photos/   # undoes a mistaken rm -r, in a versioned bucket
```

[undelete](docs/commands/undelete.md)

### List - ls

```
s3kor ls                                           # your buckets
s3kor ls --folders -l --humanize s3://bucket/      # one level, with dates and sizes
```

[ls](docs/commands/ls.md)

### Make and remove a bucket - mb, rb

```
s3kor mb s3://new-bucket
s3kor rb s3://new-bucket                           # an empty one; --force empties it first
```

[mb and rb](docs/commands/mb-rb.md)

### Disk usage - du

```
s3kor du --humanize --group-by-storage-class s3://bucket/
```

[du](docs/commands/du.md)

### Write an object to stdout - cat

```
s3kor cat s3://bucket/logs/app.log.gz | gunzip | grep ERROR
```

[cat](docs/commands/cat.md)

### Object metadata - head

```
s3kor head s3://bucket/photos/a.jpg                # size, ETag, checksums, storage class and tags, as JSON
```

[head](docs/commands/head.md)

### Presigned URLs - presign

```
s3kor presign --expires-in=600 s3://bucket/photos/a.jpg
```

[presign](docs/commands/presign.md)

### Restore archived objects - restore

```
s3kor restore -r --days 7 --tier Bulk s3://bucket/2019/   # shows what it would restore, then asks
```

[restore](docs/commands/restore.md)

### Sync

```
s3kor sync photos s3://bucket/photos               # copies only what is new or changed
s3kor sync --delete --max-delete 100 photos s3://bucket/photos
```

[sync](docs/commands/sync.md)

### Compare - compare

```
s3kor compare --checksum photos s3://bucket/photos # exit 0 if they match, 1 if they differ
```

[compare](docs/commands/compare.md)

## Guides

### Concurrency

What `-c` does, the memory limits, and how listing and deleting run in parallel: [Concurrency](docs/concurrency.md).

### IAM permissions

What the credentials must allow, by command, with two example policies: [IAM permissions](docs/permissions.md#iam-permissions).

### Long runs and expiring credentials

Which credentials are renewed during a run, and what happens when they aren't:
[Long runs and expiring credentials](docs/permissions.md#long-runs-and-expiring-credentials).

### Custom Endpoints

S3-compatible servers, VPC endpoints and AWS Snowball: [Custom Endpoints](docs/endpoints.md#custom-endpoints). The same page has
[profiles and Regions](docs/endpoints.md).

### Moving between providers

A bucket from one S3-compatible provider to another, step by step: [Moving between providers](docs/moving-between-providers.md).

### Errors and exit codes

`0`, `1` and `2`, and what each means: [Errors and exit codes](docs/output.md#errors-and-exit-codes).

### Output

Progress bars, a summary or a line per object, `--dry-run`, and logs: [Output](docs/output.md#output).

### JSON output

`--output=json`, field by field: [JSON output](docs/output.md#json-output).

### Wildcards and filters

`*`, `**` and `?`, `--include` and `--exclude`, sizes, dates and key ranges: [Wildcards and filters](docs/filters.md#wildcards-and-filters).

### Working from a list of keys (--files-from)

Retry what failed, or act on keys that another tool chose:
[Working from a list of keys](docs/filters.md#working-from-a-list-of-keys---files-from).

### Archiving to a tar stream (--tar)

A bucket as one tar archive, to a file, a pipe or S3: [Archiving to a tar stream](docs/archiving.md), and for a source over 5 TiB,
[Archiving very large sources](docs/large-archives.md).

### Flag groups for cp, mv and sync

Transfer sizes, object properties, downloaded files and not overwriting: [Flag groups](docs/transfer-flags.md).

### Limiting bandwidth (--max-bandwidth)

Keep a run to part of your link: [Limiting bandwidth](docs/transfer-flags.md#limiting-bandwidth---max-bandwidth).

### Comparing with --checksum

By content rather than by date: [Comparing with --checksum](docs/commands/sync.md#comparing-with---checksum).

### Deleting with --delete

What `sync --delete` deletes, and its safety rules: [Deleting with --delete](docs/commands/sync.md#deleting-with---delete).

### Symbolic links (--follow-symlinks)

Skipped unless you ask: [Symbolic links](docs/commands/sync.md#symbolic-links---follow-symlinks).

### Memory and key order (--no-merge-join)

How `sync` and `compare` join two listings, and stores that don't list keys in order:
[Memory and key order](docs/commands/sync.md#memory-and-key-order---no-merge-join).

## Not supported yet

- Character classes (`[0-9]`) in wildcards and filters: `[` is a plain character in a source key, and refused in
  `--include` and `--exclude` ([Wildcards and filters](docs/filters.md#wildcards-and-filters)).
- Wildcards in a local source (the shell expands those) or in a destination.
- Streams from stdin with an `--expected-size` over 5 TiB. (An archive of a source over that is split, with
  [`--tar-split`](docs/large-archives.md).)
- Going on by itself with a `--tar-split` set that stopped part way: [the guide](docs/large-archives.md#if-a-run-stops)
  has how to do it by hand.
- `--accelerate` with a custom endpoint, for downloads, or for S3 to S3 copies with the same credentials (they run server-side).

Please raise an issue for anything you'd like added.

## Tested with

CI runs the tests on Linux, macOS and Windows. s3kor has been used against AWS S3, AWS Snowball, S3 through a VPC
endpoint (see Custom Endpoints) and Backblaze B2 ([what was tested](docs/moving-between-providers.md)). If you run it against
another S3-compatible store, an issue saying whether it worked helps others.

s3kor is untested in AWS GovCloud (US) and the AWS China Regions: they need accounts of their own, which the maintainer
doesn't have. It should work there, since the AWS SDK picks the endpoints from the Region, but:

- Set the Region (`--region`, the profile or `AWS_REGION`), such as `us-gov-west-1` or `cn-north-1`. That goes
  for every command, `ls` with no argument included.
- In IAM policies, such as the examples in [IAM permissions](docs/permissions.md#iam-permissions), write `arn:aws-us-gov:s3:::` or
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
give it [only the permissions it needs](docs/permissions.md#iam-permissions).

## Contributing

Bug reports and feature requests are welcome (pull requests are limited to collaborators for now): see
[CONTRIBUTING.md](CONTRIBUTING.md). Report
security problems privately, as [SECURITY.md](SECURITY.md) describes.

## AI assistance

AI tools have helped write this repo, its code and tests included. Every change is reviewed and tested before it's
merged.

## Sponsoring

If it's useful to you, you can [sponsor me on GitHub](https://github.com/sponsors/sethkor). Thank you.
