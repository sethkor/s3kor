# s3kor

[![CI](https://github.com/sethkor/s3kor/actions/workflows/ci.yml/badge.svg)](https://github.com/sethkor/s3kor/actions/workflows/ci.yml)
[![CodeQL](https://github.com/sethkor/s3kor/actions/workflows/codeql.yml/badge.svg)](https://github.com/sethkor/s3kor/actions/workflows/codeql.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/sethkor/s3kor/badge)](https://scorecard.dev/viewer/?uri=github.com/sethkor/s3kor)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/18184/badge)](https://www.bestpractices.dev/projects/18184)
[![Go Reference](https://pkg.go.dev/badge/github.com/sethkor/s3kor.svg)](https://pkg.go.dev/github.com/sethkor/s3kor)
[![Release](https://img.shields.io/github/v/release/sethkor/s3kor)](https://github.com/sethkor/s3kor/releases/latest)
[![License: GPL-3.0](https://img.shields.io/badge/license-GPL--3.0-blue)](LICENSE)
Fast AWS S3 command line tools built in [Go](https://golang.org/) using multiparts and multiple threads for fast parallel actions like copy, list and remove to AWS S3.  Also supported is copying or syncing to a destination bucket with a seperate set of credentials which is not a feature of the aws cli.  It's intended as a drop in replacement for the [aws cli s3](https://docs.aws.amazon.com/cli/latest/reference/s3/cp.html) set of commands so all flags, values and args should be the same with the exception of a few new ones.

## Requirements

- AWS credentials s3kor can find the usual way: the `aws` CLI's `credentials` and `config` files (`--profile`),
  environment variables, or an instance or task role.
- To build it yourself, Go 1.26 or later.

A read-only first check, once installed: `s3kor ls s3://<a bucket you can read>/` lists it without changing anything.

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

For other platforms take a look at the releases in Github.  I build binaries for:

|OS            | Architecture                           |
|:------------ |:-------------------------------------- |
|Mac (Darwin)  | amd64 (aka x86_64)                     |
|Linux         | amd64, arm64, 386 (32 bit) |
|Windows       | amd64, arm (v6, v7)     |

Let me know if you would like a particular os/arch binary regularly built.

### Verifying a download

Each release from the one after v0.0.37 on has `checksums.txt` (SHA-256 of every archive) and a signed build provenance attestation, made by the
release workflow on `master`. To check an archive, with the [GitHub CLI](https://cli.github.com/):

```
sha256sum --ignore-missing -c checksums.txt        # macOS: shasum -a 256 --ignore-missing -c checksums.txt
gh attestation verify s3kor_1.2.3_Linux_amd64.tar.gz --repo sethkor/s3kor \
  --signer-workflow sethkor/s3kor/.github/workflows/release.yml --source-ref refs/heads/master
```

The same attestation is attached to the release as `s3kor.sigstore.json`, for checking offline with
`gh attestation verify --bundle s3kor.sigstore.json …`.

Or build it yourself (Go 1.26 or later):
```
go install github.com/sethkor/s3kor@latest
```


The cli emulates the [aws cli s3](https://aws.amazon.com/cli/) commands as close as possible so as to be a drop in replacement.  Supported s3 operations:

- [X] Copy - cp
- [X] Remove - rm
- [X] List - ls
- [X] Syncronize - sync

Use `--help` on the command line to help you along the way.

```
usage: s3kor [<flags>] <command> [<args> ...]

s3 tools using golang concurency

Flags:
  --help                                    Show context-sensitive help (also try --help-long and --help-man).
  --custom-endpoint-url=CUSTOM-ENDPOINT-URL AWS S3 Custom Endpoint URL
  --profile=PROFILE                         AWS credentials/config file profile to use
  --region=REGION                           AWS region
  --verbose                                 Verbose Logging
  --version                                 Show application version.

Commands:
  help [<command>...]
    Show help.

  rm [<flags>] <S3Uri>
    remove

  ls [<flags>] <S3Uri>
    list

  cp [<flags>] <source> <destination>
    copy

  sync [<flags>] <source> <destination>
    sync

```

`--profile` will always look in the usual place for your aws `credentials` or `config` file.

### Errors and exit codes

Errors go to stderr. The exit code is:

- `0`: success.
- `1`: the command ran, but some or all objects failed (each failure is listed, then how many there were). A source
  file that can't be opened or read counts as a failed object.
- `2`: a usage or setup error, found before any object was touched: bad arguments, an AWS profile that can't be
  loaded, a local path that doesn't exist, or a bucket that can't be found while detecting its region. A failure
  found later, such as a bucket listing refused or not found with `--region` given, exits `1`.

A bucket listing that fails part way still copies what was listed before the failure, then exits `1`. `sync` to a
bucket transfers nothing if the destination bucket can't be listed, since there is nothing to compare against. `sync`
from a bucket also counts errors walking the local destination folder as failures.

### Automatic region detection for your buckets
All commands can take the `--detect-region` flag to automatically detect the right region for your bucket operation, rather than you passing the specific region with `--region`.

### Custom Endpoints

All commands can take the `--custom-endpoint-url=CUSTOM-ENDPOINT-URL` to use a custom endpoint. This has been tested with an AWS SnowBall ( https://aws.amazon.com/snowball/ ) and also AWS VPC S3 Endpoint ( https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html ).

Example with a Snowball:

`s3kor --custom-endpoint-url=http://10.20.30.40:8080 --profile=snowball ls s3://name-of-the-snowball-bucket/`



## Copy - cp
This is WIP, some further features to come.  Features available:

- [X] Copy to S3
- [X] Copy from S3
- [X] Copy S3 to S3
- [X] Copy S3 to S3 in another account with seperate credentials

Please raise an issue if theres a specific feature you. would like considered or prioritised.

```
  -q, --quiet                   Does not display the operations performed from the specified command.
  -r, --recursive               Recursively copy
  -c, --concurrent=30           Maximum number of concurrent uploads to S3.
      --sse=AES256              Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms.
      --sse-kms-key-id=SSE-KMS-KEY-ID
                                The AWS KMS key ID that should be used to server-side encrypt the object in S3.
      --acl=private             Object ACL
      --storage-class=STANDARD  Storage Class
      --dest-profile=DEST-PROFILE
                                Destination bucket AWS credentials/config file profile to use if different from --profile
      --accelerate              Use S3 Acceleration

Args:
  <source>       file or s3 location
  <destination>  file or s3 location
```

The maximum concurrent uploads (`--concurrent` or `-c`) is dependent not only on your upload bandwidth but also the maximum open file limits per process on your system and the performance of the soucre drive.

You can check your file limits in linux, macos and other flavour of OS with `ulimit -n`.  Changing this limit in the os is possible and not always dangerous.  Instructions on how to change it vary between OS so they are not described here.  `s3kor` impacts these limits both in walking the file system and uploading the file so there is not a 1 to 1 correlation between the max limit ond the value you pass to `--concurrent`.  Try to pass `s3kor` a max value that is about 20% less than the systems max limit value.

If you hit the limit, each file that couldn't be opened is reported as a failure, the exit code is 1, and s3kor suggests
lowering `--concurrent` or raising `ulimit -n` (on Linux and macOS; Windows reports the limit with another error).

For optimal throughput consider using a S3 VPC Gateway endpoint if you are executing s3kor from within an AWS VPC.

And remember the performance of the source storage device is important, you don't want to choke it reading lots of data at once.  Use an optimized iops device or SAN.

Meta data is copied when copying from S3 to S3.

As well as the usualy S3 storage classes, you can specify some additional classes:
* `S3KOR_OPT_IA`: optimize to `STANDARD_IA` for files greater than 128K
* `S3KOR_OPT_GLACIER`: optimize to `GLACIER` for files greater than 12K
* `S3KOR_OPT_DEEPARCHIVE`: optimise to `GLACIER_DEEPARCHIVE` for files greater than 4K

These additional storage classes instruct s3kor to optimise the storage class based on the source object/file size.  Doing
this when copying the object/file removes the need for a lifecycle transition event to do the transition for you which can become
very expensive when you have a bucket with a lot of objects.

### Supports different AWS account credentials for source and destination buckets

If you ever need to copy objects to an account which you don't own and need a seperate set of AWS credentials to access it, s3kor is perfect for the job.  For S3 to S3 with different AWS credentials, objects must be downloaded from the source first and then uploaded.  To cater for large objects and to limit memory usage this is done utilizing multi parts of 5MB in size and will attempt to limit in memory storage.  This relies on GO garbage collector to tidy things up promptly which doesn't always happen.  Some further optimizations are WIP but expect this operation to consume a bit of memory.

### Multiparts
Multipart chunks size for Upload or Download is set to 5MB.  Any objects greater than 5MB in size shall be sent in multiparts. `s3kor` will send up to 5 parts concurrently per object.

### Progress Bar Behaviour
The progress bar is not aware of multipart operations for now.  It will only update once a large object operation is complete.

### S3 to S3 Large objects over 5GB
Large objects S3 to S3 are supported.  Since this happens in the AWS backend, the part size for these operations is set to 5GB for maximum performance.  `s3kor` will copy up to 5 parts concurrently per object.

### ACL
Sets the ACL for the object when the command is performed. If you use this parameter you must have the "s3:PutObjectAcl" permission included in the list of actions for your IAM policy.  Only accepts values of `private`, `public-read`, `public-read-write`, `authenticated-read`, `aws-exec-read`, `bucket-owner-read`, `bucket-owner-full-control` and `log-delivery-write`

Defaults to `private`

### Storage Class
The type of storage to use for the object. Valid choices are: `STANDARD`, `REDUCED_REDUNDANCY`, `STANDARD_IA`, `ONEZONE_IA`, `INTELLIGENT_TIERING`, `GLACIER`, `DEEP_ARCHIVE`.

Defaults to `STANDARD`

## Remove - rm
```
  -q, --quiet            Does not display the operations performed from the specified command.
  -r, --recursive        Recurisvley delete
      --all-versions     Delete all versions
      --multi-part       Abort all inprogress multipart uploads
```

It is possible to remove all versions of an object recursivley in a single command which is not possible with the AWS cli.

Remember when using `--all-versions` to delete all versions of an object at once, the eventual consistency model of S3 applies.

When deleting a large number of objects, the final outcome may not be reflected by `ls` immediately due to eventual consistency.

## List - ls
Nothing special here.  Just remember S3 has prefixes, not directory paths.

You can list all versions if you like, the version id is outputted first:

```
      --all-versions     List all versions
```

## Sync
Features available:

- [X] Sync to S3
- [X] Sync from S3
- [X] Sync S3 to S3
- [X] Copy S3 to S3 in another account with seperate credentials

Sync only compares mod timestamps and sizes as the only true way to get a MD5 or some other checksum of an S3 object is to download it comletley first.  An objects ETag is not the MD5 of the object.

```
  -q, --quiet                   Does not display the operations performed from the specified command.
  -c, --concurrent=20           Maximum number of concurrent uploads to S3.
      --sse=AES256              Specifies server-side encryption of the object in S3. Valid values are AES256 and aws:kms.
      --sse-kms-key-id=SSE-KMS-KEY-ID
                                The AWS KMS key ID that should be used to server-side encrypt the object in S3.
      --acl=private             Object ACL
      --storage-class=STANDARD  Storage Class
      --dest-profile=DEST-PROFILE
                                Destination bucket AWS credentials/config file profile to use if different from --profile
      --accelerate              Use S3 Acceleration

Args:
  <source>       file or s3 location
  <destination>  file or s3 location
```

## Tested with

CI runs the tests on Linux, macOS and Windows. s3kor has been used against AWS S3, AWS Snowball and S3 through a VPC
endpoint (see Custom Endpoints). If you run it against another S3-compatible store, an issue saying whether it worked
helps others.

## Contributing

Bug reports and feature requests are welcome (pull requests are limited to collaborators for now): see
[CONTRIBUTING.md](CONTRIBUTING.md). Report
security problems privately, as [SECURITY.md](SECURITY.md) describes.

## AI assistance

AI tools have helped write this repo, its code and tests included. Every change is reviewed and tested before it's
merged.

## Sponsoring

If it's useful to you, you can [sponsor me on GitHub](https://github.com/sponsors/sethkor). Thank you.
