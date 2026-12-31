# Commands

A page for each: [cp](cp.md), [mv](mv.md), [rm](rm.md), [undelete](undelete.md), [ls](ls.md), [mb and rb](mb-rb.md), [du](du.md),
[cat](cat.md), [head](head.md), [presign](presign.md), [restore](restore.md), [sync](sync.md) and [compare](compare.md).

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

Use `--help` or `-h` on the command line to help you along the way; after a command it lists that command's flags too (`s3kor cp -h`). The block on each command's page shows only its own flags, not the global ones below; the groups `cp`, `mv` and `sync` share are under [Flag groups for cp, mv and sync](../transfer-flags.md).

```
usage: s3kor [<flags>] <command> [<args> ...]

s3 tools using golang concurrency. Its docs/ pages: https://github.com/sethkor/s3kor/tree/master/docs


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
