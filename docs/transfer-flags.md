# Flag groups for cp, mv and sync
Flags that `cp`, `mv` and `sync` share come in groups, each added to a command as one.

## Transfer sizes (--part-size, --multipart-threshold)
`cp`, `mv` and `sync`.

```
      --part-size=SIZE          Size of the parts that uploads and downloads go in: 5MiB (the default) to 5GiB, e.g. 64MiB. Larger parts run fewer large uploads at once, to keep their memory the same.
      --multipart-threshold=SIZE
                                Files and objects over this size go in parts (default 5MiB, at most 5GiB), e.g. 64MiB.
```

Uploads and downloads go in parts of 5 MiB by default, for objects over 5 MiB, 5 parts at once per object. An object
uploaded from or downloaded to disk has up to 20 while few are being copied, and one in a `--dest-profile` copy up to 20
too ([Concurrency](concurrency.md)).
`cp`, `mv` and `sync` take `--part-size` (5 MiB to 5 GiB) and `--multipart-threshold` (up to 5 GiB) to change both, for
uploads, downloads and `--dest-profile` copies: sizes are bytes, or a whole number with `KB`, `MB`, `GB` or `TB` (or
`KiB` and so on; all powers of 1,024, as in the aws CLI's `multipart_chunksize`), e.g. `--part-size 64MiB`. Larger parts
mean fewer requests, and faster single large files where only 5 parts go at once, but more memory per transfer, so s3kor keeps the memory caps of [Concurrency](concurrency.md)
the same in bytes: with 64 MiB parts, 2 large uploads run at once instead of 28, and large downloads share 125 parts
instead of 200 (a download part's buffer stops at 8 MiB). A `--dest-profile` copy has up to 7 parts of 64 MiB in flight
instead of 100 of 5 MiB. One upload always runs, so 5 GiB parts hold about 35 GiB.
An upload that would need more than S3's 10,000 parts uses larger ones. A stream from stdin, whose size isn't known,
goes in 64 MiB parts unless `--part-size` or `--expected-size` says otherwise ([Streaming stdin and stdout](commands/cp.md#streaming-stdin-and-stdout--)). A file under the threshold is read into memory
whole, so a high threshold uses more memory too. Server-side S3 to S3 copies (no `--dest-profile`) and `--tar` keep
their own part sizes. At the default part size, downloads from S3 also share a cap of 200 parts in flight (5 per `-c`, so fewer below `-c 40`), and uploads share caps too; see [Concurrency](concurrency.md).

## Limiting bandwidth (--max-bandwidth)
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

## Object properties (--content-type, --metadata, --tags and more)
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

## Downloaded files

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

## Not overwriting (--no-clobber, --if-size-differ, --if-source-newer)
`cp` and `mv` (where an object kept is a failure, its source kept: [Move](commands/mv.md)).

```
      --[no-]no-clobber         Never overwrite: a destination that exists is kept (an atomic conditional write to S3).
      --[no-]if-size-differ     Overwrite a destination that exists only if its size differs from the source's.
      --[no-]if-source-newer    Overwrite a destination that exists only if the source was modified after it.
```

By default `cp` overwrites a destination that exists. A local file is replaced only once its download is whole
([Downloaded files](#downloaded-files)). These flags keep the destination instead, so a big copy can be run again safely
without `sync`; the summary counts what they kept as "not overwritten". They work for uploads, downloads and S3 to S3
copies, with or without `--dest-profile`. `--tar` to a file or stdout refuses them; to S3 it takes `--no-clobber` only
([Archiving to S3](archiving.md#archiving-to-s3---tar-s3bucketkey)).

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
