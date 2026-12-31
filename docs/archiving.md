# Archiving to a tar stream (--tar)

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
  archive is whole ([Downloaded files](transfer-flags.md#downloaded-files)), so then, or if the listing fails, or the run is interrupted,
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

## Archiving to S3 (--tar s3://bucket/key)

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
about 820 MiB of memory whatever the source's size. **[Archiving very large sources](large-archives.md) is the guide:**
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
