# Archiving very large sources (--tar-split)

One S3 object can't hold every bucket, and an archive in S3 is one object: s3kor writes at most 5 TiB to one. For a
source bigger than that, `--tar-split` writes a numbered set of archives instead.

```
s3kor cp -r s3://src-bucket/ --tar s3://dest-bucket/src.tar --tar-split 1TiB --tar-manifest s3://dest-bucket/src.jsonl
```

This page is about choosing the size, how much memory it takes, how long it runs, and getting the data back. The flags
that `--tar` to S3 takes are in the README's
[Archiving to S3](../README.md#archiving-to-s3---tar-s3bucketkey), and all of them work with `--tar-split`.

**In short:** use `--tar-split 1TiB` on a machine with 2 GiB of memory to spare, in the source bucket's Region, and read
on only if that doesn't suit.

## What it writes

| Object | What it is |
|---|---|
| `src-00001.tar`, `src-00002.tar`, ... | The archives. Each is a whole tar file with its own manifest as its last entry, and can be read without the others |
| `src-00001.jsonl`, `src-00002.jsonl`, ... | With `--tar-manifest`, a copy of each archive's manifest |
| `src-index.json` | The index: every archive of the set, written last |

- **The index says whether the set is complete.** `"complete": true` is written only once every archive is uploaded. No
  index, or `"complete": false` (a run over an earlier set that hasn't finished), means it isn't.
- **An object is never cut across two archives.** One that is over the split size gets an archive to itself, larger than
  the rest, of up to 5 TiB. An object over 5 TiB can't be archived: leave it out with `--exclude`, and copy it by itself
  (even one that `--skip-archived` would skip).
- **Each archive is one range of keys.** The source is archived in key order, so the index can say which archive a key
  is in, and an unchanged source is split in the same places each time. (Within an archive, entries are in the order
  their downloads finished.) This isn't so for a **directory bucket** (S3 Express One Zone, a name ending in `--x-s3`),
  which doesn't list in key order: its archives' ranges overlap, and another run may split it differently.
- An archive can be a little smaller than the split size: s3kor allows for metadata that a listing doesn't show.
- A source that was smaller than the split size when s3kor sized it, and has grown a lot by the time it is archived, goes
  into more and smaller archives, in the memory s3kor said it would use. (A new object too large for those still gets an
  archive to itself, which can take more.)

## Choosing the size

**The size needs its unit:** `500GiB` or `1TiB`. A bare number is refused. `GiB`, `GB` and `G` mean the same (1024³ bytes),
as in the rest of s3kor. It can be from `1GiB` to `5TiB`, a whole number.

There is no default, because the right size depends on four things. Work out each, and take the smallest:

| Limit | The most to use |
|---|---|
| **Memory** of the machine that runs s3kor | [The table below](#memory) |
| **Disk** where you'd extract an archive one day | The free space there, if you extract one archive at a time |
| **How much you'd fetch to get one object back** | An archived set in `GLACIER` or `DEEP_ARCHIVE` is restored an archive at a time, and you pay for all of it |
| **How much work you can lose** if a run stops | [What one archive takes to upload](#how-long-it-takes): a stopped run can go on from the last whole archive |

Then check that it doesn't make too many: a set can have 99,999 archives at most, and a few dozen are easier to look
after than thousands.

### Working it out

First get the source's size and number of objects:

```
s3kor du s3://src-bucket/
```

Then:

```
total    = size + 6 KiB x objects
archives = total / split size, rounded up
```

The 6 KiB is what s3kor allows per object for tar headers, padding, the manifest and metadata; what is really used is
nearer 2 KiB. It matters only for small objects. A source with objects near or over the split size makes more
archives than this, since each takes one of its own.

| Source | Split size | Archives, about |
|---|---|---|
| 12 TiB in 3 million objects | `1TiB` | 13 |
| 48 TiB in 10 million objects | `1TiB` | 49 |
| 48 TiB in 10 million objects | `500GiB` | 99 |
| 20 TiB in 2 billion objects (about 10 KiB each) | `1TiB` | 32 |
| 800 TiB in 50 million objects | `5TiB` | 161 |

s3kor works it out from the listing too, and says so before it uploads anything:

```
s3kor: splitting up to 48.1 TiB into about 49 archives of up to 1.0 TiB each, using up to about 817.3 MiB of memory
```

**If that isn't what you meant, press Ctrl-C:** nothing has been uploaded at that point.

## Memory

Memory depends on the split size, **not** on how big the source is or how many objects it has: 5 TiB and 500 TiB take the
same at the same split size.

| `--tar-split` | Part size | Memory, up to about | A comfortable machine |
|---|---|---|---|
| `40GiB` or less | 5 MiB | 470 MiB | 1 GiB |
| `100GiB` | 11 MiB | 470 MiB | 1 GiB |
| `500GiB` | 56 MiB | 580 MiB | 2 GiB |
| `1TiB` | 115 MiB | 820 MiB | 2 GiB |
| `2TiB` | 231 MiB | 1.3 GiB | 4 GiB |
| `5TiB` | 577 MiB | 2.6 GiB | 8 GiB |

Where it goes:

```
part size = split size x 1.1 / 10,000              (at least 5 MiB)
memory    = 356 MiB + 4 x part size                (parts of 50 MiB or more)
memory    = 356 MiB + 100 MiB + 2 x part size      (smaller parts, about)
```

- S3 takes at most 10,000 parts per object, so larger archives need larger parts; the tenth is spare. A part is held in
  memory until S3 has it, so that it can be sent again.
- The 356 MiB is the download side: up to 256 MiB of small objects waiting for their turn, and 100 MiB read ahead of a
  large one.
- **An object over the split size counts as the split size** in these sums, since its archive needs parts to match. The
  line s3kor prints allows for the largest one.
- These are the buffers s3kor holds. The Go runtime needs some more on top, which is why the last column is larger. In a
  container with a hard limit, set `GOMEMLIMIT` to about 90% of it.
- Lowering `--concurrent` doesn't lower memory much: with parts of 50 MiB or more only two are ever in flight.

Disk: the manifest of the archive being written is kept in a temporary file, about 250 bytes per object **in one archive**
(250 MB for a million objects), in `--tar-manifest`'s folder if that is a file, else in `TMPDIR`. Point `TMPDIR` at a real
disk if it is in memory (tmpfs).

## How long it takes

At best, for the link's whole speed:

| Link | One 1 TiB archive | 10 TiB | 50 TiB |
|---|---|---|---|
| 1 Gbps | 2.4 hours | 1 day | 5 days |
| 5 Gbps | 30 minutes | 5 hours | 1 day |
| 10 Gbps | 15 minutes | 2.5 hours | 12 hours |

```
hours = TiB x 2.44 / Gbps
```

Archives are written one at a time, and a tar file is written in one stream, so expect less than the line rate on a fast
link. Small objects are slower still: each is a request of its own.

- **Run it in the source bucket's Region,** on EC2 for example: the data passes through the machine that runs s3kor, so
  anywhere else you pay for the transfer out of AWS as well as waiting for it.
- **Credentials have to last.** A run of hours outlives a session's token: see
  [Long runs and expiring credentials](../README.md#long-runs-and-expiring-credentials).
- **Run several at once** to go faster, each with a range of the keys and a name of its own, on one machine or several.
  Each makes its own set, with its own index:

  ```
  s3kor cp -r s3://src-bucket/ --stop-at 'm'     --tar s3://dest-bucket/src-a.tar --tar-split 1TiB
  s3kor cp -r s3://src-bucket/ --start-after 'm' --tar s3://dest-bucket/src-b.tar --tar-split 1TiB
  ```

  Memory is per run, so two on one machine need twice as much.

## If a run stops

The archives already uploaded stay, whole and usable. The one being written is aborted, and no complete index is written.
s3kor says which are there, and exits `1`. There are two ways on:

- **Run the same command again.** It starts from the first archive and overwrites them.
- **Go on from the last whole archive.** The error gives the key to start after. Use another name, so that the two sets
  don't mix:

  ```
  s3kor cp -r s3://src-bucket/ --start-after 'logs/2026/08/31/host-7.gz' \
    --tar s3://dest-bucket/src-rest.tar --tar-split 1TiB
  ```

  The second set gets an index. The first has none, so keep a note of which of its archives count. Objects added since
  with a key before that one aren't in either set.

**From a directory bucket, only the first way works.** It doesn't list in key order, so `--start-after` would leave out
objects that aren't archived yet, and nothing would say so. s3kor doesn't give a key for one, nor for any other store
whose listing it has seen go out of order: if the error has no `--start-after`, start again.

s3kor doesn't skip finished archives by itself: the source may have changed since, and it would have to prove that it
hadn't.

**Running again over an earlier set** overwrites it. An index there is marked `"complete": false` just before the
first archive is replaced, so it never vouches for a mix of two runs; a run that stops before then leaves the earlier
set as it was. If the new set is shorter, the old one's last archives (and manifests) are left
behind: s3kor warns, naming the first and counting the rest, and doesn't delete them. The index lists only the archives that belong. With `--no-clobber`, a complete set
is kept (exit `0`), and part of one is an error (exit `1`).

Add a lifecycle rule that aborts incomplete multipart uploads to the destination bucket: if s3kor is killed outright, it
can't clean up the archive it was writing, and S3 bills for the parts.

## Getting the data back

These need [jq](https://jqlang.org). Check that the set is complete:

```
s3kor cat s3://dest-bucket/src-index.json | jq '{complete, archives: (.archives | length), objects, bytes}'
```

Extract everything, an archive at a time, without storing the archives themselves:

```
(
  set -o pipefail
  s3kor cat s3://dest-bucket/src-index.json | jq -r '.archives[].name' | while read -r name; do
    s3kor cat "s3://dest-bucket/$name" < /dev/null | tar -xf - -C /restore || { echo "stopped at $name" >&2; exit 1; }
  done && echo "all extracted"
)
```

It has all worked only if it ends with `all extracted`. Each archive's own `s3kor-manifest.jsonl` lands at the top of
the folder, over the one before: delete the last. (That is bash or zsh. The outer brackets keep `exit` and `pipefail`
out of your own shell.)

Find the archive that a key is in, then extract that object alone:

```
s3kor cat s3://dest-bucket/src-index.json |
  jq -r --arg key 'logs/2026/08/31/host-7.gz' '.archives[] | select(.first_key <= $key and .last_key >= $key) | .name'
s3kor cat s3://dest-bucket/src-00031.tar | tar -xf - 'logs/2026/08/31/host-7.gz'
```

That names the archive the key would be in (from a directory bucket, perhaps several); its manifest says whether the key
really is. For a set in `GLACIER` or
`DEEP_ARCHIVE`, [restore](../README.md#restore-archived-objects---restore) that archive first. The index and the
`--tar-manifest` manifests are always in `STANDARD` (in a directory bucket, its own class), so you can look without restoring anything.

## The index

```json
{
  "version": 1,
  "complete": true,
  "source": "s3://src-bucket/",
  "split_size": 1099511627776,
  "objects": 10000000,
  "bytes": 52776558133248,
  "archives": [
    {
      "name": "src-00001.tar",
      "size": 1099001110528,
      "etag": "\"0f343b0931126a20f133d67c2b018a3b-9087\"",
      "objects": 208333,
      "bytes": 1098574970880,
      "first_key": "data/000001.bin",
      "last_key": "data/208333.bin",
      "manifest": "src-00001.jsonl"
    }
  ]
}
```

`size` is the archive's; `bytes` is the total of its objects. `name` and `manifest` have no bucket or folder, so a set
that is moved as a whole still matches its index. `first_key` and `last_key` are of the objects listed for the archive,
including any that `--skip-archived` left out. `manifest` is there only with `--tar-manifest`.

## Permissions

Besides what `--tar` to S3 needs, the destination needs `s3:GetObject` and `s3:ListBucket`, to look for an earlier run's
index and archives. Without `s3:ListBucket` the set is still written, with a note that s3kor couldn't look for archives
left behind; with `--no-clobber` it is needed.
