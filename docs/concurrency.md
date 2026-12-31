# Concurrency

`-c` (`--concurrent`) sets how much a command does at once. The defaults suit most runs.

| Command | Default | What `-c` limits |
|---|---:|---|
| `cp`, `mv`, `sync` | 256 | Objects or files copied at once, and the delete requests of `sync --delete` to S3 |
| `rm`, `undelete`, `rb --force` | 30 | Delete requests at once, each of up to 1,000 objects. They start at 3 and adapt to S3 ([Deletes](#deletes)) |
| `restore` | 30 | Objects worked on at once |
| `ls` | 30 | Key ranges of a large prefix listed at once, beside the first (never more than 16). Where `ls` lists one page at a time, the pages buffered |
| `compare` | 30 | Objects worked on at once (`--checksum` compares at most 16) |
| `cat` | 20 | Ranges of the object fetched at once, at most 100 MiB of them: 20 at the default part size |

A large prefix is listed in parallel too ([Listing in parallel](#listing-in-parallel)).

**Many small objects:** raise `-c`. Each object is mostly a round trip, so a copy keeps getting faster well past 100: 1,973
objects (37 MB) downloaded in 8.0 s at `-c 100`, 4.8 s at 256 and 4.1 s at 400.

**Larger objects:** `-c` makes little difference once the link is full: 264 objects of about 420 KB took between 5.0 and
6.1 s at every setting tried from 100 to 400. ([How these were measured](performance.md#downloading-a-bucket).)

**Memory** stops growing with `-c`: the limits below hold whatever it is. They are at the default part size;
[Transfer sizes](transfer-flags.md#transfer-sizes---part-size---multipart-threshold) says what `--part-size` changes.

## Downloads

| Object | How it downloads | Limit |
|---|---|---|
| Up to 5 MiB | One request | `-c` at once |
| Over 5 MiB | 5 MiB parts, 5 at once | 5 parts per `-c`, and never more than 200 in all: about 1 GB of buffers at most (about 300 to 500 MB estimated) |

So from `-c 40` up, a higher `-c` helps small objects only: 200 parts are 40 objects over 20 MiB, or up to 100 of 6 to 10 MiB.

A large object waiting for parts takes none of the `-c` places, so small objects later in the listing go ahead of it (until
1,000 large ones are waiting), and objects can finish in a different order from the listing.

## Uploads

| File | How it uploads | Limit |
|---|---|---|
| Up to 5 MiB | One request, read into memory whole first | 512 MiB in all: at the default `-c`, every file of up to 2 MiB at once, but only about 100 close to 5 MiB |
| Over 5 MiB | 5 MiB parts, 5 at once, in 7 part buffers (about 35 MiB) | 28 files at once, fewer if `-c` is lower: 196 buffers, under 1 GB |

Uploads therefore hold about 1.5 GB at most. A file waiting for room takes none of the `-c` places, and a large one doesn't
hold up smaller ones. A file that has grown since the folder was walked waits for room for its new size.

## One large object, or a few

A large upload or download that starts while less than half of the room above (at the default `-c`, 200 parts or 28 files) is taken gets up to 20 parts at once, not 5, for as
long as it runs (an upload then has up to 22 part buffers). The other half is left for objects that start later, and the
limits above stay as they are. Beside the bucket in AWS, a 4 GiB object downloaded in 3.6 s with 20 parts and 9.6 s with 5,
and uploaded in 3.8 s and 11.3 s; 40 parts were no faster than 20. On a slower link that 5 parts fill, it changes nothing.

It stays at 5:

- with `--max-bandwidth`;
- at `-c 1` or 2 (or 3, for uploads);
- for uploads of fewer than 10 parts, or with a `--part-size` over about 35 MiB.

## S3 to S3

**With the same credentials for both buckets,** S3 makes the copy and no data passes through your machine. `cp` and `sync`
allow 1,000 times `-c` of these at once, up to 30,000 and 80% of the open file limit. S3 takes about 3,500 copies a second
for each prefix, so more would only add retries.

**With `--dest-profile`,** each object is downloaded and uploaded again:

| Object | How it is copied | Limit |
|---|---|---|
| Up to `--multipart-threshold` (5 MiB) | Whole, in memory twice while it uploads (briefly about three times) | 512 MiB, counting each twice: at the default `-c`, every object of up to 1 MiB at once, but only about 50 close to 5 MiB |
| Larger | Parts, up to 20 at once for one object (5 per `-c` below `-c 4`, and 5 with `--max-bandwidth`) | 500 MiB: 100 parts of 5 MiB, fewer of larger ones, but always room for 5 |

The memory for parts is kept until the copy ends, so many large objects followed by many small ones can hold both, about
1 GB. An object waiting for room keeps its `-c` place. Beside the buckets in AWS, a 4 GiB object took 6.2 s with 20 parts
at once and 24 s with 5, at a peak of 216 MiB of memory against 90; 40 parts were no faster.

## Open files and connections

Each object in flight holds at least one open file: its connection, and for a copy to or from disk the local file too.
Walking a local folder holds more. Past the system's limit, opening files and connections fails ("too many open files").

- `ulimit -n` shows your shell's limit. s3kor's can be higher: it is raised to the hard limit when s3kor starts (on macOS,
  to `kern.maxfilesperproc`).
- `cp`, `mv` and `sync` lower a `-c` over 80% of the limit to that, and say so. For other commands, keep it at least 20%
  below the limit yourself.
- s3kor opens at most 2,048 connections at once to one host for the source, and as many for the destination; requests above
  that wait. A parallel listing has a few more. On macOS it is a quarter of the threads that the system allows a process
  (`sysctl kern.num_taskthreads`), up to the same 2,048, as checking a new connection's certificate there holds a thread:
  1,024 where that limit is 4,096, and 512 where it is 2,048.
- An idle connection is kept for the next request, and closed after 90 seconds (10 for a parallel listing's own).

## Deletes

`rm -r`, `undelete`, `rb --force` and `sync --delete` to S3 send up to 1,000 objects a request. S3 allows about 3,500 writes
a second for each partitioned prefix, and seems to count each object as one, so a few requests at once are enough to be
throttled.

So s3kor starts with 3 at once (fewer if `-c` is lower), allows one more each time as many have succeeded as it allows at
once, up to `-c`, and halves the number when S3 throttles one. A bucket that S3 has split into more partitions gets more
that way. A throttled request waits up to 5 seconds and is tried again, up to 119 times (about 5 minutes on average), then
fails. `--debug` logs each retry ([Logging](output.md#logging)).

`mv` deletes each source on its own, after its copy, so how many run at once follows its copies. A throttled one waits and
is tried again in the same way.

## Listing in parallel

S3 gives keys 1,000 at a time, each page after the one before. For many prefixes of more than that, s3kor lists several parts
at once, up to 16 beside the first (fewer if `-c` is lower). However it splits the prefix:

- Every key comes exactly once.
- A bad split never holds it up: one listing carries on page by page, and the others only save it work.
- Keys that come back out of byte order, as S3 never gives them, can fail the command, rather than risk one missed or
  taken twice. `--no-parallel-listing` ([below](#listing-one-page-at-a-time)) is for a store that lists that way.
- It runs no more than about `-c` pages ahead of the copies or deletes using it (and one page for each part being listed),
  so a bucket of millions of keys isn't held in memory.
- Objects arrive in no particular order, except for `ls`.

`--debug` says when s3kor stops splitting a listing because a request failed.

### By folder

`cp`, `mv`, `rm`, `rb --force`, `sync`, `compare`, `restore` and `du` look at the first page of keys. If they fall in 1 to 4
folders one level down, and more keys follow, s3kor asks for that level's folders (with `/` as the delimiter) and lists
them side by side, each in full. If they fall in more folders than that, it carries on one page at a time, since a
request per small folder would cost more than it saves.

- A few huge folders are shared out too, each by key range (next).
- If everything is under one folder, s3kor goes down into it, up to 4 levels, to find folders to share out.
- Once at least 32 folders have been listed and 3 in 4 of them were small (under 100 keys), it lists no more this way.
- If the request with a delimiter fails (an IAM policy with an `s3:delimiter` condition, say), or a folder's own listing is
  refused before it gives a key (a policy that allows only the exact prefix), it goes on one page at a time. A folder's
  listing that fails in any other way fails the command.
- `sync` and `compare` differ there: they list a folder that is refused from the prefix they were given, but fail if the
  request with a delimiter does. Give `--no-parallel-listing`, which sends none.

### By key range

Thousands of keys in one level, with no folders, are cut into ranges listed side by side, and so are those in the one folder
that holds everything. It starts after two full pages, so a smaller listing makes no extra request. s3kor guesses where to
cut from the keys it has seen, which suits names that count up, dates, hashes and UUIDs. A poor guess costs speed only.

- **It makes more requests than one page at a time:** the last page of each range, and guesses that find little. Of those it
  makes at most 8, one more for every 4 pages of keys, and (but for `sync` and `compare`) 8 more once it has split at a
  folder that proved big. Then it stops guessing, though each range still being listed may make one more. Where keys are
  written or deleted meanwhile (`rm`, `mv`), checking where two ranges meet can take one or two small ones more.
- Only the first page of keys decides, so flat keys that come after a folder, or beside many small ones, aren't split.
  Folders that come after a page of flat keys are: the ranges are cut where those folders begin, which takes up to 3
  requests with a delimiter (on each side, for `sync` and `compare`).
- If a range's first request fails, or the store ignores `start-after`, no more ranges are begun and the listing goes on
  (but `sync` and `compare` fail if the request does). A range that fails later fails the command, and so does a failed check of where two ranges meet.

`sync` and `compare` join the two sides folder by folder, or range by range, as they list them:
[Memory and key order](commands/sync.md#memory-and-key-order---no-merge-join).

### ls in key order

`ls` lists any prefix of more than two pages by key range, whatever its folders, and prints the ranges in order, so its output
is what one page at a time gives.

- At most 16 MiB of lines wait to be printed, beside what the requests in flight (up to 17) bring. `ls` piped to a pager that
  isn't reading stops listing, and a closed pipe (`ls … | head`) ends it at once.
- It cuts at folders where it finds them, which takes up to 3 requests with a delimiter, and one more for every 4 pages of
  keys. If one is refused, it cuts at guesses only.
- If a range fails, everything before it is still printed, then the error: the output never has a gap.

### One level, for a wildcard

A wildcard that can't match below its own level (`rm 's3://bucket/logs/*.tmp'`, and the same for `cp`, `mv`, `restore`, `ls` and
`du`, without `-r`) lists that level alone, not what is in the folders below it. A level of more than two pages of keys is
shared out by key range. If the first request with a delimiter fails, everything under the prefix is listed, as with `-r`.

`--all-versions` and `undelete` list one level's versions the same way, one page at a time. `sync`, `compare` and directory
buckets always list everything under the prefix.

### Listing one page at a time

`--no-parallel-listing` turns all of this off, for a store that doesn't list keys in byte order, or to make fewer requests at
once. Copies, deletes and restores still run `-c` at once. `cp`, `mv`, `rm`, `rb`, `sync`, `compare`, `restore`, `du` and `ls` take
it. With it:

- `cp` and `mv` of one key list on until they find it, and `rm --all-versions` of one key lists everything that the key is a
  prefix of.
- `sync` and `compare` list the two sides at the same time, one page at a time each. They still join them as they go, which
  needs key order too, so for a store without it give `--no-merge-join` as well
  ([Memory and key order](commands/sync.md#memory-and-key-order---no-merge-join)).

These always list one page at a time:

- `-c 1`, `mv` of a single object and `cp --version-id`;
- every listing of versions (`--all-versions`, `undelete`);
- `ls --folders`;
- `--start-after` and `--stop-at`, except for `sync --delete` and `compare` to a local folder, which list every key and apply
  the range themselves (`sync` and `compare` may still go folder by folder);
- S3 Express One Zone directory buckets (`--x-s3`, `--xa-s3`).
