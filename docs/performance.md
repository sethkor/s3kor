# Performance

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
time, by listing its folders in parallel ([Concurrency](concurrency.md)); with that change other layouts listed as fast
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

## Listing with ls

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

## Downloading a bucket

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
[Concurrency](concurrency.md)).

The more objects and the smaller they are, the bigger the gain: each one is mostly a round trip, and s3kor runs many at
once. `-c` (`--concurrent`) is the knob to turn; see [Concurrency](concurrency.md). Larger objects soon fill the link, so
more workers add little there.

## Deleting many objects

100,000 one-byte objects in 16 folders. This is synthetic data, made for the test; a delete request
carries only the objects' keys, not their content:

| Tool | Setting | Median | Range | vs aws CLI |
|---|---|---:|---:|---:|
| s3kor `rm -r` | `-c 3` | **32.4 s** | 31.5 to 58.7 s | 10.2x |
| s3kor `rm -r` | default, `-c 30` | 38.0 s | 37.5 to 45.8 s | 8.7x |
| `aws s3 rm --recursive` | default | 330.7 s | 329.0 to 331.7 s | 1x |

s3kor sends up to 1,000 objects a request; the aws CLI sends a request per object, 10 at once by default. S3's own
limit is what holds s3kor back here: it throttled some requests at the default `-c`, and s3kor adapts to that
([Concurrency](concurrency.md)). v0.28.0 didn't, and took about 252 s at the default (median of 4 runs the same day,
https://github.com/sethkor/s3kor/issues/342).

How it was measured: s3kor v0.29.0 and aws CLI 2.44.7, from a Mac 14.5 ms from an unversioned bucket in
ap-southeast-2, median of 3 runs each, the tools taking turns, each run on its own identical copy of the objects
(2026-12-24, `tools/benchrm.sh`).

## At scale

A bucket of 3.7 million small objects (66 GB) took 1 hour 31 minutes to download at `-c 200` (v0.2.2, from
us-east-1 to Australia), about 680 objects a second. Memory no longer grows with the number of objects (v0.3.0 used
about 1.7 GB at 500,000; [issue 85](https://github.com/sethkor/s3kor/issues/85)): an object of up to 5 MiB streams to
its file through a small buffer, so a download of 200,000 small objects at `-c 200` held under 50 MB of heap in a local
test. An object over 5 MiB downloads in 5 MiB parts, 5 at once (up to 20 while others leave room), and downloads of such objects share at most 5
parts per `-c` and never more than 200 parts across the whole copy: about 1 GB of part buffers at most (about 300 to 500 MB
estimated). So past `-c 40` a higher `-c` adds no parallelism for objects over 20 MiB (the 200 parts fit more smaller
ones: up to 100 objects of 6 to 10 MiB), and their memory stops growing there; before this cap, `-c 200` held about 2.5 GB
([issue 87](https://github.com/sethkor/s3kor/issues/87)).
