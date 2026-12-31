# Performance

Each section says how its figures were measured. Every night `master` is timed against the newest release on real S3:
the [benchmark trend page](https://sethkor.github.io/s3kor/bench/) has each benchmark's medians over time.

| What | s3kor | Compared with |
|---|---:|---|
| [Download 1,973 small objects](#downloading-a-bucket) | **4.1 s** at `-c 400`, 4.8 s by default | aws CLI 53.2 s, s5cmd 5.5 s at its best |
| [Download 264 larger objects](#downloading-a-bucket) | **5.0 s** at `-c 200`, 5.5 s by default | aws CLI 10.3 s, s5cmd 5.2 s at its best |
| [Delete 100,000 objects](#deleting-many-objects) | **38.0 s** by default | aws CLI 330.7 s |
| [Copy 5.5 GiB inside S3](#one-huge-object) | **2.2 s** | s3kor v0.31.1 65.5 s |
| [List 100,000 keys with `ls`](#listing-with-ls) | **1.02 s** | 7.13 s one page at a time |

`-c` (`--concurrent`) is the knob to turn, for many small objects above all: [Concurrency](concurrency.md).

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

The more objects and the smaller they are, the bigger the gain, since each is mostly a round trip and s3kor runs many at once.
Larger objects soon fill the link: s3kor and [s5cmd](https://github.com/peak/s5cmd) are level there, with everything above the
aws CLI in the second table within the spread between runs.

**How it was measured:** whole-bucket downloads from S3 in us-east-1 to a Mac over a home connection in Australia, with s3kor
v0.4.1 and s5cmd v2.3.0, median of 3 runs each, the tools taking turns (2026-12-18). The `-c 256` rows are from later runs
that day, of the build that made 256 the default, taking turns with other settings: on the small objects, median of 3 (`-c 100`
took 8.0 s); on the larger ones, median of 10 (`-c 100` took 5.6 s, 150 6.1 s, 200 5.0 s and 400 5.6 s).

**At scale:** 3.7 million small objects (66 GB) took 1 hour 31 minutes at `-c 200`, about 680 a second, over the same distance
(v0.2.2). Memory doesn't grow with the number of objects: 200,000 small ones at `-c 200` held under 50 MB of heap in a local
test. [Concurrency](concurrency.md#downloads) has the limits for large ones.

## One huge object

From v0.31.2, one large object has more parts in flight at once, which shows close to the bucket:

| One object | v0.31.1 | v0.31.2 | Peak memory |
|---|---:|---:|---:|
| 5.5 GiB, S3 to S3 | 65.5 s | **2.2 s** | under 40 MiB |
| 4 GiB upload | 11.3 s | **3.8 s** | 88 to 213 MiB |
| 4 GiB download | 9.6 s | **3.6 s** | 87 to 158 MiB |
| 4 GiB, S3 to S3 with `--dest-profile` | 24.0 s | **6.2 s** | 90 to 216 MiB |

The first is copied inside S3, so your own link hardly matters. The others need a link that 5 parts at once don't fill, such as
an EC2 instance's in the bucket's region: over a home connection expect little change.

**How it was measured:** medians of 3, on a 4 vCPU CodeBuild machine beside the buckets in ap-southeast-2, each row from its own
pull request's build taking turns with v0.31.1. No disk is in the way: the upload is of an empty (sparse) file and the download
goes to `/dev/null` (2026-12-31, pull requests [441](https://github.com/sethkor/s3kor/pull/441),
[445](https://github.com/sethkor/s3kor/pull/445) and [446](https://github.com/sethkor/s3kor/pull/446)).

## Small objects between two profiles

`cp -r` with `--dest-profile` copied 1,000 objects of 1 KiB between two buckets in 0.52 s, against 0.82 s on v0.31.0, by keeping
more idle connections for reuse (CodeBuild beside the buckets in ap-southeast-2, medians of 5, 2026-12-31,
https://github.com/sethkor/s3kor/pull/432).

## Deleting many objects

100,000 one-byte objects in 16 folders, made for the test (a delete request carries only the keys):

| Tool | Setting | Median | Range | vs aws CLI |
|---|---|---:|---:|---:|
| s3kor `rm -r` | `-c 3` | **32.4 s** | 31.5 to 58.7 s | 10.2x |
| s3kor `rm -r` | default, `-c 30` | 38.0 s | 37.5 to 45.8 s | 8.7x |
| `aws s3 rm --recursive` | default | 330.7 s | 329.0 to 331.7 s | 1x |

s3kor sends up to 1,000 objects a request; the aws CLI sends a request per object, 10 at once by default. S3's own limit is what
holds s3kor back: it throttled some requests at the default `-c`, and s3kor [adapts to that](concurrency.md#deletes) from
v0.29.0 (v0.28.0 took about 252 s, https://github.com/sethkor/s3kor/issues/342).

**How it was measured:** s3kor v0.29.0 and aws CLI 2.44.7, from a Mac 14.5 ms from an unversioned bucket in ap-southeast-2,
median of 3 runs each, the tools taking turns, each run on its own identical copy of the objects (2026-12-24,
`tools/benchrm.sh`).

## Listing

s3kor lists a large prefix by several folders or key ranges at once ([Listing in parallel](concurrency.md#listing-in-parallel)).
The times below are all from CodeBuild beside the buckets in ap-southeast-2, medians of 3 unless they say otherwise.

### Listing with ls

From v0.32.0 (https://github.com/sethkor/s3kor/pull/449), against one page at a time, as before and with
`--no-parallel-listing`. The same build, taking turns (2026-12-31):

| Layout | Keys | One page at a time | In parallel |
|---|---:|---:|---:|
| 16 folders of 6,250 | 100,000 | 7.13 s | **1.02 s** |
| 2 folders of 20,000 | 40,000 | 3.00 s | **0.82 s** |
| 1 folder of 2,000, then 200 of 150 | 32,000 | 2.17 s | **0.42 s** |
| No folders | 20,000 | 1.08 s | **0.51 s** |
| 5,000 folders of 2 | 10,000 | 0.76 s | 0.39 s |
| 1 folder of 2,000, then 3,000 of 1 | 5,000 | 0.38 s | 0.30 s |

### Listing with the other commands

`du`, before and after listing by folder (2026-12-21, https://github.com/sethkor/s3kor/pull/194). Prefixes with a few big folders
gain; the other layouts are within the spread between runs:

| Layout | Keys | One page at a time | In parallel |
|---|---:|---:|---:|
| 16 folders of 6,250 | 100,000 | 6.9 s | **0.86 s** |
| No folders | 20,000 | 1.36 s | 1.16 s |
| 1 folder of 2,000, then 3,000 of 1 | 5,000 | 0.31 s | 0.37 s |
| 5,000 folders of 2 | 10,000 | 0.62 s | 0.53 s |

Since then a prefix with no folders is listed by key range: `du` of the same 20,000 keys took 0.60 s rather than 1.46 s
(2026-12-22, https://github.com/sethkor/s3kor/pull/282).

`compare`, each layout with itself, so also a `sync` with nothing to copy: v0.18.0, and the change that lists each folder by its
own prefix (median of 4 runs' medians of 3, 2026-12-21, https://github.com/sethkor/s3kor/pull/263):

| Layout | Keys | Before | After |
|---|---:|---:|---:|
| 1 folder of 2,000, 12 of 1, then 24 of 1,000 | 26,012 | 1.44 s | **0.49 s** |
| 1 folder of 2,000, then 200 of 150 | 32,000 | 2.30 s | **0.65 s** |
| 1 folder of 2,000, then 3,000 of 1 | 5,000 | 0.64 s | 0.44 s |
| 16 folders of 6,250 | 100,000 | 1.46 s | 1.34 s |

Prefixes with no folders, or with 5,000 folders of 2, took as long as before with that change.
