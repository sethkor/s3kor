# Concurrency
Every command (`cp`, `mv`, `sync`, `rm`, `undelete`, `restore` and `ls`) takes `-c` or `--concurrent`, with a default of 256 for `cp`, `mv` and
`sync` and 30 for `rm`, `undelete`, `restore` and `ls`. For `cp`, `mv` and `sync` it is the most objects or files copied at once; for `rm`, `undelete` and `sync --delete` to S3, the most delete
requests (each of up to 1,000 objects) at once, which adapts to S3 (**Deletes**, below); for `restore`, the most RestoreObject requests at once. For `ls` it is the most
key ranges of a large prefix listed at once, beside the first (never more than 16). Where `ls` lists one page at a time, it is how many pages are buffered. The other commands list a large prefix in parallel too, by folder or by key range (below).

`-c` is the main tuning knob for a copy of many small objects: each one is mostly a round trip, so the copy keeps getting
faster well past 100. Measured from S3 in us-east-1 to a Mac over a home connection (2026-12-18), each figure the
median of 3 runs: downloading 1,973 small objects (37 MB) took 8.0 s at `-c 100`, 4.8 s at the default 256 and 4.1 s at
`-c 400` (that last figure from [Performance](performance.md)). Larger objects soon fill the link instead, and then `-c`
makes little difference: 264 of them (110 MB, about 420 KB each) took 5.6 s at `-c 100`, 6.1 s at 150, 5.0 s at 200,
5.5 s at 256 and 5.6 s at 400 (medians of 10, taking turns; each setting's runs spread over a second or more). 256 is
[s5cmd](https://github.com/peak/s5cmd)'s default number of workers.

What `-c` means differs by object size when downloading from S3 (the figures here are at the default part size;
[Transfer sizes](transfer-flags.md#transfer-sizes---part-size---multipart-threshold) says how `--part-size` changes them). An object of up to 5 MiB is one request, so `-c` is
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
([Logging](output.md#logging)). `mv` deletes each source object on its own, after its copy, so how many run at once follows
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
  their own way ([Memory and key order](commands/sync.md#memory-and-key-order---no-merge-join)), through the one folder that holds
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
([Memory and key order](commands/sync.md#memory-and-key-order---no-merge-join)).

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
