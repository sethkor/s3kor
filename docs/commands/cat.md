# Write an object to stdout - cat

`s3kor cat s3://bucket/key` writes the object to stdout, as `cp s3://bucket/key -` does (see
[Streaming stdin and stdout](cp.md#streaming-stdin-and-stdout--)): in ranges of `--part-size` fetched `-c` at once (20 by
default, no more than 100 MiB of them), written in order. Unlike `cp`, it prints nothing but errors unless
`--output` asks; `--output=json` and `--dry-run` are refused (exit `2`), and so is a terminal as stdout without
`--force`. Its key is taken as typed, `*` and `?` included ([Wildcards and filters](../filters.md#wildcards-and-filters)).

```
s3kor cat s3://bucket/logs/app.log.gz | gunzip | grep ERROR
s3kor cat --version-id ID s3://bucket/config.json | jq .
```

```
  -c, --concurrent=20       Ranges of the object fetched at once: at most 100 MiB of them (20 at the default --part-size), at least 2, so over a 50MiB --part-size 2 ranges hold twice the part size.
      --part-size=SIZE      Size of the ranges the object is fetched in: 5MiB (the default) to 5GiB, e.g. 64MiB.
      --version-id=ID       Write this version of the object rather than its current one
      --[no-]force          Write to stdout even when it's a terminal.
      --max-bandwidth=RATE  Use at most RATE of the link, in bytes per second, e.g. 20MB/s (powers of 1,024, as sizes are): one limit for the whole run, applied to what it uploads and to what it downloads separately (docs/transfer-flags.md, Limiting bandwidth)

Args:
  <S3Uri>  s3://bucket/key
```
