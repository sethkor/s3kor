# Make and remove a bucket - mb, rb

`s3kor mb s3://bucket` creates the bucket in `--region` (or the profile's region; with neither it exits 2, and
`--detect-region` has nothing to detect) and prints `make_bucket: bucket`;
`s3kor rb s3://bucket` deletes it and prints `remove_bucket: bucket`, as `aws s3 mb` and `aws s3 rb` do. Either fails
(exit 1) if S3 refuses, such as a bucket name already taken, or `rb` of a bucket that isn't empty. A bucket name with
characters no bucket can have (anything but letters, digits, `.`, `-` and `_`) is refused (exit 2) by these commands,
`du`, `head` and `presign`.

```
  -q, --[no-]quiet          With --force, report no deletes, only errors: --output=silent. remove_bucket is still printed.
      --[no-]force          Empty the bucket first: delete every object, object version and delete marker, and abort its multipart uploads, as rm -r --all-versions --multi-part does
  -c, --concurrent=30       With --force: for deletes, the most requests at once, starting at 3 and adapting to S3's throttling. A value below 16 also lists fewer folders or key ranges at once (docs/concurrency.md).
      --[no-]parallel-listing
                            List a large prefix by several folders or key ranges at once; --no-parallel-listing lists one page at a time instead, for a store that doesn't list keys in byte order (docs/concurrency.md)

Args:
  <S3Uri>  s3://bucket
```

`rb --force` empties the bucket as `rm -r --all-versions --multi-part` would, reporting its deletes as `rm` does (see
[Output](../output.md#output)), then deletes the bucket. Unlike `aws s3 rb --force`, it deletes old versions and delete markers
too, so it empties a versioned bucket. A bucket that has never had versioning is emptied as `rm -r --multi-part` would
(no version listing). If anything can't be deleted, the bucket is left, with what wasn't, and `rb` exits 1.
