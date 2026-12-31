# Object metadata - head

`s3kor head s3://bucket/key` prints the object's metadata as JSON, its fields named and ordered as
`aws s3api head-object` prints them (size as `ContentLength`, `ETag`, `LastModified`, `ContentType`, user `Metadata`,
the checksums S3 has for it, `StorageClass`, encryption, object lock and so on), followed by its tags as `TagSet`.
S3 leaves the storage class out for `STANDARD`; `head` shows it. If the tags can't be read (no
`s3:GetObjectTagging` permission, or `s3:GetObjectVersionTagging` with `--version-id`), it prints the rest with an
empty `TagSet`, says why on stderr and still exits 0.

```
      --version-id=ID       The version of the object to show, rather than its current one

Args:
  <S3Uri>  s3://bucket/key
```
