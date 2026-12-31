# Presigned URLs - presign

`s3kor presign s3://bucket/key` prints a URL that downloads the object without credentials until it expires, as
`aws s3 presign` does. With `--put`, the URL uploads it instead: `curl -T file '<url>'`. Signing makes no request
(unless the bucket's region has to be found: `--detect-region`, or no region configured), so it works for an object
that doesn't exist yet, and the URL's permissions are those of the credentials that signed it. `--request-payer
requester` goes into the URL, so it works on a Requester Pays bucket; `--no-sign-request` is refused (exit 2), as
there is nothing to sign with. A URL can't outlive the credentials that signed it: when they expire before `--expires-in`,
as temporary ones often do, a note on stderr says when. Credentials that don't say when they expire (`AWS_SESSION_TOKEN` in
the environment) get no note.

```
      --expires-in=3600     Seconds until the URL expires: 3600 (an hour) by default, 604800 (7 days) at most. A URL signed with temporary credentials stops working when they expire, whichever is sooner.
      --[no-]put            A URL for uploading the object with an HTTP PUT, rather than downloading it

Args:
  <S3Uri>  s3://bucket/key
```
