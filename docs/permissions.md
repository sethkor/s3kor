# IAM permissions and credentials

## IAM permissions

What the credentials must allow, by command, from the S3 calls s3kor makes. Unless the table says otherwise, an object action
(`s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and the rest) is on the objects (`arn:aws:s3:::bucket/*`), and
`s3:ListBucket`, `s3:ListBucketVersions`, `s3:ListBucketMultipartUploads`, `s3:GetBucketLocation`,
`s3:GetBucketVersioning`, `s3:CreateBucket` and `s3:DeleteBucket` are on the bucket (`arn:aws:s3:::bucket`).

| Command or flag | IAM actions |
|---|---|
| Any command on a bucket, when no Region is set (by `--region`, the profile or the environment) or with `--detect-region` | `s3:GetBucketLocation`, to find the bucket's Region (not a directory bucket's, which is in its name). Without it s3kor asks with an unsigned `HeadBucket`, which needs no permission ([Automatic region detection](endpoints.md#automatic-region-detection-for-your-buckets)) |
| `ls`, `du`, `compare`; any S3 source of `cp`, `sync` or `mv`, even one key (except with `--version-id` or `--files-from`); `sync`'s S3 destination; `rm -r`, `restore -r` and wildcards | `s3:ListBucket`, with and without a delimiter and on the prefixes below the one given, for a large prefix listed in parallel ([Concurrency](concurrency.md)): refused with a delimiter or below the prefix given, the listing goes on one page at a time (`ls`, by key ranges that don't begin at folders). Refused with a delimiter, these fail: `ls --folders`, which always sends one, and `sync` and `compare`, unless given `--no-parallel-listing`. `sync --delete` between two buckets of one name (`--dest-profile`) also lists the prefix that overlaps, on both sides |
| `ls` with no argument | `s3:ListAllMyBuckets` (on `*`) |
| `ls --multi-part`, `du --multi-part` | `s3:ListBucketMultipartUploads`, and `s3:ListMultipartUploadParts` on the objects for each upload's parts and size |
| `--all-versions` (`ls`, `du`, `rm`), `undelete` | `s3:ListBucketVersions`, with a delimiter for a wildcard of one level: refused with it, everything under the prefix is listed |
| Reading objects: `cp`, `sync` and `mv` from S3, `cat`, `head`, `--tar` | `s3:GetObject` (the `HeadObject` calls need it too) |
| `head` | `s3:GetObjectTagging` too, for the tags; without it, `head` prints the rest |
| An S3 to S3 `cp -r`, `sync` or `mv -r` that might be into its own source, one of the two named by an access point alias | `s3:ListBucket` on the source's prefix, on both sides ([Copy](commands/cp.md)); `cp` and `mv` go on without it, with a note |
| Writing objects: `cp`, `sync` and `mv` to S3, uploads from stdin, `--tar` (and `--tar-manifest`) to S3 | `s3:PutObject` (covers multipart uploads), `s3:PutObjectAcl` with `--acl` only (without it no ACL is sent), and `s3:AbortMultipartUpload` to clean up a multipart upload that fails |
| Not overwriting (`--no-clobber`, `--if-size-differ`, `--if-source-newer`), `sync --checksum` | `s3:GetObject` on the destination too, and `s3:ListBucket` there: without it S3 answers a missing key with 403, not 404, which fails the object under `--if-size-differ`, `--if-source-newer` and `--dry-run --no-clobber` |
| `--tar-split` | `s3:GetObject` and `s3:ListBucket` on the destination too, to look for an earlier run's index and archives. Without `s3:ListBucket` the set is still written (with `--no-clobber` it isn't), and a note says that archives left behind weren't looked for |
| S3-to-S3 copies, tags | Tags are copied when the source has some: `s3:GetObjectTagging` on the source (without it, a multipart copy or a download-and-upload skips the tags silently, and `mv` fails rather than lose them) and `s3:PutObjectTagging` on the destination. `--tags` needs `s3:PutObjectTagging` |
| `mv` | Those of `cp`, plus `s3:DeleteObject` on the source and `s3:GetObject` on an S3 destination (each copy is checked before its source goes) |
| `rm`, `sync --delete` | `s3:DeleteObject`; `rm` of one key with a size or date filter, `s3:GetObject` too |
| `--files-from` | No listing. `cp` and `mv` from S3, and `restore`, read each key with a `HeadObject`: `s3:GetObject`, and `s3:ListBucket` on the bucket, without which a key that isn't there fails as access denied (403) rather than missing |
| `rm --multi-part`, `--multi-part-only` | `s3:ListBucketMultipartUploads` and `s3:AbortMultipartUpload`; with `--dry-run`, `s3:ListMultipartUploadParts` for their size (without it, a note says so). `--multi-part` on one key also reads whether its object is there: `s3:GetObject`, and `s3:ListBucket`, without which it deletes as if it were |
| `--version-id` | `s3:GetObjectVersion` (`cp`, `cat`, `head`, `restore`, and `rm`'s filters), `s3:GetObjectVersionTagging` (`head`, and `cp` of a version with tags), `s3:DeleteObjectVersion` (`rm`) |
| `rm --all-versions`, `undelete` | `s3:ListBucketVersions` and `s3:DeleteObjectVersion` |
| `mb`, `rb` | `s3:CreateBucket`, `s3:DeleteBucket`. `rb --force` empties the bucket first: those of `rm -r --multi-part`, plus `s3:GetBucketVersioning`, and `--all-versions`' unless the bucket has never had versioning; they're needed too when its versioning can't be read |
| `restore` | `s3:ListBucket` (with `-r` or a wildcard), `s3:GetObject` (the plan's `HeadObject`s), `s3:RestoreObject`. `--estimate` adds `pricing:GetProducts` (on `*`) |
| `presign` | None to make the URL, which works only if the identity that signed it has the action itself (`s3:GetObject`, or `s3:PutObject` for `--put`) |
| SSE-KMS (a bucket whose default encryption is SSE-KMS, `--sse aws:kms` or `--sse-kms-key-id`) | On the KMS key: `kms:Decrypt` to read; `kms:GenerateDataKey` to write, and `kms:Decrypt` too for a multipart upload or copy |
| A directory bucket (S3 Express One Zone), read or written | `s3express:CreateSession` on the bucket (`arn:aws:s3express:region:account:bucket/name`), instead of the `s3:` object and listing actions there |
| `--dest-profile` | The source profile needs the reading actions above on the source, and the destination profile the writing ones on the destination, since s3kor downloads with one and uploads with the other (`compare` only reads, with both) |
| Transfer Acceleration (`--accelerate`), `--request-payer` | None of their own |

Two examples, for one bucket (replace `my-bucket`, and `arn:aws:` in [GovCloud or China](../README.md#tested-with)). Read only (`ls`, `du`, `cat`, `head`, `compare`, and `cp` or `sync`
from it):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": "arn:aws:s3:::my-bucket"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:GetObjectTagging"],
      "Resource": "arn:aws:s3:::my-bucket/*"
    }
  ]
}
```

Read and write, without creating or deleting the bucket (adds `cp`, `sync`, `mv` and `rm` into it, `rm --multi-part`
and `sync --delete`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"],
      "Resource": "arn:aws:s3:::my-bucket"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject", "s3:GetObjectTagging",
        "s3:PutObject", "s3:PutObjectTagging",
        "s3:DeleteObject", "s3:AbortMultipartUpload"
      ],
      "Resource": "arn:aws:s3:::my-bucket/*"
    }
  ]
}
```

Add `s3:PutObjectAcl` for `--acl`, the `*Version` actions for `--version-id`, `--all-versions` and `undelete`, `s3:ListMultipartUploadParts` on the objects (and,
to the read-only policy, `s3:ListBucketMultipartUploads` on the bucket) for `ls --multi-part`, `du --multi-part` and a `--dry-run` of `rm --multi-part`, `s3:RestoreObject`
for `restore`, and the KMS actions on the key for an SSE-KMS bucket.

The tests keep this section true to the code: `iam_test.go` lists every AWS API call s3kor makes with the IAM actions
it can need, fails when the code makes a call that list lacks, and fails when this section leaves out an action from the
list or names one that isn't in it. A pull request that changes only Markdown outside `skills/` skips the tests, so a change to this
section alone is checked by the next run that tests code (a code pull request, or the push to `master`).

## Long runs and expiring credentials

A run that outlasts its credentials needs new ones part way. The AWS SDK gets them where it can, which depends on where
they come from:

| Credentials | On a long run |
|---|---|
| Access key of an IAM user | Don't expire |
| Role of an EC2 instance, ECS task or EKS pod | Renewed |
| Profile that assumes a role | Renewed for as long as the source profile's own credentials work |
| `credential_process` | Renewed by running it again, if it gives an `Expiration` and can answer with nobody there. Objects whose turn comes while it fails, even briefly, count as failed |
| SSO (IAM Identity Center) | Renewed until the sign-in session ends. A new `aws sso login` during the run isn't picked up |
| Temporary keys in the environment (`AWS_SESSION_TOKEN`) or pasted into a profile | **Never renewed** |

With `--dest-profile`, each side has its own, and either can run out first. An S3 Express One Zone (directory) bucket
doesn't get the early stop below: each request there still has its 10 attempts.

When they expire and there are no new ones, s3kor stops: what is left isn't tried, and counts as failed (exit `1`). It
says whose credentials they were and what to do:

```
s3kor: error: d/f020.bin operation error S3: PutObject, get identity: get credentials: the credentials of --profile work have expired (ExpiredToken), and there are no new ones
s3kor: error: 179 more failed as the credentials of --profile work have expired
s3kor: 180 failed
s3kor: the credentials of --profile work have expired: sign in again with aws sso login --profile work, then run this again
```

(`--output=json` still has a record for each object.) A multipart upload under way can't be aborted without credentials,
so S3 keeps its parts, and bills for them. The error then ends with the `s3kor rm --multi-part-only --upload-id` command
that aborts it, to run once you've signed in again. It's quoted for a Unix shell, or for PowerShell on Windows. If the
key has a `"` in it, use PowerShell 7.3 or later: an older one, Windows PowerShell 5.1 included, doesn't pass s3kor
the key as it is, so nothing is aborted and the parts stay.

For a run that may take hours, above all [`--tar` to S3](archiving.md#archiving-to-s3---tar-s3bucketkey), which starts again from the
beginning if it fails:

- Use credentials that are renewed, such as an instance's role, or make the session longer than the run: an SSO sign-in
  session's length is set in IAM Identity Center. Sign in again just before you start.
- Split the work, by prefix or with `--start-after` and `--stop-at`. For a copy, use `sync`: run again, it copies only
  what is left.
- Give the destination bucket a
  [lifecycle rule](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html)
  that aborts incomplete multipart uploads after a few days, so that parts left behind don't stay for good.
