# Profiles, Regions and endpoints

`--profile` will always look in the usual place for your aws `credentials` or `config` file. SSO (IAM Identity Center)
profiles work too: sign in with `aws sso login --profile <name>` first. A profile's own `endpoint_url`, or the
`AWS_ENDPOINT_URL` / `AWS_ENDPOINT_URL_S3` environment variables, work like `--custom-endpoint-url` (path-style
addressing included). Unlike `--custom-endpoint-url`, the variables apply to the `--dest-profile` side too.

`--request-payer requester` agrees to pay for the requests to a [Requester Pays](https://docs.aws.amazon.com/AmazonS3/latest/userguide/RequesterPaysBuckets.html)
bucket: s3kor then sends `x-amz-request-payer: requester` with every request, which a bucket without Requester Pays
ignores (`presign` puts it in the URL's query string instead: [Presigned URLs](commands/presign.md)). `--no-sign-request` sends every request unsigned, with no credentials, for a public bucket such as those of
the [Registry of Open Data on AWS](https://registry.opendata.aws/). With `--dest-profile` it applies to the source
side only, so a public bucket can be copied into one of your own. A directory bucket takes only signed requests, so
with the flag anything on one fails. `--no-verify-ssl` doesn't check the TLS certificate
of the endpoint (both sides), for an S3-compatible endpoint with a self-signed certificate; anyone on the path can then
read and change what is sent, so s3kor prints a warning on stderr every time it is used.

## Automatic region detection for your buckets
All commands can take the `--detect-region` flag to automatically detect the right region for your bucket operation, rather than you passing the specific region with `--region`.

An S3 to S3 `cp`, `mv` or `sync` between buckets in different regions needs it when a region is configured: each
bucket is then reached in its own region, and the copy still runs inside S3 (CopyObject, or UploadPartCopy over
5 GiB), sent to the destination bucket's region. Without it, both buckets are reached in `--region`, and any bucket
elsewhere answers with a redirect (301). With no region configured at all, each bucket's region is found anyway,
by asking `us-east-1`, which can't answer for AWS GovCloud (US) or China accounts: they need one of their own regions set. A
[directory bucket](commands/cp.md#directory-buckets-s3-express-one-zone)'s region is read from the zone in its name. With a
[custom endpoint](#custom-endpoints), only that endpoint is asked, never AWS.

## Custom Endpoints

All commands can take the `--custom-endpoint-url=CUSTOM-ENDPOINT-URL` to use a custom endpoint. This has been tested with an AWS SnowBall ( https://aws.amazon.com/snowball/ ) and also AWS VPC S3 Endpoint ( https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html ).

Example with a Snowball:

`s3kor --custom-endpoint-url=http://10.20.30.40:8080 --profile=snowball ls s3://name-of-the-snowball-bucket/`

Requests are signed for the region of `--region`, else `AWS_REGION`, else the profile's; with none of them, for a
placeholder, `customendpoint`, which a server that checks the region refuses.

With `--dest-profile`, the destination bucket is reached through the destination profile's own endpoint, if its config
has one (`endpoint_url`), otherwise through AWS, in that profile's region: `--custom-endpoint-url` and `--region` apply
to the source only. The `AWS_ENDPOINT_URL` / `AWS_ENDPOINT_URL_S3` environment variables, if set, apply to both sides
and take precedence over the profile's `endpoint_url`, so unset them for a copy between two different endpoints.

Uploads to a custom endpoint, whole or in parts, send CRC32 checksums, the AWS SDK's default; on AWS, objects written
in parts get [another one](commands/sync.md#checksums-of-objects-written-in-parts). For an S3-compatible server that rejects them, set
`AWS_REQUEST_CHECKSUM_CALCULATION=when_required`: checksums then go only with requests that require one (such as
`rm`'s DeleteObjects), and those are CRC32 too, never Content-MD5. `--accelerate` can't be used with a custom endpoint.

Listings ask for URL-encoded key names. At a custom endpoint, the first page with a name that this changes is asked for
once more without it, to see that the server does encode them: one that only says so would have `a+b` read as `a b`.
