# Security policy

s3kor reads and writes your S3 data with your AWS credentials, so security reports are welcome and taken seriously.

## Reporting a vulnerability

**Report privately**, through GitHub's private vulnerability reporting:
[Report a vulnerability](https://github.com/sethkor/s3kor/security/advisories/new) (the repo's **Security** tab,
**Report a vulnerability**). Please don't open a public issue or pull request for one.

Include the s3kor version (`s3kor --version`), your OS and architecture, the steps to reproduce and what an attacker
gains. Leave out real credentials, bucket names and account IDs.

## What to expect

- **Supported:** the latest release only. Fixes go into a new release; older ones aren't patched.
- **Best effort, no SLA.** s3kor is maintained in spare time. You'll get an acknowledgement when the report is read,
  and the advisory is published with the fixed release, crediting you unless you'd rather not be named.

## Scope

In scope: the s3kor code, its release binaries, the Homebrew cask, the Scoop and winget manifests, and the workflows that build them.
Out of scope: AWS S3 itself and the AWS SDK (report those to AWS), and the permissions of the credentials you run it with.
