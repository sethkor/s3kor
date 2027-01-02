# Contributing

Thanks for your interest. Bug reports and feature requests are welcome; this page says how, and why pull requests
are narrower for now.

## Issues

- **Bugs** and **feature requests**: through the [issue forms](https://github.com/sethkor/s3kor/issues/new/choose)
  only (blank issues are off). Include the s3kor version (`s3kor --version`), your OS, the command you ran and what
  happened. Redact credentials, bucket names, account IDs and endpoints from anything you paste.
- **Vulnerabilities**: privately, never in an issue: [SECURITY.md](SECURITY.md).

## Pull requests

For now, **pull requests are limited to collaborators**. Outside pull requests will open up once the review setup
below is settled; until then, an issue is the way to propose a change.

Why: changes here are reviewed with the help of an AI agent, and an outside diff is untrusted input to that reviewer
(prompt injection) until its review setup is settled. s3kor runs with your AWS credentials against your S3 data, so
the review has to be trustworthy before outside code goes through it.

When they do open:

- **One change per pull request**, from a branch off `master`, with its tests and docs in the same PR.
- **Tests come with the change:** new behaviour comes with automated tests that exercise it, and a bug fix with a test
  that fails without the fix. They go in `*_test.go` beside the code and must pass with `go test -race ./...`.
- **Go that the linters accept:** `gofmt`-formatted, every error handled, and clean under golangci-lint
  (`.golangci.yml`). Fix a warning rather than silencing it; a `//nolint` says why on the same line.
- **Compatible with `aws s3`:** where s3kor mirrors an `aws s3` command, its flags and output stay the same. A new or
  changed flag goes in the docs in the same PR: its command's page in [docs/commands](docs/commands/README.md), and the
  page under `docs/` for its subject, if it has one. README.md stays short: an example or two for each command, and links.
- **A new AWS call is in the IAM table:** a change that makes a new SDK call, or an existing one from a new command or
  flag, updates the [IAM permissions](docs/permissions.md#iam-permissions) table (and its example policies, if the
  call is one they cover) in the same PR.
- **The agent skill stays true:** a change that makes a line of [skills/s3kor/SKILL.md](skills/s3kor/SKILL.md) wrong
  fixes it in the same PR, with the version a new feature comes in. `skill_test.go` checks only that its commands and
  flags exist. Keep it to one page: `--help` and the docs have the rest.
- **CI must pass:** the tests on Linux, macOS and Windows, golangci-lint, govulncheck, the integration tests, CodeQL
  (`analyze`) and zizmor (on the workflows) are required to merge to `master`. OpenSSF Scorecard also runs, and
  `goreleaser`, the build a release makes, published nowhere: it isn't a required check, but a release needs it.
  A pull request that changes only Markdown outside `skills/` skips the tests, lint, govulncheck and the integration tests, whose
  checks still report green, and `goreleaser`, whose check shows as skipped. Locally: `make test`, `make lint` and
  `make vuln`.
- **A change to a command is covered end to end** by the integration tests (below) where it changes what reaches S3.
- **A code owner review** ([.github/CODEOWNERS](.github/CODEOWNERS)).

## Integration tests

`integration_test.go` runs every command, as the built binary, against a real S3 API: copies up, down and S3 to S3,
sync in each direction (a repeat sync must transfer nothing), rm (with `--all-versions` and `--multi-part`), undelete,
ls, and an object large enough to go in parts; `integration_combo_test.go` runs the flags in combination. CI runs them against two
servers in containers, [SeaweedFS](https://github.com/seaweedfs/seaweedfs), which checks SigV4 signatures, and
[moto](https://github.com/getmoto/moto), which follows S3's own behaviour more closely (Content-Type, conditional
writes, versioning): the `integration (seaweedfs)` and `integration (moto)` jobs, which the `integration` check
requires both of. `S3KOR_TEST_BACKEND` (`seaweedfs` or `moto`) names the server, so a test one can't run is skipped
by name with the reason (`skipOn`); unset, every test runs, and those skipped on your server may fail. Every test
runs on both but these:
- `TestIntegrationComboNoGuessMimeType` is skipped on SeaweedFS, which guesses a Content-Type itself.
- `TestIntegrationComboRequestPayer` is skipped on moto to save time: it checks only the headers s3kor sends.
- `TestIntegrationSyncCompareMultipart`'s "--checksum doesn't upload a touched file" is skipped on moto, which gives
  an object uploaded in parts its composite CRC32 without the `-N` part count.
- On moto, `TestIntegrationMultipart`'s server-side copy is read back without response checksum validation, since
  the copy carries the source's composite part checksum as a full-object one.
- `TestIntegrationComboNoClobberRace`'s CopyObject case is skipped on moto, which ignores `If-None-Match` there, and
  any case on a server that answers 501 to it.

The top-level tests run in parallel (`-parallel 8`): each creates its own buckets and gets its own recording proxy
(`itProxy`), which its subtests share, running one at a time. A new test calls `t.Parallel()` first, and anything it
shares beyond its own buckets goes through its proxy, never a package variable. A pull request that changes only
Markdown outside `skills/` skips them; the `integration` check still reports green.

The build tag `integration` keeps them out of `go test ./...`.

To run them locally, start a throwaway S3 server (never point them at a real AWS account: they create buckets and
delete objects), install the aws CLI, then:

```
docker compose -f tools/compose.yml up seaweedfs
S3KOR_TEST_BACKEND=seaweedfs S3KOR_TEST_ENDPOINT=http://127.0.0.1:8333 AWS_ACCESS_KEY_ID=s3kor-test AWS_SECRET_ACCESS_KEY=s3kor-test-secret make integration
```

or with moto, which takes any access key:

```
docker compose -f tools/compose.yml up moto
S3KOR_TEST_BACKEND=moto S3KOR_TEST_ENDPOINT=http://127.0.0.1:5000 AWS_ACCESS_KEY_ID=s3kor-test AWS_SECRET_ACCESS_KEY=s3kor-test-secret make integration
```

They read no AWS config or credentials files. A known bug's case is skipped with `t.Skip` naming its issue; the fix
removes the skip.

## Real-S3 integration tests

The emulators above can't show some of what real S3 does (composite checksums on multipart objects, a conditional
CopyObject, archived objects, copies over 5 GiB, Requester Pays, Regions, the key order a parallel listing relies on),
so `awsintegration_test.go` and `awsintegration_listing_test.go` run every command against real S3 buckets in a test
account. CI runs it in [integration-aws.yml](.github/workflows/integration-aws.yml) on a push to `master` or an
`itest/` branch (below), nightly on `master`, by hand, and in every release (below), never on a pull request: it
assumes a role, through GitHub's OIDC token for the `aws-integration` environment, that may use only the test buckets,
list the account's bucket names, and start the benchmarks' CodeBuild builds (below).
The environment's `S3KOR_INTEGRATION_ROLE_ARN` secret names the role (a secret because it holds the account ID, which
only secrets are masked for in the public logs). Each run works only in its own prefix of each shared bucket and in
buckets of its own, so runs, a laptop's included, never get in each other's way; the workflow's `concurrency` group
only limits cost, one run at a time per group, the rest waiting their turn: pushes to `itest/` branches share one;
pushes to `master`, nightly and by-hand runs, and a release's run each have their own, so none of those waits for a
branch's. The benchmarks are a job of their own with one group for every workflow (below). A run first checks that
staging holds the golden set.

**On a pull request, run it once, last.** A push to the pull request's own branch doesn't start it. Once the review has
passed, its findings are fixed and the branch is up to date with `master`, push that commit to `itest/<branch>`:

```sh
git push origin HEAD:refs/heads/itest/my-branch
```

The run's result shows on the pull request, whose head is the same commit. It isn't a required check, so look for it
before merging. A later commit that changes more than `*.md` files needs a new run: push it to the same `itest/`
branch (with `--force` if the pull request's branch was rebased). To run the same commit again, re-run the job from
the Actions page, since pushing it again starts nothing. Delete the `itest/` branch once the pull request has merged.
Only someone with write access can push one: for a fork's pull request, a maintainer reads the code first, since the
run gives it the test role.

Eight buckets, `sethkor-s3kor-test-NAME-ACCOUNT_ID`:

| Bucket | Region | What the tests do there |
|---|---|---|
| `staging` | ap-southeast-2 | read the golden set (below); the role can't write to it |
| `main` | ap-southeast-2 | versioned: each run copies the golden set into its own prefix (`S3KOR_AWS_RUN`) by server-side copy, the reset, and each test works under `RUN/TestName/`; CodeBuild's benchmark results go under `bench-results/` (below). Everything here expires after a day, and its noncurrent versions a day later: gone within about 3 days |
| `scratch` | ap-southeast-2 | versioned: S3 to S3 copies from main and staging and `sync --delete` (`TestAWSScratch`, under `RUN/TestAWSScratch/`) |
| `payer` | ap-southeast-2 | Requester Pays: `--request-payer requester` on every command |
| `xregion` | us-east-1 | `--detect-region`, and copies, `sync` and `mv` across Regions |
| `restore` | ap-southeast-2 | unversioned, objects expire after 14 days: real restores (below); the only bucket the role may restore in |
| `lock` | ap-southeast-2 | versioned, with Object Lock, which locks every object for a day (below); never cleaned up by a run: its objects expire after a day, and are gone within about 3 days |
| `kms` | ap-southeast-2 | versioned, with SSE-KMS under the AWS-managed key `aws/s3` as its default encryption: writes with and without `--sse` (below). Its objects expire after a day |

And one S3 Express One Zone directory bucket, `sethkor-s3kor-test-express--apse2-az1--x-s3` in ap-southeast-2, for
every way of writing to one, and for `--start-after` and `--stop-at` where keys aren't listed in order
(`awsexpress_test.go`). Its objects expire after a day. The tests skip themselves while the bucket, or the role's
`s3express:CreateSession` on it, is missing. Once both are there, set the `aws-integration` environment's
variable `S3KOR_AWS_EXPRESS_READY` to `1`: a missing one then fails the tests.

Each run also makes, and removes, two buckets of its own: `sethkor-s3kor-mb-RUN` in us-east-1 (`mb` and `rb`), and
`sethkor-s3kor-mb-RUN-all` in ap-southeast-2, where `TestAWSScratch` runs `rm -r --all-versions --multi-part` on the
whole bucket, then `rb`.

Each run removes everything it made, every version, when the tests end; the workflow's last step does it again
(`S3KOR_AWS_CLEANUP_ONLY=1`) if the run died first, except in the directory bucket, where a dead run's objects wait for
its one-day expiry, and in `lock`, where every run's objects wait for theirs. A run in GitHub Actions
(`GITHUB_ACTIONS=true`) also removes any `sethkor-s3kor-mb-*` bucket more
than a day old but the second provider's (below), which only a run that died can have left (no run's job lasts more than
100 minutes), and only once the staging check has passed, so only in the test account; a run on your own machine never
does. Failing to remove one is only a warning in the log, so a stuck leftover never turns a run, or a release, red.
`S3KOR_AWS_RUN`, when set, mustn't end in `-all` or be `two-providers`. The build tag `awsintegration` keeps the tests
out of `go test ./...`; CI's test job only compiles them (`go vet -tags awsintegration`). To run them yourself, with
credentials for the test account in the environment and the aws CLI:

```
S3KOR_AWS_TEST=1 go test -tags awsintegration -count=1 -parallel 8 -timeout 40m -v -run '^TestAWS' .
```

**A second provider** (`awsproviders_test.go`): `TestAWSTwoProviders` runs `sync --delete` and `compare --checksum
--strict` both ways between AWS S3 and Backblaze B2, where the two buckets have the same name,
`sethkor-s3kor-mb-two-providers`, and checks that one bucket reached two ways is refused. It also moves 200 small
objects and one of 100 MiB from B2 to AWS S3 and checks them there, and lists 2,400 on B2. It runs on every run but a
release's, and only where `S3KOR_B2_KEY_ID` and `S3KOR_B2_KEY` are set: in CI, secrets of the `aws-integration`
environment. Any `itest/` or by-hand run gets them, so they must be a B2 application key limited to that one bucket
(read and write, with "allow list all bucket names"), in an account with a spending cap. The B2 bucket is made by
hand: private, in `us-west-004`, with a lifecycle rule that deletes files after a day or so, for a run that dies
before it cleans up.
The AWS one is made by the first run and stays, holding nothing between runs. Once the secrets are set, set the
environment's variable `S3KOR_B2_READY` to `1`: a missing key then fails the test rather than skipping it. B2 being
down, or refusing requests past a daily cap, fails the run too, and a nightly run then skips its benchmarks.

**Any two providers** (`tools/providertest.sh`): the same kind of move by hand, for a provider CI has no account with.
It needs only an s3kor binary and a profile for each side ([Moving between providers](docs/moving-between-providers.md)):

```
SEED_PROFILE=old-rw tools/providertest.sh s3kor old s3://OLD_BUCKET new s3://NEW_BUCKET
```

or, with the last two arguments left out, to a local folder. It uploads files of its own under a new prefix, moves them
with `sync`, checks them against the originals, then deletes that prefix, every version, on both sides. With
`SEED_PROFILE` (a profile that may write to the old bucket), `old` can be read-only. Its `info` lines show whether
two `--no-clobber` uploads of one key at once can both write it. Use buckets that hold nothing you need, and add what
passed to that page's table of moves tested.

**Real restores** (`awsrestore_test.go`) cost money, so they run only where the workflow asks for them. Each run
uploads its own objects of a few bytes straight into an archive class (a PutObject with the storage class archives at
once), so nothing shared is restored and a run can be repeated at once, with no reset:

- `TestAWSRestore` (`S3KOR_AWS_RESTORE=1`: the nightly, by-hand and release runs, not a push's): uploads
  `restore/RUN/glacier.txt` as `GLACIER`, checks that `cp` fails it as archived and `cp -r --skip-archived` on the
  run's prefix skips it, restores it at tier `Expedited` for 1 day, checks that a second `restore` finds it in
  progress, waits for it (1 to 5 minutes; 10 at most, ending a minute before the test binary's `-timeout`), reads it
  back with `cp`, checks that `restore` then finds it already restored, and deletes it. S3 may refuse Expedited when
  it has no capacity (`GlacierExpeditedRetrievalNotAvailable`): the test then skips.
- `TestAWSRestorePending` (`S3KOR_AWS_RESTORE_PENDING=1`: the nightly and by-hand runs, one at a time) keeps its state
  in the bucket, so never set it on your own machine, where it would race CI's runs over that state. Each run checks
  every object under `restore/pending/` not yet tagged `s3kor-checked`: once restored, it's read back and `restore`
  finds it already restored; one whose restore is still in progress 3 days after upload fails the test, naming it.
  Either way it's then tagged (`ok` or `failed`), so it's checked once, and the bucket's expiry removes it. One with no
  restore asked for is asked again if under a day old (the run that uploaded it died), and otherwise tagged `unchecked`
  (its restored copy expired before a run checked it, after missed nights). When the newest object there is over 6.5
  days old (or there is none), the run uploads a new `DEEP_ARCHIVE` object and asks for a `Standard` restore (up to 12
  hours) for 2 days, which a later night's run checks: about once a week. If S3 refuses that restore with
  `AccessDenied`, the run deletes the object again, so it doesn't hold back the next upload.

Both skip while the test account has no `restore` bucket, or while S3 refuses their `RestoreObject` with `AccessDenied`
(an `AccessDenied` from anything else fails). Once both are in place, set the `aws-integration` environment's variable
`S3KOR_AWS_RESTORE_READY` to `1`: those skips are then failures, so a deleted bucket or a narrowed policy can't pass as
a skip, release runs included. The role needs `s3:RestoreObject` on that bucket only, as well as what it has on every
test bucket (`s3:ListBucket`, `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:GetObjectTagging` and
`s3:PutObjectTagging`). A run with `TestAWSRestore` costs about US$0.012, nearly all of it the Expedited restore request
(ap-southeast-2 list price, December 2026); the weekly `DEEP_ARCHIVE` object adds well under a cent.
Intelligent-Tiering's archive tiers aren't tested on real S3: an object reaches Archive Access only after 90 days
without access.

**SSE-KMS** (`awskms_test.go`): `TestAWSKMS` uploads, in one part and in several, and copies with `--sse aws:kms`, then
with `--sse-kms-key-id alias/aws/s3`, and copies the 5.5 GiB object in parts with the first. Both use the account's
AWS-managed key, `aws/s3`, which has no monthly charge. The role has no KMS permission, on purpose: the tests rely on
that key's own policy letting the account's principals use it through S3. `TestAWSKMSBucketDefault` uploads, in one part
and in several, and copies to the `kms` bucket, which defaults to SSE-KMS under the same key: without `--sse` each
object gets `aws:kms`, the bucket's default, and with `--sse AES256` it gets `AES256`. It doesn't copy in parts there,
and without the bucket it fails rather than skips.

**The benchmark project's lock** (`awscodebuild_test.go`): `TestAWSCodeBuildLock` checks that AWS refuses the role a
CodeBuild build ("Benchmarks on CodeBuild" below) with another compute type or log settings: a sample of the denied
overrides, on `s3kor-bench-medium` only. If one starts anyway, the
test stops it at once and fails. It runs only in GitHub Actions, since other credentials might really start one.

**Object Lock** (`awslock_test.go`): `TestAWSObjectLock` uploads to the `lock` bucket in one part and in two, copies an
object there from `main`, and checks that `head` shows each one's lock: `GOVERNANCE`, by the bucket's default, until
about a day after the upload. `rm` then adds a delete marker, and `rm --version-id` and `rm --all-versions` of the
locked version are refused by S3, which s3kor must report as a failure (exit 1). The role may read a lock
(`s3:GetObjectRetention`), but not set, change or bypass one, so a run can't lock anything for longer. Each run leaves
three objects, about 5 MiB in all, under a prefix of its own. The bucket, like the others, is set up outside this
repository: versioned, Object Lock on with a default retention of `GOVERNANCE` for 1 day, and lifecycle rules that
expire objects after a day, noncurrent versions a day later, and then their delete markers. Without the bucket, or the
role's permission, the test fails rather than skips.

**A slow limit** (`awsbandwidth_test.go`): `TestAWSMaxBandwidth` uploads 12 MiB to `main` in three parts at once, then
downloads it in one request, at `--max-bandwidth 256KB/s`: about 48 seconds each way, over twice the 20 seconds or so
that S3 lets a connection sit idle. It checks the content, and that neither took less time than the rate allows. A
connection that S3 dropped and s3kor tried again doesn't fail it, but shows in its log, which has the time and the
retries.

Not covered, on purpose: `--acl` (the buckets have ACLs off), `--no-sign-request` (it would need a public bucket),
`--accelerate`, a customer-managed KMS key (it costs money every month), Object Lock's `COMPLIANCE` mode and legal holds
(they could leave objects nobody can delete), and `--dest-profile` across accounts.

### The staging bucket's golden set

The tests start from a **golden set** of objects in the read-only `staging` bucket, which each run copies into its
own prefix by server-side copy, so nothing big crosses the network.

The golden set is defined in code, not stored: [internal/stagingset](internal/stagingset/stagingset.go) names each
object, its size, headers, metadata, tags and storage class, and generates its content, the same bytes every time.
[manifest.json](internal/stagingset/manifest.json) records each object's size and SHA-256, so a copy can be checked
without the objects ever being in the repo. Its test fails if the manifest and the generator disagree.

| Prefix | What | Why |
|---|---|---|
| `golden/` | a small tree, keys with a space, UTF-8, `?`, `#`, `%2F` and `+`, an object with headers, metadata and tags, a 5 MiB object and a 12 MiB one in two parts with a CRC32 checksum | what each run copies |
| `big/` | one 5.5 GiB object | a server-side copy over 5 GiB, which must go in parts (UploadPartCopy) |
| `archive/` | one 64-byte `DEEP_ARCHIVE` object | what s3kor does with an archived object ([issue 187](https://github.com/sethkor/s3kor/issues/187)); never copied |
| `bench/` | one 5.5 GiB object, the same bytes as the one in `big/` | the benchmarks' server-side copy, so that a benchmark and `TestAWSBigCopy` never read the same object ([issue 246](https://github.com/sethkor/s3kor/issues/246)) |
| `listing/` | 274,512 1-byte objects in eight layouts ([listing.go](internal/stagingset/listing.go)) | the listing benchmark (below); the tests never touch it |

The listing set is made by a rule (folder and key names, and counts), so the manifest holds only its key count and a
SHA-256 of its sorted keys, not an entry per object.

**Seeding it**, once, and again whenever the manifest changes: with credentials that may write to the staging bucket
(the tests' own role may only read it), and the aws CLI:

```
export AWS_PROFILE=ADMIN_PROFILE   # a profile that may write to the staging bucket
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
go run ./tools/stagingset seed -bucket sethkor-s3kor-test-staging-$ACCOUNT_ID
go run ./tools/stagingset verify -bucket sethkor-s3kor-test-staging-$ACCOUNT_ID
```

from the repo's root, with `ADMIN_PROFILE` replaced by your profile's name.

`seed` uploads every object with `aws s3api`, over any object already there: about 145 MiB in all, since each 5.5 GiB
object is joined in the bucket from 88 copies of a 64 MiB block, which it then deletes, even if that fails. `seed -key
KEY` does one object, and `seed -listing` only the listing set. After the golden set, `seed` syncs the listing set
with `aws s3 sync --size-only --delete` from a local folder of the 274,512 1-byte files: the first time that's 274,512
PUTs (at US$0.0055 per 1,000 PUT or LIST requests in ap-southeast-2, AWS's price list of 2026-12-14, checked
2026-12-19: about US$1.51, A$2.54 incl. GST, and 25 to 40 minutes), and after that only the keys missing or no longer
in the set (`twohuge`, added last, is 40,000 PUTs: about US$0.22). Storing the two 5.5 GiB objects costs about
US$0.28 a month (US$0.025 per GB-month). `verify` checks that the bucket holds the set and nothing else, each object's
size, headers, metadata, tags, storage class, part count and whether it has a CRC32 checksum, and downloads every
object up to 64 MiB to check its SHA-256; it says which key is wrong. Under `listing/` it checks the key count and
checksum against the manifest, and that each object is 1 byte. A key dropped from the golden set has to be deleted by
hand (`verify` lists it); under `listing/`, `seed` deletes it. `DEEP_ARCHIVE` is billed for at least 180 days, so
overwriting the archived object early bills the rest of them: a fraction of a cent.

After changing the set: `go run ./tools/stagingset manifest > internal/stagingset/manifest.json`, commit it, and seed.

### Test timings

An early, approximate sign that a change made something slower, on every real-S3 run, `itest/` pushes included.
The job keeps each passing test's seconds (top-level tests and subtests, from the `-v` output) as its `test-timings`
artifact (90 days; only a run that succeeded, below), and compares them with each test's median in the last 5
successful `master` runs' artifacts. A test more than 2× **and** more than 10 seconds slower than its median gets a
warning in the log and a table in the job summary. It never fails the run: the tests run 8 at a time against real S3
from a shared runner, so their timings are noisy. With no earlier `master` run's timings to read, it only says so
([tools/benchgate/timings.go](tools/benchgate/timings.go); `go run ./tools/benchgate -timings tests.txt`).

### Benchmarks

`TestAWSBench` (`awsbench_test.go`) times s3kor's own commands against real S3, to catch a release that makes s3kor
slower: **nightly** on `master`, **by hand** (**Actions → Integration (AWS) → Run workflow**, on any branch), and in
a **release that asks for them** (`benchmark`, below). Not on a push (the maintainer, 2026-12-21, departing from
issue 198's "every run"): they took about 35 minutes then, too long for a push's run. In CodeBuild now, a
nightly run's or a release's take about 12 minutes, and a by-hand run's, which has five more (below), 18 to 20. They
run in the `benchmarks` job, after the tests pass, timing the s3kor command alone, without the setup or the aws CLI's
checks.

**An A/B, not absolute times.** Timed on GitHub's runners against the buckets in ap-southeast-2, the same build's
times moved by a third from one run to the next (the runner's US region varies, about 200 ms from the buckets), so a
comparison with another day's run measured mostly the runner. So each run times two binaries in the same job: this
commit's build and the **base**, the newest release tag in its history (a by-hand run's `base` input, a tag or commit,
replaces it). It runs in **rounds**: each round runs every operation once on each binary, the two taking turns at
going first, 5 rounds (3 for the 5.5 GiB copy and the 4 GiB benchmarks), so both binaries see the same network and S3
within seconds of each other. The gate compares the two medians. Without a base (no release tag yet), the run only
records its times.

**One benchmark at a time, everywhere.** The `benchmarks` job and
[bench-listing.yml](.github/workflows/bench-listing.yml) share one concurrency group, `s3kor-benchmarks`, with `queue:
max`: whichever workflow, branch or release starts one, it waits for the one running, and up to 100 waiting runs keep
their places (GitHub's default would cancel all but the newest). The tests themselves still overlap with other runs'
(they share the account's S3, not the benchmarks' prefixes); each benchmark run records how many other Integration
(AWS) runs were in progress when it started and when it ended, so a noisy result can be told apart. It has its own run
ID (`r<run>-<attempt>-b`), so its cleanup and the tests' never touch each other's prefixes.

Each operation is chosen to time s3kor's own work (parts in flight, many objects at once, listing and comparing),
not one request's round trip; MiB/s is given only from 32 MiB up.

| Operation | What it measures | Size | Rounds | Gated |
|---|---|---|---:|---|
| `copy-5.5GiB-server-side` | a multipart server-side copy (UploadPartCopy) at s3kor's own part size, staging to main | 1 object, 5.5 GiB | 3 | no: recorded only (with the 5 GiB parts of v0.31.1 and earlier, its times varied by a third from run to run) |
| `upload-128MiB` | a multipart upload | 1 object, 128 MiB | 5 | yes |
| `download-128MiB` | a ranged, parallel download | 1 object, 128 MiB | 5 | yes |
| `upload-1000-small` | `cp -r` up of many small files | 1,000 × 1 KiB, in 10 folders | 5 | yes |
| `download-1000-small` | `cp -r` down of many small objects | 1,000 × 1 KiB | 5 | yes |
| `copy-1000-small-s3-to-s3` | `cp -r` S3 to S3 of many small objects (CopyObject) | 1,000 × 1 KiB | 5 | yes |
| `rm-1000-small` | `rm -r --all-versions` of many objects | 1,000 objects | 5 | yes |
| `sync-up-1000-small` | `sync` up to an empty prefix | 1,000 × 1 KiB | 5 | yes |
| `sync-unchanged-1000-small` | a `sync` that copies nothing: listing and comparing alone | 1,000 × 1 KiB | 5 | yes |
| `copy-1000-small-two-profiles` | `cp -r --dest-profile` between two buckets, main to scratch: each object downloaded and uploaded, through two clients | 1,000 × 1 KiB | 5 | no: by-hand runs in CodeBuild only |
| `mv-1000-small-two-buckets` | `mv -r` between two buckets, main to scratch: a CopyObject, mv's two checks and a DeleteObject for each object | 1,000 × 1 KiB | 5 | no: by-hand runs in CodeBuild only |
| `upload-4GiB` | one huge upload, from a sparse file | 1 object, 4 GiB | 3 | no: by-hand runs in CodeBuild only |
| `download-4GiB` | one huge download, to `/dev/null` | 1 object, 4 GiB | 3 | no: by-hand runs in CodeBuild only |
| `copy-4GiB-two-profiles` | `cp --dest-profile` of one huge object, main to scratch: each part downloaded and uploaded | 1 object, 4 GiB | 3 | no: by-hand runs in CodeBuild only |

**The last five run only in a by-hand run in CodeBuild** ([issue 430](https://github.com/sethkor/s3kor/issues/430);
for `run-bench.sh`, with `S3KOR_AWS_BENCH_EXTRA=1`), not in the nightly runs or a release's, nor on GitHub's runner:
they make each round longer, and a run stops before a round it couldn't finish inside Go's timeout, so far from the
buckets they could leave every benchmark fewer rounds. The same guard applies in CodeBuild, where Go's timeout is 35m:
the first by-hand run with them there, [run 52871161438](https://github.com/sethkor/s3kor/actions/runs/52871161438) of
2026-12-31, took 13 minutes 35 seconds with every round (5, and 3 for the 5.5 GiB copy), base binary's build included,
before the 4 GiB ones were added. With them, the two runs of every benchmark that day took 19.4 and 17.8 minutes
([52922516263](https://github.com/sethkor/s3kor/actions/runs/52922516263) and
[52924084242](https://github.com/sethkor/s3kor/actions/runs/52924084242)), and kept every round. A run that loses a
round says so in its log, and its table shows fewer samples. The
nightly ones, but for the 5.5 GiB copy, work in one bucket, so they can't show a change to how connections are kept
between two hosts, or to `mv`'s round trips; the two-bucket ones can, for a pull request that changes either. Each
`mv` sample moves a tree of its own, uploaded before it, untimed. The 4 GiB ones show a change to how many parts one
object has in flight, which 128 MiB, over in about half a second beside the buckets, is too short for. They keep the
disk out of the time: the file uploaded is sparse, and the download goes to `/dev/null`. All five are recorded, not
gated, and have no trend (no nightly run times them); [the trend page](#the-trend-page) shows their newest results on
`master`.

**Peak memory:** each benchmark also records the most memory a sample of each binary held (`peak_mib`, `base_peak_mib`:
Linux's high-water mark of the resident set, read every 20 ms, so a command over in a few hundredths of a second may
show a little less than it held). It is shown, never gated.

Listing is benchmarked by [bench-listing.yml](.github/workflows/bench-listing.yml) (below), branch against `master`,
so `ls-listing-big` and `du-listing-big` are no longer here. The 5.5 GiB copy reads `bench/5.5GiB.bin`, an object of
its own, not the one `TestAWSBigCopy` copies. The names are what `gate.json` and every `benchmarks.json` know them by:
renaming one starts its history again.

- **The gate** ([tools/benchgate](tools/benchgate), settings in [gate.json](tools/benchgate/gate.json)): a gated
  benchmark is over the line when its median is more than **1.25×** the base binary's (`ratio`; a benchmark's own
  `ratio` in `gate.json` replaces it). In a release, once `gate.json` enforces, one over the line runs again (3
  rounds, A/B again), and only slow twice counts. Holes count as a slowdown too, so none slips through unseen: a gated
  benchmark not timed, one not timed on the base binary, and a base that couldn't be found or built. Until
  `gate.json`'s `enforce` is `true`, any of these is a warning; then it stops the release before anything is tagged,
  unless the release is run with `accept-slower` (below). The same goes for anything else that leaves nothing to
  compare (benchmarks that failed or timed out, an unreadable `gate.json`): a warning while the gate only warns, never
  a block with `accept-slower`.
- **The trend**, a warning only: each benchmark's median against the median of the last 7 successful nightly runs'
  medians, counting only runs from the same place (GitHub's runners, or the same CodeBuild project). More than 1.5×
  it (`trend_ratio`) is a warning in the log and the table; it never blocks. It shows a slow drift that each A/B,
  against the last release, can't.
- **Starting out:** the gate warns only, until enough clean A/B runs show where the ratio sits
  ([issue 204](https://github.com/sethkor/s3kor/issues/204)): [tools/benchgate/nightly.sh](tools/benchgate/nightly.sh)
  prints each benchmark's spread and its highest ratio from the nightly runs' artifacts. Then `ratio` is set above
  that and `enforce` turned on.
- **Every benchmarked run:** a table in the job summary: each median, the base's, their ratio, the trend, and where
  it ran (GitHub or CodeBuild, the location, project and compute type, the base, and the runs in progress).
- **Only a run that succeeded is recorded** ([issue 243](https://github.com/sethkor/s3kor/issues/243)): its results
  (`run.jsonl`, `benchmarks.json`, `benchmarks.md`, `context.json`) are kept as the run's `benchmarks` artifact for
  90 days, and its test timings as `test-timings`, uploaded last, only when everything before them passed (the
  benchmarks only when every one was timed). A failed, cancelled or timed-out run's numbers are in its job summary
  only. A re-run's attempt replaces the last attempt's artifacts, and every lookup (the trend, the test timings,
  `nightly.sh`) reads a successful run's artifact only if its latest attempt uploaded it
  ([fetch-artifact.sh](tools/benchgate/fetch-artifact.sh)).
- **A release with `benchmark` ticked** gets its results straight from the `benchmarks` job's outputs, that
  attempt's own, never an artifact: it attaches `benchmarks.json` (release assets don't expire, so those releases
  are the record) and puts the table in its release notes, if every benchmark was timed and the gate passed.

#### The trend page

The nightly runs' medians over time are published at <https://sethkor.github.io/s3kor/bench/>
([issue 429](https://github.com/sethkor/s3kor/issues/429)): one chart for each benchmark, this build's median against
the base binary's, and the newest night's ratios beside the gate's. It shows what the Trend column's 7 nights can't:
a slow drift over weeks, or a step at one commit. Below them is the weekly [listing benchmark](#listing-benchmark):
one chart for each layout, `du` on `master` against the newest release's, with `ls` (one page at a time, as the
benchmark's serial baseline) and `compare` in its table. The
benchmarks only by-hand runs time have a table, "On demand", under the newest night's
([issue 443](https://github.com/sethkor/s3kor/issues/443)): each one's newest result from a by-hand run on `master`,
with its date, run, commit and base, and no chart, since those runs are irregular and may differ in base.

- **What builds it:** [bench-trend.yml](.github/workflows/bench-trend.yml), every six hours, runs
  [tools/benchtrend/update.sh](tools/benchtrend/update.sh): it adds each successful nightly run it doesn't hold yet (the
  run's `benchmarks` artifact, so only nights where every benchmark was timed), each successful by-hand run on `master`
  (the same artifact) and each weekly listing run (its `benchmarks-listing` artifact, a failed run's too: a slower
  listing fails the run) to the histories, and [tools/benchtrend](tools/benchtrend) draws the page from them, as plain
  HTML and SVG with no outside script or font. It deploys with GitHub Pages, with [the website](#the-website), only when a run was
  added or there is a new release, on a push to `master` that changes the site's own files, or by hand (**Actions → Website →
  Run workflow**).
- **Where the histories live:** in the page itself: `history.jsonl`, one line a night (the run, its date and commit, the
  base, where it ran and each benchmark's two medians), `ondemand.jsonl`, the same for the by-hand runs, kept apart so
  they never enter the nightly charts, and `listing.jsonl`, one line a week (the same, with each layout's `ls`, `du` and
  `compare` medians). Each run reads the published ones back and deploys them again with the new runs, so nothing is
  written to the repository, no job has `contents: write`, and they outlive the artifacts' 90 days. Each deploy also
  keeps all three as the run's `bench-history` artifact (90 days; only one from a run whose deploy succeeded counts): if
  the page is gone (a 404), the next run starts from the newest of those and deploys it again, and with neither from the
  runs' own artifacts (the last 30 nights and 30 by-hand runs, and about 13 weeks, since artifacts are kept 90 days).
  Any other answer from the page, a history with fewer entries than that artifact's, or a line it can't read, fails the
  run and deploys nothing, so a damaged history never replaces a good one.
- **A run is added once.** Re-running a run that is already on the page doesn't change its line: the first attempt the
  page saw stays. A weekly or by-hand run whose files can't be read is skipped, with a warning for its first two days;
  after that each update still tries it, saying so only in its log, until its artifact expires or is deleted.
- **Which benchmarks are on demand** isn't listed anywhere: a by-hand run times the nightly ones too, and the table
  leaves out any that the newest night timed, or the last night before that run did. After taking one off the nightly
  run, wait for the next night before running it by hand, or that result is taken for a nightly one's and never shown.
  One removed from the code keeps its last row, with its date: there is no list to take it off, so dropping it needs a
  line in `onDemand` ([ondemand.go](tools/benchtrend/ondemand.go)) that skips its name.
- **A run that fails with "fewer than artifact":** just after a deploy it can be Pages' cache still serving the
  history from before it, and the next run passes. If it keeps failing, the published history really lost entries. To
  bring them back, turn Pages off (the page then answers 404), run the workflow by hand (its build starts from the
  artifact; its deploy fails), turn Pages on again and re-run that run's failed job. To accept the shorter history
  instead, delete every `bench-history` artifact that holds more entries than the page, not only the one named: the
  next run compares with the newest one left.
- **Runs from another place aren't drawn.** The charts show the nights (and the weeks) that ran where the newest one
  did (GitHub's runners, or the same CodeBuild project), as the Trend column counts them; the page says how many it
  left out, and they stay in the history.
- **To refresh the on-demand figures:** a by-hand **Integration (AWS)** run on `master` with `bench_where` set to
  `codebuild` (paid: "Benchmarks" above has the cost). The page picks it up within six hours.
- **Not on the page:** by-hand runs on other branches (they time code that may never merge), release and push runs,
  and nights or by-hand runs that failed.
- **Pages' settings** (the repository's, set once): **Settings → Pages → Source: GitHub Actions**. The
  `github-pages` environment GitHub then makes deploys only from `master`.
- **To see the page before a change merges:** `S3KOR_TREND_URL=https://sethkor.github.io/s3kor/bench/
  tools/benchtrend/update.sh /tmp/trend` builds it from the published history (it needs `gh`, logged in), and
  `go test ./tools/benchtrend` covers the history's rules and what the page draws.

#### The website

<https://sethkor.github.io/s3kor/> is README.md and `docs/` as a website, with a menu and a search
([issue 455](https://github.com/sethkor/s3kor/issues/455)). It shows **the newest release's docs**, not `master`'s, so a docs
change is on it after the next release: within six hours, or at once by hand (**Actions → Website → Run workflow**).

- **Adding a page:** list it in [docs/SUMMARY.md](docs/SUMMARY.md), the site's menu. CI fails if a page isn't there, if a
  relative link in README.md or `docs/` names a file that doesn't exist, or if one isn't written as `[text](target)`, the
  only form [tools/docsite](tools/docsite) rewrites. It doesn't check a link's `#heading`.
- **What builds it:** [tools/docsite/build.sh](tools/docsite/build.sh), in the same workflow as the trend page, as a
  repository has only one Pages site. It rewrites the links and runs [mdBook](https://rust-lang.github.io/mdBook/), pinned
  by version and checksum in [mdbook.sh](tools/docsite/mdbook.sh). Dependabot doesn't update that pin. CI's `test` on Linux
  builds the site too, on every pull request.
- **If its `docs` job keeps failing,** nothing is deployed and the trend page's histories wait. Mend it within 30 nights: an
  update looks back only 30 runs of each kind. After longer, set `S3KOR_TREND_RUNS` higher in
  [bench-trend.yml](.github/workflows/bench-trend.yml)'s build job for one run (the runs' artifacts are kept 90 days).
- **To see it before a release:** with mdBook installed, `tools/docsite/build.sh HEAD /tmp/site` builds the last commit's
  docs, in a folder that must not exist yet.

#### Benchmarks on CodeBuild

The benchmarks can run in an AWS CodeBuild build in ap-southeast-2, beside the buckets, instead of on GitHub's runner:
set `bench_where` to `codebuild` (a by-hand run's input, or the repository variable `S3KOR_BENCH_WHERE` for every run;
`github` is the default). The job then starts a build of the same commit
([tools/benchgate/codebuild.sh](tools/benchgate/codebuild.sh)), passing the commit, the run ID, the base commit, the
version and, for a second look, the operations; waits for it, polling every 30 seconds for at most 52 minutes (then
stops it); reads back what it wrote to S3; and goes on to the trend and the gate as on GitHub. The listing benchmark
uses the same project and settings ("Listing benchmark" below). Both run the same script,
[tools/benchgate/run-bench.sh](tools/benchgate/run-bench.sh), which builds the base binary, runs `TestAWSBench` with
it, and writes `bench/run.jsonl`, `context.json`, `benchmarks.json` and `benchmarks.md`.

The project (`s3kor-bench-medium`, a `general1.medium`), its role and its buildspec are set up outside this
repository. The job overrides environment variables only (the role is denied the compute type, image, source and the
rest), and the build fetches the commit named in `S3KOR_SHA`, a full 40-hex commit. Its build timeout is 45 minutes
and its queued timeout 5, so the job waits at most 52 and sends `TestAWSBench` a Go timeout of at most 35m, leaving
the build time for its cleanup and its upload; a cancelled job's cleanup stops its build. Known limits: a by-hand
run of every benchmark takes 18 to 20 minutes, so on a smaller project the slowest benchmarks may be cut short (the
gate reports them as holes); and with no base (no release tag in the commit's history, or a base input that isn't a
tag or commit here) the build compares against the newest `vX.Y.Z` tag, where GitHub's runner compares against nothing.
Three repository variables (Settings → Secrets and variables → Actions → Variables) and one secret of the `aws-integration`
environment, the results bucket, a secret because its name holds the account ID (as `S3KOR_INTEGRATION_ROLE_ARN` is).
A release reaches it only because release.yml passes it to the called workflow by name, as it does the role's ARN: a
new CodeBuild setting kept as a secret needs the same.

| Name | What |
|---|---|
| `S3KOR_BENCH_WHERE` | `github` or `codebuild`: where nightly runs and releases benchmark, and where the listing benchmark runs (unset: `github`) |
| `S3KOR_BENCH_CODEBUILD_PROJECT` | the project, `s3kor-bench-NAME`; a by-hand Integration (AWS) run's `bench_project` input replaces it (the listing benchmark has no such input), and both jobs refuse any other pattern |
| `S3KOR_BENCH_RESULT_BUCKET` (environment secret) | the bucket builds write their results to: the test account's main test bucket, the only one the build may write results to |
| `S3KOR_BENCH_RESULT_PREFIX` | `bench-results` (or a prefix under it; the build refuses any other). Each build writes under `PREFIX/RUN/run/` (or `/confirm/`, or `/listing/`); the job reads them back at once, and the bucket's 1-day expiry removes them |

The job records the project and the build's compute type with each run. The integration role needs
`codebuild:StartBuild`, `codebuild:BatchGetBuilds` and `codebuild:StopBuild` on the `s3kor-bench-*` projects (with
explicit denies of `StartBuild`'s other overrides, of which `TestAWSCodeBuildLock` tries two, the compute type and the
log settings, on `s3kor-bench-medium` only) and
`s3:GetObject` and `s3:ListBucket` on the results prefix; the project's own role, what the tests' role has on the test
buckets and `s3:PutObject` on the results prefix. The build removes the test objects it made under its run's prefix
(`S3KOR_AWS_RUN`) when it ends, and the job's cleanup does it again; neither touches its results under
`bench-results/`, which only the bucket's expiry removes.

#### Cost

A single run (one binary, as before the A/B) cost about US$0.13 in S3 requests and data transfer out on GitHub's
runners (about 0.6 GB: the runner is outside AWS), about US$4 a month nightly; the PR that added the set
([PR 202](https://github.com/sethkor/s3kor/pull/202)) gives the sums. An A/B run times two binaries in 5 rounds
rather than one in 3, so it costs about 3× that: about US$0.40 a run on GitHub's runners, about US$12 a month nightly,
plus each benchmarked release. On CodeBuild the data stays in the Region, so there is no transfer out. Besides the
S3 requests, the build's minutes are billed: US$0.01 each for `general1.medium` (ap-southeast-2 list price, December
2026), so at most US$0.45 for a build that uses all of its 45 minutes. A second look is a build of its own.
The two-bucket benchmarks of by-hand runs add about US$0.18 of requests to an A/B run (half that with no base
binary), an estimate from those prices: about 30,000 PUT and COPY requests (each `mv` sample's tree is uploaded
first) at US$0.0055 per 1,000, the GET, HEAD and DELETE requests coming to about a cent; nightly, that would be about US$5.50
a month in requests, before the build's extra minutes. The three of 4 GiB add about US$0.06 of requests to an A/B run,
by the same prices: about 10,700 PUT requests, a part each at 5 MiB, for 13 uploads of 4 GiB (6 timed uploads, 6 copies
and the object the others read); CodeBuild is in the buckets' Region, so there is no transfer to pay for.

To run the benchmarks yourself, as the tests above, from the repo's root (`S3KOR_BENCH_BASE` names the base, a tag or
commit; leave it out for no A/B; `S3KOR_AWS_BENCH_N` sets the rounds, 5 by default; `S3KOR_AWS_BENCH_OPS`, a
comma-separated list, makes it a second look at only those, appended to `bench/confirm.jsonl` and nothing else):

```
S3KOR_BENCH_BASE=v1.2.3 tools/benchgate/run-bench.sh
```

It writes `bench/benchmarks.md` and `bench/benchmarks.json`. `go run ./tools/benchgate -run bench/run.jsonl` compares
a run's lines (yours, or from a run's artifact) again; `-trend` adds a nightly run's `benchmarks.json`.

Listing a large key set is benchmarked separately, branch against `master` (below).

### Listing benchmark

[bench-listing.yml](.github/workflows/bench-listing.yml) times s3kor listing each layout of `listing/`: a branch's
build against `master`'s, on GitHub's runner as the integration tests' role (read-only on staging), or in CodeBuild as
the project's role (below; the integration role then only starts the build and reads its results). Run it by hand
(**Actions → Benchmark listing → Run workflow**, with the branch's name), and before a release that changes how s3kor
lists. To measure what a change already on `master` did, run it on a branch at the commit before the change with
**`baseline`** ticked: the ref is then the old code, so being slower than `master`, or over a `Faster` bound (below),
is marked in the table but doesn't fail the run, and the summary says which side is the old code. The base is always
today's `master`, so the run measures everything merged since that commit, not that change alone. A push to `master` or
an `itest/` branch (the only ones the `aws-integration` environment takes) that changes the benchmark (the workflow,
[tools/benchlisting.sh](tools/benchlisting.sh), [run-bench.sh or codebuild.sh](tools/benchgate) or the layouts) runs it
too, on the pushed commit; an `itest/` branch's changes are those since it left `master`. It shares the benchmarks'
concurrency group, so it never runs beside a benchmark.

It also runs every week (Sunday 19:43 UTC), `master` against the last release: a push that changes only the code that
lists isn't benchmarked, so a slowdown from it, or from an updated dependency, shows there. That run fails under the
same rule as any other (below), so a smaller slowdown, or one on a layout that takes well under half a second, shows
only in its table and, over the weeks, on [the trend page](#the-trend-page). When nothing has been merged since the last
release, both sides are the same code, and the run shows how much S3 itself varies. Below, "the branch" is `master` in
this run, and "`master`" the last release.

Where it runs follows the repository variable `S3KOR_BENCH_WHERE`, as the benchmarks do ("Benchmarks on CodeBuild"
above): `github` (the default) on GitHub's runner, where the WAN to ap-southeast-2 is in the times, or `codebuild` in
the CodeBuild project `S3KOR_BENCH_CODEBUILD_PROJECT`, beside the buckets. Either way, the run's own commit's
`run-bench.sh`, in listing mode, builds both commits and runs that commit's `benchlisting.sh` on them, writing the
table to `bench/listing.md`, its medians to `bench/listing.json` and where it ran to `bench/context.json`. For
CodeBuild the job runs `tools/benchgate/codebuild.sh listing 52`, which passes the build `S3KOR_BENCH_MODE=listing`,
the branch's commit as `S3KOR_BENCH_REF` and `master`'s as `S3KOR_BENCH_BASE` (both full 40-hex commits; anything else
is refused), with the run's own commit as `S3KOR_SHA` (and `S3KOR_BENCH_BASELINE=1` for a baseline run), and reads the
files back under the results prefix's `RUN/listing/`.

Either way the table and where it ran are in the job's log and its summary, and the three files are kept as the run's
`benchmarks-listing` artifact for 90 days: on every run that got as far as its medians, one that failed on them too.
That differs from the `benchmarks` artifact, since no gate compares with this one; the trend page draws the weekly runs'
from it. `tools/benchgate/fetch-artifact.sh RUN benchmarks-listing DIR` reads it back, if the run's latest attempt
uploaded it.

Each layout is listed 3 times, taking turns run by run: one page at a time on the branch (`ls --no-parallel-listing`, the
serial baseline that the `Faster` bounds below are fractions of), `ls` on the branch and on `master`, `du` on each, then
`compare` of the layout with itself on each. `compare` lists both sides as
`sync` does and copies nothing, so it times `sync` with nothing to copy: since the merge-join
([issue 211](https://github.com/sethkor/s3kor/issues/211)) it joins the two listings, serially or folder by folder as
each side's first page decides, where before it held the destination's whole listing. The job summary has the
medians; the job fails if `ls`, `du` or `compare` on the branch is slower than on `master` by more than 10% and more than
half a second on any layout (the floor keeps jitter on the short layouts from failing a run), or if any listing gives
the wrong number of keys.

Then each layout is listed once more with `ls`, `du` and `compare`, with `--debug`, on the branch, untimed. With `--debug`,
s3kor logs every listing request as `list request` (listtrace.go): its prefix, delimiter and start-after, whether it
continued a listing, its keys and folders, when it started and how long it took, and whether its connection was new
(with its TLS handshake's time). A second table counts those requests by kind (the first page, a level's delimited
listings, folders, listings from a start-after (a flat layout's key ranges), serial pages) with their median latency,
the requests on new connections, and when the first started and the last ended: where a layout's time goes. A layout the
parallel listing must speed up has a `Faster` bound ([listing.go](internal/stagingset/listing.go)): the job also fails
if `ls`, `du` or `compare` on the branch takes more than that fraction of its time one page at a time, so a threshold that judges a level mostly small too early, and lists it serially, fails the run instead of
passing as no slower than `master`. Such a layout with no trace fails too, unless it's a baseline run of a branch that
traces nothing at all.

What `du` should do with each, in a build with the parallel listing ([PR
194](https://github.com/sethkor/s3kor/pull/194); before it, `du` lists every layout serially), where "`ls`" is one page at a
time:

| Layout | Keys | What `du`'s parallel listing should do |
|---|---|---|
| `listing/big/` | 16 folders of 6,250 | list the folders at once: several times as fast as `ls` (`Faster`: 0.5 of `ls`) |
| `listing/flat/` | 20,000, no folders | list several key ranges at once: faster (`Faster`: 0.7) |
| `listing/flat` | the same objects, its prefix given without the `/` | find the one folder, then list several key ranges at once: faster (`Faster`: 0.7) |
| `listing/mixed/` | 1 folder of 2,000, then 3,000 folders of 1 | list serially, with folders alongside it until they turn out small: about the same |
| `listing/tiny/` | 5,000 folders of 2 | list serially (the first page is in 500 folders): about the same |
| `listing/smallfirst/` | 1 folder of 2,000, 12 folders of 1, then 24 of 1,000 | list the folders of 1,000 alongside: faster, though the first folders listed are small (`Faster`: 0.6) |
| `listing/medium/` | 1 folder of 2,000, then 200 folders of 150 | list the folders alongside (each over 100 keys, so not small): faster (`Faster`: 0.6) |
| `listing/loosefirst/` | 1,500 in no folder, then 16 folders of 2,500 | list several key ranges at once, since the first page is in no folder, split where its folders begin: faster (`Faster`: 0.6) |
| `listing/loosefirst` | the same objects, its prefix given without the `/` | find the one folder, then the same: faster (`Faster`: 0.6) |
| `listing/twohuge/` | 2 folders of 20,000 | list several key ranges of each folder at once: faster (`Faster`: 0.45; one folder to a worker takes about half) |

`compare` should be about as fast as on `master` on big (folder by folder) and tiny (serially: its first page
says so), and within flat's `Faster` bound, as it joins that by key range (joinranges.go). It does the same from above
flat's folder, once it has found that. mixed goes folder by folder until 32 folders are
joined and its one-key folders prove small, then serially: about 60 ms more than one page at a time. On smallfirst and medium,
`compare` lists the big folders folder by folder, as `du` does, within their `Faster` bounds; it judges on as many
folders as `du` (`minFoldersToJudge`), since smallfirst's first 13 folders are mixed's, and its one-key folders finish
first. It joins loosefirst by key range, as flat, from above its folder too, and goes folder by folder on twohuge, with
each folder's key ranges shared out as `du` does.

`ls` itself goes by key range on every layout, printing in key order (listordered.go;
[issue 425](https://github.com/sethkor/s3kor/issues/425)), and is held to the same `Faster` bounds. The five pages of mixed
are too few to gain from it.

A run makes about 20,000 LIST requests, about US$0.11.

### rm benchmark

[tools/benchrm.sh](tools/benchrm.sh) times `aws s3 rm --recursive` against `s3kor rm -r` at two `-c` values. It is run **by hand
only**, and no workflow should call it: every delete uses up a copy of the test objects, and each copy is paid for.

It needs an unversioned bucket kept for it, holding nothing else, and a source in another bucket. The staging bucket's
`listing/big/` (100,000 one-byte objects) will do. With credentials that may read the source, and write to, delete from,
list the versions of (`s3:ListBucketVersions`) and read the versioning of (`s3:GetBucketVersioning`) the test bucket:

```
export AWS_PROFILE=PROFILE AWS_REGION=ap-southeast-2
tools/benchrm.sh copy s3://STAGING_BUCKET/listing/big/ TEST_BUCKET ./s3kor   # 9 copies, each compared with the source
tools/benchrm.sh time TEST_BUCKET ./s3kor 100000                             # 3 rounds of 3 deletes, one copy each
```

- **`-c`:** 3 and 30 (the default) unless `S3KOR_BENCH_C` says otherwise, say `S3KOR_BENCH_C="3 100"`. With v0.28.0,
  3 was about 7 times as fast as 30; since v0.29.0, whose deletes adapt to throttling, they're close
  ([issue 342](https://github.com/sethkor/s3kor/issues/342)).
- **Time:** about 5 minutes to copy, and about 30 to delete, from 14.5 ms away (v0.29.0, 2026-12-24). Keep the
  machine awake. The deletes are 30 s apart (`S3KOR_BENCH_PAUSE`).
- **Cost:** about US$5 a run: 900,000 copies at US$0.0055 per 1,000 (ap-southeast-2 list price, December 2026). Deletes are free.
- **Afterwards** a complete run leaves the bucket empty, ready for the next. One that stopped leaves copies behind: check with
  `s3kor du s3://TEST_BUCKET/`, then `s3kor rm -r --all-versions s3://TEST_BUCKET/`
  (which needs `s3:DeleteObjectVersion` too).
- Use a release binary, and note its version, the aws CLI's, the object count, total size and region with the results.

## Releases (maintainers)

Versions follow [semver](https://semver.org/), where only a major version may break something from 1.0. For 0.x, where
semver promises nothing, the rule here is that a minor version may and a patch version never does. The version number
is the breaking-change signal, so there is no separate notice in the release notes. What a user has to do about a
breaking change goes in the docs, on the page of what it changes (**Upgrading**).

Releases come only from `master`, and only the repository owner makes one: **Actions → Release → Run workflow** on
`master` with a version such as `v0.1.0`. A tag push on its own releases nothing, and the workflow refuses anyone
else, any other branch, or a version that isn't above the last tag. It runs the CI checks again on that commit, then
the real-S3 integration tests (above; `integration-aws.yml`, called from `release.yml`), and only if both pass does
the workflow tag it. Releases are frequent, so the benchmarks run only in a release with **`benchmark`** ticked (about
12 minutes more in CodeBuild; the maintainer, 2026-12-21): then the release goes ahead only if, once `gate.json` enforces, no
benchmark is slower than on the last release's binary, timed beside it (the gate, above). A release with benchmarks
that is meant to be slower is run with `accept-slower` set to the reason; its release notes then name the slower
benchmarks and give that reason. Leave it empty otherwise. GoReleaser then builds the binaries, archives and
`checksums.txt`, writes the release notes from the merged pull requests' titles (grouped by `.github/release.yml`). A
signed build provenance attestation is attached as `s3kor.sigstore.json` (README.md, "Verifying a download", says how
to check it), with `benchmarks.json` and its table in the notes in a release with benchmarks, the release is
published, and only then is the Homebrew cask (`Casks/s3kor.rb` in sethkor/homebrew-tap) updated. While the tap still
has the old `Formula/s3kor.rb`, that step then adds `"s3kor": "s3kor"` to the tap's `tap_migrations.json` (which moves
formula installs to the cask on their next `brew update`, where the user trusts the cask) and deletes the formula,
once. Then the Scoop manifest goes to the same repository as `bucket/s3kor.json`. Last, the winget manifest GoReleaser
wrote (`dist/winget/manifests/s/sethkor/s3kor/<version>/`, three files) is pushed as one commit, on the fork's own
`master`, to a branch `s3kor-<version>` of the fork of microsoft/winget-pkgs that the account named in the `release`
environment's variable `WINGET_FORK_OWNER` owns, and a pull request to
microsoft/winget-pkgs is opened from it ("New package" the first time, then "New version"), its description following
winget-pkgs' pull request template, with only the true boxes ticked (the manifest isn't run through `winget validate`,
which needs Windows); a re-run that finds this version's pull request open moves it to the new commit and leaves its
description. Microsoft's checks take hours to days; `winget install sethkor.s3kor` gets the version once it merges.
Until Microsoft has accepted the package, a release whose "New package" pull request would sit beside another
version's still-open one opens none (a notice says so): the first release after Microsoft accepts the package brings
winget up to date. Until the variable and the secret `WINGET_GITHUB_TOKEN` are both set, that job does nothing but say
so in a notice. Once only, on that account's first pull request: Microsoft's CLA bot asks it to agree to Microsoft's
Contributor License Agreement in a comment, and the pull request waits until it has. The fork doesn't need syncing for
a release: its `master` can be behind microsoft's, but must have no commits of its own, or the job stops. It doesn't
build on microsoft's `master`, because GitHub won't let a token without the `workflow` scope make a branch that brings
in new or changed workflow files the fork lacks.

A run that fails after tagging leaves the tag. If it has no release yet, not even a draft, and no higher version has
been tagged since, the owner's "Re-run failed jobs" goes on from there. Otherwise delete any draft and release again
with the next version. If only the Homebrew step failed (the release is out), copy the cask from that step's log into
`Casks/s3kor.rb` in sethkor/homebrew-tap; a migration or formula delete that didn't happen is done by the next release.
The Scoop step runs even then. If it failed, copy the manifest from its log into `bucket/s3kor.json` there; if it
failed because the manifest lacks the amd64 or arm64 build, add that build to it first. If GoReleaser wrote no manifest
(the step says so), there's none in the log. Then the tap keeps the previous version's manifest, and the next release
replaces it (or write it by hand from the previous one, with this version, its URLs and the hashes from
`checksums.txt`). The winget pull request is a job of its own, which runs only once the release job has succeeded,
every step of it. If it failed, the owner re-runs that job alone ("Re-run failed jobs", within GitHub's 30 days; it
refuses anyone else): it still has this release's manifests, and moves on from whatever it had done. If it can't be
made to work, or the release job failed before it, leave it: the next release's pull request brings winget up to date.

So give a pull request a title that reads well as a line of release notes. Fix a mistake with a new version, not by
editing the release: with immutable releases on, a published release can't be changed. The Homebrew token (it
writes the Scoop manifest too) is a secret of the `release` environment, which only `master` can deploy to. So is
the winget token, `WINGET_GITHUB_TOKEN`: a classic token with only `public_repo` and no expiry, of the
maintainer's machine account, which owns the fork (the maintainer's decision, 2026-12-22). That account has Write here
and on other public repositories, so a leaked token, until someone revokes it, could:

- push branches to any of them; one pushed here (an `itest/` one, or one built on an older commit) can run its code in
  `integration-aws.yml` (and in `bench-listing.yml`, if it changes the listing benchmark) with the AWS test role and
  the B2 key ("A second provider" above). It has no `workflow` scope, so GitHub refuses it a push that adds or changes
  a workflow file;
- publish a release outside this workflow, here only on a tag that already exists. Such a release has no attestation
  from this workflow on `master`, so README.md's "Verifying a download" fails it.

It couldn't make a tag here, such as a high `v*` one, which `go install github.com/sethkor/s3kor@latest` would install:
the `release tags: creation` ruleset lets only administrators and deploy keys make one. It couldn't merge to `master`,
whose ruleset wants the maintainer's approval as code owner. The workflow gives the token to the winget job alone,
which runs on its own machine, uses no action and checks nothing out, so nothing the release job ran (GoReleaser, the
Go setup or attestation actions) can reach it.

If it may have leaked:

1. Delete it in that account's settings.
2. Look in every public repository where the account has Write for branches, tags and releases that nobody meant to
   make, and remove them. Deleting a tag needs an administrator, whom the `release tags` ruleset lets past.
3. For a bad version tag here (made with the deploy key below, or before the ruleset stopped it), deleting it doesn't
   take it out of the Go module proxy. Release a higher v0 or v1 version whose go.mod has a `retract` for both the bad
   version and itself, so `@latest` goes back to the last good one.
4. Check every workflow's runs here (the Actions tab, all workflows, not only `integration-aws.yml`'s) for branches
   nobody knows: any of them could have had the AWS test role, and after a leaked deploy key a run can be of a
   workflow the branch brought with it. If there was one, replace the B2 key: unlike the role's credentials, it
   doesn't expire.
5. Then make a new token and replace the secret.

The winget token has to be classic: opening the pull request writes to microsoft/winget-pkgs, and GitHub's docs list
contributing to public repositories the user isn't a member of as something a fine-grained token can't do.

The version tag is pushed with `RELEASE_TAG_KEY`, a secret of the same environment: the private half of a deploy key
with write access to this repository alone. Two rulesets cover every tag: `release tags` lets only administrators move
or delete one, and `release tags: creation` lets only administrators and deploy keys make one. They're apart because a
bypass covers its whole ruleset: in one, the key could move and delete tags too. It's a deploy key because GitHub
Actions' own token can't be let past a ruleset in a personal account's repository. Only the `tag` job gets it. Someone
who had it could make tags here and push branches, including, unlike with the winget token, ones that add or change
workflow files: such a branch runs a workflow of its own, which can ask for the AWS test role, the B2 key and any
permission of its `GITHUB_TOKEN`, though not for the `release` environment's secrets. So if it may have leaked, delete
the deploy key first, then do steps 2 to 4 above and make a new pair. Never add another deploy key with write access:
the creation ruleset lets them all make tags.

## Licence of contributions

s3kor is under the [GNU General Public License v3.0](LICENSE). By contributing, you agree your contribution is licensed
under it; there's no separate contributor agreement.
