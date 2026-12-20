## What and why

<!-- What this changes, and the issue it fixes (Fixes #...) -->

## Testing

<!-- go test -race ./..., make integration (CONTRIBUTING.md, "Integration tests"), and anything you ran against a real bucket -->

## Checklist

- [ ] Tests added or updated for the new behaviour or the fixed bug ([CONTRIBUTING.md](https://github.com/sethkor/s3kor/blob/master/CONTRIBUTING.md))
- [ ] README updated for any new or changed flag
- [ ] A new AWS API call has its IAM actions in `iam_test.go`'s `iamActions` and in README's IAM permissions table, saying which command or flag needs them
