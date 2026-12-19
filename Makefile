.PHONY: build test integration lint vuln snapshot clean

build:
	go build -trimpath -o s3kor .

test:
	go vet ./...
	go test -race -count=1 ./...

# End-to-end tests against an S3 server: S3KOR_TEST_ENDPOINT, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be
# set, and the aws CLI installed (CONTRIBUTING.md, "Integration tests"). The timeout is above CI's 18 minutes: a
# local server can be slower.
integration:
	go test -tags integration -count=1 -parallel 8 -timeout 30m -v -run '^TestIntegration' .

lint:
	golangci-lint run ./...

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@latest ./...

# A local release build into dist/, nothing published. Releases are made with Actions → Release → Run workflow on
# master (CONTRIBUTING.md).
snapshot:
	goreleaser release --snapshot --clean --skip=publish

clean:
	rm -rf s3kor s3kor.exe dist/
