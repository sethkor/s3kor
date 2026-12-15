.PHONY: build test lint vuln snapshot clean

build:
	go build -trimpath -o s3kor .

test:
	go vet ./...
	go test -race -count=1 ./...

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
