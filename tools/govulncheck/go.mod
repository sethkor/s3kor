// Pins the govulncheck that CI and make vuln build, where Dependabot can bump it. A module of its own, so that it adds
// nothing to s3kor's.
module github.com/sethkor/s3kor/tools/govulncheck

go 1.26.0

toolchain go1.26.12

require golang.org/x/vuln v1.11.0

require (
	golang.org/x/mod v0.44.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/telemetry v0.0.0-20261209163622-71384a4e5764 // indirect
	golang.org/x/tools v0.54.0 // indirect
)
