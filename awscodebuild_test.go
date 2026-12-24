//go:build awsintegration

package main

import (
	"strings"
	"testing"
	"time"
)

// awsBenchProject is the one benchmark CodeBuild project the lock is tried on (CONTRIBUTING.md, "Benchmarks on
// CodeBuild").
const awsBenchProject = "s3kor-bench-medium"

// TestAWSCodeBuildLock: the tests' role may start a benchmark build, but not with another compute type or log
// settings: AWS must refuse each such StartBuild with an explicit deny. These two are a sample: the
// policy denies other overrides too, which this doesn't try. Only a real call shows that CodeBuild sets the
// condition keys the role's policy denies on. A refused call starts nothing and costs nothing. One that starts is
// stopped at once; if the job is killed first, the build ends itself in its first phase, having no S3KOR_SHA to fetch.
//
// Only in GitHub Actions, where the caller is that role: anyone else's credentials might really start a build.
func TestAWSCodeBuildLock(t *testing.T) {
	needAWS(t)
	if !awsInCI() {
		t.Skip("not in GitHub Actions, so not the tests' role: the build might start")
	}
	for _, c := range []struct {
		name string
		args []string
	}{
		{"compute-type", []string{"--compute-type-override", "BUILD_GENERAL1_LARGE"}},
		{"logs-config", []string{"--logs-config-override", "cloudWatchLogs={status=DISABLED}"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			// The token makes a repeated call, the aws CLI's own retries included, get the same build, not another.
			args := append([]string{"codebuild", "start-build", "--region", awsRegion,
				"--project-name", awsBenchProject, "--idempotency-token", awsRun + "-" + c.name,
				"--query", "build.id", "--output", "text"}, c.args...)
			refused := func(err error) bool {
				code := awsErrorCode(err)
				return code == "AccessDeniedException" || code == "AccessDenied"
			}
			out, err := awsOut(nil, args...)
			if err != nil && !refused(err) { // the answer may have been lost, and a build started: ask for its ID again
				t.Logf("StartBuild with %s, asking again: %v", c.args[0], err)
				out, err = awsOut(nil, args...)
			}
			if err == nil {
				awsStopBuild(t, strings.TrimSpace(string(out))) // before anything else
				t.Fatalf("StartBuild with %s was NOT refused: the benchmark project's lock doesn't hold", c.args[0])
			}
			if !refused(err) {
				t.Fatalf("StartBuild with %s: want AccessDenied. If AWS took the call and its answer was lost, a build may "+
					"be running in %s: look, and stop it.\n%v", c.args[0], awsBenchProject, err)
			}
			// Not merely a role with no StartBuild at all, which would be refused with or without the override.
			if !strings.Contains(err.Error(), "explicit deny") {
				t.Errorf("StartBuild with %s: refused, but not by an explicit deny, so this shows nothing about the lock\n%v",
					c.args[0], err)
			}
		})
	}
}

// awsStopBuild stops a build that should never have started, trying three times, and says so if it can't.
func awsStopBuild(t *testing.T, id string) {
	t.Helper()
	var err error
	for i := range 3 {
		time.Sleep(time.Duration(i) * 5 * time.Second) // none before the first
		if _, err = awsOut(nil, "codebuild", "stop-build", "--region", awsRegion, "--id", id); err == nil {
			t.Logf("stopped build %s", id)
			return
		}
	}
	t.Errorf("build %q in %s is STILL RUNNING, stop it by hand: %v", id, awsBenchProject, err)
}
