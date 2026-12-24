//go:build awsintegration

package main

import (
	"strings"
	"testing"
)

// awsBenchProject is the benchmarks' CodeBuild project (CONTRIBUTING.md, "Benchmarks on CodeBuild").
const awsBenchProject = "s3kor-bench-medium"

// TestAWSCodeBuildLock: the tests' role may start a benchmark build, but not with another compute type or log
// settings: AWS must refuse each such StartBuild with an explicit deny. Only a real call shows that CodeBuild sets the
// condition keys the role's policy denies on. A refused call starts nothing and costs nothing.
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
			// The token makes the aws CLI's own retries, after a lost answer, get the same build rather than another.
			out, err := awsOut(nil, append([]string{"codebuild", "start-build", "--region", awsRegion,
				"--project-name", awsBenchProject, "--idempotency-token", awsRun + "-" + c.name,
				"--query", "build.id", "--output", "text"}, c.args...)...)
			if err == nil {
				awsStopBuild(t, strings.TrimSpace(string(out))) // before anything else
				t.Fatalf("StartBuild with %s was NOT refused: the benchmark project's lock doesn't hold", c.args[0])
			}
			if code := awsErrorCode(err); code != "AccessDeniedException" && code != "AccessDenied" {
				t.Fatalf("StartBuild with %s: want AccessDenied. If AWS took the call and its answer was lost, a build is "+
					"running in %s: stop it.\n%v", c.args[0], awsBenchProject, err)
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
	for range 3 {
		if _, err = awsOut(nil, "codebuild", "stop-build", "--region", awsRegion, "--id", id); err == nil {
			t.Logf("stopped build %s", id)
			return
		}
	}
	t.Errorf("build %q in %s is STILL RUNNING, stop it by hand: %v", id, awsBenchProject, err)
}
