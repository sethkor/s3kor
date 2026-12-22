//go:build awsintegration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// A move between two providers whose buckets have the same name (https://github.com/sethkor/s3kor/issues/214): AWS S3
// and Backblaze B2, with a key made for it (S3KOR_B2_KEY_ID and S3KOR_B2_KEY; skipped without them). CONTRIBUTING.md says
// how the B2 side is set up.
const (
	// awsTwoName is the bucket on both sides. In AWS the test makes it if it isn't there, and leaves it, since a
	// deleted bucket's name can't be relied on to be free again: each run works under its own prefix and empties that.
	awsTwoName = awsMbPrefix + "two-providers"
	b2Region   = "us-west-004"
	b2Endpoint = "https://s3." + b2Region + ".backblazeb2.com"
)

// The profiles providersEnv writes: AWS, AWS by its own URL, and B2.
const (
	profAWS    = "two-aws"
	profAWSURL = "two-aws-url"
	profB2     = "two-b2"
)

// providersEnv is the environment for a command that names one of the profiles: this process's without any AWS_
// variable, whose Region and keys would otherwise apply to both sides, and with config files holding the profiles.
func providersEnv(t *testing.T, b2ID, b2Key string) []string {
	t.Helper()
	id, secret, token := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), os.Getenv("AWS_SESSION_TOKEN")
	if id == "" || secret == "" {
		t.Skip("the test account's credentials aren't in the environment (AWS_ACCESS_KEY_ID)")
	}
	awsKeys := "aws_access_key_id = " + id + "\naws_secret_access_key = " + secret + "\n"
	if token != "" {
		awsKeys += "aws_session_token = " + token + "\n"
	}
	dir := t.TempDir()
	config, creds := filepath.Join(dir, "config"), filepath.Join(dir, "credentials")
	for name, content := range map[string]string{
		config: "[profile " + profAWS + "]\nregion = " + awsRegion + "\n" +
			"[profile " + profAWSURL + "]\nregion = " + awsRegion + "\nendpoint_url = https://s3." + awsRegion + ".amazonaws.com\n" +
			"[profile " + profB2 + "]\nregion = " + b2Region + "\nendpoint_url = " + b2Endpoint + "\n",
		creds: "[" + profAWS + "]\n" + awsKeys + "[" + profAWSURL + "]\n" + awsKeys +
			"[" + profB2 + "]\naws_access_key_id = " + b2ID + "\naws_secret_access_key = " + b2Key + "\n",
	} {
		if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	env := slices.DeleteFunc(os.Environ(), func(v string) bool {
		return strings.HasPrefix(v, "AWS_") || strings.HasPrefix(v, "S3KOR_B2_")
	})
	return append(env, "AWS_PAGER=", "AWS_CONFIG_FILE="+config, "AWS_SHARED_CREDENTIALS_FILE="+creds)
}

// runProviders runs a command in env.
func runProviders(env []string, name string, args ...string) (awsResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), awsTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	res := awsResult{stdout: stdout.String(), stderr: stderr.String()}
	if ctx.Err() != nil {
		return res, fmt.Errorf("%s %s: still running after %s", name, strings.Join(args, " "), awsTimeout)
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		res.code = exitErr.ExitCode()
		return res, nil
	}
	return res, err
}

// providerCLI runs aws s3api on awsTwoName with a profile's credentials and endpoint, and reads its JSON into v (nil:
// not read). On AWS's side the bucket has to be the test account's: bucket names are global, so another account could
// have taken this one since it was last here.
func providerCLI(env []string, profile string, v any, op string, args ...string) error {
	args = append([]string{"--output", "json", "--profile", profile, "s3api", op, "--bucket", awsTwoName}, args...)
	// Only the checksums S3 requires: which others B2 takes from the aws CLI isn't what's tested.
	env = append(slices.Clone(env), "AWS_REQUEST_CHECKSUM_CALCULATION=when_required")
	if profile != profB2 {
		args = append(args, "--expected-bucket-owner", awsAccount)
	}
	res, err := runProviders(env, "aws", args...)
	if err == nil && res.code != 0 {
		err = fmt.Errorf("aws %s: exit %d: %s", strings.Join(args, " "), res.code, res.stderr)
	}
	if err != nil {
		return errors.New(strings.ReplaceAll(err.Error(), awsAccount, "ACCOUNT_ID")) // CI's logs are public
	}
	if v == nil || strings.TrimSpace(res.stdout) == "" {
		return nil
	}
	return json.Unmarshal([]byte(res.stdout), v)
}

// emptyProvider deletes every version and delete marker under prefix, one at a time.
func emptyProvider(env []string, profile, prefix string) error {
	var list struct {
		Versions, DeleteMarkers []struct{ Key, VersionId string }
	}
	if err := providerCLI(env, profile, &list, "list-object-versions", "--prefix", prefix); err != nil {
		return err
	}
	var errs []error
	for _, o := range append(list.Versions, list.DeleteMarkers...) {
		errs = append(errs, providerCLI(env, profile, nil, "delete-object", "--key", o.Key, "--version-id", o.VersionId))
	}
	return errors.Join(errs...)
}

// providerObject is an object as a listing gives it: a rewritten one has another LastModified.
type providerObject struct{ Key, ETag, LastModified string }

func TestAWSTwoProviders(t *testing.T) {
	needAWS(t)
	b2ID, b2Key := os.Getenv("S3KOR_B2_KEY_ID"), os.Getenv("S3KOR_B2_KEY")
	if b2ID == "" || b2Key == "" {
		const why = "no B2 key: S3KOR_B2_KEY_ID and S3KOR_B2_KEY aren't both set"
		if os.Getenv("S3KOR_B2_READY") == "1" {
			t.Fatal(why + ", though S3KOR_B2_READY says they are")
		}
		t.Skip(why)
	}
	env := providersEnv(t, b2ID, b2Key)
	if err := awsMakeTwo(); err != nil {
		t.Fatal(err)
	}
	root := strings.TrimSuffix(testPrefix(t), "/") // a plain prefix: the subtests' (root-<name>/) too
	// AWS's side again in awsCleanup, if the run dies first; B2's by its lifecycle rule.
	t.Cleanup(func() {
		for _, p := range []string{profAWS, profB2} {
			if err := emptyProvider(env, p, root); err != nil {
				t.Errorf("cleaning up %s: %v", p, err)
			}
		}
	})

	put := func(t *testing.T, profile string, keys ...string) {
		t.Helper()
		body := filepath.Join(t.TempDir(), "body")
		for _, key := range keys {
			if err := os.WriteFile(body, []byte(profile+" "+key), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := providerCLI(env, profile, nil, "put-object", "--key", key, "--body", body); err != nil {
				t.Fatal(err)
			}
		}
	}
	list := func(t *testing.T, profile, prefix string) []providerObject {
		t.Helper()
		var out struct{ Contents []providerObject }
		if err := providerCLI(env, profile, &out, "list-objects-v2", "--prefix", prefix); err != nil {
			t.Fatal(err)
		}
		return out.Contents
	}
	keys := func(objs []providerObject) []string {
		var out []string
		for _, o := range objs {
			out = append(out, o.Key)
		}
		slices.Sort(out)
		return out
	}
	s3kor := func(t *testing.T, wantCode int, args ...string) awsResult {
		t.Helper()
		res, err := runProviders(env, awsBinary, args...)
		if err != nil {
			t.Fatal(err)
		}
		if res.code != wantCode {
			t.Fatalf("s3kor %s: exit %d, want %d\nstdout: %s\nstderr: %s", strings.Join(args, " "), res.code, wantCode,
				res.stdout, res.stderr)
		}
		return res
	}

	// The source's folder is below the destination's in the second layout: were the two buckets one, the deletes would
	// take the source.
	for _, d := range []struct{ name, from, to string }{{"b2-to-aws", profB2, profAWS}, {"aws-to-b2", profAWS, profB2}} {
		for _, l := range []struct{ name, folder string }{{"same-prefix", ""}, {"source-inside", "new/"}} {
			t.Run(d.name+"-"+l.name, func(t *testing.T) {
				p := testPrefix(t)
				src := p + l.folder
				put(t, d.from, src+"a", src+"sub/b c")
				put(t, d.to, p+"a", p+"extra", p+"sub/extra")
				before := list(t, d.from, p)
				if got, want := keys(before), []string{src + "a", src + "sub/b c"}; !slices.Equal(got, want) {
					t.Fatalf("the source starts with %q, want %q", got, want)
				}
				from, to := s3uri(awsTwoName, src), s3uri(awsTwoName, p)

				// --checksum: the destination's own a is newer and may be the same size, which the date rule would keep.
				s3kor(t, 0, "--profile", d.from, "sync", "--delete", "--max-delete", "2", "--checksum", from, to,
					"--dest-profile", d.to)
				if got, want := keys(list(t, d.to, p)), []string{p + "a", p + "sub/b c"}; !slices.Equal(got, want) {
					t.Errorf("the destination has %q, want %q", got, want)
				}
				// Each is one PUT, so its ETag is its MD5 on both sides: the contents match, whatever compare says.
				etags := func(objs []providerObject, prefix string) map[string]string {
					m := make(map[string]string)
					for _, o := range objs {
						m[strings.TrimPrefix(o.Key, prefix)] = strings.Trim(o.ETag, `"`)
					}
					return m
				}
				if got, want := etags(list(t, d.to, p), p), etags(before, src); !maps.Equal(got, want) {
					t.Errorf("the destination's ETags are %v, want the source's %v", got, want)
				}
				if after := list(t, d.from, p); !slices.Equal(before, after) {
					t.Errorf("the source changed:\nbefore %v\nafter  %v", before, after)
				}
				s3kor(t, 0, "--profile", d.from, "compare", "--checksum", "--strict", from, to, "--dest-profile", d.to)
			})
		}
	}

	// One bucket reached two ways is refused, and nothing is copied or deleted.
	for _, d := range []struct{ name, from, to, want string }{
		{"aws-by-its-url", profAWS, profAWSURL, "could be the same storage"},
		{"b2-twice", profB2, profB2, "overlap"},
	} {
		t.Run("refused-"+d.name, func(t *testing.T) {
			p := testPrefix(t)
			put(t, d.from, p+"new/a", p+"extra")
			before := list(t, d.from, p)
			res := s3kor(t, 2, "--profile", d.from, "sync", "--delete", s3uri(awsTwoName, p+"new/"), s3uri(awsTwoName, p),
				"--dest-profile", d.to)
			if !strings.Contains(res.stderr, d.want) {
				t.Errorf("stderr %q, want it to say %q", res.stderr, d.want)
			}
			if after := list(t, d.from, p); !slices.Equal(before, after) {
				t.Errorf("the bucket changed:\nbefore %v\nafter  %v", before, after)
			}
		})
	}
}

// awsMakeTwo makes awsTwoName in the test account, unless it's there already. OperationAborted means another run is
// making it, or it was just deleted (a branch from before this test sweeps it as a leftover): tried again for a while.
func awsMakeTwo() error {
	for try := 1; ; try++ {
		_, err := awsOut(nil, "s3api", "create-bucket", "--region", awsRegion, "--bucket", awsTwoName,
			"--create-bucket-configuration", "LocationConstraint="+awsRegion)
		if err == nil || awsErrorCode(err) == "BucketAlreadyOwnedByYou" {
			break
		}
		if awsErrorCode(err) != "OperationAborted" || try == 20 {
			return err
		}
		time.Sleep(15 * time.Second)
	}
	_, err := awsOut(nil, "s3api", "wait", "bucket-exists", "--region", awsRegion, "--bucket", awsTwoName)
	return err
}
